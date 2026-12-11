#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.
#
# aws_collect.sh — Intellibold Cloud Optimization (ICO) v2 AWS Billing Export Collector
#
# Single-file, zero-pip control-plane script extracting up to 36 complete
# calendar months of AWS Billing Exports (CUR 2.0 / Legacy CUR), zero-cost
# legal Invoice summaries, zero-cost commitment inventories, and optional
# opt-in Cost Explorer supplements.
#
# Runtime requirements: bash, AWS CLI v2 (authenticated), stdlib python3 (3.9+).
# Safe for AWS CloudShell (1 GB $HOME, 1 GB download cap, 20-30 min idle timeout).

set -euo pipefail

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required." >&2
  exit 1
fi

# Pass arguments into embedded stdlib Python orchestrator via fd 3 so stdin
# (fd 0) remains connected to the real TTY for interactive prompts.
exec python3 /dev/fd/3 "$@" 3<<'PYEOF'
# --- BEGIN EMBEDDED PYTHON ---
# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

import concurrent.futures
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
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

TOOL_NAME = "aws_collect.sh"
TOOL_VERSION = "2.0.0"

# Hard AWS CloudShell & S3 operational constants
BILLING_REGION = "us-east-1"
DIRECT_MAX_COMPRESSED_BYTES = 500 * 1024 * 1024          # 500 MB conservative CloudShell cap
S3_SINGLE_COPY_MAX_BYTES = 5 * 1024 * 1024 * 1024 - 1    # 5 GB s3api copy-object single-call cap
HEARTBEAT_SECONDS = 15
CE_USD_PER_PAGE = 0.01
CE_COMMITMENT_MAX_MONTHS = 13

_YYYY_MM_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


class _ExitCode(Exception):
    """Internal control-flow exception mapping cleanly to main() return code."""

    def __init__(self, code: int) -> None:
        super().__init__(str(code))
        self.code = code


@dataclass(frozen=True)
class _CmdResult:
    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


class _DefaultRuntime:
    """Production runtime adapter backed by OS subprocess, clock, TTY, env, and disk APIs."""

    def __init__(self) -> None:
        self.env: Dict[str, str] = dict(os.environ)

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Dict[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> _CmdResult:
        try:
            proc = subprocess.run(
                list(cmd),
                input=input,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
                cwd=cwd,
                timeout=timeout,
            )
            return _CmdResult(proc.returncode, proc.stdout or "", proc.stderr or "")
        except FileNotFoundError as exc:
            return _CmdResult(127, "", f"Command not found: {cmd[0]} ({exc})")
        except subprocess.TimeoutExpired:
            return _CmdResult(124, "", f"Command timed out after {timeout}s")

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> Any:
        raise NotImplementedError("AWS collector invokes AWS CLI via runtime.run_cmd")

    def now(self) -> float:
        return time.monotonic()

    def utc_now(self) -> dt.datetime:
        return dt.datetime.now(dt.timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def is_tty(self) -> bool:
        return bool(sys.stdin.isatty() and sys.stdout.isatty())

    def prompt(self, message: str = "") -> str:
        return input(message)

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return os.environ.get(key, default)

    def disk_free(self, path: str) -> int:
        return shutil.disk_usage(path).free


USAGE = f"""{TOOL_NAME} ({TOOL_VERSION}) — Intellibold ICO AWS Billing Export Collector

Usage:
  bash scripts/{TOOL_NAME} [OPTIONS]

Window options:
  --months N                    Complete calendar months to export (default: 36)
  --start-month YYYY-MM         Explicit start month (inclusive)
  --end-month YYYY-MM           Explicit end month (inclusive)
  --include-current-month       Include the current open (partial) calendar month

Destination & mode options:
  --mode auto|storage|direct    Execution mode (default: auto)
  --dest S3_URI                 BYO S3 destination: s3://<bucket>[/prefix]
                                (zero bucket creation; server-side snapshot copy)
  --export-name NAME            Explicit CUR 2.0 export name or Legacy CUR report name
  --export-kind KIND            Explicit export kind: cur2 | legacy_cur (auto-detected)
  --run-id ID                   Explicit run identifier (default: UTC timestamp)
  --resume S3_URI               Resume an interrupted storage-mode run from remote
                                checkpoint.json (e.g., s3://<bucket>[/prefix]/<run_id>)
  --force-direct                Override 500 MB CloudShell size gate on local workstations
  --out PATH                    Local output directory (direct mode) or dry-run JSON path
  --profile NAME                Optional AWS CLI profile name (uses CloudShell/env if omitted)

Control, supplements & governance options:
  --customer-id ID              Customer identifier recorded in manifest.json
  --dry-run                     Read-only discovery + pre-flight (writes no billing data)
  --non-interactive             Disable prompts (still requires explicit --skip-disclaimer)
  --skip-disclaimer             Acknowledge Intellibold services-contract disclaimer
  --skip-acl-review             Skip printing/confirming current IAM identity & policies
  --allow-channel-partner       Allow proceeding on Billing Conductor / Channel Partner topology
  --strict                      Exit 2 if any coverage gap or non-complete status occurs
  --fallback-cost-explorer      Opt in to paid Cost Explorer ($0.01/page) directional fallback
  --include-ce-commitments      Opt in to paid Cost Explorer 13m RI/SP utilization/coverage APIs
  --ce-max-pages N              Hard safety cap on paid Cost Explorer API pages (default: 200)
  --skip-regional-ri            Skip regional EC2/RDS DescribeReserved* inventory loop
  --regions CSV                 Restrict regional RI inventory loop to specific regions
  --skip-invoice-summaries      Skip free 36m invoicing:ListInvoiceSummaries control totals
  --verbose                     Emit per-period and diagnostic detail to terminal
  --version                     Print collector version ({TOOL_VERSION}) and exit
  -h, --help                    Show this help text

Exit codes:
  0  Success (complete, partial, or dry-run ready unless --strict)
  1  Runtime, authentication, or missing hard prerequisite error
  2  Invalid CLI usage, legacy positional args, disclaimer/Channel Partner/direct gate, or --strict violation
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
        "export_name": None,
        "export_kind": None,
        "run_id": None,
        "resume": None,
        "force_direct": False,
        "out": None,
        "profile": None,
        "customer_id": "customer",
        "dry_run": False,
        "non_interactive": False,
        "skip_disclaimer": False,
        "skip_acl_review": False,
        "allow_channel_partner": False,
        "strict": False,
        "fallback_cost_explorer": False,
        "include_ce_commitments": False,
        "ce_max_pages": 200,
        "skip_regional_ri": False,
        "regions": None,
        "skip_invoice_summaries": False,
        "verbose": False,
        "explicit_flags": set(),
    }
    positional: List[str] = []
    i = 0
    while i < len(argv):
        a = argv[i]
        if a in ("-h", "--help"):
            print(USAGE, flush=True)
            raise _ExitCode(0)
        if a == "--version":
            print(f"{TOOL_NAME} {TOOL_VERSION}", flush=True)
            raise _ExitCode(0)
        if a.startswith("--"):
            if "=" in a:
                flag, val = a.split("=", 1)
                has_inline = True
            else:
                flag, val = a, None
                has_inline = False

            def need_val() -> str:
                nonlocal i
                if has_inline and val is not None:
                    return val
                if i + 1 >= len(argv):
                    print(f"ERROR: Flag {flag} requires a value.", file=sys.stderr, flush=True)
                    raise _ExitCode(2)
                i += 1
                return argv[i]

            if flag == "--months":
                v = need_val()
                try:
                    opts["months"] = int(v)
                    opts["months_explicit"] = True
                    opts["explicit_flags"].add("months")
                    if opts["months"] < 1 or opts["months"] > 60:
                        raise ValueError()
                except ValueError:
                    print(
                        f"ERROR: --months must be an integer between 1 and 60 (got {v!r}).",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise _ExitCode(2)
            elif flag == "--start-month":
                opts["start_month"] = need_val()
                opts["explicit_flags"].add("start_month")
            elif flag == "--end-month":
                opts["end_month"] = need_val()
                opts["explicit_flags"].add("end_month")
            elif flag == "--include-current-month":
                opts["include_current_month"] = True
                opts["explicit_flags"].add("include_current_month")
            elif flag == "--mode":
                v = need_val()
                if v not in ("auto", "storage", "direct"):
                    print(
                        f"ERROR: --mode must be auto, storage, or direct (got {v!r}).",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise _ExitCode(2)
                opts["mode"] = v
                opts["explicit_flags"].add("mode")
            elif flag == "--dest":
                opts["dest"] = need_val()
                opts["explicit_flags"].add("dest")
            elif flag == "--export-name":
                opts["export_name"] = need_val()
                opts["explicit_flags"].add("export_name")
            elif flag == "--export-kind":
                v = need_val()
                if v not in ("cur2", "legacy_cur"):
                    print(
                        f"ERROR: --export-kind must be cur2 or legacy_cur (got {v!r}).",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise _ExitCode(2)
                opts["export_kind"] = v
                opts["explicit_flags"].add("export_kind")
            elif flag == "--run-id":
                opts["run_id"] = need_val()
                opts["explicit_flags"].add("run_id")
            elif flag == "--resume":
                opts["resume"] = need_val()
                opts["explicit_flags"].add("resume")
            elif flag == "--force-direct":
                opts["force_direct"] = True
                opts["explicit_flags"].add("force_direct")
            elif flag == "--out":
                opts["out"] = need_val()
                opts["explicit_flags"].add("out")
            elif flag == "--profile":
                opts["profile"] = need_val()
                opts["explicit_flags"].add("profile")
            elif flag == "--customer-id":
                opts["customer_id"] = need_val()
                opts["explicit_flags"].add("customer_id")
            elif flag == "--dry-run":
                opts["dry_run"] = True
                opts["explicit_flags"].add("dry_run")
            elif flag == "--non-interactive":
                opts["non_interactive"] = True
                opts["explicit_flags"].add("non_interactive")
            elif flag == "--skip-disclaimer":
                opts["skip_disclaimer"] = True
                opts["explicit_flags"].add("skip_disclaimer")
            elif flag == "--skip-acl-review":
                opts["skip_acl_review"] = True
                opts["explicit_flags"].add("skip_acl_review")
            elif flag == "--allow-channel-partner":
                opts["allow_channel_partner"] = True
                opts["explicit_flags"].add("allow_channel_partner")
            elif flag == "--strict":
                opts["strict"] = True
                opts["explicit_flags"].add("strict")
            elif flag == "--fallback-cost-explorer":
                opts["fallback_cost_explorer"] = True
                opts["explicit_flags"].add("fallback_cost_explorer")
            elif flag == "--include-ce-commitments":
                opts["include_ce_commitments"] = True
                opts["explicit_flags"].add("include_ce_commitments")
            elif flag == "--ce-max-pages":
                v = need_val()
                try:
                    opts["ce_max_pages"] = int(v)
                    opts["explicit_flags"].add("ce_max_pages")
                    if opts["ce_max_pages"] < 1:
                        raise ValueError()
                except ValueError:
                    print(
                        f"ERROR: --ce-max-pages must be a positive integer (got {v!r}).",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise _ExitCode(2)
            elif flag == "--skip-regional-ri":
                opts["skip_regional_ri"] = True
                opts["explicit_flags"].add("skip_regional_ri")
            elif flag == "--regions":
                opts["regions"] = [r.strip() for r in need_val().split(",") if r.strip()]
                opts["explicit_flags"].add("regions")
            elif flag == "--skip-invoice-summaries":
                opts["skip_invoice_summaries"] = True
                opts["explicit_flags"].add("skip_invoice_summaries")
            elif flag == "--verbose":
                opts["verbose"] = True
                opts["explicit_flags"].add("verbose")
            else:
                print(
                    f"ERROR: Unknown flag {flag!r}. Use --help for usage.",
                    file=sys.stderr,
                    flush=True,
                )
                raise _ExitCode(2)
        else:
            positional.append(a)
        i += 1

    if positional:
        translated = [f"bash scripts/{TOOL_NAME}"]
        if positional[0].startswith("s3://"):
            translated.append(f"--dest {positional[0]}")
        else:
            translated.append(f"--export-name {positional[0]}")
        if len(positional) >= 2 and positional[1].isdigit():
            translated.append(f"--months {positional[1]}")
        elif len(positional) >= 2 and positional[1].startswith("s3://"):
            translated.append(f"--dest {positional[1]}")
        else:
            translated.append("--months 36")
        print(
            "ERROR: Legacy positional arguments are not supported in ico-tools v2.",
            file=sys.stderr,
            flush=True,
        )
        print("Use explicit unified long flags instead, e.g.:", file=sys.stderr, flush=True)
        print(f"  {' '.join(translated)}", file=sys.stderr, flush=True)
        raise _ExitCode(2)

    if opts["non_interactive"] and not opts["skip_disclaimer"]:
        print(
            "ERROR: --non-interactive requires explicit --skip-disclaimer "
            "(legal services-contract terms are never waived implicitly).",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)

    if opts["resume"]:
        if not opts["resume"].startswith("s3://"):
            print(
                f"ERROR: --resume must be an s3:// URI (got {opts['resume']!r}).",
                file=sys.stderr,
                flush=True,
            )
            raise _ExitCode(2)
        if opts["mode"] == "direct":
            print("ERROR: --resume is only supported in storage mode.", file=sys.stderr, flush=True)
            raise _ExitCode(2)
        opts["mode"] = "storage"

    if opts["dest"] and not opts["dest"].startswith("s3://"):
        print(
            f"ERROR: --dest must be an s3:// URI (got {opts['dest']!r}).",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)

    if (
        opts["mode"] == "storage"
        and not opts["dest"]
        and not opts["resume"]
        and opts["non_interactive"]
        and not opts["dry_run"]
    ):
        print(
            "ERROR: --mode storage requires --dest s3://<bucket>[/prefix] (or --resume) in --non-interactive mode.",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)

    if opts["start_month"] and not _YYYY_MM_RE.match(opts["start_month"]):
        print(
            f"ERROR: --start-month must be YYYY-MM (got {opts['start_month']!r}).",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)
    if opts["end_month"] and not _YYYY_MM_RE.match(opts["end_month"]):
        print(
            f"ERROR: --end-month must be YYYY-MM (got {opts['end_month']!r}).",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)
    if (opts["start_month"] or opts["end_month"]) and opts["months_explicit"]:
        print(
            "ERROR: Specify either --months OR --start-month/--end-month, not both.",
            file=sys.stderr,
            flush=True,
        )
        raise _ExitCode(2)

    return opts


def _shift_month(year: int, month: int, delta: int) -> Tuple[int, int]:
    total = year * 12 + (month - 1) + delta
    return total // 12, (total % 12) + 1


def _month_range(start_ym: str, end_ym: str) -> List[str]:
    sy, sm = map(int, start_ym.split("-"))
    ey, em = map(int, end_ym.split("-"))
    if (sy, sm) > (ey, em):
        raise ValueError(f"start_month {start_ym} > end_month {end_ym}")
    out: List[str] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        y, m = _shift_month(y, m, 1)
    return out


def _parse_s3_uri(uri: str) -> Tuple[str, str]:
    m = re.match(r"^s3://([^/]+)(?:/(.*))?$", uri.strip())
    if not m:
        raise ValueError(f"Invalid S3 URI: {uri!r}")
    bucket = m.group(1)
    prefix = (m.group(2) or "").strip("/")
    return bucket, prefix


def _join_s3_key(*parts: Optional[str]) -> str:
    cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
    return "/".join(cleaned)


def _fmt_bytes(n: Optional[int]) -> str:
    if n is None:
        return "unknown"
    v = float(max(0, int(n)))
    if v < 1024.0:
        return f"{int(v)} B"
    if v < 1024.0 ** 2:
        return f"{v / 1024.0:.1f} KiB"
    if v < 1024.0 ** 3:
        return f"{v / (1024.0 ** 2):.1f} MiB"
    if v < 1024.0 ** 4:
        return f"{v / (1024.0 ** 3):.2f} GiB"
    return f"{v / (1024.0 ** 4):.2f} TiB"


def _fmt_elapsed(seconds: float) -> str:
    sec = max(0, int(seconds))
    return f"{sec // 60:02d}:{sec % 60:02d}"


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _reconciliation_hints(usage_dataset_name: str) -> Dict[str, Any]:
    return {
        "invoice_tie_dataset": usage_dataset_name,
        "invoice_tie_formula": (
            "SUM(line_item_unblended_cost) grouped by bill_invoice_id and line_item_currency_code "
            "across ALL line_item_line_item_type values (including Tax for grand total, or excluding Tax "
            "for pre-tax subtotal) on finalized closed billing periods where bill_invoice_id IS NOT NULL."
        ),
        "anti_double_count_rules": [
            "NEVER sum line_item_net_unblended_cost together with standalone discount rows "
            "(EdpDiscount, PrivateRateDiscount, BundledDiscount, SppDiscount) — net columns already "
            "distribute discounts onto usage rows.",
            "NEVER assert equality between amortized commitment costs "
            "(reservation_effective_cost / savings_plan_savings_plan_effective_cost) and a single month's cash Invoice.",
            "For service-level PDF Invoice tie-outs, remap Data Transfer rows "
            "(product['product_family'] = 'Data Transfer') into a standalone Data Transfer subtotal.",
            "NEVER combine cur2/cur_legacy and ce_monthly_fallback; Cost Explorer fallback is strictly "
            "directional (invoice_reconcilable=false).",
            "Cast String-typed CUR 2.0 rate & SP amortized upfront columns "
            "(line_item_unblended_rate, savings_plan_amortized_upfront_commitment_for_billing_period, etc.) "
            "to DECIMAL(38,9) before numeric arithmetic.",
        ],
        "notes": [
            "Sum high-precision decimals before rounding to 2 decimal places (expect up to $0.01-$0.05 PDF rounding variance per Invoice).",
            "Compare monthly Invoice totals and local tax/FX rates against manifest.control_totals "
            "(sourced from free invoicing:ListInvoiceSummaries) when populated.",
        ],
    }


class _AwsCollector:
    """Per-run stateful orchestrator backed by an injected runtime adapter."""

    def __init__(self, opts: Dict[str, Any], runtime: Any, interrupt_state: Optional[Dict[str, Any]] = None) -> None:
        self.opts = opts
        self.rt = runtime
        self.profile: Optional[str] = opts["profile"]
        self.verbose: bool = bool(opts.get("verbose"))
        self.non_interactive: bool = bool(opts.get("non_interactive"))
        self.live_tty: bool = bool(runtime.is_tty() and not self.non_interactive)
        self._live_active: bool = False
        self._last_progress_hb: float = -1e9
        self._log_lock = threading.Lock()
        self.log_lines: List[str] = []
        self.interrupt_state = interrupt_state

    def _clear_status_unlocked(self) -> None:
        if self._live_active:
            sys.stdout.write("\r\033[K")
            sys.stdout.flush()
            self._live_active = False

    def _status_unlocked(self, msg: str) -> None:
        sys.stdout.write(f"\r\033[K{msg}")
        sys.stdout.flush()
        self._live_active = True

    def clear_status(self) -> None:
        with self._log_lock:
            self._clear_status_unlocked()

    def status(self, msg: str) -> None:
        if not self.live_tty:
            return
        with self._log_lock:
            self._status_unlocked(msg)

    def progress_tick(self, msg: str, interval_seconds: float = 15.0) -> None:
        if self.live_tty:
            self.status(f"  ... {msg}")
            return
        now = self.rt.now()
        if now - self._last_progress_hb >= interval_seconds:
            self._last_progress_hb = now
            self.heartbeat(msg)

    def debug(self, msg: str) -> None:
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        with self._log_lock:
            self.log_lines.append(f"[{ts}]   [verbose] {msg}")
            if self.verbose:
                self._clear_status_unlocked()
                print(f"  [verbose] {msg}", flush=True)

    def log_only(self, msg: str) -> None:
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}" if msg else ""
        with self._log_lock:
            self.log_lines.append(line)

    def log(self, msg: str = "", err: bool = False) -> None:
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        line = f"[{ts}] {msg}" if msg else ""
        with self._log_lock:
            self._clear_status_unlocked()
            self.log_lines.append(line)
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
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        entry = f"[{done}/{total}] [{tag}] {msg}"
        with self._log_lock:
            self.log_lines.append(f"[{ts}] {entry}")
            if self.live_tty:
                if always_print or self.verbose or tag in ("WARN", "FAIL"):
                    self._clear_status_unlocked()
                    print(f"  {entry}", flush=True)
                else:
                    self._status_unlocked(f"  {entry}")
            else:
                print(f"[{ts}] {entry}", flush=True)

    def heartbeat(self, msg: str) -> None:
        ts = self.rt.utc_now().strftime("%H:%M:%S")
        with self._log_lock:
            self.log_lines.append(f"[{ts}]   ... {msg}")
            if self.live_tty:
                self._status_unlocked(f"  ... {msg}")
            else:
                print(f"[{ts}]   ... {msg}", flush=True)

    def run_aws(
        self,
        args: Sequence[str],
        region: Optional[str] = None,
        parse_json: bool = True,
        timeout: int = 120,
    ) -> Tuple[bool, Any, str]:
        cmd: List[str] = ["aws"]
        if self.profile:
            cmd.extend(["--profile", self.profile])
        if region:
            cmd.extend(["--region", region])
        cmd.extend(args)
        if parse_json and "--output" not in args:
            cmd.extend(["--output", "json"])
        try:
            res = self.rt.run_cmd(cmd, timeout=timeout)
        except Exception as exc:
            return False, None, str(exc)

        if res.returncode != 0:
            err_text = (res.stderr or res.stdout or f"exit {res.returncode}").strip()
            return False, None, err_text

        if not parse_json:
            return True, res.stdout, ""

        out = (res.stdout or "").strip()
        if not out:
            return True, {}, ""
        try:
            return True, json.loads(out), ""
        except json.JSONDecodeError as exc:
            return False, None, f"Invalid JSON from aws CLI ({exc}): {out[:200]}"

    def run_aws_with_backoff(
        self,
        args: Sequence[str],
        region: Optional[str] = None,
        parse_json: bool = True,
        retries: int = 4,
        timeout: int = 120,
    ) -> Tuple[bool, Any, str]:
        delay = 1.0
        last_err = ""
        for _ in range(retries):
            ok, data, err = self.run_aws(args, region=region, parse_json=parse_json, timeout=timeout)
            if ok:
                return True, data, ""
            last_err = err
            if any(
                tok in err
                for tok in ("Throttling", "TooManyRequests", "RequestLimitExceeded", "SlowDown", "503", "500")
            ):
                self.rt.sleep(delay)
                delay = min(delay * 2.0, 16.0)
                continue
            break
        return False, None, last_err

    def prompt_confirm(self, question: str, default_no: bool = True) -> bool:
        self.clear_status()
        suffix = "[y/N]" if default_no else "[Y/n]"
        while True:
            try:
                ans = self.rt.prompt(f"{question} {suffix}: ").strip().lower()
            except EOFError:
                return not default_no
            if not ans:
                return not default_no
            if ans in ("y", "yes"):
                return True
            if ans in ("n", "no"):
                return False

    def prompt_choice(self, title: str, items: Sequence[str]) -> int:
        self.log(f"\n{title}")
        for idx, label in enumerate(items, 1):
            self.log(f"  [{idx}] {label}")
        while True:
            self.clear_status()
            try:
                raw = self.rt.prompt(f"Select [1-{len(items)}] (default 1): ").strip()
            except EOFError:
                return 0
            if not raw:
                return 0
            if raw.isdigit() and 1 <= int(raw) <= len(items):
                return int(raw) - 1
            self.log(f"  Please enter a number between 1 and {len(items)}.")

    def compute_window(self) -> Dict[str, Any]:
        now = self.rt.utc_now()
        cur_ym = f"{now.year:04d}-{now.month:02d}"
        prev_y, prev_m = _shift_month(now.year, now.month, -1)
        prev_ym = f"{prev_y:04d}-{prev_m:02d}"

        if self.opts["start_month"] or self.opts["end_month"]:
            end_ym = self.opts["end_month"] or (cur_ym if self.opts["include_current_month"] else prev_ym)
            if self.opts["start_month"]:
                start_ym = self.opts["start_month"]
            else:
                ey, em = map(int, end_ym.split("-"))
                sy, sm = _shift_month(ey, em, -(self.opts["months"] - 1))
                start_ym = f"{sy:04d}-{sm:02d}"
            try:
                months_list = _month_range(start_ym, end_ym)
            except ValueError as exc:
                self.log(f"ERROR: {exc}", err=True)
                raise _ExitCode(2)
            include_cur = cur_ym in months_list
        else:
            n = self.opts["months"]
            ey, em = prev_y, prev_m
            sy, sm = _shift_month(ey, em, -(n - 1))
            start_ym = f"{sy:04d}-{sm:02d}"
            end_ym = cur_ym if self.opts["include_current_month"] else prev_ym
            months_list = _month_range(start_ym, end_ym)
            include_cur = self.opts["include_current_month"]

        return {
            "start_month": months_list[0],
            "end_month": months_list[-1],
            "months": len(months_list),
            "month_list": months_list,
            "include_current_month": include_cur,
            "current_month": cur_ym,
        }

    def show_disclaimer_and_confirm(self) -> None:
        if self.opts["skip_disclaimer"] or self.opts["dry_run"]:
            return
        self.log("======================================================================")
        self.log("  INTELLIBOLD CLOUD OPTIMIZATION (ICO) — AWS BILLING EXTRACTOR (v2.0.0)")
        self.log("======================================================================")
        self.log("  This tool extracts AWS Billing Exports, commitment inventories, and")
        self.log("  optional Invoice summaries strictly within your AWS account/S3 scope.")
        self.log("  - Zero buckets or IAM policies are created by this script (BYO S3).")
        self.log("  - Zero staged billing data is ever auto-deleted.")
        self.log("  - Zero paid Cost Explorer ($0.01/page) calls are made unless explicitly opted in.")
        self.log("  - Usage is governed by your Intellibold ICO Engagement services agreement.")
        self.log("======================================================================")
        if not self.rt.is_tty():
            self.log("ERROR: Non-TTY session requires --skip-disclaimer to accept disclaimer.", err=True)
            raise _ExitCode(2)
        if not self.prompt_confirm("Do you acknowledge and wish to continue?", default_no=True):
            self.log("Aborted by user.")
            raise _ExitCode(1)

    # ── S3 Helpers ─────────────────────────────────────────────────────────────

    def s3_get_bucket_region(self, bucket: str) -> Tuple[Optional[str], str]:
        ok, data, err = self.run_aws(["s3api", "get-bucket-location", "--bucket", bucket], region=BILLING_REGION)
        if not ok:
            return None, err
        loc = data.get("LocationConstraint") if isinstance(data, dict) else None
        if not loc:
            return "us-east-1", ""
        if loc == "EU":
            return "eu-west-1", ""
        return str(loc), ""

    def s3_put_bytes(
        self, bucket: str, key: str, raw_bytes: bytes, content_type: str, region: str
    ) -> Tuple[bool, Any, str]:
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tf.write(raw_bytes)
            tmp_path = tf.name
        try:
            return self.run_aws_with_backoff(
                [
                    "s3api",
                    "put-object",
                    "--bucket",
                    bucket,
                    "--key",
                    key,
                    "--body",
                    tmp_path,
                    "--content-type",
                    content_type,
                    "--checksum-algorithm",
                    "SHA256",
                ],
                region=region,
            )
        finally:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    def s3_get_bytes(self, bucket: str, key: str, region: str) -> Tuple[bool, Optional[bytes], str]:
        with tempfile.NamedTemporaryFile(delete=False) as tf:
            tmp_path = tf.name
        try:
            ok, _, err = self.run_aws_with_backoff(
                ["s3api", "get-object", "--bucket", bucket, "--key", key, tmp_path],
                region=region,
            )
            if not ok:
                return False, None, err
            with open(tmp_path, "rb") as f:
                return True, f.read(), ""
        finally:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass

    def s3_head_object(self, bucket: str, key: str, region: str) -> Tuple[bool, Any, str]:
        return self.run_aws_with_backoff(
            ["s3api", "head-object", "--bucket", bucket, "--key", key, "--checksum-mode", "ENABLED"],
            region=region,
        )

    def s3_list_common_prefixes(self, bucket: str, prefix: str, region: str) -> Tuple[bool, List[str], str]:
        prefixes: List[str] = []
        token: Optional[str] = None
        while True:
            args = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix, "--delimiter", "/"]
            if token:
                args.extend(["--continuation-token", token])
            ok, data, err = self.run_aws_with_backoff(args, region=region)
            if not ok:
                return False, [], err
            for cp in data.get("CommonPrefixes", []) or []:
                if cp.get("Prefix"):
                    prefixes.append(cp["Prefix"])
            if data.get("IsTruncated") and data.get("NextContinuationToken"):
                token = data["NextContinuationToken"]
            else:
                break
        return True, sorted(prefixes), ""

    def s3_list_objects_map(self, bucket: str, prefix: str, region: str) -> Tuple[bool, Dict[str, Dict[str, Any]], str]:
        out: Dict[str, Dict[str, Any]] = {}
        token: Optional[str] = None
        while True:
            args = ["s3api", "list-objects-v2", "--bucket", bucket, "--prefix", prefix]
            if token:
                args.extend(["--continuation-token", token])
            ok, data, err = self.run_aws_with_backoff(args, region=region)
            if not ok:
                return False, {}, err
            for obj in data.get("Contents", []) or []:
                out[obj["Key"]] = {
                    "Size": obj.get("Size", 0),
                    "ETag": (obj.get("ETag") or "").strip('"'),
                    "LastModified": obj.get("LastModified"),
                }
            if data.get("IsTruncated") and data.get("NextContinuationToken"):
                token = data["NextContinuationToken"]
            else:
                break
        return True, out, ""

    def s3_server_side_copy(
        self,
        src_bucket: str,
        src_key: str,
        dst_bucket: str,
        dst_key: str,
        dst_region: str,
        size_bytes: Optional[int],
        fallback_etag: str = "",
    ) -> Tuple[bool, Optional[Dict[str, str]], str]:
        """Server-side S3 copy with zero-download SHA-256 checksum.

        Pass raw `<bucket>/<key>` (never URL-encoded) to `s3api copy-object --copy-source`
        so Hive `BILLING_PERIOD=YYYY-MM` keys are never double-encoded to `%253D` (NoSuchKey).
        Objects >= 5 GB branch automatically to multipart `aws s3 cp`.
        """
        if size_bytes is not None and size_bytes <= S3_SINGLE_COPY_MAX_BYTES:
            raw_src = f"{src_bucket}/{src_key}"
            ok, data, err = self.run_aws_with_backoff(
                [
                    "s3api",
                    "copy-object",
                    "--copy-source",
                    raw_src,
                    "--bucket",
                    dst_bucket,
                    "--key",
                    dst_key,
                    "--checksum-algorithm",
                    "SHA256",
                ],
                region=dst_region,
                timeout=300,
            )
            if not ok:
                return False, None, err
            res = data.get("CopyObjectResult", {}) or {}
            if res.get("ChecksumSHA256"):
                return True, {"algorithm": "sha256_full_object", "value": res["ChecksumSHA256"]}, ""
            etag = (res.get("ETag") or "").strip('"') or fallback_etag
            return True, {"algorithm": "etag", "value": etag}, ""

        ok, _, err = self.run_aws_with_backoff(
            ["s3", "cp", f"s3://{src_bucket}/{src_key}", f"s3://{dst_bucket}/{dst_key}", "--only-show-errors"],
            region=dst_region,
            parse_json=False,
            timeout=900,
        )
        if not ok:
            return False, None, err
        hok, hdata, _ = self.s3_head_object(dst_bucket, dst_key, dst_region)
        if hok and isinstance(hdata, dict):
            if hdata.get("ChecksumSHA256"):
                algo = "sha256_full_object" if hdata.get("ChecksumType") == "FULL_OBJECT" else "sha256_composite"
                return True, {"algorithm": algo, "value": hdata["ChecksumSHA256"]}, ""
            etag = (hdata.get("ETag") or "").strip('"') or fallback_etag
            return True, {"algorithm": "etag", "value": etag}, ""
        return True, {"algorithm": "etag", "value": fallback_etag or "unavailable"}, ""

    def format_cur2_setup_snippet(
        self, account_id: str, bucket: str = "<YOUR_CUR_BUCKET>", region: str = "us-east-1"
    ) -> str:
        return f"""# Provision a CUR 2.0 Parquet export (run from Management / Payer Account in us-east-1):
# Ensure the S3 bucket policy grants bcm-data-exports.amazonaws.com PutObject + GetBucketPolicy
# constrained by aws:SourceAccount="{account_id}" and aws:SourceArn="arn:aws:bcm-data-exports:us-east-1:{account_id}:export/*".

aws bcm-data-exports create-export --region us-east-1 --export '{{
  "Name": "ico-cur2-parquet",
  "Description": "CUR 2.0 Parquet export for ICO Platform 36-month ingestion",
  "DataQuery": {{
    "QueryStatement": "SELECT * FROM COST_AND_USAGE_REPORT",
    "TableConfigurations": {{
      "COST_AND_USAGE_REPORT": {{
        "TIME_GRANULARITY": "HOURLY",
        "INCLUDE_RESOURCES": "TRUE",
        "INCLUDE_SPLIT_COST_ALLOCATION_DATA": "FALSE",
        "INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY": "FALSE"
      }}
    }}
  }},
  "DestinationConfigurations": {{
    "S3Destination": {{
      "S3Bucket": "{bucket}",
      "S3BucketOwner": "{account_id}",
      "S3Prefix": "cur2",
      "S3Region": "{region}",
      "S3OutputConfigurations": {{
        "OutputType": "CUSTOM",
        "Format": "PARQUET",
        "Compression": "PARQUET",
        "Overwrite": "OVERWRITE_REPORT"
      }}
    }}
  }},
  "RefreshCadence": {{"Frequency": "SYNCHRONOUS"}}
}}'"""

    def print_byo_s3_provisioning_snippet(self, account_id: str, suggested_region: str = "us-east-1") -> None:
        acct = account_id or "<YOUR_ACCOUNT_ID>"
        bucket = f"ico-billing-staging-{acct}-{suggested_region}"
        self.log("\n--- Copy-pasteable BYO S3 Staging Bucket Provisioning Commands ---")
        self.log(
            f"""BUCKET="{bucket}"
REGION="{suggested_region}"
ACCOUNT_ID="{acct}"

# 1. Create private S3 bucket (us-east-1 omits LocationConstraint)
aws s3api create-bucket --bucket "$BUCKET" --region "$REGION"

# 2. Block all public access
aws s3api put-public-access-block --bucket "$BUCKET" --region "$REGION" \\
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

# 3. Enable default SSE-S3 encryption with Bucket Key
aws s3api put-bucket-encryption --bucket "$BUCKET" --region "$REGION" \\
  --server-side-encryption-configuration '{{"Rules":[{{"ApplyServerSideEncryptionByDefault":{{"SSEAlgorithm":"AES256"}},"BucketKeyEnabled":true}}]}}'

# 4. Enforce TLS-only access
aws s3api put-bucket-policy --bucket "$BUCKET" --region "$REGION" --policy '{{
  "Version": "2012-10-17",
  "Statement": [{{
    "Sid": "DenyInsecureTransport",
    "Effect": "Deny",
    "Principal": "*",
    "Action": "s3:*",
    "Resource": ["arn:aws:s3:::'"$BUCKET"'", "arn:aws:s3:::'"$BUCKET"'/*"],
    "Condition": {{"Bool": {{"aws:SecureTransport": "false"}}}}
  }}]
}}'

# 5. Re-run with --dest:
bash scripts/{TOOL_NAME} --dest "s3://$BUCKET/staging" --months 36
"""
        )

    # ── Step 1: Identity, CloudShell, Topology & ACL Discovery ─────────────────

    def review_acl(self, env_ctx: Mapping[str, Any], effective_mode: str) -> None:
        if self.opts["skip_acl_review"] or self.opts["dry_run"]:
            return
        self.log("\nLeast-privilege check: compare the active AWS principal's policies against the baseline required for this run.")
        self.log(f"Required permissions (least-privilege baseline — {effective_mode} mode):")
        self.log(
            "  - Discovery & CUR  : sts:GetCallerIdentity, organizations:DescribeOrganization, "
            "billing:ListBillingViews, billingconductor:ListBillingGroups, "
            "bcm-data-exports:ListExports/GetExport/ListExecutions, cur:DescribeReportDefinitions"
        )
        self.log("  - Source CUR S3    : s3:ListBucket, s3:GetObject, s3:GetBucketLocation on the CUR source bucket (plus kms:Decrypt if SSE-KMS)")
        if effective_mode == "storage":
            self.log(
                "  - Staging BYO S3   : s3:PutObject, s3:GetObject, s3:DeleteObject, s3:ListBucket, "
                "s3:GetBucketLocation, s3:GetEncryptionConfiguration, s3:GetBucketPolicy, "
                "s3:GetBucketVersioning, s3:GetBucketPublicAccessBlock on the staging bucket (plus kms:Decrypt/GenerateDataKey if SSE-KMS)"
            )
        self.log(
            "  - Optional (Step 4): savingsplans:DescribeSavingsPlans, ec2:DescribeRegions/DescribeReservedInstances, "
            "rds:DescribeReservedDBInstances, invoicing:ListInvoiceSummaries (ce:Get* only if opted in; iam:ListAttached*Policies for this check)"
        )
        self.log("  - Note             : Inline policies and permission boundaries are not listed by list-attached-*-policies below.")
        self.log("")
        principal_type = env_ctx["principal_type"]
        arn = env_ctx["arn"]
        if principal_type == "iam_user":
            uname = arn.split(":user/")[-1].split("/")[-1]
            uok, udata, _ = self.run_aws(
                ["iam", "list-attached-user-policies", "--user-name", uname],
                region=BILLING_REGION,
            )
            if uok:
                pols = [p.get("PolicyName") for p in udata.get("AttachedPolicies", [])]
                self.log(f"  Attached IAM policies: {', '.join(pols) if pols else '(none)'}")
            else:
                self.log("  [WARN] Could not list attached IAM user policies — continuing.")
        elif principal_type == "assumed_role":
            rname = arn.split(":assumed-role/")[-1].split("/")[0]
            rok, rdata, _ = self.run_aws(
                ["iam", "list-attached-role-policies", "--role-name", rname],
                region=BILLING_REGION,
            )
            if rok:
                pols = [p.get("PolicyName") for p in rdata.get("AttachedPolicies", [])]
                self.log(f"  Attached Role policies: {', '.join(pols) if pols else '(none)'}")
            else:
                self.log("  [WARN] Could not list attached IAM role policies — continuing.")
        elif principal_type == "root":
            self.log("  [WARN] Active principal is the AWS account root user (full permissions; a least-privilege IAM role is recommended).")
        if self.rt.is_tty() and not self.opts["non_interactive"]:
            if not self.prompt_confirm("Proceed with this AWS identity?", default_no=False):
                self.log("Aborted by user at identity review.")
                raise _ExitCode(1)

    def discover_identity_and_topology(self) -> Dict[str, Any]:
        self.status("  ... Checking AWS caller identity & billing topology...")
        ok, ident, err = self.run_aws(["sts", "get-caller-identity"], region=BILLING_REGION)
        if not ok:
            self.log(f"ERROR: AWS authentication check failed (sts:GetCallerIdentity): {err}", err=True)
            raise _ExitCode(1)

        account_id = ident.get("Account", "")
        arn = ident.get("Arn", "")
        user_id = ident.get("UserId", "")

        if ":root" in arn:
            principal_type = "root"
        elif ":assumed-role/" in arn:
            principal_type = "assumed_role"
        elif ":user/" in arn:
            principal_type = "iam_user"
        else:
            principal_type = "other"

        in_cloudshell = (
            self.rt.getenv("AWS_EXECUTION_ENV") == "CloudShell"
            or self.rt.getenv("USER") == "cloudshell-user"
        )
        shell_region = self.rt.getenv("AWS_REGION") or self.rt.getenv("AWS_DEFAULT_REGION") or "unset"

        home_free = self.rt.disk_free(os.path.expanduser("~"))
        tmp_free = self.rt.disk_free(tempfile.gettempdir())

        self.log(f"  Caller Account  : {account_id}")
        self.log(f"  Caller ARN      : {arn} ({principal_type})")
        self.log(
            f"  Runtime Env     : {'AWS CloudShell' if in_cloudshell else 'Local / Non-CloudShell'} "
            f"(shell region={shell_region}; billing APIs pinned to {BILLING_REGION})"
        )
        self.log(f"  Disk Headroom   : $HOME free={_fmt_bytes(home_free)} | /tmp free={_fmt_bytes(tmp_free)}")

        # Organizations check (pinned to us-east-1)
        org_id = None
        master_account_id = None
        org_status = "unknown"
        ook, odata, oerr = self.run_aws(["organizations", "describe-organization"], region=BILLING_REGION)
        if ook and isinstance(odata, dict) and odata.get("Organization"):
            org = odata["Organization"]
            org_id = org.get("Id")
            master_account_id = org.get("MasterAccountId")
            org_status = "management" if master_account_id == account_id else "member"
        elif "AWSOrganizationsNotInUseException" in oerr:
            org_status = "not_in_org"
        elif "AccessDenied" in oerr:
            org_status = "access_denied"
        else:
            org_status = f"error:{oerr[:120]}"

        # Billing Views check (pinned to us-east-1)
        billing_views: List[Dict[str, Any]] = []
        primary_view_owner = None
        has_billing_group_view = False
        has_billing_transfer_view = False
        bv_ok, bv_data, _ = self.run_aws(["billing", "list-billing-views"], region=BILLING_REGION)
        if bv_ok and isinstance(bv_data, dict):
            billing_views = bv_data.get("billingViews", []) or []
            for bv in billing_views:
                btype = bv.get("billingViewType", "")
                if btype == "PRIMARY" and bv.get("ownerAccountId"):
                    primary_view_owner = bv.get("ownerAccountId")
                if btype == "BILLING_GROUP":
                    has_billing_group_view = True
                if btype in ("BILLING_TRANSFER", "BILLING_TRANSFER_SHOWBACK"):
                    has_billing_transfer_view = True

        # Billing Conductor check (pinned to us-east-1)
        billing_groups: List[Dict[str, Any]] = []
        bc_active = False
        bc_ok, bc_data, _ = self.run_aws(["billingconductor", "list-billing-groups"], region=BILLING_REGION)
        if bc_ok and isinstance(bc_data, dict):
            billing_groups = bc_data.get("BillingGroups", []) or []
            if billing_groups:
                bc_active = True

        # Classify topology across the 5 canonical AWS topologies
        is_channel_partner = False
        if has_billing_group_view and primary_view_owner != account_id:
            topology = "channel_partner_pro_forma"
            is_channel_partner = True
        elif has_billing_transfer_view:
            topology = "billing_transfer"
            if not master_account_id:
                master_account_id = account_id
        elif org_status == "management":
            topology = "org_management"
            master_account_id = account_id
        elif org_status == "member":
            topology = "org_member"
        elif org_status == "not_in_org":
            topology = "standalone_direct"
            master_account_id = account_id
        elif primary_view_owner == account_id:
            topology = "standalone_direct"
            master_account_id = account_id
        else:
            topology = "unknown_restricted"

        self.log(f"  Org Status      : {org_status}" + (f" (org={org_id}, payer={master_account_id})" if org_id else ""))
        self.log(f"  Billing Views   : {len(billing_views)} found" + (f" (primary owner={primary_view_owner})" if primary_view_owner else ""))
        if bc_active:
            self.log(f"  BillingConductor: ACTIVE ({len(billing_groups)} billing group(s) detected)")
        self.log(f"  Topology        : {topology}")

        return {
            "account_id": account_id,
            "arn": arn,
            "user_id": user_id,
            "principal_type": principal_type,
            "in_cloudshell": in_cloudshell,
            "shell_region": shell_region,
            "home_free_bytes": home_free,
            "tmp_free_bytes": tmp_free,
            "org_id": org_id,
            "org_status": org_status,
            "master_account_id": master_account_id,
            "billing_views": billing_views,
            "primary_view_owner": primary_view_owner,
            "has_billing_group_view": has_billing_group_view,
            "has_billing_transfer_view": has_billing_transfer_view,
            "billing_conductor_active": bc_active,
            "billing_groups_count": len(billing_groups),
            "contract_topology": topology,
            "is_channel_partner": is_channel_partner,
        }

    # ── Step 2: Export Discovery ───────────────────────────────────────────────

    def discover_exports(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]], List[str]]:
        self.status("  ... Discovering AWS CUR 2.0 and Legacy CUR definitions...")
        cur2_exports: List[Dict[str, Any]] = []
        other_data_exports: List[Dict[str, Any]] = []
        legacy_curs: List[Dict[str, Any]] = []
        discovery_warnings: List[str] = []

        ok, data, err = self.run_aws_with_backoff(["bcm-data-exports", "list-exports"], region=BILLING_REGION)
        if ok and isinstance(data, dict):
            for summary in data.get("Exports", []) or []:
                earn = summary.get("ExportArn")
                gok, gdata, gerr = self.run_aws_with_backoff(
                    ["bcm-data-exports", "get-export", "--export-arn", earn],
                    region=BILLING_REGION,
                )
                if not gok:
                    discovery_warnings.append(f"get-export failed for {summary.get('ExportName')}: {gerr[:140]}")
                    continue
                exp = gdata.get("Export", {}) or {}
                status = gdata.get("ExportStatus", {}) or {}
                dq = exp.get("DataQuery", {}) or {}
                tcfgs = dq.get("TableConfigurations", {}) or {}
                s3dst = (exp.get("DestinationConfigurations", {}) or {}).get("S3Destination", {}) or {}
                s3out = s3dst.get("S3OutputConfigurations", {}) or {}

                eok, edata, _ = self.run_aws_with_backoff(
                    ["bcm-data-exports", "list-executions", "--export-arn", earn],
                    region=BILLING_REGION,
                )
                executions = (edata.get("Executions", []) or []) if (eok and isinstance(edata, dict)) else []

                if "COST_AND_USAGE_REPORT" in tcfgs or "COST_AND_USAGE_REPORT" in (dq.get("QueryStatement") or ""):
                    cur_cfg = tcfgs.get("COST_AND_USAGE_REPORT", {}) or {}
                    cur2_exports.append(
                        {
                            "kind": "cur2",
                            "name": exp.get("Name") or summary.get("ExportName"),
                            "arn": earn,
                            "status_code": status.get("StatusCode", "UNKNOWN"),
                            "status_reason": status.get("StatusReason"),
                            "created_at": status.get("CreatedAt"),
                            "last_updated_at": status.get("LastUpdatedAt"),
                            "bucket": s3dst.get("S3Bucket"),
                            "bucket_owner": s3dst.get("S3BucketOwner"),
                            "prefix": (s3dst.get("S3Prefix") or "").strip("/"),
                            "region": s3dst.get("S3Region") or "us-east-1",
                            "format": s3out.get("Format", "UNKNOWN"),
                            "compression": s3out.get("Compression", "UNKNOWN"),
                            "overwrite": s3out.get("Overwrite", "UNKNOWN"),
                            "time_granularity": cur_cfg.get("TIME_GRANULARITY", "UNKNOWN"),
                            "include_resources": cur_cfg.get("INCLUDE_RESOURCES", "UNKNOWN"),
                            "include_scad": cur_cfg.get("INCLUDE_SPLIT_COST_ALLOCATION_DATA", "UNKNOWN"),
                            "include_manual_discount_compat": cur_cfg.get(
                                "INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY", "UNKNOWN"
                            ),
                            "billing_view_arn": cur_cfg.get("BILLING_VIEW_ARN", ""),
                            "query_statement": dq.get("QueryStatement", ""),
                            "executions_count": len(executions),
                            "latest_execution": executions[0] if executions else None,
                        }
                    )
                else:
                    other_data_exports.append(
                        {
                            "name": exp.get("Name") or summary.get("ExportName"),
                            "arn": earn,
                            "tables": list(tcfgs.keys()),
                            "status_code": status.get("StatusCode", "UNKNOWN"),
                        }
                    )
        else:
            discovery_warnings.append(f"bcm-data-exports:ListExports failed: {err[:160]}")

        lok, ldata, lerr = self.run_aws_with_backoff(["cur", "describe-report-definitions"], region=BILLING_REGION)
        if lok and isinstance(ldata, dict):
            for r in ldata.get("ReportDefinitions", []) or []:
                legacy_curs.append(
                    {
                        "kind": "legacy_cur",
                        "name": r.get("ReportName"),
                        "arn": None,
                        "status_code": (r.get("ReportStatus") or {}).get("lastStatus", "UNKNOWN"),
                        "bucket": r.get("S3Bucket"),
                        "prefix": (r.get("S3Prefix") or "").strip("/"),
                        "region": r.get("S3Region") or "us-east-1",
                        "format": r.get("Format", "UNKNOWN"),
                        "compression": r.get("Compression", "UNKNOWN"),
                        "overwrite": r.get("ReportVersioning", "UNKNOWN"),
                        "time_granularity": r.get("TimeUnit", "UNKNOWN"),
                        "include_resources": "TRUE" if "RESOURCES" in (r.get("AdditionalSchemaElements") or []) else "FALSE",
                        "include_scad": "TRUE"
                        if "SPLIT_COST_ALLOCATION_DATA" in (r.get("AdditionalSchemaElements") or [])
                        else "FALSE",
                        "include_manual_discount_compat": "FALSE",
                        "billing_view_arn": "",
                        "executions_count": None,
                    }
                )
        else:
            discovery_warnings.append(f"cur:DescribeReportDefinitions failed: {lerr[:160]}")

        self.log(
            f"  CUR 2.0 exports : {len(cur2_exports)} found"
            + (f" (+{len(other_data_exports)} non-CUR Data Export(s))" if other_data_exports else "")
        )
        self.log(f"  Legacy CUR defs : {len(legacy_curs)} found")
        return cur2_exports, legacy_curs, other_data_exports, discovery_warnings

    def _count_export_available_months(self, export_cfg: Mapping[str, Any]) -> Optional[int]:
        bucket = export_cfg.get("bucket")
        prefix = export_cfg.get("prefix") or ""
        name = export_cfg.get("name") or ""
        region = export_cfg.get("region") or BILLING_REGION
        if not bucket or not name:
            return None
        if export_cfg.get("kind") == "cur2":
            meta_root = _join_s3_key(prefix, name, "metadata") + "/"
            ok, cps, _ = self.s3_list_common_prefixes(bucket, meta_root, region)
            if not ok:
                return None
            months = {
                m.group(1)
                for cp in cps
                for m in (re.search(r"BILLING_PERIOD=(\d{4}-\d{2})/$", cp),)
                if m
            }
            return len(months)
        report_root = _join_s3_key(prefix, name) + "/"
        ok, cps, _ = self.s3_list_common_prefixes(bucket, report_root, region)
        if not ok:
            return None
        months = {
            f"{m.group(1)}-{m.group(2)}"
            for cp in cps
            for m in (re.search(r"(\d{4})(\d{2})\d{2}-\d{8}/$", cp),)
            if m
        }
        return len(months)

    def select_export(
        self, cur2_exports: List[Dict[str, Any]], legacy_curs: List[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        if self.opts["export_kind"] == "cur2":
            candidates = list(cur2_exports)
        elif self.opts["export_kind"] == "legacy_cur":
            candidates = list(legacy_curs)
        else:
            def sort_key(e: Dict[str, Any]) -> Tuple[int, int, int, str]:
                kind_rank = 0 if e["kind"] == "cur2" else 1
                fmt_rank = 0 if "PARQUET" in (e.get("format") or "").upper() else 1
                res_rank = 0 if e.get("include_resources") == "TRUE" else 1
                return (kind_rank, fmt_rank, res_rank, str(e.get("name") or ""))

            candidates = sorted(cur2_exports + legacy_curs, key=sort_key)

        if self.opts["export_name"]:
            matched = [c for c in candidates if c["name"] == self.opts["export_name"]]
            if not matched:
                self.log(f"ERROR: Requested export {self.opts['export_name']!r} not found.", err=True)
                raise _ExitCode(1)
            return matched[0]

        if not candidates:
            return None

        if len(candidates) == 1 or self.opts["non_interactive"] or self.opts["dry_run"] or not self.rt.is_tty():
            chosen = candidates[0]
            self.log(f"  Selected export : [{chosen['kind']}] {chosen['name']} (auto-selected)")
            if len(candidates) > 1:
                others = [c["name"] for c in candidates[1:]]
                self.log(
                    f"  [WARN] {len(others)} other CUR definition(s) skipped to avoid duplicating payer spend "
                    f"({', '.join(others[:3])}). Pass --export-name <NAME> to select another."
                )
            return chosen

        self.log("")
        self.log("  One AWS CUR definition is extracted per run to avoid duplicating payer spend across overlapping exports.")
        labels: List[str] = []
        for idx, c in enumerate(candidates, 1):
            res_tag = "YES" if c.get("include_resources") == "TRUE" else "NO"
            avail_cnt = self._count_export_available_months(c)
            mo_str = f"{avail_cnt} month(s)" if avail_cnt is not None else "? months"
            rec_tag = " [recommended]" if idx == 1 else ""
            labels.append(
                f"[{c['kind']}] {c['name']} ({c['format']}/{c['compression']}, {c['time_granularity']}, "
                f"resources={res_tag}, {mo_str}, s3://{c['bucket']}/{c['prefix']}){rec_tag}"
            )
        idx = self.prompt_choice("Multiple AWS Billing Exports discovered. Choose one to extract:", labels)
        return candidates[idx]

    def inspect_export_partitions(
        self, export_cfg: Dict[str, Any], window: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Server-side O(months) S3 discovery + authoritative *-Manifest.json resolution."""
        bucket = export_cfg["bucket"]
        prefix = export_cfg["prefix"]
        name = export_cfg["name"]
        region = export_cfg["region"]
        wanted = set(window["month_list"])

        result: Dict[str, Any] = {
            "available_all_months": [],
            "selected_months": {},
            "incomplete_months": {},
            "total_files": 0,
            "total_bytes": 0,
            "schema_columns": [],
            "errors": [],
        }

        if export_cfg["kind"] == "cur2":
            meta_root = _join_s3_key(prefix, name, "metadata") + "/"
            ok, cps, err = self.s3_list_common_prefixes(bucket, meta_root, region)
            if not ok:
                result["errors"].append(
                    f"Failed listing CUR 2.0 metadata prefixes at s3://{bucket}/{meta_root}: {err}"
                )
                return result

            period_prefixes: Dict[str, str] = {}
            for cp in cps:
                m = re.search(r"BILLING_PERIOD=(\d{4}-\d{2})/$", cp)
                if m:
                    period_prefixes[m.group(1)] = cp

            result["available_all_months"] = sorted(period_prefixes.keys())
            target_months = sorted(m for m in period_prefixes if m in wanted)

            for m_idx, ym in enumerate(target_months, 1):
                self.progress_tick(f"Inspecting CUR 2.0 partition manifests [{m_idx}/{len(target_months)}] ({ym})...")
                self.debug(f"Reading CUR 2.0 manifest prefix s3://{bucket}/{period_prefixes[ym]}")
                cp = period_prefixes[ym]
                manifest_key = f"{cp}{name}-Manifest.json"
                mok, mbytes, merr = self.s3_get_bytes(bucket, manifest_key, region)
                if not mok or mbytes is None:
                    lok, lmap, _ = self.s3_list_objects_map(bucket, cp, region)
                    alt_keys = [k for k in (lmap or {}) if k.endswith("-Manifest.json")]
                    if lok and alt_keys:
                        manifest_key = sorted(alt_keys)[-1]
                        mok, mbytes, merr = self.s3_get_bytes(bucket, manifest_key, region)
                if not mok or mbytes is None:
                    result["errors"].append(f"Could not read manifest for {ym} ({manifest_key}): {merr[:140]}")
                    continue

                try:
                    mjson = json.loads(mbytes.decode("utf-8"))
                except Exception as exc:
                    result["errors"].append(f"Malformed CUR 2.0 manifest JSON for {ym}: {exc}")
                    continue

                raw_files = mjson.get("dataFiles") or mjson.get("reportKeys") or []
                data_part_prefix = _join_s3_key(prefix, name, "data", f"BILLING_PERIOD={ym}") + "/"
                _, obj_map, _ = self.s3_list_objects_map(bucket, data_part_prefix, region)

                resolved_files: List[Dict[str, Any]] = []
                missing_files: List[str] = []
                for rf in raw_files:
                    if rf.startswith("s3://"):
                        _, fkey = _parse_s3_uri(rf)
                    else:
                        fkey = rf.lstrip("/")
                    meta = obj_map.get(fkey)
                    if not meta:
                        hok, hdata, _ = self.s3_head_object(bucket, fkey, region)
                        if hok and isinstance(hdata, dict):
                            meta = {
                                "Size": hdata.get("ContentLength", 0),
                                "ETag": (hdata.get("ETag") or "").strip('"'),
                            }
                        else:
                            msg = f"Manifest dataFile missing in S3: s3://{bucket}/{fkey}"
                            result["errors"].append(msg)
                            missing_files.append(fkey)
                            continue
                    resolved_files.append({"key": fkey, "size": meta["Size"], "etag": meta["ETag"]})

                cols = mjson.get("columns") or []
                if cols and not result["schema_columns"]:
                    result["schema_columns"] = cols

                if not raw_files or missing_files:
                    result["incomplete_months"][ym] = missing_files or ["CUR 2.0 manifest lists zero dataFiles"]
                    continue

                result["selected_months"][ym] = {
                    "manifest_key": manifest_key,
                    "manifest_bytes": mbytes,
                    "execution_id": mjson.get("executionId"),
                    "assembly_id": mjson.get("assemblyId"),
                    "columns_count": len(cols),
                    "files": resolved_files,
                }
                result["total_files"] += len(resolved_files)
                result["total_bytes"] += sum(f["size"] for f in resolved_files)
        else:
            report_root = _join_s3_key(prefix, name) + "/"
            ok, cps, err = self.s3_list_common_prefixes(bucket, report_root, region)
            if not ok:
                result["errors"].append(
                    f"Failed listing Legacy CUR partitions at s3://{bucket}/{report_root}: {err}"
                )
                return result

            period_prefixes = {}
            for cp in cps:
                m = re.search(r"(\d{4})(\d{2})\d{2}-\d{8}/$", cp)
                if m:
                    ym = f"{m.group(1)}-{m.group(2)}"
                    period_prefixes[ym] = cp

            result["available_all_months"] = sorted(period_prefixes.keys())
            target_months = sorted(m for m in period_prefixes if m in wanted)

            for m_idx, ym in enumerate(target_months, 1):
                self.progress_tick(f"Inspecting Legacy CUR partition manifests [{m_idx}/{len(target_months)}] ({ym})...")
                self.debug(f"Reading Legacy CUR manifest prefix s3://{bucket}/{period_prefixes[ym]}")
                cp = period_prefixes[ym]
                manifest_key = f"{cp}{name}-Manifest.json"
                mok, mbytes, merr = self.s3_get_bytes(bucket, manifest_key, region)
                if not mok or mbytes is None:
                    result["errors"].append(f"Could not read Legacy CUR manifest for {ym} ({manifest_key}): {merr[:140]}")
                    continue
                try:
                    mjson = json.loads(mbytes.decode("utf-8"))
                except Exception as exc:
                    result["errors"].append(f"Malformed Legacy CUR manifest JSON for {ym}: {exc}")
                    continue

                raw_files = mjson.get("reportKeys") or []
                _, obj_map, _ = self.s3_list_objects_map(bucket, cp, region)
                resolved_files = []
                missing_files = []
                for rf in raw_files:
                    fkey = rf.lstrip("/")
                    meta = obj_map.get(fkey)
                    if not meta:
                        hok, hdata, _ = self.s3_head_object(bucket, fkey, region)
                        if hok and isinstance(hdata, dict):
                            meta = {
                                "Size": hdata.get("ContentLength", 0),
                                "ETag": (hdata.get("ETag") or "").strip('"'),
                            }
                        else:
                            result["errors"].append(f"Legacy CUR reportKey missing in S3: s3://{bucket}/{fkey}")
                            missing_files.append(fkey)
                            continue
                    resolved_files.append({"key": fkey, "size": meta["Size"], "etag": meta["ETag"]})

                cols = mjson.get("columns") or []
                if cols and not result["schema_columns"]:
                    result["schema_columns"] = cols

                if not raw_files or missing_files:
                    result["incomplete_months"][ym] = missing_files or ["Legacy CUR manifest lists zero reportKeys"]
                    continue

                result["selected_months"][ym] = {
                    "manifest_key": manifest_key,
                    "manifest_bytes": mbytes,
                    "execution_id": None,
                    "assembly_id": mjson.get("assemblyId"),
                    "columns_count": len(cols),
                    "files": resolved_files,
                }
                result["total_files"] += len(resolved_files)
                result["total_bytes"] += sum(f["size"] for f in resolved_files)

        return result

    # ── Step 3: BYO S3 Validation ──────────────────────────────────────────────

    def validate_byo_s3_dest(
        self, dest_uri: str, run_id: str, dry_run: bool = False
    ) -> Tuple[Optional[Dict[str, Any]], List[str], List[str]]:
        bucket, prefix = _parse_s3_uri(dest_uri)
        warnings: List[str] = []
        errors: List[str] = []

        region, err = self.s3_get_bucket_region(bucket)
        if err or not region:
            return None, [f"BYO S3 destination bucket {bucket!r} not accessible: {err[:180]}"], warnings

        enc_algo = "unknown"
        eok, edata, _ = self.run_aws(["s3api", "get-bucket-encryption", "--bucket", bucket], region=region)
        if eok and isinstance(edata, dict):
            rules = (edata.get("ServerSideEncryptionConfiguration") or {}).get("Rules") or []
            if rules:
                enc_algo = ((rules[0].get("ApplyServerSideEncryptionByDefault") or {}).get("SSEAlgorithm")) or "unknown"
                if enc_algo == "aws:kms":
                    warnings.append(
                        "Destination bucket uses SSE-KMS (aws:kms). Ensure the KMS key policy allows "
                        "caller + ingestion reader (kms:Decrypt) and bcm-data-exports.amazonaws.com if hosting CUR 2.0."
                    )

        pab_all_true: Optional[bool] = None
        pok, pdata, _ = self.run_aws(["s3api", "get-public-access-block", "--bucket", bucket], region=region)
        if pok and isinstance(pdata, dict):
            cfg = pdata.get("PublicAccessBlockConfiguration") or {}
            pab_all_true = all(
                bool(cfg.get(k))
                for k in ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")
            )
            if not pab_all_true:
                warnings.append("Destination S3 bucket does not have all 4 Block Public Access settings enabled.")
        else:
            warnings.append("Could not inspect S3 Block Public Access configuration (best-effort check).")

        tls_enforced: Optional[bool] = None
        bpok, bpdata, _ = self.run_aws(["s3api", "get-bucket-policy", "--bucket", bucket], region=region)
        if bpok and isinstance(bpdata, dict) and bpdata.get("Policy"):
            try:
                pol = json.loads(bpdata["Policy"])
                tls_enforced = any(
                    st.get("Effect") == "Deny"
                    and str(((st.get("Condition") or {}).get("Bool") or {}).get("aws:SecureTransport", "")).lower()
                    == "false"
                    for st in pol.get("Statement", [])
                )
                if not tls_enforced:
                    warnings.append(
                        "Destination S3 bucket policy does not appear to enforce Deny on aws:SecureTransport=false."
                    )
            except Exception:
                pass
        else:
            warnings.append(
                "Destination S3 bucket policy could not be inspected or does not enforce Deny on aws:SecureTransport=false."
            )

        # Versioning check (empty stdout normalizes to {} via run_aws)
        versioning_status = "Disabled"
        vok, vdata, _ = self.run_aws(["s3api", "get-bucket-versioning", "--bucket", bucket], region=region)
        if vok and isinstance(vdata, dict):
            versioning_status = vdata.get("Status") or "Disabled"

        if not dry_run:
            probe_key = _join_s3_key(prefix, run_id, "_ico_preflight_probe")
            wok, _, werr = self.s3_put_bytes(bucket, probe_key, b"ico-preflight-ok", "text/plain", region)
            if not wok:
                errors.append(f"BYO S3 destination is not writable at s3://{bucket}/{probe_key}: {werr[:180]}")
            else:
                self.run_aws(["s3api", "delete-object", "--bucket", bucket, "--key", probe_key], region=region)

        ctx = {
            "bucket": bucket,
            "prefix": prefix,
            "region": region,
            "encryption": enc_algo,
            "public_access_blocked": pab_all_true,
            "tls_enforced": tls_enforced,
            "versioning": versioning_status,
        }
        return ctx, errors, warnings

    # ── Free Supplements: Commitment Inventory & Legal Invoice Summaries ───────

    def collect_commitment_inventory(self) -> Dict[str, Any]:
        records: List[Dict[str, Any]] = []
        notes: List[str] = []
        errors: List[str] = []

        sp_ok, sp_data, sp_err = self.run_aws_with_backoff(
            ["savingsplans", "describe-savings-plans"], region=BILLING_REGION
        )
        sp_count = 0
        if sp_ok and isinstance(sp_data, dict):
            for sp in sp_data.get("savingsPlans", []) or []:
                sp_count += 1
                records.append({"record_type": "savings_plan", "region": "global", "data": sp})
        else:
            errors.append(f"savingsplans:DescribeSavingsPlans: {sp_err[:140]}")

        ec2_ri_count = 0
        rds_ri_count = 0
        regions_scanned: List[str] = []
        if not self.opts["skip_regional_ri"]:
            if self.opts["regions"]:
                regions_scanned = list(self.opts["regions"])
            else:
                rok, rdata, rerr = self.run_aws_with_backoff(
                    [
                        "ec2",
                        "describe-regions",
                        "--filters",
                        "Name=opt-in-status,Values=opt-in-not-required,opted-in",
                        "--query",
                        "Regions[].RegionName",
                    ],
                    region=BILLING_REGION,
                )
                if rok and isinstance(rdata, list):
                    regions_scanned = sorted(rdata)
                else:
                    regions_scanned = [BILLING_REGION]
                    errors.append(f"ec2:DescribeRegions fallback to us-east-1: {rerr[:120]}")

            def scan_region(reg: str) -> Tuple[List[Dict[str, Any]], List[str], int, int]:
                local_recs: List[Dict[str, Any]] = []
                local_errs: List[str] = []
                e_cnt, r_cnt = 0, 0
                eok, edata, eerr = self.run_aws_with_backoff(["ec2", "describe-reserved-instances"], region=reg)
                if eok and isinstance(edata, dict):
                    for ri in edata.get("ReservedInstances", []) or []:
                        e_cnt += 1
                        local_recs.append({"record_type": "ec2_reserved_instance", "region": reg, "data": ri})
                elif "AuthFailure" not in eerr and "OptInRequired" not in eerr:
                    local_errs.append(f"ec2 RI ({reg}): {eerr[:100]}")

                dok, ddata, derr = self.run_aws_with_backoff(["rds", "describe-reserved-db-instances"], region=reg)
                if dok and isinstance(ddata, dict):
                    for rri in ddata.get("ReservedDBInstances", []) or []:
                        r_cnt += 1
                        local_recs.append({"record_type": "rds_reserved_db_instance", "region": reg, "data": rri})
                elif "OptInRequired" not in derr:
                    local_errs.append(f"rds RI ({reg}): {derr[:100]}")
                return local_recs, local_errs, e_cnt, r_cnt

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                for lrecs, lerrs, ec, rc in pool.map(scan_region, regions_scanned):
                    records.extend(lrecs)
                    errors.extend(lerrs)
                    ec2_ri_count += ec
                    rds_ri_count += rc
        else:
            notes.append("Regional EC2/RDS RI Describe* scan skipped via --skip-regional-ri.")

        return {
            "records": records,
            "savings_plans_count": sp_count,
            "ec2_ri_count": ec2_ri_count,
            "rds_ri_count": rds_ri_count,
            "regions_scanned": regions_scanned,
            "notes": notes,
            "errors": errors,
        }

    def collect_invoice_summaries(self, account_id: str, window: Dict[str, Any]) -> Dict[str, Any]:
        summaries: List[Dict[str, Any]] = []
        control_totals: Dict[str, List[Dict[str, Any]]] = {}
        errors: List[str] = []

        def fetch_month(ym: str) -> Tuple[str, bool, Any, str]:
            y, m = map(int, ym.split("-"))
            flt = json.dumps({"BillingPeriod": {"Year": y, "Month": m}})
            ok, data, err = self.run_aws_with_backoff(
                [
                    "invoicing",
                    "list-invoice-summaries",
                    "--selector",
                    f"ResourceType=ACCOUNT_ID,Value={account_id}",
                    "--filter",
                    flt,
                ],
                region=BILLING_REGION,
            )
            return ym, ok, data, err

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(fetch_month, window["month_list"]))

        access_denied = False
        for ym, ok, data, err in sorted(results, key=lambda x: x[0]):
            if not ok:
                if "AccessDenied" in err:
                    access_denied = True
                    errors = [f"invoicing:ListInvoiceSummaries access denied: {err[:160]}"]
                    break
                errors.append(f"{ym}: {err[:120]}")
                continue
            inv_list = (data.get("InvoiceSummaries", []) or []) if isinstance(data, dict) else []
            if not inv_list:
                continue
            month_entries: List[Dict[str, Any]] = []
            for inv in inv_list:
                summaries.append({"requested_month": ym, "summary": inv})
                base = inv.get("BaseCurrencyAmount") or {}
                bdown = base.get("AmountBreakdown") or {}
                tax_amt = inv.get("TaxCurrencyAmount") or {}
                fx = tax_amt.get("CurrencyExchangeDetails") or {}
                ent = inv.get("Entity") or {}
                month_entries.append(
                    {
                        "invoice_id": inv.get("InvoiceId"),
                        "invoice_type": inv.get("InvoiceType"),
                        "bill_type": inv.get("BillType"),
                        "issued_date": inv.get("IssuedDate"),
                        "invoicing_entity": ent.get("InvoicingEntity"),
                        "billing_entity": ent.get("BillingEntity"),
                        "base_currency": base.get("CurrencyCode"),
                        "total_amount": base.get("TotalAmount"),
                        "total_before_tax": base.get("TotalAmountBeforeTax"),
                        "subtotal_amount": bdown.get("SubTotalAmount"),
                        "discounts_total": (bdown.get("Discounts") or {}).get("TotalAmount"),
                        "taxes_total": (bdown.get("Taxes") or {}).get("TotalAmount"),
                        "fees_total": (bdown.get("Fees") or {}).get("TotalAmount"),
                        "tax_currency": tax_amt.get("CurrencyCode"),
                        "tax_currency_total": tax_amt.get("TotalAmount"),
                        "fx_source_currency": fx.get("SourceCurrencyCode"),
                        "fx_target_currency": fx.get("TargetCurrencyCode"),
                        "fx_rate": fx.get("Rate"),
                    }
                )
            control_totals[ym] = month_entries

        return {
            "summaries": summaries,
            "control_totals": control_totals if control_totals else None,
            "access_denied": access_denied,
            "errors": errors,
        }

    # ── Paid Cost Explorer Opt-In Fallback & 13m Commitment Cross-Check ────────

    def run_ce_usage_fallback(self, window: Dict[str, Any], max_pages: int) -> Dict[str, Any]:
        pages = 0
        rows: List[Dict[str, Any]] = []
        limitations: List[Dict[str, str]] = []
        warnings: List[str] = []
        currencies = set()

        start_ym = window["start_month"]
        end_ym = window["end_month"]
        ey, em = map(int, end_ym.split("-"))
        ny, nm = _shift_month(ey, em, 1)
        start_date = f"{start_ym}-01"
        end_date = f"{ny:04d}-{nm:02d}-01"

        def query_ce(s_date: str, e_date: str) -> Tuple[bool, List[Dict[str, Any]], str]:
            nonlocal pages
            local_rows: List[Dict[str, Any]] = []
            token: Optional[str] = None
            while True:
                if pages >= max_pages:
                    warnings.append(f"Reached --ce-max-pages ({max_pages}) safety cap; results truncated.")
                    break
                args = [
                    "ce",
                    "get-cost-and-usage",
                    "--time-period",
                    f"Start={s_date},End={e_date}",
                    "--granularity",
                    "MONTHLY",
                    "--metrics",
                    "UnblendedCost",
                    "NetUnblendedCost",
                    "AmortizedCost",
                    "NetAmortizedCost",
                    "UsageQuantity",
                    "--group-by",
                    "Type=DIMENSION,Key=SERVICE",
                    "Type=DIMENSION,Key=LINKED_ACCOUNT",
                ]
                if token:
                    args.extend(["--next-page-token", token])
                pages += 1
                ok, data, err = self.run_aws_with_backoff(args, region=BILLING_REGION)
                if not ok:
                    return False, [], err
                for period in (data.get("ResultsByTime", []) or []) if isinstance(data, dict) else []:
                    tp = period.get("TimePeriod") or {}
                    ym = (tp.get("Start") or "")[:7]
                    estimated = period.get("Estimated", False)
                    for grp in period.get("Groups", []) or []:
                        keys = grp.get("Keys") or ["", ""]
                        metrics = grp.get("Metrics") or {}
                        cur_code = (metrics.get("UnblendedCost") or {}).get("Unit", "USD")
                        currencies.add(cur_code)
                        local_rows.append(
                            {
                                "billing_period": ym,
                                "period_start": tp.get("Start"),
                                "period_end": tp.get("End"),
                                "estimated": str(estimated).lower(),
                                "service": keys[0] if len(keys) > 0 else "",
                                "linked_account": keys[1] if len(keys) > 1 else "",
                                "currency": cur_code,
                                "unblended_cost": (metrics.get("UnblendedCost") or {}).get("Amount", "0"),
                                "net_unblended_cost": (metrics.get("NetUnblendedCost") or {}).get("Amount", "0"),
                                "amortized_cost": (metrics.get("AmortizedCost") or {}).get("Amount", "0"),
                                "net_amortized_cost": (metrics.get("NetAmortizedCost") or {}).get("Amount", "0"),
                                "usage_quantity": (metrics.get("UsageQuantity") or {}).get("Amount", "0"),
                            }
                        )
                token = data.get("NextPageToken") if isinstance(data, dict) else None
                if not token:
                    break
            return True, local_rows, ""

        ok, rows, err = query_ce(start_date, end_date)
        clamped_to_13m = False
        if not ok and ("beyond 14 months" in err or "historical data" in err.lower() or "start date" in err.lower()):
            clamped_to_13m = True
            now = self.rt.utc_now()
            c_y, c_m = _shift_month(now.year, now.month, -13)
            clamped_start = f"{c_y:04d}-{c_m:02d}-01"
            self.log(
                f"  [WARN] Cost Explorer Multi-Year Data not enabled ({err.splitlines()[-1][:110]}). "
                f"Clamping CE query to {clamped_start}..{end_date}."
            )
            limitations.append(
                {
                    "code": "AWS_CE_MULTIYEAR_NOT_ENABLED",
                    "severity": "warning",
                    "dataset": "ce_monthly_fallback",
                    "message": (
                        "Cost Explorer Multi-Year Data (38m monthly) is not enabled in Billing & Cost Management "
                        "preferences. Query automatically clamped to default 13-month lookback."
                    ),
                    "doc_anchor": "aws-ce-multiyear",
                }
            )
            ok, rows, err = query_ce(clamped_start, end_date)

        if not ok:
            warnings.append(f"ce:GetCostAndUsage failed: {err[:180]}")

        covered = sorted({r["billing_period"] for r in rows if r["billing_period"]})
        return {
            "ok": ok,
            "rows": rows,
            "covered_months": covered,
            "pages": pages,
            "currencies": sorted(currencies),
            "clamped_to_13m": clamped_to_13m,
            "limitations": limitations,
            "warnings": warnings,
        }

    def run_ce_commitments(self, window: Dict[str, Any], max_pages: int) -> Dict[str, Any]:
        pages = 0
        records: List[Dict[str, Any]] = []
        warnings: List[str] = []

        now = self.rt.utc_now()
        max_sy, max_sm = _shift_month(now.year, now.month, -CE_COMMITMENT_MAX_MONTHS)
        min_allowed_ym = f"{max_sy:04d}-{max_sm:02d}"
        eff_start_ym = max(window["start_month"], min_allowed_ym)
        ey, em = map(int, window["end_month"].split("-"))
        ny, nm = _shift_month(ey, em, 1)
        tp = f"Start={eff_start_ym}-01,End={ny:04d}-{nm:02d}-01"

        ce_calls = [
            ("reservation_utilization", ["ce", "get-reservation-utilization", "--time-period", tp, "--granularity", "MONTHLY"]),
            ("reservation_coverage", ["ce", "get-reservation-coverage", "--time-period", tp, "--granularity", "MONTHLY"]),
            ("savings_plans_utilization", ["ce", "get-savings-plans-utilization", "--time-period", tp, "--granularity", "MONTHLY"]),
            ("savings_plans_utilization_details", ["ce", "get-savings-plans-utilization-details", "--time-period", tp]),
            ("savings_plans_coverage", ["ce", "get-savings-plans-coverage", "--time-period", tp, "--granularity", "MONTHLY"]),
        ]

        for kind, base_args in ce_calls:
            token: Optional[str] = None
            while True:
                if pages >= max_pages:
                    warnings.append(f"Reached --ce-max-pages ({max_pages}) during {kind}.")
                    break
                args = list(base_args)
                if token:
                    args.extend(["--next-token", token])
                pages += 1
                ok, data, err = self.run_aws_with_backoff(args, region=BILLING_REGION)
                if not ok:
                    if "DataUnavailableException" in err:
                        records.append({"api": kind, "time_period": tp, "status": "no_data", "response": None})
                    else:
                        warnings.append(f"ce:{kind} failed: {err[:140]}")
                    break
                records.append({"api": kind, "time_period": tp, "status": "ok", "response": data})
                token = (data.get("NextPageToken") or data.get("NextToken")) if isinstance(data, dict) else None
                if not token:
                    break

        return {
            "records": records,
            "pages": pages,
            "effective_start_month": eff_start_ym,
            "effective_end_month": window["end_month"],
            "warnings": warnings,
        }

    def run(self) -> int:
        started_at = self.rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
        explicit_flags = self.opts.get("explicit_flags") or set()

        # Early --resume URI decomposition & saved run-config preload
        early_checkpoint: Optional[Dict[str, Any]] = None
        resumed_checkpoint_loaded = False
        restored_config_note = ""
        if self.opts["resume"]:
            r_bucket, r_prefix = _parse_s3_uri(self.opts["resume"])
            if "/" in r_prefix:
                base_prefix, run_id = r_prefix.rsplit("/", 1)
            else:
                base_prefix, run_id = "", r_prefix
            self.opts["dest"] = f"s3://{r_bucket}/{base_prefix}" if base_prefix else f"s3://{r_bucket}"
            self.opts["run_id"] = run_id
            resume_uri = f"s3://{r_bucket}/{r_prefix}".rstrip("/")
            if self.interrupt_state is not None:
                self.interrupt_state["mode"] = "storage"
                self.interrupt_state["resume_cmd"] = f"bash scripts/{TOOL_NAME} --resume {resume_uri}"
            r_region, _ = self.s3_get_bucket_region(r_bucket)
            ck_key = _join_s3_key(r_prefix, "checkpoint.json")
            cok, cbytes, _ = self.s3_get_bytes(r_bucket, ck_key, r_region or BILLING_REGION)
            if cok and cbytes:
                try:
                    loaded_cp = json.loads(cbytes.decode("utf-8"))
                    if isinstance(loaded_cp, dict):
                        early_checkpoint = loaded_cp
                        resumed_checkpoint_loaded = True
                        saved_cfg = loaded_cp.get("config")
                        if isinstance(saved_cfg, dict):
                            window_explicit = bool(explicit_flags & {"months", "start_month", "end_month"})
                            if not window_explicit and saved_cfg.get("start_month") and saved_cfg.get("end_month"):
                                self.opts["start_month"] = saved_cfg["start_month"]
                                self.opts["end_month"] = saved_cfg["end_month"]
                            if "include_current_month" not in explicit_flags and "include_current_month" in saved_cfg:
                                self.opts["include_current_month"] = bool(saved_cfg["include_current_month"])
                            if "customer_id" not in explicit_flags and saved_cfg.get("customer_id"):
                                self.opts["customer_id"] = str(saved_cfg["customer_id"])
                            if "export_name" not in explicit_flags and saved_cfg.get("export_name"):
                                self.opts["export_name"] = str(saved_cfg["export_name"])
                            if "export_kind" not in explicit_flags and saved_cfg.get("export_kind"):
                                self.opts["export_kind"] = str(saved_cfg["export_kind"])
                            if "regions" not in explicit_flags and isinstance(saved_cfg.get("regions"), list):
                                self.opts["regions"] = list(saved_cfg["regions"])
                            if "skip_regional_ri" not in explicit_flags and "skip_regional_ri" in saved_cfg:
                                self.opts["skip_regional_ri"] = bool(saved_cfg["skip_regional_ri"])
                            if "skip_invoice_summaries" not in explicit_flags and "skip_invoice_summaries" in saved_cfg:
                                self.opts["skip_invoice_summaries"] = bool(saved_cfg["skip_invoice_summaries"])
                            if "fallback_cost_explorer" not in explicit_flags and "fallback_cost_explorer" in saved_cfg:
                                self.opts["fallback_cost_explorer"] = bool(saved_cfg["fallback_cost_explorer"])
                            if "include_ce_commitments" not in explicit_flags and "include_ce_commitments" in saved_cfg:
                                self.opts["include_ce_commitments"] = bool(saved_cfg["include_ce_commitments"])
                            restored_config_note = (
                                f"Restored saved run parameters from checkpoint.json "
                                f"(window={self.opts['start_month'] or ''}..{self.opts['end_month'] or ''}, "
                                f"customer={self.opts['customer_id']}, export={self.opts['export_name'] or 'auto'})."
                            )
                except Exception as exc:
                    self.log(f"  [WARN] Could not parse remote checkpoint.json ({exc}); starting fresh.")
        else:
            run_id = self.opts["run_id"] or f"aws-{self.rt.utc_now().strftime('%Y%m%dT%H%M%SZ')}"

        window = self.compute_window()

        self.log("======================================================================")
        self.log(f"  {TOOL_NAME} ({TOOL_VERSION})")
        self.log(f"  Customer : {self.opts['customer_id']}")
        self.log(f"  Run ID   : {run_id}")
        self.log(
            f"  Window   : {window['start_month']} .. {window['end_month']} "
            f"({window['months']} month(s), include_current_month={window['include_current_month']})"
        )
        self.log(f"  Mode     : {self.opts['mode']}{' (dry-run)' if self.opts['dry_run'] else ''}")
        self.log("======================================================================")
        self.log("Run Plan:")
        self.log("  [1/5]-[2/5] Read-only discovery, CUR selection, partition inspection, and pre-flight checks (zero writes)")
        self.log("  [3/5]-[5/5] Write phase: copies CUR data and supplements to your destination, then writes manifest & handoff")
        self.log("  Cleanup   : Zero buckets/IAM policies created; staged billing files are never auto-deleted")
        self.log("  Interrupt : Storage mode checkpoints verified periods to checkpoint.json for safe --resume; direct mode runs in a single pass")
        if restored_config_note:
            self.log(f"  [OK] {restored_config_note}")

        # Step 1: Discovery & Scope
        self.step(
            1,
            "Discovery & Scope",
            "Read-only: inspects your AWS identity, Organization/Billing Views topology, and available CUR definitions.",
        )
        env_ctx = self.discover_identity_and_topology()
        cur2_exports, legacy_curs, _other_exports, _disc_warnings = self.discover_exports()
        selected_export = self.select_export(cur2_exports, legacy_curs)

        commercial_pricing_valid = not env_ctx["is_channel_partner"]
        if selected_export and selected_export["kind"] == "cur2":
            bv_arn = selected_export.get("billing_view_arn") or ""
            if bv_arn and not bv_arn.endswith(":billingview/primary"):
                if "billinggroup" in bv_arn.lower() or env_ctx["billing_conductor_active"]:
                    env_ctx["contract_topology"] = "channel_partner_pro_forma"
                    env_ctx["is_channel_partner"] = True
                    commercial_pricing_valid = False
                else:
                    env_ctx["has_billing_transfer_view"] = True
                    if not env_ctx["is_channel_partner"]:
                        env_ctx["contract_topology"] = "billing_transfer"

        # Channel Partner confirmation gate
        if env_ctx["is_channel_partner"] and not self.opts["dry_run"]:
            self.log("\n  [WARN] CHANNEL PARTNER / PRO FORMA TOPOLOGY DETECTED:")
            self.log("  Context: Billing Conductor / non-primary billing view exports expose pro forma rates,")
            self.log("  leave bill_invoice_id blank, and disable Split Cost Allocation Data.")
            self.log("  commercial_pricing_valid will be recorded as false in manifest.json.")
            if not self.opts["allow_channel_partner"]:
                if self.opts["non_interactive"] or not self.rt.is_tty():
                    self.log("ERROR: Channel Partner topology requires explicit --allow-channel-partner.", err=True)
                    return 2
                if not self.prompt_confirm("Acknowledge pro forma pricing limitations and continue?", default_no=True):
                    self.log("Aborted at Channel Partner gate.", err=True)
                    return 2

        # Step 2: Pre-flight & Permissions
        self.step(
            2,
            "Pre-flight & Permissions",
            "Read-only: inspects CUR partition manifests, validates BYO S3 security or direct limits, and verifies coverage before any writes begin.",
        )
        part_info = None
        if selected_export:
            self.log(f"  Inspecting S3 partitions & manifests for [{selected_export['kind']}] {selected_export['name']}...")
            part_info = self.inspect_export_partitions(selected_export, window)
            self.clear_status()
            self.log(
                f"  [OK] S3 partitions: {len(part_info['available_all_months'])} total month(s) in bucket; "
                f"{len(part_info['selected_months'])}/{window['months']} in requested window "
                f"({part_info['total_files']} file(s), {_fmt_bytes(part_info['total_bytes'])})"
            )
            for pe in part_info["errors"]:
                self.log(f"  [WARN] {pe}")
        else:
            self.log("  [WARN] No CUR 2.0 or Legacy CUR export found in this AWS account.")

        est_bytes = part_info["total_bytes"] if part_info else 0
        if (
            not self.opts["dry_run"]
            and not self.opts["non_interactive"]
            and self.rt.is_tty()
            and not self.opts["dest"]
            and self.opts["mode"] in ("auto", "storage")
        ):
            if self.opts["mode"] == "storage" or est_bytes > DIRECT_MAX_COMPRESSED_BYTES:
                self.log("\nStorage mode requires a Customer-owned BYO S3 destination (--dest s3://<bucket>[/prefix]).")
                self.clear_status()
                try:
                    ans = self.rt.prompt(
                        "Enter BYO S3 URI (or leave blank to view provisioning commands & exit): "
                    ).strip()
                except EOFError:
                    ans = ""
                if ans:
                    self.opts["dest"] = ans

        if self.opts["mode"] == "storage":
            effective_mode = "storage"
        elif self.opts["mode"] == "direct":
            effective_mode = "direct"
        else:
            effective_mode = "storage" if self.opts["dest"] else "direct"
        if self.interrupt_state is not None:
            self.interrupt_state["mode"] = effective_mode

        dest_ctx = None
        preflight_errors: List[str] = []
        preflight_warnings: List[str] = []
        if effective_mode == "storage":
            if not self.opts["dest"]:
                preflight_errors.append("Storage mode selected without --dest s3://<bucket>[/prefix].")
            else:
                dest_ctx, d_errs, d_warns = self.validate_byo_s3_dest(
                    self.opts["dest"], run_id, dry_run=self.opts["dry_run"]
                )
                preflight_errors.extend(d_errs)
                preflight_warnings.extend(d_warns)
                if dest_ctx:
                    self.log(
                        f"  [OK] BYO S3 Target: s3://{dest_ctx['bucket']}/{_join_s3_key(dest_ctx['prefix'], run_id)} "
                        f"(region={dest_ctx['region']}, sse={dest_ctx['encryption']}, "
                        f"public_blocked={dest_ctx['public_access_blocked']}, tls_deny={dest_ctx['tls_enforced']}, "
                        f"versioning={dest_ctx['versioning']})"
                    )
        else:
            local_out = os.path.abspath(
                self.opts["out"] or os.path.join(tempfile.gettempdir(), f"ico_aws_{run_id}")
            )
            parent_dir = local_out if os.path.exists(local_out) else os.path.dirname(local_out) or "."
            free_disk = self.rt.disk_free(parent_dir)
            self.log(
                f"  [OK] Direct Target: {local_out} (free disk={_fmt_bytes(free_disk)}, CUR bytes={_fmt_bytes(est_bytes)})"
            )
            if est_bytes > DIRECT_MAX_COMPRESSED_BYTES and not self.opts["force_direct"]:
                self.log(
                    f"ERROR: Pre-flight hard gate — CUR dataset ({_fmt_bytes(est_bytes)}) exceeds conservative "
                    f"AWS CloudShell direct threshold ({DIRECT_MAX_COMPRESSED_BYTES / (1024 ** 2):.2f} MB / "
                    f"{_fmt_bytes(DIRECT_MAX_COMPRESSED_BYTES)}).",
                    err=True,
                )
                self.log(
                    "Provide a Customer-owned BYO S3 destination via --dest s3://<bucket>/staging "
                    "(or --force-direct on a local workstation).",
                    err=True,
                )
                self.print_byo_s3_provisioning_snippet(env_ctx["account_id"])
                return 2
            if est_bytes > 0 and free_disk < est_bytes * 2 and not self.opts["force_direct"]:
                self.log(
                    f"ERROR: Pre-flight hard gate — free disk ({_fmt_bytes(free_disk)}) is less than 2x "
                    f"dataset size ({_fmt_bytes(est_bytes * 2)}).",
                    err=True,
                )
                self.print_byo_s3_provisioning_snippet(env_ctx["account_id"])
                return 2

        limitations: List[Dict[str, str]] = []
        coverage_gaps: List[Dict[str, Any]] = []

        def add_limitation(code: str, severity: str, dataset: str, message: str, doc_anchor: str) -> None:
            if not any(l["code"] == code and l["dataset"] == dataset for l in limitations):
                limitations.append(
                    {
                        "code": code,
                        "severity": severity,
                        "dataset": dataset,
                        "message": message,
                        "doc_anchor": doc_anchor,
                    }
                )

        usage_dataset_name = "cur2" if (not selected_export or selected_export["kind"] == "cur2") else "cur_legacy"

        if env_ctx["contract_topology"] == "org_member":
            add_limitation(
                "AWS_ORG_MEMBER_ACCOUNT",
                "warning",
                usage_dataset_name,
                f"Authenticated in an AWS Organizations member account (payer={env_ctx['master_account_id']}). "
                "Consolidated org-wide CUR, EDP discounts, and cross-account RI/SP sharing must be extracted from the Management Account.",
                "aws-org-member",
            )
        if env_ctx["is_channel_partner"]:
            add_limitation(
                "AWS_CHANNEL_PARTNER_PRO_FORMA",
                "critical",
                usage_dataset_name,
                "Billing Conductor / Channel Partner pro forma topology detected: bill_invoice_id is blank, "
                "Split Cost Allocation Data is unavailable, and commercial_pricing_valid is false.",
                "aws-channel-partner",
            )
        if env_ctx["has_billing_transfer_view"]:
            add_limitation(
                "AWS_BILLING_TRANSFER_VIEW",
                "info",
                "cur2",
                "AWS Billing Transfer view detected; verify historical periods prior to transfer are archived separately.",
                "aws-billing-transfer",
            )

        add_limitation(
            "AWS_NO_PRIVATE_RATE_CARD_API",
            "info",
            "pricing",
            "AWS exposes no API for private EDP/PPA contractual rate cards; effective discounts are derived empirically "
            "from CUR 2.0 and validated against signed contract documents.",
            "aws-no-private-rate-card",
        )

        initial_delivery_pending = False
        if selected_export and part_info is not None:
            if selected_export.get("include_resources") != "TRUE":
                add_limitation(
                    "AWS_CUR_NO_RESOURCES",
                    "warning",
                    usage_dataset_name,
                    "Selected CUR export does not enable INCLUDE_RESOURCES=TRUE (line_item_resource_id absent). "
                    "Retroactively adding resources requires creating a new export and requesting a new AWS Support backfill.",
                    "aws-cur-include-resources",
                )
            if selected_export.get("include_manual_discount_compat") == "TRUE":
                add_limitation(
                    "AWS_CUR_MANUAL_DISCOUNT_COMPAT",
                    "warning",
                    usage_dataset_name,
                    "Selected CUR 2.0 export has INCLUDE_MANUAL_DISCOUNT_COMPATIBILITY=TRUE, which omits the modern "
                    "`discount` map and `discount_total_discount` columns from the schema.",
                    "aws-cur-manual-discount-compat",
                )
            if (
                selected_export["kind"] == "cur2"
                and selected_export.get("executions_count") == 0
                and not part_info["available_all_months"]
            ):
                initial_delivery_pending = True
                add_limitation(
                    "AWS_CUR_INITIAL_DELIVERY_PENDING",
                    "warning",
                    usage_dataset_name,
                    f"CUR 2.0 export '{selected_export['name']}' is {selected_export['status_code']} with 0 completed executions; "
                    "AWS delivers the first partition within ~24 hours of creation.",
                    "aws-cur-backfill",
                )

        covered_cur_months = sorted(part_info["selected_months"].keys()) if part_info else []
        missing_cur_months = sorted(set(window["month_list"]) - set(covered_cur_months))

        if not selected_export:
            add_limitation(
                "AWS_NO_CUR_EXPORT",
                "warning",
                "cur2",
                "No CUR 2.0 or Legacy CUR export was discovered in this AWS account.",
                "aws-cur-backfill",
            )
            coverage_gaps.append(
                {
                    "dataset": "cur2",
                    "missing_months": list(window["month_list"]),
                    "reason_code": "AWS_NO_CUR_EXPORT",
                    "backfillable": True,
                    "remediation": (
                        "Create a CUR 2.0 Parquet export in the Management/Payer Account (see backfill_checklist.txt), "
                        "wait ~24h for initial delivery, then open an AWS Billing Support ticket requesting backfill."
                    ),
                }
            )
        elif initial_delivery_pending:
            coverage_gaps.append(
                {
                    "dataset": usage_dataset_name,
                    "missing_months": missing_cur_months,
                    "reason_code": "AWS_CUR_INITIAL_DELIVERY_PENDING",
                    "backfillable": True,
                    "remediation": (
                        f"Wait ~24h for initial delivery of '{selected_export['name']}', then open an AWS Support "
                        f"(Account and Billing -> Cost and Usage Report) backfill ticket from account "
                        f"{env_ctx['master_account_id'] or env_ctx['account_id']}."
                    ),
                }
            )
        elif missing_cur_months:
            add_limitation(
                "AWS_CUR_MISSING_MONTHS",
                "warning",
                usage_dataset_name,
                f"CUR export '{selected_export['name']}' is missing {len(missing_cur_months)} requested month(s) "
                f"({missing_cur_months[0]}..{missing_cur_months[-1]}). AWS Billing Support backfill is required.",
                "aws-cur-backfill",
            )
            coverage_gaps.append(
                {
                    "dataset": usage_dataset_name,
                    "missing_months": missing_cur_months,
                    "reason_code": "AWS_CUR_MISSING_MONTHS",
                    "backfillable": True,
                    "remediation": (
                        f"Open an AWS Support (Account and Billing -> Cost and Usage Report) backfill ticket from account "
                        f"{env_ctx['master_account_id'] or env_ctx['account_id']} for export '{selected_export['name']}' "
                        f"covering {missing_cur_months[0]}..{missing_cur_months[-1]} (14m standard, up to 36m case-by-case; "
                        "cannot backfill months prior to joining current Organization/payer)."
                    ),
                }
            )

        if env_ctx["org_status"] in ("management", "member"):
            add_limitation(
                "AWS_RI_DESCRIBE_ACCOUNT_SCOPED",
                "info",
                "commitment_inventory",
                "Regional EC2/RDS DescribeReserved* APIs only return Reserved Instances owned by the authenticated account; "
                "member-account-owned RIs across the Organization are captured via CUR 2.0 reservation_* columns.",
                "aws-ri-account-scoped",
            )

        # Echo equivalent deterministic non-interactive CLI command
        repro = [f"bash scripts/{TOOL_NAME}"]
        if self.opts["profile"]:
            repro.append(f"--profile {self.opts['profile']}")
        if self.opts["start_month"] or self.opts["end_month"]:
            repro.append(f"--start-month {window['start_month']} --end-month {window['end_month']}")
        else:
            repro.append(f"--months {self.opts['months']}")
        if self.opts["include_current_month"]:
            repro.append("--include-current-month")
        if selected_export:
            repro.append(f"--export-name {selected_export['name']} --export-kind {selected_export['kind']}")
        if self.opts["dest"]:
            repro.append(f"--dest {self.opts['dest']}")
        repro.append(f"--customer-id {self.opts['customer_id']} --non-interactive --skip-disclaimer --skip-acl-review")
        self.log(f"\n  Reproducible CLI: {' '.join(repro)}")

        completed_at = self.rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
        dest_run_uri = (
            f"s3://{dest_ctx['bucket']}/{_join_s3_key(dest_ctx['prefix'], run_id)}"
            if (effective_mode == "storage" and dest_ctx)
            else (self.opts["dest"] or "")
        )

        if self.opts["dry_run"]:
            ready = len(preflight_errors) == 0
            dry_manifest = {
                "schema_version": "2.0",
                "status": "dry_run",
                "ready": ready,
                "customer_id": self.opts["customer_id"],
                "hyperscaler": "aws",
                "tool": {
                    "name": TOOL_NAME,
                    "version": TOOL_VERSION,
                    "run_id": run_id,
                    "mode": effective_mode,
                    "dry_run": True,
                    "started_at": started_at,
                    "completed_at": completed_at,
                },
                "scope": {
                    "contract_topology": env_ctx["contract_topology"],
                    "is_channel_partner": env_ctx["is_channel_partner"],
                    "commercial_pricing_valid": commercial_pricing_valid,
                    "currency_codes": ["USD"],
                    "billing_account_id": env_ctx["master_account_id"] or env_ctx["account_id"] or "",
                    "caller_account_id": env_ctx["account_id"],
                    "organization_id": env_ctx["org_id"],
                    "selected_export": selected_export["name"] if selected_export else None,
                    "selected_export_kind": selected_export["kind"] if selected_export else None,
                },
                "requested_window": {
                    "start_month": window["start_month"],
                    "end_month": window["end_month"],
                    "months": window["months"],
                    "include_current_month": window["include_current_month"],
                },
                "actual_coverage": {
                    "usage_start_month": covered_cur_months[0] if covered_cur_months else None,
                    "usage_end_month": covered_cur_months[-1] if covered_cur_months else None,
                    "covered_months": covered_cur_months,
                    "missing_months": missing_cur_months,
                },
                "datasets": [],
                "control_totals": None,
                "limitations": limitations,
                "coverage_gaps": coverage_gaps,
                "reconciliation_hints": _reconciliation_hints(usage_dataset_name),
                "handoff": {
                    "destination_uri": dest_run_uri,
                    "artifacts": [],
                    "cleanup_not_performed": True,
                },
                "preflight_errors": preflight_errors,
                "preflight_warnings": preflight_warnings,
            }
            if self.opts["out"]:
                with open(self.opts["out"], "w", encoding="utf-8") as f:
                    json.dump(dry_manifest, f, indent=2)
            if preflight_errors:
                self.print_byo_s3_provisioning_snippet(env_ctx["account_id"])
                return 1
            return 0

        if preflight_errors:
            self.print_byo_s3_provisioning_snippet(env_ctx["account_id"])
            return 1

        # Post-pre-flight Disclaimer + ACL least-privilege review (before any writes)
        self.show_disclaimer_and_confirm()
        self.review_acl(env_ctx, effective_mode)

        dest_run_prefix = _join_s3_key(dest_ctx["prefix"], run_id) if (effective_mode == "storage" and dest_ctx) else ""
        local_out_dir: Optional[str] = None
        if effective_mode == "direct":
            local_out_dir = os.path.abspath(
                self.opts["out"] or os.path.join(tempfile.gettempdir(), f"ico_aws_{run_id}")
            )
            os.makedirs(local_out_dir, exist_ok=True)
            dest_run_uri = local_out_dir
        elif dest_ctx and self.interrupt_state is not None:
            self.interrupt_state["mode"] = "storage"
            self.interrupt_state["resume_cmd"] = f"bash scripts/{TOOL_NAME} --resume {dest_run_uri}"

        checkpoint_config = {
            "start_month": window["start_month"],
            "end_month": window["end_month"],
            "months": window["months"],
            "include_current_month": window["include_current_month"],
            "customer_id": self.opts["customer_id"],
            "export_name": selected_export["name"] if selected_export else self.opts["export_name"],
            "export_kind": selected_export["kind"] if selected_export else self.opts["export_kind"],
            "regions": list(self.opts["regions"]) if self.opts["regions"] else None,
            "skip_regional_ri": bool(self.opts["skip_regional_ri"]),
            "skip_invoice_summaries": bool(self.opts["skip_invoice_summaries"]),
            "fallback_cost_explorer": bool(self.opts["fallback_cost_explorer"]),
            "include_ce_commitments": bool(self.opts["include_ce_commitments"]),
        }
        checkpoint: Dict[str, Any] = {
            "schema_version": "2.0",
            "run_id": run_id,
            "started_at": started_at,
            "config": dict(checkpoint_config),
            "completed_periods": {},
        }
        if self.opts["resume"] and effective_mode == "storage" and dest_ctx:
            if early_checkpoint is not None:
                checkpoint = early_checkpoint
            else:
                ck_key = _join_s3_key(dest_run_prefix, "checkpoint.json")
                cok, cbytes, _ = self.s3_get_bytes(dest_ctx["bucket"], ck_key, dest_ctx["region"])
                if cok and cbytes:
                    try:
                        checkpoint = json.loads(cbytes.decode("utf-8"))
                        resumed_checkpoint_loaded = True
                    except Exception as exc:
                        self.log(f"  [WARN] Could not parse remote checkpoint.json ({exc}); starting fresh.")
            checkpoint.setdefault("completed_periods", {})
            checkpoint["config"] = dict(checkpoint_config)

        def save_checkpoint() -> None:
            if effective_mode != "storage" or not dest_ctx:
                return
            checkpoint["updated_at"] = self.rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")
            raw = json.dumps(checkpoint, indent=2).encode("utf-8")
            self.s3_put_bytes(
                dest_ctx["bucket"],
                _join_s3_key(dest_run_prefix, "checkpoint.json"),
                raw,
                "application/json",
                dest_ctx["region"],
            )

        def write_small_artifact(rel_path: str, raw_bytes: bytes, content_type: str) -> Optional[Dict[str, Any]]:
            local_sha = hashlib.sha256(raw_bytes).hexdigest()
            if effective_mode == "storage" and dest_ctx:
                key = _join_s3_key(dest_run_prefix, rel_path)
                ok, _, err = self.s3_put_bytes(dest_ctx["bucket"], key, raw_bytes, content_type, dest_ctx["region"])
                if not ok:
                    self.log(f"  [WARN] Failed uploading {rel_path}: {err[:160]}", err=True)
                    return None
            elif local_out_dir:
                abs_p = os.path.join(local_out_dir, rel_path)
                os.makedirs(os.path.dirname(abs_p), exist_ok=True)
                with open(abs_p, "wb") as f:
                    f.write(raw_bytes)
            return {
                "path": rel_path,
                "period": window["current_month"],
                "bytes": len(raw_bytes),
                "row_count": None,
                "checksum": {"algorithm": "sha256", "value": local_sha},
            }

        # Step 3: Billing & Usage Extraction (CUR 2.0 / Legacy CUR)
        if effective_mode == "storage" and dest_ctx:
            self.step(
                3,
                "Billing & Usage Extraction",
                "Write phase: copies verified CUR monthly partitions server-side into your BYO S3 staging bucket.",
            )
            resume_cmd = f"bash scripts/{TOOL_NAME} --resume {dest_run_uri}"
            self.log("  --------------------------------------------------------------------")
            self.log("  Checkpointing (SAFE TO DISCONNECT):")
            self.log(f"    State file : {dest_run_uri}/checkpoint.json")
            self.log("    Rule       : Only verified periods are checkpointed; failed or interrupted periods retry automatically without duplicates.")
            self.log(f"    Resume cmd : {resume_cmd}")
            self.log("  --------------------------------------------------------------------")
        else:
            self.step(
                3,
                "Billing & Usage Extraction",
                "Write phase (single-pass direct mode): downloads CUR partitions locally (no resumable checkpoint.json).",
            )

        datasets: List[Dict[str, Any]] = []
        extracted_cur_months: List[str] = []
        observed_currencies = set()
        ce_api_requests_count = 0

        if selected_export and part_info is not None:
            cur_files_manifest: List[Dict[str, Any]] = []
            cur_bytes_total = 0
            cur_periods_done: List[str] = []
            cur_failed_periods: List[str] = []
            last_hb = self.rt.now()
            phase3_start = self.rt.now()

            fmt_lower = "parquet" if "PARQUET" in (selected_export.get("format") or "").upper() else "csv"
            raw_comp = (selected_export.get("compression") or "").lower()
            if fmt_lower == "parquet":
                comp_lower = "snappy"
            elif "gzip" in raw_comp:
                comp_lower = "gzip"
            else:
                comp_lower = "none"
            schema_profile = "aws.cur2.v1" if selected_export["kind"] == "cur2" else "aws.cur_legacy.v1"

            selected_periods = sorted(part_info["selected_months"].keys())
            total_periods = len(selected_periods)
            if effective_mode == "storage" and resumed_checkpoint_loaded:
                verified_periods = sum(
                    1
                    for ym in selected_periods
                    if ym in checkpoint.get("completed_periods", {}) and checkpoint["completed_periods"][ym]
                )
                remaining_periods = max(0, total_periods - verified_periods)
                self.log(
                    f"  Resume summary: {verified_periods}/{total_periods} verified (skipping), "
                    f"0 queued (polling), {remaining_periods} remaining/failed (will run)"
                )

            for p_idx, ym in enumerate(selected_periods, 1):
                if ym in checkpoint.get("completed_periods", {}) and checkpoint["completed_periods"][ym]:
                    cached = checkpoint["completed_periods"][ym]
                    cached_bytes = sum(f.get("bytes", 0) for f in cached)
                    self.milestone(
                        p_idx,
                        total_periods,
                        "SKIP",
                        f"{usage_dataset_name} period={ym}: verified in checkpoint ({len(cached)} file(s), {_fmt_bytes(cached_bytes)})",
                    )
                    cur_files_manifest.extend(cached)
                    cur_bytes_total += cached_bytes
                    cur_periods_done.append(ym)
                    continue

                pinfo = part_info["selected_months"][ym]
                period_entries: List[Dict[str, Any]] = []
                period_ok = True
                period_est_bytes = sum(f["size"] for f in pinfo["files"])
                self.status(
                    f"  ... Copying {usage_dataset_name} [{p_idx}/{total_periods}] period={ym} "
                    f"({len(pinfo['files'])} file(s), {_fmt_bytes(period_est_bytes)}, elapsed {_fmt_elapsed(self.rt.now() - phase3_start)})..."
                )
                self.log_only(
                    f"Starting {usage_dataset_name} period={ym} ({len(pinfo['files'])} file(s), {_fmt_bytes(period_est_bytes)})"
                )

                for f_idx, fobj in enumerate(pinfo["files"], 1):
                    if self.rt.now() - last_hb >= HEARTBEAT_SECONDS:
                        self.heartbeat(
                            f"[{p_idx}/{total_periods}] {usage_dataset_name} period={ym} "
                            f"(file {f_idx}/{len(pinfo['files'])}, elapsed {_fmt_elapsed(self.rt.now() - phase3_start)})"
                        )
                        last_hb = self.rt.now()

                    fname = os.path.basename(fobj["key"])
                    rel_path = f"datasets/{usage_dataset_name}/period={ym}/{fname}"
                    if effective_mode == "storage" and dest_ctx:
                        dst_key = _join_s3_key(dest_run_prefix, rel_path)
                        cok, csum, cerr = self.s3_server_side_copy(
                            selected_export["bucket"],
                            fobj["key"],
                            dest_ctx["bucket"],
                            dst_key,
                            dest_ctx["region"],
                            fobj["size"],
                            fallback_etag=fobj.get("etag") or "",
                        )
                        if not cok or csum is None:
                            self.log(f"  [FAIL] Server-side copy failed for {fobj['key']}: {cerr[:180]}", err=True)
                            period_ok = False
                            break
                        period_entries.append(
                            {
                                "path": rel_path,
                                "period": ym,
                                "bytes": fobj["size"],
                                "row_count": None,
                                "checksum": csum,
                            }
                        )
                    elif local_out_dir:
                        local_dest = os.path.join(local_out_dir, rel_path)
                        os.makedirs(os.path.dirname(local_dest), exist_ok=True)
                        dok, _, derr = self.run_aws_with_backoff(
                            [
                                "s3",
                                "cp",
                                f"s3://{selected_export['bucket']}/{fobj['key']}",
                                local_dest,
                                "--only-show-errors",
                            ],
                            region=selected_export["region"],
                            parse_json=False,
                            timeout=600,
                        )
                        if not dok:
                            self.log(f"  [FAIL] Download failed for {fobj['key']}: {derr[:180]}", err=True)
                            period_ok = False
                            break
                        fsize = os.path.getsize(local_dest)
                        period_entries.append(
                            {
                                "path": rel_path,
                                "period": ym,
                                "bytes": fsize,
                                "row_count": None,
                                "checksum": {"algorithm": "sha256", "value": _sha256_file(local_dest)},
                            }
                        )

                if period_ok:
                    m_rel = f"datasets/{usage_dataset_name}/period={ym}/_source_manifest.json"
                    write_small_artifact(m_rel, pinfo["manifest_bytes"], "application/json")
                    checkpoint.setdefault("completed_periods", {})[ym] = period_entries
                    save_checkpoint()
                    p_bytes = sum(f.get("bytes", 0) for f in period_entries)
                    cur_files_manifest.extend(period_entries)
                    cur_bytes_total += p_bytes
                    cur_periods_done.append(ym)
                    self.milestone(
                        p_idx,
                        total_periods,
                        "OK",
                        f"{usage_dataset_name} period={ym}: {len(period_entries)} file(s), {_fmt_bytes(p_bytes)}",
                    )
                else:
                    cur_failed_periods.append(ym)
                    self.milestone(
                        p_idx,
                        total_periods,
                        "FAIL",
                        f"{usage_dataset_name} period={ym}: failed (not checkpointed; retryable via --resume)",
                    )

            extracted_cur_months = sorted(cur_periods_done)
            incomplete_cur_months = sorted((part_info.get("incomplete_months") or {}).keys())
            ds_status = "complete"
            if cur_failed_periods or incomplete_cur_months:
                ds_status = "partial" if cur_periods_done else "failed"
            elif not cur_periods_done:
                ds_status = "no_data"
            elif missing_cur_months:
                ds_status = "partial"

            datasets.append(
                {
                    "name": usage_dataset_name,
                    "kind": "usage",
                    "billing_basis": "actual",
                    "invoice_reconcilable": not env_ctx["is_channel_partner"],
                    "schema_profile": schema_profile,
                    "format": fmt_lower,
                    "compression": comp_lower,
                    "status": ds_status,
                    "window_covered": {
                        "start_month": cur_periods_done[0] if cur_periods_done else None,
                        "end_month": cur_periods_done[-1] if cur_periods_done else None,
                    },
                    "row_count": None,
                    "total_bytes": cur_bytes_total,
                    "file_count": len(cur_files_manifest),
                    "files": cur_files_manifest,
                }
            )
            cur_tag = "OK" if ds_status == "complete" else ("SKIP" if ds_status == "no_data" else "WARN")
            self.log(
                f"  [{cur_tag}] {usage_dataset_name}: status={ds_status}, {len(cur_periods_done)}/{window['months']} month(s), "
                f"{len(cur_files_manifest)} file(s), {_fmt_bytes(cur_bytes_total)}"
            )

        # Step 4: Commitments & Pricing Supplements
        self.step(
            4,
            "Commitments & Pricing Supplements",
            "Collects zero-cost commitment inventory (Savings Plans & regional RIs), free Invoice summaries, and optional Cost Explorer supplements.",
        )
        self.status("  ... Collecting zero-cost commitment inventory (Savings Plans + regional EC2/RDS RIs)...")
        ci = self.collect_commitment_inventory()
        self.log(
            f"  [OK] commitment_inventory: Savings Plans={ci['savings_plans_count']} | EC2 RIs={ci['ec2_ri_count']} "
            f"| RDS RIs={ci['rds_ri_count']} (scanned {len(ci['regions_scanned'])} region(s))"
        )
        ci_buf = io.BytesIO()
        with gzip.GzipFile(fileobj=ci_buf, mode="wb", mtime=0) as gz:
            for rec in ci["records"]:
                gz.write((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))
        ci_bytes = ci_buf.getvalue()
        ci_entry = write_small_artifact("datasets/commitment_inventory/commitments.jsonl.gz", ci_bytes, "application/gzip")
        if ci_entry:
            ci_entry["row_count"] = len(ci["records"])
        datasets.append(
            {
                "name": "commitment_inventory",
                "kind": "commitments",
                "billing_basis": None,
                "invoice_reconcilable": False,
                "schema_profile": "aws.commitment.inventory.v2",
                "format": "jsonl",
                "compression": "gzip",
                "status": "complete" if not ci["errors"] else "partial",
                "window_covered": {
                    "start_month": window["current_month"],
                    "end_month": window["current_month"],
                    "as_of": started_at,
                    "regions_scanned": len(ci["regions_scanned"]),
                },
                "row_count": len(ci["records"]),
                "total_bytes": len(ci_bytes),
                "file_count": 1 if ci_entry else 0,
                "files": [ci_entry] if ci_entry else [],
            }
        )

        # Step 4C: Zero-cost 36-Month Legal Invoice Summaries (invoicing:ListInvoiceSummaries)
        control_totals = None
        if not self.opts["skip_invoice_summaries"]:
            self.log(f"  Collecting zero-cost AWS legal Invoice summaries across {window['months']} month(s)...")
            inv_res = self.collect_invoice_summaries(env_ctx["account_id"], window)
            if inv_res["access_denied"]:
                self.log("  [WARN] invoicing:ListInvoiceSummaries not permitted; omitting control_totals.")
                add_limitation(
                    "AWS_INVOICING_API_ACCESS_DENIED",
                    "info",
                    "invoice_summaries",
                    "IAM identity lacks invoicing:ListInvoiceSummaries; legal Invoice control_totals omitted from manifest.json.",
                    "aws-invoicing-api",
                )
            else:
                control_totals = inv_res["control_totals"]
                for s in inv_res["summaries"]:
                    bc = (s["summary"].get("BaseCurrencyAmount") or {}).get("CurrencyCode")
                    if bc:
                        observed_currencies.add(bc)
                self.log(
                    f"    Found {len(inv_res['summaries'])} legal Invoice summary record(s) across "
                    f"{len(control_totals or {})} month(s)."
                )
                ibuf = io.BytesIO()
                with gzip.GzipFile(fileobj=ibuf, mode="wb", mtime=0) as gz:
                    for rec in inv_res["summaries"]:
                        gz.write((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))
                ibytes = ibuf.getvalue()
                ientry = write_small_artifact(
                    "datasets/invoice_summaries/invoice_summaries.jsonl.gz", ibytes, "application/gzip"
                )
                if ientry:
                    ientry["row_count"] = len(inv_res["summaries"])
                inv_status = "partial" if inv_res["errors"] else ("complete" if inv_res["summaries"] else "no_data")
                datasets.append(
                    {
                        "name": "invoice_summaries",
                        "kind": "invoicing",
                        "billing_basis": "invoice",
                        "invoice_reconcilable": True,
                        "schema_profile": "aws.invoicing.summaries.v2",
                        "format": "jsonl",
                        "compression": "gzip",
                        "status": inv_status,
                        "window_covered": {
                            "start_month": window["start_month"],
                            "end_month": window["end_month"],
                        },
                        "row_count": len(inv_res["summaries"]),
                        "total_bytes": len(ibytes),
                        "file_count": 1 if ientry else 0,
                        "files": [ientry] if ientry else [],
                    }
                )

        # Step 4D: Paid Cost Explorer Opt-In (0 calls by default)
        want_ce_usage = bool(self.opts["fallback_cost_explorer"])
        want_ce_commit = bool(self.opts["include_ce_commitments"])

        if not want_ce_usage and not covered_cur_months and not self.opts["non_interactive"] and self.rt.is_tty():
            self.log("\nNo CUR billing periods were found for the requested window.")
            if self.prompt_confirm("Opt in to PAID Cost Explorer ($0.01/page) directional fallback now?", default_no=True):
                want_ce_usage = True

        if want_ce_usage or want_ce_commit:
            est_min_pages = (2 if want_ce_usage else 0) + (5 if want_ce_commit else 0)
            self.log(
                f"\n  [WARN] PAID AWS COST EXPLORER API OPT-IN: $0.01/paginated request "
                f"(estimated >= ${est_min_pages * CE_USD_PER_PAGE:.2f}, hard cap --ce-max-pages={self.opts['ce_max_pages']} "
                f"= ${self.opts['ce_max_pages'] * CE_USD_PER_PAGE:.2f})."
            )
            proceed_ce = True
            if not self.opts["non_interactive"] and self.rt.is_tty():
                proceed_ce = self.prompt_confirm("Confirm paid Cost Explorer API calls?", default_no=False)
            if proceed_ce:
                if want_ce_usage:
                    self.log("  Running paid Cost Explorer directional fallback (ce:GetCostAndUsage)...")
                    ce_u = self.run_ce_usage_fallback(window, self.opts["ce_max_pages"])
                    ce_api_requests_count += ce_u["pages"]
                    for lim in ce_u["limitations"]:
                        add_limitation(lim["code"], lim["severity"], lim["dataset"], lim["message"], lim["doc_anchor"])
                    for cc in ce_u["currencies"]:
                        observed_currencies.add(cc)
                    add_limitation(
                        "AWS_CE_DIRECTIONAL_ONLY",
                        "warning",
                        "ce_monthly_fallback",
                        "Cost Explorer fallback lacks bill_invoice_id, resource IDs, list prices, and private discount maps; "
                        "strictly directional (invoice_reconcilable=false) until CUR 2.0 backfill completes.",
                        "aws-ce-fallback",
                    )
                    cbuf = io.BytesIO()
                    with gzip.GzipFile(fileobj=cbuf, mode="wb", mtime=0) as gz:
                        text_io = io.TextIOWrapper(gz, encoding="utf-8", newline="")
                        fieldnames = [
                            "billing_period",
                            "period_start",
                            "period_end",
                            "estimated",
                            "service",
                            "linked_account",
                            "currency",
                            "unblended_cost",
                            "net_unblended_cost",
                            "amortized_cost",
                            "net_amortized_cost",
                            "usage_quantity",
                        ]
                        writer = csv.DictWriter(text_io, fieldnames=fieldnames)
                        writer.writeheader()
                        writer.writerows(ce_u["rows"])
                        text_io.flush()
                    cbytes = cbuf.getvalue()
                    centry = write_small_artifact(
                        "datasets/ce_monthly_fallback/ce_monthly_service_account.csv.gz", cbytes, "application/gzip"
                    )
                    if centry:
                        centry["row_count"] = len(ce_u["rows"])
                    if not ce_u["ok"]:
                        ce_u_status = "failed"
                    elif not ce_u["covered_months"]:
                        ce_u_status = "no_data"
                    elif ce_u["clamped_to_13m"] or ce_u["warnings"]:
                        ce_u_status = "partial"
                    else:
                        ce_u_status = "complete"
                    datasets.append(
                        {
                            "name": "ce_monthly_fallback",
                            "kind": "usage",
                            "billing_basis": "directional",
                            "invoice_reconcilable": False,
                            "schema_profile": "aws.ce.monthly_fallback.v2",
                            "format": "csv",
                            "compression": "gzip",
                            "status": ce_u_status,
                            "window_covered": {
                                "start_month": ce_u["covered_months"][0] if ce_u["covered_months"] else None,
                                "end_month": ce_u["covered_months"][-1] if ce_u["covered_months"] else None,
                            },
                            "row_count": len(ce_u["rows"]),
                            "total_bytes": len(cbytes),
                            "file_count": 1 if centry else 0,
                            "files": [centry] if centry else [],
                        }
                    )

                if want_ce_commit:
                    self.log("  Running paid Cost Explorer 13-month RI/SP utilization & coverage cross-check...")
                    rem_pages = max(0, self.opts["ce_max_pages"] - ce_api_requests_count)
                    ce_c = self.run_ce_commitments(window, rem_pages)
                    ce_api_requests_count += ce_c["pages"]
                    add_limitation(
                        "AWS_CE_COMMITMENTS_13M_CAP",
                        "warning",
                        "ce_commitments_13m",
                        "AWS caps Cost Explorer RI/SP utilization & coverage APIs at 13 months even when 38-month Multi-Year Data is enabled; "
                        "months 14-36 commitment economics must be reconstructed from CUR 2.0.",
                        "aws-ce-commitments-13m",
                    )
                    kbuf = io.BytesIO()
                    with gzip.GzipFile(fileobj=kbuf, mode="wb", mtime=0) as gz:
                        for rec in ce_c["records"]:
                            gz.write((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))
                    kbytes = kbuf.getvalue()
                    kentry = write_small_artifact(
                        "datasets/ce_commitments_13m/ce_commitments_13m.jsonl.gz", kbytes, "application/gzip"
                    )
                    if kentry:
                        kentry["row_count"] = len(ce_c["records"])
                    if ce_c["warnings"]:
                        ce_c_status = "partial"
                    elif ce_c["records"] and all(r.get("status") == "no_data" for r in ce_c["records"]):
                        ce_c_status = "no_data"
                    else:
                        ce_c_status = "complete"
                    datasets.append(
                        {
                            "name": "ce_commitments_13m",
                            "kind": "commitments",
                            "billing_basis": "directional",
                            "invoice_reconcilable": False,
                            "schema_profile": "aws.ce.commitments_13m.v2",
                            "format": "jsonl",
                            "compression": "gzip",
                            "status": ce_c_status,
                            "window_covered": {
                                "start_month": ce_c["effective_start_month"],
                                "end_month": ce_c["effective_end_month"],
                            },
                            "row_count": len(ce_c["records"]),
                            "total_bytes": len(kbytes),
                            "file_count": 1 if kentry else 0,
                            "files": [kentry] if kentry else [],
                        }
                    )

        # Step 5: Write manifest.json, handoff.txt, backfill_checklist.txt, export.log
        self.step(
            5,
            "Manifest & Handoff Package",
            "Writes unified manifest.json (v2.0), handoff instructions, and full export.log audit trail.",
        )
        completed_at = self.rt.utc_now().strftime("%Y-%m-%dT%H:%M:%SZ")

        actual_covered_months = extracted_cur_months
        actual_missing_months = sorted(set(window["month_list"]) - set(actual_covered_months))
        if actual_missing_months and not any(g["dataset"] == usage_dataset_name for g in coverage_gaps):
            add_limitation(
                "AWS_CUR_MISSING_MONTHS",
                "warning",
                usage_dataset_name,
                f"CUR extraction is missing {len(actual_missing_months)} requested month(s) "
                f"({actual_missing_months[0]}..{actual_missing_months[-1]}).",
                "aws-cur-backfill",
            )
            coverage_gaps.append(
                {
                    "dataset": usage_dataset_name,
                    "missing_months": actual_missing_months,
                    "reason_code": "AWS_CUR_MISSING_MONTHS",
                    "backfillable": True,
                    "remediation": "One or more discovered CUR partitions failed extraction; re-run with --resume after inspecting export.log.",
                }
            )

        any_critical = any(l["severity"] == "critical" for l in limitations)
        any_partial = (
            bool(coverage_gaps)
            or any_critical
            or bool(actual_missing_months)
            or any(d["status"] in ("partial", "failed") for d in datasets)
        )
        overall_status = "partial" if any_partial else "complete"
        if not actual_covered_months and not any(d["file_count"] > 0 and d["kind"] == "usage" for d in datasets):
            overall_status = "partial" if (any(d["file_count"] > 0 for d in datasets) or any_critical) else "blocked"

        artifacts = ["manifest.json", "handoff.txt", "export.log"]
        if effective_mode == "storage":
            artifacts.insert(1, "checkpoint.json")
        need_checklist = bool(coverage_gaps or actual_missing_months or not selected_export)
        if need_checklist:
            artifacts.append("backfill_checklist.txt")

        manifest = {
            "schema_version": "2.0",
            "status": overall_status,
            "customer_id": self.opts["customer_id"],
            "hyperscaler": "aws",
            "tool": {
                "name": TOOL_NAME,
                "version": TOOL_VERSION,
                "run_id": run_id,
                "mode": effective_mode,
                "dry_run": False,
                "started_at": started_at,
                "completed_at": completed_at,
                "ce_api_requests_count": ce_api_requests_count,
                "ce_estimated_cost_usd": round(ce_api_requests_count * CE_USD_PER_PAGE, 2),
            },
            "scope": {
                "contract_topology": env_ctx["contract_topology"],
                "is_channel_partner": env_ctx["is_channel_partner"],
                "commercial_pricing_valid": commercial_pricing_valid,
                "currency_codes": sorted(observed_currencies) or ["USD"],
                "billing_account_id": env_ctx["master_account_id"] or env_ctx["account_id"] or "",
                "caller_account_id": env_ctx["account_id"],
                "organization_id": env_ctx["org_id"],
                "billing_view_arn": selected_export.get("billing_view_arn") if selected_export else None,
                "export_name": selected_export["name"] if selected_export else None,
                "export_arn": selected_export["arn"] if selected_export else None,
                "export_kind": selected_export["kind"] if selected_export else None,
                "source_s3_uri": (
                    f"s3://{selected_export['bucket']}/{selected_export['prefix']}" if selected_export else None
                ),
                "include_resources": selected_export.get("include_resources") if selected_export else None,
                "include_split_cost_allocation_data": selected_export.get("include_scad") if selected_export else None,
                "include_manual_discount_compatibility": (
                    selected_export.get("include_manual_discount_compat") if selected_export else None
                ),
                "time_granularity": selected_export.get("time_granularity") if selected_export else None,
            },
            "requested_window": {
                "start_month": window["start_month"],
                "end_month": window["end_month"],
                "months": window["months"],
                "include_current_month": window["include_current_month"],
            },
            "actual_coverage": {
                "usage_start_month": actual_covered_months[0] if actual_covered_months else None,
                "usage_end_month": actual_covered_months[-1] if actual_covered_months else None,
                "covered_months": actual_covered_months,
                "missing_months": actual_missing_months,
            },
            "datasets": datasets,
            "control_totals": control_totals,
            "limitations": limitations,
            "coverage_gaps": coverage_gaps,
            "reconciliation_hints": _reconciliation_hints(usage_dataset_name),
            "handoff": {
                "destination_uri": dest_run_uri,
                "artifacts": artifacts,
                "cleanup_not_performed": True,
            },
        }

        handoff_lines = [
            f"ICO AWS v2 Extraction Handoff — {run_id}",
            f"Status      : {overall_status}",
            f"Destination : {dest_run_uri}",
            f"Mode        : {effective_mode}",
            f"Paid CE API : {ce_api_requests_count} page(s) (est. ${ce_api_requests_count * CE_USD_PER_PAGE:.2f})",
            "",
        ]
        if effective_mode == "storage" and dest_ctx:
            role_name = f"ico-pull-{run_id}"
            handoff_lines += [
                "Option 1 — Customer-Initiated Push (Recommended: scripts/ico_push.sh)",
                "  Zero-pip server-side copy from S3 to Intellibold ADLS Gen2 (never via CloudShell 1 GB $HOME).",
                "  Never pass a raw SAS URL containing ?sig= on the command line (rejected with exit 2).",
                "  Provide the Intellibold target SAS via --target-sas-file <path|->, ICO_TARGET_SAS_URL, or TTY prompt:",
                "  bash scripts/ico_push.sh \\",
                f'    --source "{dest_run_uri}" \\',
                "    --target-sas-file /path/to/intellibold_target_sas.txt",
                "  # Tip: add --dry-run to validate first, or --receipt-out ./transfer_receipt.json for a local receipt.",
                "",
                "Option 2 — Intellibold-Initiated Pull (Zero Static Keys)",
                "  WARNING: NEVER create or share static IAM user access keys.",
                "  Printed guidance only — this collector never executes IAM or storage mutations.",
                "  # Step A — Create temporary cross-account IAM Role requiring ExternalId:",
                "  cat > /tmp/ico-pull-trust.json <<'EOF'",
                "  {",
                '    "Version": "2012-10-17",',
                '    "Statement": [{',
                '      "Effect": "Allow",',
                '      "Principal": {"AWS": "arn:aws:iam::<INTELLIBOLD_AWS_ACCOUNT_ID>:root"},',
                '      "Action": "sts:AssumeRole",',
                '      "Condition": {"StringEquals": {"sts:ExternalId": "<ENGAGEMENT_EXTERNAL_ID>"}}',
                "    }]",
                "  }",
                "  EOF",
                f'  aws iam create-role --role-name "{role_name}" --assume-role-policy-document file:///tmp/ico-pull-trust.json',
                "",
                f"  # Step B — Attach read-only S3 policy scoped strictly to {dest_ctx['bucket']}/{dest_run_prefix}/*:",
                "  cat > /tmp/ico-pull-s3.json <<'EOF'",
                "  {",
                '    "Version": "2012-10-17",',
                '    "Statement": [',
                "      {",
                '        "Effect": "Allow",',
                '        "Action": ["s3:ListBucket"],',
                f'        "Resource": "arn:aws:s3:::{dest_ctx["bucket"]}",',
                f'        "Condition": {{"StringLike": {{"s3:prefix": ["{dest_run_prefix}/*"]}}}}',
                "      },",
                "      {",
                '        "Effect": "Allow",',
                '        "Action": ["s3:GetObject"],',
                f'        "Resource": "arn:aws:s3:::{dest_ctx["bucket"]}/{dest_run_prefix}/*"',
                "      }",
                "    ]",
                "  }",
                "  EOF",
                f'  aws iam put-role-policy --role-name "{role_name}" --policy-name "ico-pull-readonly" --policy-document file:///tmp/ico-pull-s3.json',
                f'  # Share the Role ARN, <ENGAGEMENT_EXTERNAL_ID>, and "{dest_run_uri}" with Intellibold.',
                "",
                "  # Step C — Revoke immediately after transfer_receipt.json is confirmed:",
                f'  aws iam delete-role-policy --role-name "{role_name}" --policy-name "ico-pull-readonly"',
                f'  aws iam delete-role --role-name "{role_name}"',
                "  rm -f /tmp/ico-pull-trust.json /tmp/ico-pull-s3.json",
                "",
                "Option 3 — Optional Manual Source Cleanup (Never Auto-Deleted)",
                "  This collector never automatically deletes staged files (cleanup_not_performed: true).",
                "  Only AFTER transfer completion and transfer_receipt.json confirmation:",
                f'  aws s3 rm --recursive "{dest_run_uri}" --region {dest_ctx["region"]}',
            ]
        else:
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
                "  WARNING: NEVER create or share static IAM user access keys.",
                "  Direct-mode files are on local disk; if policy requires Intellibold Pull, stage to BYO S3 first:",
                f'  aws s3 sync "{dest_run_uri}" "s3://<YOUR-BUCKET>/ico-handoff/{run_id}"',
                "  Then grant a temporary prefix-scoped cross-account IAM Role requiring sts:ExternalId",
                f'  scoped to arn:aws:s3:::<YOUR-BUCKET>/ico-handoff/{run_id}/*, and revoke immediately after transfer:',
                f'  aws iam delete-role-policy --role-name "ico-pull-{run_id}" --policy-name "ico-pull-readonly"',
                f'  aws iam delete-role --role-name "ico-pull-{run_id}"',
                "",
                "Option 3 — Optional Manual Source Cleanup (Never Auto-Deleted)",
                "  This collector never automatically deletes local output files (cleanup_not_performed: true).",
                "  Only AFTER transfer completion and transfer_receipt.json confirmation:",
                f'  rm -rf "{dest_run_uri}"',
            ]

        checklist_lines = [f"ICO AWS v2 Limitations & Backfill Checklist — {run_id}", ""]
        if actual_missing_months:
            payer = env_ctx["master_account_id"] or env_ctx["account_id"]
            checklist_lines += [
                "=== Action Required: AWS Billing Support Historical CUR Backfill ===",
                "  AWS does not offer a self-service API to backfill historical CUR 2.0 months.",
                "  1. Sign into the Management (Payer) Account in AWS Support Center:",
                f"     Account ID      : {payer}",
                "     Service         : Account and Billing",
                "     Category        : Cost and Usage Report (or Other Billing Questions)",
                "     Severity        : Normal",
                "  2. Copy-paste this request body:",
                "     ----------------------------------------------------------------",
                "     Hello AWS Billing Support,",
                "     Please backfill historical billing periods for our CUR 2.0 Data Export:",
                f"       - Management / Payer Account ID : {payer}",
                f"       - Export Name                   : {selected_export['name'] if selected_export else '<CREATE_EXPORT_FIRST>'}",
                f"       - Export ARN                    : {selected_export['arn'] if selected_export else '<EXPORT_ARN>'}",
                f"       - Target S3 Bucket              : {selected_export['bucket'] if selected_export else '<YOUR_CUR_BUCKET>'}",
                f"       - Requested Billing Periods     : {actual_missing_months[0]} through {actual_missing_months[-1]} ({len(actual_missing_months)} months)",
                "     Note: Standard baseline is 14 months; please escalate to Billing Operations",
                "     for extended historical backfill up to 36 months where eligible.",
                "     (Periods prior to joining the current AWS Organization/payer cannot be backfilled.)",
                "     ----------------------------------------------------------------",
                "  3. After AWS confirms delivery (~24h), re-run with --resume:",
                f'     bash scripts/{TOOL_NAME} --resume "{dest_run_uri}" --skip-disclaimer --skip-acl-review',
                "",
            ]
        if not selected_export:
            checklist_lines += [
                "=== Action Required: Provision CUR 2.0 Parquet Export First ===",
                self.format_cur2_setup_snippet(env_ctx["account_id"]),
                "",
            ]
        if limitations:
            checklist_lines.append("Documented Limitations:")
            for lim in limitations:
                checklist_lines.append(
                    f"  - [{lim['severity'].upper()}] {lim['code']} ({lim['dataset']}): {lim['message']}"
                )
            checklist_lines.append("")
        if coverage_gaps:
            checklist_lines.append("Coverage Gaps:")
            for g in coverage_gaps:
                checklist_lines.append(
                    f"  - {g['dataset']} [{g['reason_code']}] months={len(g['missing_months'])} "
                    f"({g['missing_months'][0]}..{g['missing_months'][-1]}) | backfillable={g['backfillable']}"
                )
            checklist_lines.append("")
        checklist_lines += [
            "PDF Invoices (required for Reconciliation Sign-Off Pack):",
            "  AWS Console -> Billing and Cost Management -> Bills / Invoices -> download monthly PDFs",
            "  for all 36 months (including local-entity tax invoices where applicable).",
        ]

        save_checkpoint()
        write_small_artifact("manifest.json", json.dumps(manifest, indent=2).encode("utf-8"), "application/json")
        write_small_artifact("handoff.txt", ("\n".join(handoff_lines) + "\n").encode("utf-8"), "text/plain")
        if need_checklist:
            write_small_artifact("backfill_checklist.txt", ("\n".join(checklist_lines) + "\n").encode("utf-8"), "text/plain")
        write_small_artifact("export.log", ("\n".join(self.log_lines) + "\n").encode("utf-8"), "text/plain")

        if self.opts["strict"] and overall_status != "complete":
            self.log("Exiting with code 2 because --strict is set and status != complete.", err=True)
            return 2
        return 0


def main(argv: Sequence[str], runtime: Any = None) -> int:
    """Single top-level entry point for the AWS v2 collector."""
    rt = runtime if runtime is not None else _DefaultRuntime()
    interrupt_state: Dict[str, Any] = {"collector": None, "mode": "auto", "resume_cmd": None}
    try:
        opts = _parse_args(list(argv))
        collector = _AwsCollector(opts, rt, interrupt_state=interrupt_state)
        interrupt_state["collector"] = collector
        return collector.run()
    except _ExitCode as exc:
        return exc.code
    except KeyboardInterrupt:
        col = interrupt_state.get("collector")
        if col is not None:
            col.clear_status()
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


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
# --- END EMBEDDED PYTHON ---
PYEOF
