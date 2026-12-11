# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Lightweight stdlib-only runtime adapter seam for `ico-bridge pull`."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Mapping, Optional, Protocol, Sequence


@dataclass
class CmdResult:
    """Result returned by PullRuntime.run_cmd."""

    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


@dataclass
class HttpResponse:
    """Result returned by PullRuntime.http_request."""

    status: int = 200
    body: bytes = b""
    headers: Dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)

    def header(self, name: str, default: Optional[str] = None) -> Optional[str]:
        target = name.lower()
        for k, v in self.headers.items():
            if k.lower() == target:
                return v
        return default


class PullRuntime(Protocol):
    """Minimal injectable runtime adapter protocol for pull commands."""

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> Any: ...

    def http_request(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Mapping[str, str]] = None,
        body: Optional[bytes] = None,
        timeout: Optional[float] = None,
    ) -> Any: ...


class DefaultPullRuntime:
    """Production stdlib runtime adapter (zero extra pip dependencies)."""

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        merged_env: Optional[Dict[str, str]] = None
        if env is not None:
            merged_env = dict(env)
        try:
            proc = subprocess.run(
                list(cmd),
                input=input,
                capture_output=True,
                text=True,
                env=merged_env,
                cwd=cwd,
                timeout=timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            return CmdResult(returncode=127, stdout="", stderr=str(exc))
        except subprocess.TimeoutExpired as exc:
            return CmdResult(returncode=124, stdout="", stderr=f"Command timed out: {exc}")
        return CmdResult(
            returncode=proc.returncode,
            stdout=proc.stdout or "",
            stderr=proc.stderr or "",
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
            url=url,
            data=body,
            headers=dict(headers or {}),
            method=method.upper(),
        )
        effective_timeout = timeout if timeout is not None else 120.0
        try:
            with urllib.request.urlopen(req, timeout=effective_timeout) as resp:
                return HttpResponse(
                    status=int(getattr(resp, "status", 200)),
                    body=resp.read(),
                    headers=dict(resp.headers.items()),
                )
        except urllib.error.HTTPError as exc:
            err_body = b""
            try:
                err_body = exc.read()
            except Exception:
                err_body = b""
            err_headers = dict(exc.headers.items()) if exc.headers else {}
            return HttpResponse(status=int(exc.code), body=err_body, headers=err_headers)

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return os.environ.get(key, default)

    def read_stdin(self) -> str:
        return sys.stdin.read()

    def utc_now(self) -> datetime:
        return datetime.now(timezone.utc)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


def runtime_getenv(runtime: Any, key: str, default: Optional[str] = None) -> Optional[str]:
    fn = getattr(runtime, "getenv", None)
    if callable(fn):
        return fn(key, default)
    env_map = getattr(runtime, "env", None)
    if isinstance(env_map, Mapping):
        return env_map.get(key, default)
    return os.environ.get(key, default)


def runtime_read_stdin(runtime: Any) -> str:
    fn = getattr(runtime, "read_stdin", None)
    if callable(fn):
        return str(fn())
    return sys.stdin.read()


def runtime_utc_now(runtime: Any) -> datetime:
    fn = getattr(runtime, "utc_now", None)
    if callable(fn):
        val = fn()
        if isinstance(val, datetime):
            return val
    return datetime.now(timezone.utc)


def runtime_sleep(runtime: Any, seconds: float) -> None:
    fn = getattr(runtime, "sleep", None)
    if callable(fn):
        fn(seconds)
    else:
        time.sleep(seconds)
