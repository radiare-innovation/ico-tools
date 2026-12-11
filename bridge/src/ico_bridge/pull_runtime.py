# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Lightweight stdlib-only runtime adapter seam for `ico-bridge pull`."""

from __future__ import annotations

import getpass
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, Mapping, Optional, Protocol, Sequence


@dataclass
class CmdResult:
    """Result returned by PullRuntime.run_cmd."""

    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


def header_ci(
    headers: Mapping[str, str], name: str, default: Optional[str] = None
) -> Optional[str]:
    """Case-insensitive HTTP header lookup."""
    target = name.lower()
    for key, val in headers.items():
        if key.lower() == target:
            return val
    return default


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
        return header_ci(self.headers, name, default)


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


class _SubprocessCmdStream:
    """Streaming binary stdout wrapper over subprocess.Popen with zero disk buffering."""

    def __init__(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 4 * 1024 * 1024,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> None:
        self._chunk_size = max(1, int(chunk_size))
        self._timeout = timeout
        self._proc: Optional[subprocess.Popen[bytes]] = None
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
        except FileNotFoundError as exc:
            self._closed = True
            self.returncode = 127
            self.stderr = str(exc)

    def __iter__(self) -> Iterator[bytes]:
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
            cmd,
            chunk_size=chunk_size,
            env=env,
            cwd=cwd,
            timeout=timeout,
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

    def is_tty(self) -> bool:
        try:
            return bool(sys.stdin.isatty())
        except Exception:
            return False

    def prompt_secret(self, message: str = "") -> str:
        return getpass.getpass(message)

    def prompt(self, message: str = "") -> str:
        if message:
            sys.stderr.write(message)
            sys.stderr.flush()
        line = sys.stdin.readline()
        return line.rstrip("\r\n") if line else ""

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


def runtime_is_tty(runtime: Any) -> bool:
    fn = getattr(runtime, "is_tty", None)
    if callable(fn):
        return bool(fn())
    return False


def runtime_prompt_secret(runtime: Any, message: str = "") -> str:
    fn = getattr(runtime, "prompt_secret", None)
    if callable(fn):
        return str(fn(message))
    return getpass.getpass(message)


def runtime_prompt(runtime: Any, message: str = "") -> str:
    fn = getattr(runtime, "prompt", None)
    if callable(fn):
        return str(fn(message))
    if message:
        sys.stderr.write(message)
        sys.stderr.flush()
    line = sys.stdin.readline()
    return line.rstrip("\r\n") if line else ""


def runtime_prompt_confirm(runtime: Any, message: str) -> bool:
    """Prompt an interactive TTY operator for explicit yes/no confirmation."""
    confirm_fn = getattr(runtime, "prompt_confirm", None)
    if callable(confirm_fn):
        return bool(confirm_fn(message))
    try:
        answer = runtime_prompt(runtime, message)
    except EOFError:
        return False
    return answer.strip().lower() in ("y", "yes")


def runtime_stream_cmd(
    runtime: Any,
    cmd: Sequence[str],
    *,
    chunk_size: int = 4 * 1024 * 1024,
    env: Optional[Mapping[str, str]] = None,
    cwd: Optional[str] = None,
    timeout: Optional[float] = None,
) -> Any:
    fn = getattr(runtime, "stream_cmd", None)
    if callable(fn):
        return fn(cmd, chunk_size=chunk_size, env=env, cwd=cwd, timeout=timeout)
    return _SubprocessCmdStream(cmd, chunk_size=chunk_size, env=env, cwd=cwd, timeout=timeout)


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
