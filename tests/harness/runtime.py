# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""In-memory fake runtime adapter for testing v2 collectors at the main(argv, runtime) seam."""

import json
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Union


@dataclass(frozen=True)
class CmdResult:
    """Result returned by runtime.run_cmd."""

    returncode: int = 0
    stdout: str = ""
    stderr: str = ""


@dataclass(frozen=True)
class HttpResponse:
    """Response returned by runtime.http_request."""

    status: int = 200
    body: bytes = b""
    headers: Dict[str, str] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


@dataclass(frozen=True)
class CmdCall:
    """Recorded invocation of runtime.run_cmd."""

    cmd: Sequence[str]
    input: Optional[str] = None
    env: Optional[Mapping[str, str]] = None
    cwd: Optional[str] = None
    timeout: Optional[float] = None


@dataclass(frozen=True)
class StreamCmdCall:
    """Recorded invocation of runtime.stream_cmd."""

    cmd: Sequence[str]
    chunk_size: int = 4 * 1024 * 1024
    env: Optional[Mapping[str, str]] = None
    cwd: Optional[str] = None
    timeout: Optional[float] = None


class CmdStream:
    """Streaming binary stdout wrapper returned by runtime.stream_cmd."""

    def __init__(
        self,
        chunks: Iterable[bytes],
        *,
        returncode: int = 0,
        stderr: str = "",
    ) -> None:
        self._chunks: Iterator[bytes] = iter(chunks)
        self._final_returncode = int(returncode)
        self._final_stderr = str(stderr)
        self.returncode: Optional[int] = None
        self.stderr: str = ""
        self._closed = False

    def __iter__(self) -> "CmdStream":
        return self

    def __next__(self) -> bytes:
        if self._closed:
            raise StopIteration
        try:
            return next(self._chunks)
        except StopIteration:
            self.close()
            raise

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.returncode = self._final_returncode
            self.stderr = self._final_stderr

    def __enter__(self) -> "CmdStream":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


@dataclass(frozen=True)
class HttpCall:
    """Recorded invocation of runtime.http_request."""

    method: str
    url: str
    headers: Optional[Mapping[str, str]] = None
    body: Optional[bytes] = None
    timeout: Optional[float] = None


CmdHandler = Callable[..., CmdResult]
StreamCmdHandler = Callable[..., CmdStream]
HttpHandler = Callable[..., HttpResponse]


class FakeRuntime:
    """Deterministic in-memory runtime adapter satisfying the collector runtime contract.

    Capabilities provided to collector `main(argv, runtime)`:
    - `run_cmd(cmd, *, input=None, env=None, cwd=None, timeout=None) -> CmdResult`
    - `stream_cmd(cmd, *, chunk_size=..., env=None, cwd=None, timeout=None) -> CmdStream`
    - `http_request(method, url, *, headers=None, body=None, timeout=None) -> HttpResponse`
    - `now() -> float`, `utc_now() -> datetime`, `sleep(seconds: float) -> None`
    - `is_tty() -> bool`, `prompt(message: str) -> str`, `prompt_secret(message: str) -> str`
    - `read_stdin() -> str`
    - `env: Dict[str, str]`, `getenv(key: str, default=None) -> Optional[str]`
    - `disk_free(path: str) -> int`
    """

    def __init__(
        self,
        *,
        cmd_handler: Optional[CmdHandler] = None,
        cmd_responses: Optional[Iterable[CmdResult]] = None,
        stream_cmd_handler: Optional[StreamCmdHandler] = None,
        stream_cmd_responses: Optional[Iterable[CmdStream]] = None,
        http_handler: Optional[HttpHandler] = None,
        http_responses: Optional[Iterable[HttpResponse]] = None,
        now_epoch: float = 1700000000.0,
        tty: bool = False,
        prompt_responses: Optional[Iterable[str]] = None,
        secret_prompt_responses: Optional[Iterable[str]] = None,
        stdin_text: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        disk_free_bytes: Union[int, Callable[[str], int]] = 10 * 1024 * 1024 * 1024,
    ) -> None:
        self._cmd_handler = cmd_handler
        self._cmd_queue: List[CmdResult] = list(cmd_responses) if cmd_responses else []
        self._stream_cmd_handler = stream_cmd_handler
        self._stream_cmd_queue: List[CmdStream] = (
            list(stream_cmd_responses) if stream_cmd_responses else []
        )
        self._http_handler = http_handler
        self._http_queue: List[HttpResponse] = list(http_responses) if http_responses else []
        self._now_epoch = float(now_epoch)
        self._tty = bool(tty)
        self._prompt_queue: List[str] = list(prompt_responses) if prompt_responses else []
        self._secret_prompt_queue: List[str] = (
            list(secret_prompt_responses) if secret_prompt_responses else []
        )
        self._stdin_text = stdin_text
        self.env: Dict[str, str] = dict(env) if env else {}
        self._disk_free = disk_free_bytes

        self.cmd_calls: List[CmdCall] = []
        self.stream_cmd_calls: List[StreamCmdCall] = []
        self.http_calls: List[HttpCall] = []
        self.sleep_calls: List[float] = []
        self.prompts: List[str] = []
        self.secret_prompts: List[str] = []

    def run_cmd(
        self,
        cmd: Sequence[str],
        *,
        input: Optional[str] = None,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdResult:
        cmd_tuple = tuple(cmd)
        self.cmd_calls.append(CmdCall(cmd=cmd_tuple, input=input, env=env, cwd=cwd, timeout=timeout))
        if self._cmd_handler is not None:
            return self._cmd_handler(cmd_tuple, input=input, env=env, cwd=cwd, timeout=timeout)
        if self._cmd_queue:
            return self._cmd_queue.pop(0)
        raise AssertionError(f"Unexpected run_cmd call with no handler/response queued: {cmd_tuple!r}")

    def stream_cmd(
        self,
        cmd: Sequence[str],
        *,
        chunk_size: int = 4 * 1024 * 1024,
        env: Optional[Mapping[str, str]] = None,
        cwd: Optional[str] = None,
        timeout: Optional[float] = None,
    ) -> CmdStream:
        cmd_tuple = tuple(cmd)
        self.stream_cmd_calls.append(
            StreamCmdCall(cmd=cmd_tuple, chunk_size=chunk_size, env=env, cwd=cwd, timeout=timeout)
        )
        if self._stream_cmd_handler is not None:
            return self._stream_cmd_handler(
                cmd_tuple, chunk_size=chunk_size, env=env, cwd=cwd, timeout=timeout
            )
        if self._stream_cmd_queue:
            return self._stream_cmd_queue.pop(0)
        raise AssertionError(
            f"Unexpected stream_cmd call with no handler/response queued: {cmd_tuple!r}"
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
        self.http_calls.append(
            HttpCall(method=method, url=url, headers=headers, body=body, timeout=timeout)
        )
        if self._http_handler is not None:
            return self._http_handler(method, url, headers=headers, body=body, timeout=timeout)
        if self._http_queue:
            return self._http_queue.pop(0)
        raise AssertionError(
            f"Unexpected http_request call with no handler/response queued: {method} {url}"
        )

    def now(self) -> float:
        return self._now_epoch

    def utc_now(self) -> datetime:
        return datetime.fromtimestamp(self._now_epoch, tz=timezone.utc)

    def sleep(self, seconds: float) -> None:
        self.sleep_calls.append(float(seconds))
        self._now_epoch += float(seconds)

    def is_tty(self) -> bool:
        return self._tty

    def prompt(self, message: str = "") -> str:
        self.prompts.append(message)
        if self._prompt_queue:
            return self._prompt_queue.pop(0)
        raise EOFError(f"No prompt response queued for: {message!r}")

    def prompt_secret(self, message: str = "") -> str:
        self.secret_prompts.append(message)
        if self._secret_prompt_queue:
            return self._secret_prompt_queue.pop(0)
        raise EOFError(f"No secret prompt response queued for: {message!r}")

    def read_stdin(self) -> str:
        if self._stdin_text is not None:
            return self._stdin_text
        return sys.stdin.read()

    def getenv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        return self.env.get(key, default)

    def disk_free(self, path: str) -> int:
        if callable(self._disk_free):
            return int(self._disk_free(path))
        return int(self._disk_free)
