# SPDX-License-Identifier: Apache-2.0

"""Subprocess-isolated Sail Spark Connect server helper for development tests.

Sail caches the default AWS SDK configuration (``DEFAULT_AWS_CONFIG``) in a
process-global ``OnceCell`` in Rust. Starting a ``SparkConnectServer`` inside
the pytest process therefore leaks ambient or missing/invalid AWS credentials
across tests in the same runner. Launching Sail in a fresh child subprocess
keeps every server's AWS environment completely isolated.
"""

from __future__ import annotations

import contextlib
import os
import queue
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping
    from pathlib import Path

SailMode = Literal["local", "local-cluster"]

AWS_CREDENTIAL_ENV_VARS: tuple[str, ...] = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
)

AWS_ENV_VARS: tuple[str, ...] = (
    *AWS_CREDENTIAL_ENV_VARS,
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ALLOW_HTTP",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
    "AWS_EC2_METADATA_DISABLED",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
)

_PORT_PREFIX = "SAIL_PORT="

_SUBPROCESS_SERVER_SCRIPT = f"""
import signal
import sys

from pysail.spark import SparkConnectServer

server = SparkConnectServer("127.0.0.1", 0)
server.start(background=True)
_, port = server.listening_address
print(f"{_PORT_PREFIX}{{port}}", flush=True)
signal.signal(signal.SIGTERM, lambda *_args: sys.exit(0))
try:
    sys.stdin.read()
except (KeyboardInterrupt, SystemExit):
    pass
finally:
    server.stop()
"""


@dataclass(frozen=True)
class IsolatedServerHandle:
    """Connection handle for a subprocess-isolated Sail Spark Connect server."""

    remote: str
    port: int
    pid: int


def _read_server_port(process: subprocess.Popen[str], timeout: float) -> int:
    """Read the listening port emitted by the child server before ``timeout`` expires."""
    assert process.stdout is not None
    lines: queue.Queue[str | None] = queue.Queue()

    def _pump() -> None:
        assert process.stdout is not None
        try:
            for line in process.stdout:
                lines.put(line)
        finally:
            lines.put(None)

    reader = threading.Thread(target=_pump, daemon=True)
    reader.start()

    deadline = time.monotonic() + timeout
    captured: list[str] = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            msg = (
                f"Timed out after {timeout:.1f}s waiting for Sail server subprocess startup "
                f"(pid={process.pid}, stdout={captured!r})"
            )
            raise TimeoutError(msg)
        try:
            line = lines.get(timeout=remaining)
        except queue.Empty as error:
            msg = (
                f"Timed out after {timeout:.1f}s waiting for Sail server subprocess startup "
                f"(pid={process.pid}, stdout={captured!r})"
            )
            raise TimeoutError(msg) from error
        if line is None:
            returncode = process.poll()
            msg = (
                f"Sail server subprocess exited during startup "
                f"(pid={process.pid}, returncode={returncode}, stdout={captured!r})"
            )
            raise RuntimeError(msg)
        stripped = line.strip()
        if stripped.startswith(_PORT_PREFIX):
            return int(stripped.removeprefix(_PORT_PREFIX))
        if stripped:
            captured.append(stripped)


def _stop_process(process: subprocess.Popen[str], shutdown_timeout: float) -> None:
    """Shut down the child server cleanly via stdin EOF, escalating to SIGTERM/SIGKILL."""
    if process.stdin is not None:
        with contextlib.suppress(OSError):
            process.stdin.close()
    try:
        process.wait(timeout=shutdown_timeout)
    except subprocess.TimeoutExpired:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    finally:
        if process.stdout is not None:
            with contextlib.suppress(OSError):
                process.stdout.close()


@contextlib.contextmanager
def isolated_spark_connect_server(
    *,
    mode: SailMode = "local",
    envs: Mapping[str, str] | None = None,
    unset_envs: Iterable[str] = AWS_ENV_VARS,
    disable_aws_default_sources: bool = True,
    startup_timeout: float = 30.0,
    shutdown_timeout: float = 15.0,
    stderr_path: Path | None = None,
) -> Iterator[IsolatedServerHandle]:
    """Start a Sail Spark Connect server in an isolated child subprocess.

    By default, all ambient AWS environment variables are stripped and default
    AWS SDK credential/config file and EC2 IMDS lookups are disabled so each
    server runs with a clean ``DEFAULT_AWS_CONFIG`` state.
    """
    if os.environ.get("SPARK_REMOTE"):
        pytest.skip("the server from `SPARK_REMOTE` may not be compatible with the custom environment variables")

    if mode not in ("local", "local-cluster"):
        msg = f"Unsupported Sail mode: {mode!r}"
        raise ValueError(msg)

    strip_keys = set(unset_envs) | {"SPARK_REMOTE"}
    child_env = {key: value for key, value in os.environ.items() if key not in strip_keys}
    child_env["SAIL_MODE"] = mode
    if disable_aws_default_sources:
        child_env["AWS_EC2_METADATA_DISABLED"] = "true"
        child_env["AWS_SHARED_CREDENTIALS_FILE"] = "/nonexistent/credentials"
        child_env["AWS_CONFIG_FILE"] = "/nonexistent/config"
    if envs:
        child_env.update(envs)

    with (
        contextlib.ExitStack() as stack,
    ):
        stderr_file = stack.enter_context(stderr_path.open("w", encoding="utf-8")) if stderr_path is not None else None
        process = stack.enter_context(
            subprocess.Popen(
                [sys.executable, "-c", _SUBPROCESS_SERVER_SCRIPT],
                env=child_env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=stderr_file,
                text=True,
            )
        )
        try:
            port = _read_server_port(process, timeout=startup_timeout)
            yield IsolatedServerHandle(remote=f"sc://localhost:{port}", port=port, pid=process.pid)
        finally:
            _stop_process(process, shutdown_timeout=shutdown_timeout)
