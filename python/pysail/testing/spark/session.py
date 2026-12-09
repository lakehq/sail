# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import contextlib
import os
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest
from pyspark.sql import SparkSession

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping


@dataclass(frozen=True)
class _ServerHandle:
    remote: str


class _SparkSessionFactory:
    def __init__(self, remote: str) -> None:
        self._remote = remote
        self._sessions: list[SparkSession] = []

    def create(self) -> SparkSession:
        app = f"test-{uuid.uuid4().hex}"
        builder = SparkSession.builder.appName(app).remote(self._remote)
        # PySpark 4.1 removed `local` connection-string support from `.create()`
        # (raises UNSUPPORTED_LOCAL_CONNECTION_STRING), but `.getOrCreate()` still
        # boots a local JVM-backed Spark Connect server. Use it so feature tests can
        # run against real Spark via `SPARK_REMOTE="local"`.
        session = builder.getOrCreate() if self._remote.startswith("local") else builder.create()
        configure_spark_session(session)
        patch_spark_connect_session(session)
        self._sessions.append(session)
        return session

    def stop(self) -> None:
        for session in self._sessions:
            # Best-effort cleanup: ignore errors while stopping Spark sessions during test teardown.
            with contextlib.suppress(Exception):
                session.stop()


@contextlib.contextmanager
def spark_connect_server(envs: Mapping[str, str] | None = None) -> Iterator[_ServerHandle]:
    """Create a Spark Connect server unless `SPARK_REMOTE` already points to one."""
    from pysail.spark import SparkConnectServer  # noqa: PLC0415

    if remote := os.environ.get("SPARK_REMOTE"):
        if envs is not None:
            pytest.skip("the server from `SPARK_REMOTE` may not be compatible with the custom environment variables")
        yield _ServerHandle(remote=remote)
        return

    envs = envs or {}
    with pytest.MonkeyPatch.context() as mp:
        for key, value in envs.items():
            mp.setenv(key, value)

        server = SparkConnectServer("127.0.0.1", 0)
        server.start(background=True)
        _, port = server.listening_address
        try:
            yield _ServerHandle(remote=f"sc://localhost:{port}")
        finally:
            server.stop()


@contextlib.contextmanager
def spark_session_factory(remote: str) -> Iterator[_SparkSessionFactory]:
    """Create Spark sessions connected to the given Spark Connect remote."""
    sessions = _SparkSessionFactory(remote)
    try:
        yield sessions
    finally:
        sessions.stop()


def configure_spark_session(session: SparkSession) -> None:
    # Set the Spark session time zone to UTC by default.
    # Some test data (e.g. TPC-DS data) may generate timestamps that is invalid
    # in some local time zones. This would result in `pytz.exceptions.NonExistentTimeError`
    # when converting such timestamps from the local time zone to UTC.
    session.conf.set("spark.sql.session.timeZone", "UTC")
    # Pin ANSI mode so plan snapshots are stable across PySpark 3.x and 4.x test environments.
    session.conf.set("spark.sql.ansi.enabled", "true")
    # Enable Arrow to avoid data type errors when creating Spark DataFrame from Pandas.
    session.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")


def _patch_reattach_shutdown() -> None:
    """Work around a PySpark 4.0.x race in `ExecutePlanResponseReattachableIterator.shutdown()`.

    In PySpark 4.0.x, `shutdown()` invokes `thread_pool.shutdown()` before clearing
    `_release_thread_pool_instance = None` (fixed upstream in apache/spark@d2cc1075).
    If `shutdown()` is triggered from one of the pool's own worker threads (for example via
    `SparkSession.__del__` during GC), `thread_pool.shutdown()` sets `_shutdown = True` and
    raises `RuntimeError: cannot join current thread`, leaving `_release_thread_pool_instance`
    permanently pointing to a shut-down executor.
    """
    from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator  # noqa: PLC0415

    if not hasattr(ExecutePlanResponseReattachableIterator, "_release_thread_pool_instance"):
        return
    if getattr(ExecutePlanResponseReattachableIterator, "_pysail_shutdown_patched", False):
        return

    def shutdown(cls) -> None:
        with cls._lock:
            thread_pool = cls._release_thread_pool_instance
            if thread_pool is not None:
                cls._release_thread_pool_instance = None
                thread_pool.shutdown()

    ExecutePlanResponseReattachableIterator.shutdown = classmethod(shutdown)  # type: ignore[method-assign]
    ExecutePlanResponseReattachableIterator._pysail_shutdown_patched = True  # type: ignore[attr-defined]  # noqa: SLF001


def patch_spark_connect_session(session: SparkSession) -> None:
    """Patch the Spark Connect session to avoid deadlock when closing the session."""
    _patch_reattach_shutdown()
    f = session._client.close  # noqa: SLF001

    def close():
        if session._client._closed:  # noqa: SLF001
            return None
        return f()

    session._client.close = close  # noqa: SLF001
