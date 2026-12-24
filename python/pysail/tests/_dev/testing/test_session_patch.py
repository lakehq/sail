# SPDX-License-Identifier: Apache-2.0

from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator

from pysail.testing.spark.session import _patch_reattach_shutdown, patch_spark_connect_session


def test_patch_spark_connect_session_makes_close_idempotent():
    calls = 0

    class FakeClient:
        def __init__(self) -> None:
            self._closed = False

        def close(self) -> None:
            nonlocal calls
            calls += 1
            self._closed = True

    session = SimpleNamespace(_client=FakeClient())
    patch_spark_connect_session(session)  # type: ignore[arg-type]

    session._client.close()  # noqa: SLF001
    session._client.close()  # noqa: SLF001
    assert calls == 1


def test_patch_reattach_shutdown_clears_pool_before_joining(monkeypatch):
    if not hasattr(ExecutePlanResponseReattachableIterator, "_release_thread_pool_instance"):
        pytest.skip("PySpark version does not use _release_thread_pool_instance")

    # Simulate the PySpark 4.0.x bug where `shutdown()` clears `_release_thread_pool_instance`
    # only after `thread_pool.shutdown()` returns.
    def buggy_shutdown(cls) -> None:
        with cls._lock:
            if cls._release_thread_pool_instance is not None:
                cls._release_thread_pool_instance.shutdown()
                cls._release_thread_pool_instance = None

    monkeypatch.setattr(ExecutePlanResponseReattachableIterator, "shutdown", classmethod(buggy_shutdown))
    monkeypatch.delattr(ExecutePlanResponseReattachableIterator, "_pysail_shutdown_patched", raising=False)

    _patch_reattach_shutdown()

    pool = ThreadPoolExecutor(max_workers=1)
    ExecutePlanResponseReattachableIterator._release_thread_pool_instance = pool  # noqa: SLF001
    try:
        # Calling shutdown() from one of the pool's own worker threads raises
        # `RuntimeError: cannot join current thread` inside `ThreadPoolExecutor.shutdown()`.
        # The patched shutdown must clear `_release_thread_pool_instance` first so subsequent
        # queries allocate a fresh pool instead of submitting to the shut-down executor.
        with pytest.raises(RuntimeError, match="cannot join current thread"):
            pool.submit(ExecutePlanResponseReattachableIterator.shutdown).result()

        assert ExecutePlanResponseReattachableIterator._release_thread_pool_instance is None  # noqa: SLF001
    finally:
        ExecutePlanResponseReattachableIterator._release_thread_pool_instance = None  # noqa: SLF001
        pool.shutdown(wait=True)
