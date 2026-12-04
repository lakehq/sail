# SPDX-License-Identifier: Apache-2.0

import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import grpc
import pyspark.sql.connect.functions as F  # noqa: N812
import pytest
from pyspark.errors import PySparkException
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import proto as pb
from pyspark.sql.types import Row

from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.common import is_jvm_spark


@pytest.fixture(scope="module")
def fail():
    @F.udf("long")
    def _fail(_value):
        msg = "expected failure"
        raise RuntimeError(msg)

    return _fail


@pytest.mark.spark(skip_if_jvm=True, reason="Tests Sail execution error handling without reattachment")
@pytest.mark.spark(cross_version=True)
def test_execution_error_without_reattachment(remote, fail):
    """Error handling for reattachable execution (the default) is exercised frequently in other tests.
    This test ensures that the error can still be propagated for (non-default) non-reattachable execution.
    """
    with spark_session_factory(remote) as sessions:
        spark = sessions.create()
        spark._client.disable_reattachable_execute()  # noqa: SLF001
        with pytest.raises(SparkConnectGrpcException, match="expected failure"):
            spark.range(1).select(fail("id")).write.format("noop").mode("overwrite").save()
        with pytest.raises(SparkConnectGrpcException, match="expected failure"):
            spark.range(1).select(fail("id")).collect()


@pytest.fixture
def raw_execution(spark):
    client = spark.client
    stub = client._stub  # noqa: SLF001
    request = client._execute_plan_request_with_metadata()  # noqa: SLF001
    request.operation_id = str(uuid.uuid4())
    request.request_options.add().reattach_options.reattachable = True
    metadata = client._builder.metadata()  # noqa: SLF001
    try:
        yield stub, request, metadata
    finally:
        stub.ReleaseExecute(
            pb.ReleaseExecuteRequest(
                session_id=request.session_id,
                user_context=request.user_context,
                operation_id=request.operation_id,
                release_all=pb.ReleaseExecuteRequest.ReleaseAll(),
            ),
            metadata=metadata,
        )


@pytest.mark.parametrize("plan_kind", ["sql_query", "sql_command", "relation"])
def test_completed_execution_responses_can_be_replayed(spark, raw_execution, plan_kind):
    stub, request, metadata = raw_execution
    view = f"replay_{uuid.uuid4().hex}"
    if plan_kind == "sql_query":
        request.plan.command.sql_command.sql = "SELECT 1 AS value"
    elif plan_kind == "sql_command":
        request.plan.command.sql_command.sql = f"CREATE TEMPORARY VIEW {view} AS SELECT 1 AS value"
    else:
        request.plan.root.range.CopyFrom(pb.Range(start=0, end=3, step=1, num_partitions=1))
    reattach = pb.ReattachExecuteRequest(
        session_id=request.session_id,
        user_context=request.user_context,
        operation_id=request.operation_id,
    )
    try:
        responses = list(stub.ExecutePlan(request, metadata=metadata))
        assert responses[-1].HasField("result_complete")
        assert len({response.response_id for response in responses}) == len(responses)
        assert all(response.session_id == request.session_id for response in responses)
        assert all(response.operation_id == request.operation_id for response in responses)
        if plan_kind.startswith("sql_"):
            assert any(response.HasField("sql_command_result") for response in responses)
        else:
            assert any(response.HasField("arrow_batch") for response in responses)

        # A completed operation retains both the payloads and their response IDs.
        assert list(stub.ReattachExecute(reattach, metadata=metadata)) == responses
        assert list(stub.ReattachExecute(reattach, metadata=metadata)) == responses

        stub.ReleaseExecute(
            pb.ReleaseExecuteRequest(
                session_id=request.session_id,
                user_context=request.user_context,
                operation_id=request.operation_id,
                release_until=pb.ReleaseExecuteRequest.ReleaseUntil(response_id=responses[0].response_id),
            ),
            metadata=metadata,
        )
        reattach.last_response_id = responses[0].response_id
        assert list(stub.ReattachExecute(reattach, metadata=metadata)) == responses[1:]
        assert list(stub.ReattachExecute(reattach, metadata=metadata)) == responses[1:]
        reattach.last_response_id = responses[-1].response_id
        assert list(stub.ReattachExecute(reattach, metadata=metadata)) == []

        # Replaying a command must not execute its side effects again.
        if plan_kind == "sql_command":
            assert spark.table(view).collect() == [Row(value=1)]
        stub.ReleaseExecute(
            pb.ReleaseExecuteRequest(
                session_id=request.session_id,
                user_context=request.user_context,
                operation_id=request.operation_id,
                release_all=pb.ReleaseExecuteRequest.ReleaseAll(),
            ),
            metadata=metadata,
        )
        with pytest.raises(grpc.RpcError):
            list(stub.ReattachExecute(reattach, metadata=metadata))
    finally:
        if plan_kind == "sql_command":
            spark.sql(f"DROP VIEW IF EXISTS {view}")


def test_sql_query_recovers_when_completion_response_is_lost(spark, monkeypatch):
    stub = spark.client._stub  # noqa: SLF001
    execute_plan = stub.ExecutePlan
    dropped = []

    def execute_without_sql_completion(request, **kwargs):
        responses = execute_plan(request, **kwargs)
        if not (request.plan.HasField("command") and request.plan.command.HasField("sql_command")):
            return responses

        def without_completion():
            try:
                for response in responses:
                    if response.HasField("result_complete"):
                        dropped.append(response.response_id)
                        return
                    yield response
            finally:
                responses.cancel()

        return without_completion()

    monkeypatch.setattr(stub, "ExecutePlan", execute_without_sql_completion)
    rows = spark.sql(
        "SELECT COUNT(DISTINCT *) AS n FROM VALUES (1, 1.0, 'a'), (2, 2.0, 'b'), (1, 1.0, 'a') AS t(a, b, c)"
    ).collect()
    assert rows == [Row(n=2)]
    assert len(dropped) == 1


def test_sql_query_without_reattachment_has_no_completion_response(raw_execution):
    stub, request, metadata = raw_execution
    request.request_options.clear()
    request.plan.command.sql_command.sql = "SELECT 1 AS value"
    responses = list(stub.ExecutePlan(request, metadata=metadata))
    assert any(response.HasField("sql_command_result") for response in responses)
    assert not any(response.HasField("result_complete") for response in responses)


@pytest.mark.skipif(is_jvm_spark(), reason="JVM Spark local mode holds the task slot after interruption")
@pytest.mark.parametrize("reattachable", [True, False])
def test_interrupt_all_tag_and_operation_raise_operation_canceled(remote, tmp_path, reattachable):
    @F.udf("long")
    def slow_row(v):
        import time

        time.sleep(0.25)
        return v

    with spark_session_factory(remote) as sessions:
        s = sessions.create()
        if not reattachable:
            s._client.disable_reattachable_execute()  # noqa: SLF001

        # 1. `interruptAll()` on an in-flight Parquet write raises `OPERATION_CANCELED`
        #    and leaves zero committed files or `_SUCCESS`.
        out_dir = tmp_path / f"aborted_write_{reattachable}"
        with ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(
                lambda: s.range(0, 80, 1, 2).select(slow_row("id").alias("id")).write.parquet(str(out_dir))
            )
            interrupted = []
            deadline = time.monotonic() + 15
            while not interrupted and time.monotonic() < deadline:
                time.sleep(0.05)
                interrupted = s.interruptAll()
            assert len(interrupted) == 1
            assert s.interruptAll() == []
            with pytest.raises(PySparkException, match="OPERATION_CANCELED") as exc_info:
                fut.result(timeout=15)
            err = exc_info.value
            cond = err.getCondition() if hasattr(err, "getCondition") else err.getErrorClass()
            assert cond == "OPERATION_CANCELED"
        if out_dir.exists():
            leftover = [p.name for p in out_dir.rglob("*") if p.is_file() and not p.name.startswith("_staged-")]
            assert leftover == []

        # 2. `interruptTag(tag)` cancels only tagged operations and returns `[]` on repeat.
        tag = f"tag-{uuid.uuid4().hex[:8]}"
        with ThreadPoolExecutor(max_workers=1) as pool:

            def run_tagged():
                s.addTag(tag)
                try:
                    return s.range(0, 80, 1, 2).select(slow_row("id").alias("id")).collect()
                finally:
                    s.clearTags()

            fut_tag = pool.submit(run_tagged)
            interrupted_tag = []
            deadline = time.monotonic() + 15
            while not interrupted_tag and time.monotonic() < deadline:
                time.sleep(0.05)
                interrupted_tag = s.interruptTag("non-matching-tag")
                if not interrupted_tag:
                    interrupted_tag = s.interruptTag(tag)
            assert len(interrupted_tag) == 1
            assert s.interruptTag(tag) == []
            with pytest.raises(PySparkException, match="OPERATION_CANCELED") as exc_info:
                fut_tag.result(timeout=15)
            err = exc_info.value
            cond = err.getCondition() if hasattr(err, "getCondition") else err.getErrorClass()
            assert cond == "OPERATION_CANCELED"


def test_single_threaded_interrupt_operation_before_consuming_stream_never_deadlocks(raw_execution):
    stub, request, metadata = raw_execution
    request.plan.root.range.CopyFrom(pb.Range(start=0, end=100_000, step=1, num_partitions=2))

    # Start `ExecutePlan` without reading the initial `Schema` message from the stream,
    # then interrupt by `operation_id` on the same thread before draining `responses`.
    responses = stub.ExecutePlan(request, metadata=metadata)
    time.sleep(0.05)
    interrupt_resp = stub.Interrupt(
        pb.InterruptRequest(
            session_id=request.session_id,
            user_context=request.user_context,
            interrupt_type=pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID,
            operation_id=request.operation_id,
        ),
        metadata=metadata,
        timeout=10,
    )
    if interrupt_resp.interrupted_ids:
        assert list(interrupt_resp.interrupted_ids) == [request.operation_id]
        with pytest.raises(grpc.RpcError, match="OPERATION_CANCELED"):
            list(responses)
        dup_resp = stub.Interrupt(
            pb.InterruptRequest(
                session_id=request.session_id,
                user_context=request.user_context,
                interrupt_type=pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID,
                operation_id=request.operation_id,
            ),
            metadata=metadata,
            timeout=10,
        )
        assert list(dup_resp.interrupted_ids) == []
    else:
        assert list(responses)[-1].HasField("result_complete")
