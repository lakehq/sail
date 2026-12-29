# SPDX-License-Identifier: Apache-2.0

import contextlib
import json
import os
import time
import uuid

import grpc
import pyspark.sql.connect.functions as F  # noqa: N812
import pytest
from google.rpc.error_details_pb2 import ErrorInfo
from grpc_status import rpc_status
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import proto as pb
from pyspark.sql.types import Row

from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory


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
    with _raw_execution(spark) as execution:
        yield execution


@contextlib.contextmanager
def _raw_execution(spark):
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


def _assert_reattach_error(stub, request, metadata, condition, handle, sql_state):
    with pytest.raises(grpc.RpcError) as exc:
        list(stub.ReattachExecute(request, metadata=metadata))
    assert exc.value.code() == grpc.StatusCode.INTERNAL
    status = rpc_status.from_call(exc.value)
    # PySpark checks the status message to decide whether it can retry ExecutePlan.
    assert status.message.startswith(f"[{condition}]")
    info = ErrorInfo()
    assert status.details[0].Unpack(info)
    assert info.reason == "org.apache.spark.SparkSQLException"
    assert info.metadata["errorClass"] == condition
    assert json.loads(info.metadata["messageParameters"]) == {"handle": handle}
    assert info.metadata["sqlState"] == sql_state


def test_reattach_does_not_create_a_missing_session(raw_execution):
    stub, request, metadata = raw_execution
    reattach = pb.ReattachExecuteRequest(
        session_id=str(uuid.uuid4()),
        user_context=request.user_context,
        operation_id=request.operation_id,
    )
    # A second attempt must still see a missing session, even with a previously observed server ID.
    _assert_reattach_error(stub, reattach, metadata, "INVALID_HANDLE.SESSION_NOT_FOUND", reattach.session_id, "08003")
    if hasattr(reattach, "client_observed_server_side_session_id"):
        reattach.client_observed_server_side_session_id = str(uuid.uuid4())
    _assert_reattach_error(stub, reattach, metadata, "INVALID_HANDLE.SESSION_NOT_FOUND", reattach.session_id, "08003")


def test_reattach_unknown_operation(raw_execution):
    stub, request, metadata = raw_execution
    reattach = pb.ReattachExecuteRequest(
        session_id=request.session_id,
        user_context=request.user_context,
        operation_id=request.operation_id,
    )
    _assert_reattach_error(
        stub, reattach, metadata, "INVALID_HANDLE.OPERATION_NOT_FOUND", request.operation_id, "HY000"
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
        _assert_reattach_error(
            stub, reattach, metadata, "INVALID_HANDLE.OPERATION_NOT_FOUND", request.operation_id, "HY000"
        )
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


def test_non_reattachable_execution_is_removed_after_completion(spark, raw_execution):
    stub, request, metadata = raw_execution
    request.request_options.clear()
    request.plan.root.range.CopyFrom(pb.Range(start=0, end=3, step=1, num_partitions=1))
    responses = list(stub.ExecutePlan(request, metadata=metadata))
    assert any(response.HasField("arrow_batch") for response in responses)
    assert spark.interruptOperation(request.operation_id) == []


def _wait_for_executor_metrics(spark, detached, buffered):
    expected = {
        "spark.active_executors": 0,
        "spark.detached_executors": detached,
        "spark.executor_buffer_bytes": buffered,
    }
    deadline = time.monotonic() + 20
    while True:
        rows = spark.sql("""
            SELECT name, max_by(to_json(value), timestamp) AS sample
            FROM system.telemetry.metrics
            WHERE name LIKE 'spark.%'
            GROUP BY name
        """).collect()
        actual = {row.name: json.loads(row.sample)["count"] for row in rows if row.name in expected}
        if actual == expected or time.monotonic() >= deadline:
            assert actual == expected
            return
        time.sleep(0.2)


def test_executor_metrics_track_replay_and_release():
    # Telemetry is initialized once per process. Isolate the server and its operation counts.
    envs = {
        "SAIL_TELEMETRY__EXPORTER__SYSTEM__SIGNALS": '["metrics"]',
        "SAIL_TELEMETRY__METRICS_EXPORT_INTERVAL_SECS": "1",
    }
    with (
        isolated_spark_connect_server(mode=os.environ.get("SAIL_MODE", "local"), envs=envs) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        # Reading metrics must not add replay buffers of its own.
        spark.client.disable_reattachable_execute()
        with _raw_execution(spark) as (stub, request, metadata):
            request.plan.root.range.CopyFrom(pb.Range(start=0, end=3, step=1, num_partitions=1))
            responses = list(stub.ExecutePlan(request, metadata=metadata))
            assert responses[-1].HasField("result_complete")
            size = sum(r.schema.ByteSize() + r.arrow_batch.ByteSize() for r in responses)
            assert size > 0
            _wait_for_executor_metrics(spark, detached=1, buffered=size)

            reattach = pb.ReattachExecuteRequest(
                session_id=request.session_id,
                user_context=request.user_context,
                operation_id=request.operation_id,
                last_response_id=responses[-2].response_id,
            )
            assert list(stub.ReattachExecute(reattach, metadata=metadata)) == responses[-1:]
            _wait_for_executor_metrics(spark, detached=1, buffered=0)
        _wait_for_executor_metrics(spark, detached=0, buffered=0)
