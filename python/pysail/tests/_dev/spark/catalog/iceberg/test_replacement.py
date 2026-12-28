# SPDX-License-Identifier: Apache-2.0
# SPDX-FileComment: Credit: https://github.com/apache/iceberg/blob/2234c549de60ae6bb9cf6f319dff0f6f94df76e3/core/src/test/java/org/apache/iceberg/TestReplaceTransaction.java

# ruff: noqa: S608
"""REST replacement transactions through public SQL and DataFrame APIs."""

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from http import HTTPStatus

import pytest
from pyspark.errors import AnalysisException, PySparkException, SparkRuntimeException

from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.iceberg import test_commit
from pysail.tests._dev.spark.catalog.iceberg.test_commit import (
    NAMESPACE,
    _assert_uuid_metadata_location,
    _current_schema_field_names,
    _current_snapshot,
    _load_table,
    _s3_object_keys,
)

commit_gate_proxy = test_commit.commit_gate_proxy
gated_remote = test_commit.gated_remote
namespace = test_commit.namespace
SERVER_FIELD_ID_OFFSET = 100


@pytest.mark.parametrize("property_name", ["write.format.default", "write.delete.format.default"])
@pytest.mark.parametrize("origin", ["absent_request", "absent_server", "existing_request"])
def test_rest_replacement_rejects_non_parquet_properties(
    spark, iceberg_rest_endpoint, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy, property_name, origin
):
    import json

    _, gate = commit_gate_proxy
    table = f"replacement_format_{origin}_{property_name.replace('.', '_')}"
    name = f"{NAMESPACE}.{table}"
    before = None
    if origin == "existing_request":
        spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS a")
        before = _load_table(iceberg_rest_endpoint, table)
    locations = []

    def transform(method, path, body, response):
        if method == "POST" and path.endswith("/tables") and json.loads(body).get("stage-create"):
            locations.append(response["metadata"]["location"])
            if origin == "absent_server":
                response["metadata"]["properties"][property_name] = "orc"
        return response

    gate.response_transform = transform
    gate.arm(NAMESPACE, table, snapshot_only=False)
    gate.release.set()
    requested_format = "parquet" if origin == "absent_server" else "orc"
    with (
        spark_session_factory(gated_remote) as sessions,
        pytest.raises(PySparkException, match="only parquet is supported"),
    ):
        sessions.create().sql(
            f"CREATE OR REPLACE TABLE {name} USING iceberg "
            f"TBLPROPERTIES ('{property_name}'='{requested_format}') AS SELECT 7 AS a"
        ).collect()
    assert gate.request_count == 0
    if before:
        assert _load_table(iceberg_rest_endpoint, table) == before
        assert spark.table(name).collect() == [(1,)]
    else:
        assert not spark.catalog.tableExists(name)
        for location in locations:
            assert not _s3_object_keys(seaweedfs_host_endpoint, location)


@pytest.mark.parametrize("registered", [True, False])
@pytest.mark.parametrize("set_default", [True, False])
def test_rest_replacement_uses_registered_partition_spec_during_concurrent_update(
    spark, iceberg_rest_endpoint, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy, set_default, registered
):
    import requests
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import read_manifest_list

    _, gate = commit_gate_proxy
    table = f"replacement_layout_partition_spec_{int(set_default)}_{int(registered)}"
    name = f"{NAMESPACE}.{table}"
    spark.sql(
        f"CREATE TABLE {name} (a INT, b INT) USING iceberg PARTITIONED BY (a, b) TBLPROPERTIES ('format-version'='2')"
    )
    spark.sql(f"INSERT INTO {name} VALUES (1, 10)")
    before = _load_table(iceberg_rest_endpoint, table)
    base = before["metadata"]
    spec = next(spec for spec in base["partition-specs"] if spec["spec-id"] == base["default-spec-id"])
    source = "SELECT * FROM VALUES (7, 70), (8, 80) AS t(a, b)"
    replace = f"REPLACE TABLE {name} USING iceberg PARTITIONED BY (a) AS {source}"

    def add_spec(column, spec_id):
        fields = [field for field in spec["fields"] if field["name"] == column]
        return {"action": "add-spec", "spec": {"spec-id": spec_id, "fields": fields}}

    endpoint = f"{iceberg_rest_endpoint}/v1/namespaces/{NAMESPACE}/tables/{table}"
    requirements = [{"type": "assert-table-uuid", "uuid": base["table-uuid"]}]
    if registered:
        requests.post(
            endpoint, json={"requirements": requirements, "updates": [add_spec("a", 1)]}, timeout=30
        ).raise_for_status()
    concurrent_id = 2 if registered else 1
    updates = [add_spec("b", concurrent_id)]
    if set_default:
        updates.append({"action": "set-default-spec", "spec-id": -1})
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()

        future = executor.submit(lambda: writer.sql(replace).collect())
        try:
            if not gate.arrived.wait(30):
                if future.done():
                    future.result()
                pytest.fail("Replacement did not reach the commit gate")
            requests.post(
                endpoint, json={"requirements": requirements, "updates": updates}, timeout=30
            ).raise_for_status()
            concurrent = _load_table(iceberg_rest_endpoint, table)
            for key in [
                "table-uuid",
                "current-schema-id",
                "last-column-id",
                "last-partition-id",
                "refs",
                "last-sequence-number",
            ]:
                assert concurrent["metadata"][key] == base[key]
            assert base["default-spec-id"] == 0
            assert concurrent["metadata"]["default-spec-id"] == (concurrent_id if set_default else 0)
        finally:
            gate.release.set()
        if set_default:
            with pytest.raises(AnalysisException, match="replan"):
                future.result(timeout=30)
        else:
            future.result(timeout=30)
    assert gate.request_count == (1 if registered or set_default else 2)
    if set_default:
        assert gate.response_status == test_commit.HTTP_CONFLICT
        assert _load_table(iceberg_rest_endpoint, table) == concurrent
        assert spark.table(name).collect() == [(1, 10)]
    else:
        metadata = _load_table(iceberg_rest_endpoint, table)["metadata"]
        expected_id = 1 if registered else 2
        assert metadata["default-spec-id"] == expected_id
        file_io = PyArrowFileIO(
            {
                "s3.endpoint": seaweedfs_host_endpoint,
                "s3.access-key-id": "admin",
                "s3.secret-access-key": "password",
                "s3.region": "us-east-1",
            }
        )
        manifests = list(read_manifest_list(file_io.new_input(_current_snapshot(metadata)["manifest-list"])))
        assert {manifest.partition_spec_id for manifest in manifests} == {expected_id}
        assert spark.sql(f"SELECT a, b FROM {name} ORDER BY a").collect() == [(7, 70), (8, 80)]
        assert spark.sql(f"SELECT a, b FROM {name} WHERE b = 70").collect() == [(7, 70)]


@pytest.mark.parametrize(
    ("status", "error_type", "exception", "message"),
    [
        (HTTPStatus.BAD_REQUEST, "ValidationException", AnalysisException, "commit requires replanning"),
        (HTTPStatus.NOT_FOUND, "NoSuchTableException", AnalysisException, "commit requires replanning"),
        (HTTPStatus.SERVICE_UNAVAILABLE, "ServiceUnavailableException", SparkRuntimeException, "may have succeeded"),
    ],
)
def test_rest_replacement_layout_registration_error(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, status, error_type, exception, message
):
    _, gate = commit_gate_proxy
    table = f"replacement_layout_error_{int(status)}"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS a")
    before = _load_table(iceberg_rest_endpoint, table)
    gate.arm(NAMESPACE, table, update_action="add-spec")
    gate.apply_commit = False
    gate.response_fault = status
    gate.response_payload = {"error": {"code": int(status), "type": error_type, "message": "registration failed"}}
    gate.release.set()
    with spark_session_factory(gated_remote) as sessions, pytest.raises(exception, match=message):
        sessions.create().sql(f"REPLACE TABLE {name} USING iceberg PARTITIONED BY (a) AS SELECT 2 AS a").collect()
    assert gate.request_count == gate.table_posts == 1
    assert "add-snapshot" not in [update["action"] for update in gate.request["updates"]]
    assert _load_table(iceberg_rest_endpoint, table) == before


def test_rest_replacement_uses_server_sort_order_in_manifests(
    spark, iceberg_rest_endpoint, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy
):
    import requests
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.manifest import read_manifest_list

    _, gate = commit_gate_proxy
    table = "replacement_concurrent_sort_order"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} (`#0` INT, b INT) USING iceberg")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        source = sessions.create().sql("SELECT 2 AS `#0`, 20 AS b")
        future = executor.submit(
            lambda: source.write.format("iceberg").mode("overwrite").sortBy("#0").saveAsTable(name)
        )
        try:
            if not gate.arrived.wait(30):
                if future.done():
                    future.result()
                pytest.fail("Replacement did not reach layout registration")
            competing = {"source-id": 2, "transform": "identity", "direction": "asc", "null-order": "nulls-last"}
            requests.post(
                f"{iceberg_rest_endpoint}/v1/namespaces/{NAMESPACE}/tables/{table}",
                json={
                    "requirements": [],
                    "updates": [{"action": "add-sort-order", "sort-order": {"order-id": 1, "fields": [competing]}}],
                },
                timeout=30,
            ).raise_for_status()
        finally:
            gate.release.set()
        future.result(timeout=30)
    metadata = _load_table(iceberg_rest_endpoint, table)["metadata"]
    orders = {order["order-id"]: order["fields"] for order in metadata["sort-orders"]}
    assert orders[1] == [competing]
    assert metadata["default-sort-order-id"] == 2
    assert orders[2] == [{**competing, "source-id": 1}]
    io = PyArrowFileIO(
        {
            "s3.endpoint": seaweedfs_host_endpoint,
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
            "s3.region": "us-east-1",
        }
    )
    manifests = read_manifest_list(io.new_input(_current_snapshot(metadata)["manifest-list"]))
    assert {entry.data_file.sort_order_id for manifest in manifests for entry in manifest.fetch_manifest_entry(io)} == {
        2
    }


def test_rest_new_partition_spec_keeps_original_definition_until_snapshot_commit(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy
):
    _, gate = commit_gate_proxy
    table = "replacement_register_before_publication"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS a")
    before = _load_table(iceberg_rest_endpoint, table)["metadata"]
    gate.arm(NAMESPACE, table, update_action="add-snapshot")
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(
            lambda: writer.sql(
                f"REPLACE TABLE {name} USING iceberg PARTITIONED BY (part) AS SELECT 2 AS a, 'x' AS part"
            ).collect()
        )
        try:
            if not gate.arrived.wait(30):
                if future.done():
                    future.result()
                pytest.fail("Replacement did not reach snapshot publication")
            staged = _load_table(iceberg_rest_endpoint, table)["metadata"]
            for key in ["current-schema-id", "default-spec-id", "refs", "snapshots"]:
                assert staged[key] == before[key]
            assert spark.table(name).collect() == [(1,)]
            spark.sql(f"INSERT INTO {name} VALUES (3)").collect()
        finally:
            gate.release.set()
        with pytest.raises(AnalysisException, match="replan"):
            future.result(timeout=30)
    assert spark.sql(f"SELECT * FROM {name} ORDER BY a").collect() == [(1,), (3,)]
    after = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert after["current-schema-id"] == before["current-schema-id"]
    assert after["default-spec-id"] == before["default-spec-id"]


def test_rest_ctas_and_rtas_preserve_column_order_and_use_nullable_fields(spark, iceberg_rest_endpoint):
    table = "nullable_partitioned_query"
    name = f"{NAMESPACE}.{table}"
    query = "SELECT 7 AS id, named_struct('n', 4) AS nested, array(1) AS items, map('x', 2) AS pairs"
    for command in ["CREATE", "REPLACE"]:
        spark.sql(f"{command} TABLE {name} USING iceberg PARTITIONED BY (id) AS {query}").collect()
        result = spark.sql(f"SELECT * FROM {name}")
        assert result.columns == ["id", "nested", "items", "pairs"]
        assert result.collect()[0].id == 7
        metadata = _load_table(iceberg_rest_endpoint, table)["metadata"]
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        fields = schema["fields"]
        assert all(not field["required"] for field in fields)
        assert not fields[1]["type"]["fields"][0]["required"]
        assert not fields[2]["type"]["element-required"]
        assert not fields[3]["type"]["value-required"]


def _replace(spark, name, api, *, empty=False):
    source = spark.sql("SELECT CAST(7 AS BIGINT) AS replacement" + (" WHERE false" if empty else ""))
    if api == "sql":
        spark.sql(
            f"CREATE OR REPLACE TABLE {name} USING iceberg TBLPROPERTIES ('changed'='new') "
            "AS SELECT CAST(7 AS BIGINT) AS replacement" + (" WHERE false" if empty else "")
        ).collect()
    elif api == "save_table":
        source.write.format("iceberg").mode("overwrite").saveAsTable(name)
    else:
        getattr(source.writeTo(name).using("iceberg").tableProperty("changed", "new"), api)()


@pytest.mark.parametrize("api", ["sql", "save_table", "replace", "createOrReplace"])
@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_rest_replacement_lifecycle(
    spark, remote, iceberg_rest_endpoint, seaweedfs_host_endpoint, api, existing, empty
):
    table = f"replacement_{api.lower()}_{existing}_{empty}".lower()
    name = f"{NAMESPACE}.{table}"
    before = None
    if existing:
        spark.sql(
            f"CREATE TABLE {name} USING iceberg TBLPROPERTIES ('retained'='yes', 'changed'='old') AS SELECT 1 AS old"
        )
        before = _load_table(iceberg_rest_endpoint, table)
    if not existing and api == "replace":
        with pytest.raises(PySparkException):
            _replace(spark, name, api, empty=empty)
        assert not spark.catalog.tableExists(name)
        return
    _replace(spark, name, api, empty=empty)
    after = _load_table(iceberg_rest_endpoint, table)
    metadata = after["metadata"]
    assert _current_schema_field_names(metadata) == ["replacement"]
    assert metadata["location"].startswith("s3://icebergdata/demo/")
    _assert_uuid_metadata_location(after["metadata-location"])
    snapshot = _current_snapshot(metadata)
    assert snapshot.get("parent-snapshot-id") is None
    assert metadata["refs"]["main"] == {"snapshot-id": snapshot["snapshot-id"], "type": "branch"}
    if before:
        original = before["metadata"]
        assert metadata["table-uuid"] == original["table-uuid"]
        assert metadata["location"] == original["location"]
        assert metadata["last-column-id"] > original["last-column-id"]
        assert metadata["properties"]["retained"] == "yes"
        assert all(snapshot in metadata["snapshots"] for snapshot in original["snapshots"])
        assert before["metadata-location"] in {entry["metadata-file"] for entry in metadata["metadata-log"]}
    keys = _s3_object_keys(seaweedfs_host_endpoint, metadata["location"])
    assert not any(key.endswith("version-hint.text") or "/metadata/v1.metadata.json" in key for key in keys)
    expected = [] if empty else [(7,)]
    assert [tuple(row) for row in spark.table(name).collect()] == expected
    with spark_session_factory(remote) as sessions:
        assert [tuple(row) for row in sessions.create().table(name).collect()] == expected
    spark.sql(f"INSERT INTO {name} VALUES (8)")
    assert [tuple(row) for row in spark.table(name).orderBy("replacement").collect()] == [*expected, (8,)]


@pytest.mark.parametrize("existing", [False, True])
def test_rest_replacement_is_invisible_until_one_commit(spark, gated_remote, commit_gate_proxy, existing):
    _, gate = commit_gate_proxy
    table = f"replacement_visibility_{existing}".lower()
    name = f"{NAMESPACE}.{table}"
    if existing:
        spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(_replace, writer, name, "createOrReplace")
        try:
            assert gate.arrived.wait(30)
            if existing:
                assert [tuple(row) for row in spark.table(name).collect()] == [(1,)]
            else:
                assert not spark.catalog.tableExists(name)
            requirements = gate.request["requirements"]
            kinds = {requirement["type"] for requirement in requirements}
            if existing:
                assert "assert-table-uuid" in kinds
                assert "assert-last-assigned-field-id" in kinds
                assert {"assert-current-schema-id", "assert-ref-snapshot-id"} <= kinds
                assert "assert-default-spec-id" not in kinds
            else:
                assert kinds == {"assert-create"}
        finally:
            gate.release.set()
        future.result(timeout=30)
    assert gate.request_count == 1
    assert [tuple(row) for row in spark.table(name).collect()] == [(7,)]


@pytest.mark.parametrize("fault", ["disconnect", "malformed", 503])
def test_rest_replacement_unknown_response_preserves_published_files(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, fault
):
    _, gate = commit_gate_proxy
    table = f"replacement_unknown_{fault}"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    gate.response_fault = fault
    gate.release.set()
    with spark_session_factory(gated_remote) as sessions:
        writer = sessions.create()
        with pytest.raises(SparkRuntimeException, match=r"unknown|may have succeeded"):
            _replace(writer, name, "replace")
    assert gate.request_count == 1
    assert [tuple(row) for row in spark.table(name).collect()] == [(7,)]
    assert _current_schema_field_names(_load_table(iceberg_rest_endpoint, table)["metadata"]) == ["replacement"]


@pytest.mark.parametrize("mutation", ["rename", "append", "two_appends"])
def test_rest_replacement_concurrent_metadata_race(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, mutation
):
    _, gate = commit_gate_proxy
    table = f"replacement_race_{mutation}"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(_replace, writer, name, "replace")
        try:
            assert gate.arrived.wait(30)
            if mutation == "rename":
                spark.sql(f"ALTER TABLE {name} RENAME COLUMN old TO renamed")
            else:
                spark.sql(f"INSERT INTO {name} VALUES (2)")
                if mutation == "two_appends":
                    spark.sql(f"INSERT INTO {name} VALUES (3)")
            concurrent = _load_table(iceberg_rest_endpoint, table)
        finally:
            gate.release.set()
        with pytest.raises(AnalysisException, match="replan"):
            future.result(timeout=30)
    assert gate.request_count == 1
    assert _load_table(iceberg_rest_endpoint, table) == concurrent
    metadata = concurrent["metadata"]
    current = spark.table(name)
    numeric = spark.read.option("snapshot-id", metadata["current-snapshot-id"]).table(name)
    assert sorted(numeric.collect()) == sorted(current.collect())


@pytest.mark.parametrize("api", ["sql", "replace"])
@pytest.mark.parametrize(
    "requested",
    [
        pytest.param("old", id="same-as-base"),
        pytest.param("requested", id="different-from-base"),
        pytest.param(None, id="unrequested"),
    ],
)
def test_rest_replacement_preserves_explicit_properties_during_concurrent_update(
    spark, remote, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, api, requested
):
    _, gate = commit_gate_proxy
    table = f"replacement_properties_{api}_{requested or 'unrequested'}"
    name = f"{NAMESPACE}.{table}"
    spark.sql(
        f"CREATE TABLE {name} USING iceberg TBLPROPERTIES "
        "('changed'='old', 'retained'='original', 'untouched'='yes', 'format-version'='2') AS SELECT 1 AS old"
    )
    before = _load_table(iceberg_rest_endpoint, table)
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()

        def replace():
            if api == "sql":
                properties = f"TBLPROPERTIES ('changed'='{requested}')" if requested is not None else ""
                writer.sql(
                    f"REPLACE TABLE {name} USING iceberg {properties} AS SELECT CAST(7 AS BIGINT) AS replacement"
                ).collect()
            else:
                operation = writer.sql("SELECT CAST(7 AS BIGINT) AS replacement").writeTo(name).using("iceberg")
                if requested is not None:
                    operation = operation.tableProperty("changed", requested)
                operation.replace()

        future = executor.submit(replace)
        try:
            if not gate.arrived.wait(30):
                if future.done():
                    future.result()
                pytest.fail("Replacement did not reach the commit gate")
            spark.sql(
                f"ALTER TABLE {name} SET TBLPROPERTIES "
                "('changed'='concurrent', 'retained'='concurrent', 'concurrent_only'='yes')"
            ).collect()
            concurrent = _load_table(iceberg_rest_endpoint, table)
            assert concurrent["metadata-location"] != before["metadata-location"]
            for key in ["table-uuid", "current-schema-id", "last-sequence-number", "refs"]:
                assert concurrent["metadata"][key] == before["metadata"][key]
            assert concurrent["metadata"]["properties"]["changed"] == "concurrent"
        finally:
            gate.release.set()
        future.result(timeout=30)
    assert gate.request_count == 1
    assert gate.response_status == HTTPStatus.OK
    after = _load_table(iceberg_rest_endpoint, table)
    assert after["metadata-location"] != concurrent["metadata-location"]
    assert after["metadata"]["table-uuid"] == before["metadata"]["table-uuid"]
    with spark_session_factory(remote) as sessions:
        assert sessions.create().table(name).collect() == [(7,)]
    properties = after["metadata"]["properties"]
    assert properties["retained"] == "concurrent"
    assert properties["concurrent_only"] == "yes"
    assert properties["untouched"] == "yes"
    assert properties["changed"] == (requested if requested is not None else "concurrent"), gate.request
    updates = {
        key: value
        for update in gate.request["updates"]
        if update["action"] == "set-properties"
        for key, value in update["updates"].items()
    }
    assert "retained" not in updates
    assert "untouched" not in updates
    if requested is not None:
        assert updates["changed"] == requested
    else:
        assert "changed" not in updates


@pytest.mark.parametrize("api", ["sql", "createOrReplace"])
@pytest.mark.parametrize(
    ("shape", "expression"),
    [
        ("struct", "named_struct('n', 1)"),
        ("list", "array(named_struct('n', 1))"),
        ("map", "map('key', named_struct('n', 1))"),
        ("tinyint", "CAST(7 AS TINYINT)"),
        ("smallint", "CAST(7 AS SMALLINT)"),
        ("small_struct", "named_struct('tiny', CAST(7 AS TINYINT), 'small', CAST(8 AS SMALLINT))"),
        ("small_list", "array(named_struct('n', CAST(7 AS SMALLINT)))"),
        ("small_map", "map(CAST(1 AS SMALLINT), named_struct('n', CAST(7 AS TINYINT)))"),
    ],
)
def test_rest_staged_nested_schema_and_server_field_ids(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, seaweedfs_host_endpoint, api, expression, shape
):
    import io
    import json
    import urllib.parse

    import boto3
    import pyarrow as pa
    import pyarrow.parquet as pq
    from botocore.config import Config

    _, gate = commit_gate_proxy
    table = f"nested_{api.lower()}_{shape}"
    name = f"{NAMESPACE}.{table}"

    def transform(method, path, body, response):
        if method == "POST" and path.endswith("/tables") and json.loads(body).get("stage-create"):

            def remap(value):
                if isinstance(value, dict):
                    for key, item in value.items():
                        if key in {"id", "element-id", "key-id", "value-id"}:
                            value[key] = item + SERVER_FIELD_ID_OFFSET
                        else:
                            remap(item)
                elif isinstance(value, list):
                    for item in value:
                        remap(item)

            remap(response["metadata"]["schemas"])
            response["metadata"]["last-column-id"] += SERVER_FIELD_ID_OFFSET
        return response

    gate.response_transform = transform
    with spark_session_factory(gated_remote) as sessions:
        writer = sessions.create()
        source = writer.sql(f"SELECT {expression} AS nested")
        if api == "sql":
            writer.sql(f"CREATE OR REPLACE TABLE {name} USING iceberg AS SELECT {expression} AS nested").collect()
        else:
            source.writeTo(name).using("iceberg").createOrReplace()
        assert writer.table(name).collect() == source.collect()
    after = _load_table(iceberg_rest_endpoint, table)["metadata"]
    schema = next(schema for schema in after["schemas"] if schema["schema-id"] == after["current-schema-id"])
    assert schema["fields"][0]["id"] == SERVER_FIELD_ID_OFFSET + 1
    keys = _s3_object_keys(seaweedfs_host_endpoint, after["location"])
    s3 = boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id="admin",
        aws_secret_access_key="password",  # noqa: S106
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )
    bucket = urllib.parse.urlparse(after["location"]).netloc
    for key in keys:
        if key.endswith(".parquet"):
            metadata = pq.read_metadata(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
            field = metadata.schema.to_arrow_schema().field("nested")

            def parquet_ids(field):
                ids = {int(field.metadata[b"PARQUET:field_id"])}
                if pa.types.is_struct(field.type):
                    for child in field.type:
                        ids.update(parquet_ids(child))
                elif pa.types.is_list(field.type):
                    ids.update(parquet_ids(field.type.value_field))
                elif pa.types.is_map(field.type):
                    ids.update(parquet_ids(field.type.key_field))
                    ids.update(parquet_ids(field.type.item_field))
                return ids

            def iceberg_ids(value):
                if isinstance(value, dict):
                    return set().union(
                        *(
                            {item} if key in {"id", "element-id", "key-id", "value-id"} else iceberg_ids(item)
                            for key, item in value.items()
                        )
                    )
                if isinstance(value, list):
                    return set().union(*(iceberg_ids(item) for item in value))
                return set()

            assert parquet_ids(field) == iceberg_ids(schema["fields"])
    assert spark.table(name).count() == 1


@pytest.mark.parametrize("mutation", ["create", "uuid", "field_highwater"])
def test_rest_replacement_definite_conflict_preserves_winner(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy, mutation
):
    _, gate = commit_gate_proxy
    table = f"replacement_conflict_{mutation}"
    name = f"{NAMESPACE}.{table}"
    if mutation != "create":
        spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(_replace, writer, name, "createOrReplace")
        try:
            assert gate.arrived.wait(30)
            if mutation == "uuid":
                spark.sql(f"DROP TABLE {name}")
            if mutation in {"create", "uuid"}:
                location = f"s3://icebergdata/winner/{table}"
                spark.sql(f"CREATE TABLE {name} USING iceberg LOCATION '{location}' AS SELECT 2 AS winner")
            else:
                spark.sql(f"ALTER TABLE {name} ADD COLUMN additional INT")
            winner = _load_table(iceberg_rest_endpoint, table)
        finally:
            gate.release.set()
        with pytest.raises(AnalysisException, match="replan"):
            future.result(timeout=30)
    assert gate.request_count == 1
    assert _load_table(iceberg_rest_endpoint, table) == winner
    assert spark.table(name).count() == 1


def test_rest_replacement_ignores_unpublished_path_metadata(spark, iceberg_rest_endpoint, seaweedfs_host_endpoint):
    import urllib.parse

    import boto3
    from botocore.config import Config

    table = "replacement_ignores_filesystem_metadata"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    location = _load_table(iceberg_rest_endpoint, table)["metadata"]["location"]
    parsed = urllib.parse.urlparse(location)
    client = boto3.client(
        "s3",
        endpoint_url=seaweedfs_host_endpoint,
        aws_access_key_id="admin",
        aws_secret_access_key="password",  # noqa: S106
        region_name="us-east-1",
        config=Config(signature_version="s3v4"),
    )
    for suffix in ["v999.metadata.json", "v999.gz.metadata.json", "version-hint.text"]:
        client.put_object(
            Bucket=parsed.netloc,
            Key=parsed.path.lstrip("/") + "/metadata/" + suffix,
            Body=b"invalid unpublished metadata",
        )
    _replace(spark, name, "replace")
    assert [tuple(row) for row in spark.table(name).collect()] == [(7,)]


@pytest.fixture
def no_list_s3_endpoint(seaweedfs_host_endpoint):
    import threading
    from http import HTTPStatus
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import urlsplit

    import requests

    requests_seen = []

    class PermissionHandler(BaseHTTPRequestHandler):
        def _forward(self):
            requests_seen.append((self.command, self.path))
            path = urlsplit(self.path)
            # AWS requires ListBucket to distinguish a missing object from access denial.
            if self.command == "GET" and path.path.rstrip("/") == "/icebergdata":
                self.send_error(HTTPStatus.FORBIDDEN)
                return
            length = int(self.headers.get("content-length", "0"))
            response = requests.request(
                self.command,
                seaweedfs_host_endpoint + self.path,
                data=self.rfile.read(length) if length else None,
                headers=dict(self.headers),
                allow_redirects=False,
                timeout=30,
            )
            if self.command == "HEAD" and response.status_code == HTTPStatus.NOT_FOUND:
                self.send_error(HTTPStatus.FORBIDDEN)
                return
            self.send_response(response.status_code)
            for key, value in response.headers.items():
                if key.lower() not in {"connection", "transfer-encoding", "content-encoding"}:
                    self.send_header(key, value)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(response.content)

        def do_GET(self):
            self._forward()

        def do_HEAD(self):
            self._forward()

        def do_PUT(self):
            self._forward()

        def do_POST(self):
            self._forward()

        def do_DELETE(self):
            self._forward()

        def log_message(self, _format, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), PermissionHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"http://127.0.0.1:{server.server_port}"
    try:
        # Establish both denied operations independently of the Sail request path.
        assert requests.get(endpoint + "/icebergdata?list-type=2", timeout=30).status_code == HTTPStatus.FORBIDDEN
        yield endpoint, requests_seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@pytest.mark.parametrize("configured", [False, True])
def test_rest_replacement_uses_configured_storage_without_listing(
    spark, seaweedfs_host_endpoint, commit_gate_proxy, configured, no_list_s3_endpoint
):
    import json

    endpoint, gate = commit_gate_proxy
    table = f"replacement_access_{configured}".lower()
    name = f"{NAMESPACE}.{table}"
    staged_locations = []
    storage_endpoint, storage_requests = no_list_s3_endpoint
    storage_requests.clear()

    def transform(method, path, body, response):
        if method == "POST" and path.endswith("/tables") and json.loads(body).get("stage-create"):
            staged_locations.append(response["metadata"]["location"])
            response["config"] = {"s3.remote-signing-enabled": "true"}
            response["storage-credentials"] = [
                {
                    "prefix": response["metadata"]["location"],
                    "config": {"s3.access-key-id": "session-only-key", "s3.secret-access-key": "session-only-secret"},
                }
            ]
        return response

    gate.response_transform = transform
    gate.arm(NAMESPACE, table, snapshot_only=False)
    gate.release.set()
    # AWS credentials are process-global; a fresh process must own the entire server.
    envs = {
        "SAIL_CATALOG__LIST": f'[{{name="sail", type="iceberg-rest", uri="{endpoint}"}}]',
        "AWS_ACCESS_KEY_ID": "admin" if configured else "invalid",
        "AWS_SECRET_ACCESS_KEY": "password" if configured else "invalid",
        "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT": storage_endpoint,
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_ALLOW_HTTP": "true",
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    script = """
import sys
from pyspark.errors import PySparkException
from pysail.testing.spark.session import spark_connect_server, spark_session_factory
with spark_connect_server() as server, spark_session_factory(server.remote) as sessions:
    writer = sessions.create()
    try:
        writer.sql(f"CREATE OR REPLACE TABLE {sys.argv[1]} USING iceberg AS SELECT 7 AS replacement").collect()
    except PySparkException as error:
        assert sys.argv[2] == "False", str(error)
        assert any(code in str(error) for code in ("403", "Forbidden", "AccessDenied", "InvalidAccessKeyId")), str(error)
        assert "session-only-secret" not in str(error)
    else:
        assert sys.argv[2] == "True", "write succeeded without configured storage access"
        assert writer.table(sys.argv[1]).collect() == [(7,)]
        writer.sql(f"REPLACE TABLE {sys.argv[1]} USING iceberg AS SELECT 8 AS replacement").collect()
        assert writer.table(sys.argv[1]).collect() == [(8,)]
"""
    environment = {**os.environ, **envs}
    environment.pop("SPARK_REMOTE", None)
    environment.pop("AWS_SESSION_TOKEN", None)
    result = subprocess.run(
        [sys.executable, "-c", script, name, str(configured)],
        env=environment,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(staged_locations) == 1
    keys = _s3_object_keys(seaweedfs_host_endpoint, staged_locations[0])
    if configured:
        assert any(key.endswith(".parquet") for key in keys)
        assert spark.table(name).collect() == [(8,)]
        assert any(method == "PUT" for method, _ in storage_requests)
        assert not any("list-type" in path or ".sail-replacement-access" in path for _, path in storage_requests)
    else:
        assert gate.request_count == 0
        assert not keys
        assert not spark.catalog.tableExists(name)


def test_rest_replacement_publication_survives_caller_cancellation(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy
):
    _, gate = commit_gate_proxy
    table = "replacement_cancelled"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg AS SELECT 1 AS old")
    gate.arm(NAMESPACE, table, snapshot_only=False)
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(_replace, writer, name, "replace")
        try:
            assert gate.arrived.wait(30)
            interrupted = writer.interruptAll()
            assert interrupted, "the blocked replacement operation must be interrupted"
            with pytest.raises(PySparkException, match=r"[Cc]ancel|[Ii]nterrupt|aborted|operation not found"):
                future.result(timeout=30)
        finally:
            gate.release.set()
        assert gate.completed.wait(30)
    assert gate.request_count == 1
    assert _current_schema_field_names(_load_table(iceberg_rest_endpoint, table)["metadata"]) == ["replacement"]
    assert [tuple(row) for row in spark.table(name).collect()] == [(7,)]


@pytest.mark.parametrize("mismatch", ["name", "type", "required"])
def test_rest_staged_incompatible_nested_schema_rejects_before_writing(
    spark, seaweedfs_host_endpoint, gated_remote, commit_gate_proxy, mismatch
):
    import json

    _, gate = commit_gate_proxy
    table = f"incompatible_nested_{mismatch}"
    name = f"{NAMESPACE}.{table}"
    locations = []

    def transform(method, path, body, response):
        if method == "POST" and path.endswith("/tables") and json.loads(body).get("stage-create"):
            locations.append(response["metadata"]["location"])
            field = response["metadata"]["schemas"][0]["fields"][0]["type"]["fields"][0]
            field[mismatch] = {"name": "renamed", "type": "string", "required": True}[mismatch]
        return response

    gate.response_transform = transform
    with spark_session_factory(gated_remote) as sessions:
        writer = sessions.create()
        with pytest.raises(PySparkException, match="REST staged schema differs from replacement input"):
            writer.sql(
                f"CREATE OR REPLACE TABLE {name} USING iceberg AS SELECT named_struct('n', CAST(NULL AS INT)) AS nested"
            ).collect()
    assert not spark.catalog.tableExists(name)
    assert len(locations) == 1
    assert not _s3_object_keys(seaweedfs_host_endpoint, locations[0])


def test_rest_staged_create_infers_variant_format_version(spark, iceberg_rest_endpoint):
    table = "replacement_inferred_variant"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"""CREATE OR REPLACE TABLE {name} USING iceberg AS SELECT parse_json('{{"n":1}}') AS v""").collect()
    assert _load_table(iceberg_rest_endpoint, table)["metadata"]["format-version"] == 3
    assert spark.sql(f"SELECT to_json(v) FROM {name}").collect()[0][0] == '{"n":1}'


def test_rest_partitioned_variant_replacement_upgrades_format_at_publication(
    spark, iceberg_rest_endpoint, gated_remote, commit_gate_proxy
):
    _, gate = commit_gate_proxy
    table = "replacement_partitioned_variant_upgrade"
    name = f"{NAMESPACE}.{table}"
    spark.sql(f"CREATE TABLE {name} USING iceberg TBLPROPERTIES ('format-version'='2') AS SELECT 1 AS old")
    before = _load_table(iceberg_rest_endpoint, table)["metadata"]
    gate.arm(NAMESPACE, table, update_action="add-snapshot")
    with spark_session_factory(gated_remote) as sessions, ThreadPoolExecutor() as executor:
        writer = sessions.create()
        future = executor.submit(
            lambda: writer.sql(
                f"REPLACE TABLE {name} USING iceberg PARTITIONED BY (part) "
                """AS SELECT parse_json('{"n":1}') AS v, 7 AS part"""
            ).collect()
        )
        try:
            if not gate.arrived.wait(30):
                if future.done():
                    future.result()
                pytest.fail("Replacement did not reach snapshot publication")
            staged = _load_table(iceberg_rest_endpoint, table)["metadata"]
            for key in ["format-version", "current-schema-id", "default-spec-id", "current-snapshot-id"]:
                assert staged[key] == before[key]
            assert spark.table(name).collect() == [(1,)]
            actions = [update["action"] for update in gate.request["updates"]]
            assert actions.index("upgrade-format-version") < actions.index("add-schema") < actions.index("add-snapshot")
        finally:
            gate.release.set()
        future.result(timeout=30)
    metadata = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert metadata["format-version"] == 3
    assert _current_snapshot(metadata)["schema-id"] == metadata["current-schema-id"]
    assert _current_schema_field_names(metadata) == ["v", "part"]
    spec = next(spec for spec in metadata["partition-specs"] if spec["spec-id"] == metadata["default-spec-id"])
    assert [field["name"] for field in spec["fields"]] == ["part"]
    assert spark.sql(f"SELECT to_json(v), part FROM {name} WHERE part = 7").collect() == [('{"n":1}', 7)]


def test_rest_empty_create_or_replace_table_without_as_select(spark, iceberg_rest_endpoint):
    table = "empty_replace_table"
    name = f"{NAMESPACE}.{table}"

    # 1. CREATE OR REPLACE TABLE (cols) on a non-existent table
    spark.sql(f"CREATE OR REPLACE TABLE {name} (id INT NOT NULL, val STRING) USING iceberg").collect()
    created = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert _current_schema_field_names(created) == ["id", "val"]
    assert created.get("snapshots", []) == []
    assert spark.sql(f"SELECT id, val FROM {name}").collect() == []

    spark.sql(f"REPLACE TABLE {name} (id INT NOT NULL, val STRING) USING iceberg").collect()
    assert _load_table(iceberg_rest_endpoint, table)["metadata"].get("snapshots", []) == []

    # Insert a row so we can verify empty replacement clears current data while keeping history
    spark.sql(f"INSERT INTO {name} VALUES (1, 'before')").collect()
    before_replace = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert len(before_replace["snapshots"]) == 1
    assert spark.sql(f"SELECT id, val FROM {name}").collect() == [(1, "before")]

    # 2. CREATE OR REPLACE TABLE (cols) on an existing table with new schema, partitioning, and properties
    spark.sql(
        f"CREATE OR REPLACE TABLE {name} (k BIGINT NOT NULL, p STRING) USING iceberg "
        f"PARTITIONED BY (p) TBLPROPERTIES ('custom.empty' = 'yes')"
    ).collect()
    replaced = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert replaced["table-uuid"] == created["table-uuid"]
    assert _current_schema_field_names(replaced) == ["k", "p"]
    assert replaced["properties"].get("custom.empty") == "yes"
    snapshot = _current_snapshot(replaced)
    assert replaced["refs"]["main"]["snapshot-id"] == snapshot["snapshot-id"] != before_replace["current-snapshot-id"]
    assert snapshot.get("parent-snapshot-id") is None
    assert len(replaced["snapshots"]) == 2
    assert before_replace["snapshots"][0] in replaced["snapshots"]
    assert spark.sql(f"SELECT k, p FROM {name}").collect() == []

    # New inserts work on the replaced empty table
    spark.sql(f"INSERT INTO {name} VALUES (42, 'after')").collect()
    assert spark.sql(f"SELECT k, p FROM {name}").collect() == [(42, "after")]

    # 3. REPLACE TABLE (cols) on an existing table clears data again and preserves column defaults
    spark.sql(f"REPLACE TABLE {name} (z INT DEFAULT 7) USING iceberg TBLPROPERTIES ('format-version' = '3')").collect()
    replaced_again = _load_table(iceberg_rest_endpoint, table)["metadata"]
    assert replaced_again["table-uuid"] == created["table-uuid"]
    assert replaced_again["format-version"] == 3
    assert _current_schema_field_names(replaced_again) == ["z"]
    current_schema = next(
        schema for schema in replaced_again["schemas"] if schema["schema-id"] == replaced_again["current-schema-id"]
    )
    assert current_schema["fields"][0]["initial-default"] == 7
    assert current_schema["fields"][0]["write-default"] == 7
    assert spark.sql(f"SELECT z FROM {name}").collect() == []

    # 4. REPLACE TABLE (cols) on a missing table fails
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {NAMESPACE}.missing_empty_replace (id INT) USING iceberg").collect()
