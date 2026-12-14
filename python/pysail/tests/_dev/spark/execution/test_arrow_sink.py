# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pytest

from pysail.testing.spark.session import spark_connect_server

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Exercises the Sail Arrow file sink on workers")


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def remote(request):
    with spark_connect_server(envs={"SAIL_MODE": request.param}) as server:
        yield server.remote


@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
def test_arrow_write_schema_payload_and_partition_keys(spark, tmp_path, partitioned):
    path = tmp_path / "arrow_payload"
    sentinel = "__HIVE_DEFAULT_PARTITION__"
    schema = "id INT, payload STRING, p DOUBLE"
    rows = [(1, None, None), (2, "", 0.0), (3, sentinel, 3.0)]
    writer = spark.createDataFrame(rows, schema).repartition(2).write.format("arrow")
    if partitioned:
        writer = writer.partitionBy("p")
    writer.save(str(path))
    read = spark.read.schema(schema).format("arrow").load(str(path))
    assert read.schema.simpleString() == "struct<id:int,payload:string,p:double>"
    assert all(field.nullable for field in read.schema.fields)
    assert [tuple(row) for row in read.orderBy("id").collect()] == rows
    assert [row.id for row in read.where("p IS NULL").collect()] == [1]
    assert [row.id for row in read.where("p != 0").collect()] == [3]
    files = [file for file in path.rglob("*") if file.is_file() and not file.name.startswith((".", "_"))]
    assert files
    assert all(file.suffix == ".arrow" for file in files)
    assert {file.parent.name for file in files} == ({f"p={sentinel}", "p=0.0", "p=3.0"} if partitioned else {path.name})
    payload = []
    expected_schema = pa.schema([("id", pa.int32()), ("payload", pa.string())])
    if not partitioned:
        expected_schema = expected_schema.append(pa.field("p", pa.float64()))
    for file in files:
        with pa.ipc.open_file(file) as reader:
            assert reader.schema == expected_schema
            payload.extend(reader.read_all().to_pylist())
    assert sorted(payload, key=lambda row: row["id"]) == [
        {"id": row[0], "payload": row[1], **({} if partitioned else {"p": row[2]})} for row in rows
    ]
