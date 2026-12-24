# SPDX-License-Identifier: Apache-2.0

import pytest

from pysail.testing.spark.session import spark_connect_server

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Exercises the Sail Avro file sink on workers")


@pytest.fixture(scope="module", params=["local", "local-cluster"])
def remote(request):
    with spark_connect_server(envs={"SAIL_MODE": request.param}) as server:
        yield server.remote


@pytest.mark.parametrize("partitioned", [False, True], ids=["unpartitioned", "partitioned"])
def test_avro_write_and_read_roundtrip(spark, tmp_path, partitioned):
    path = tmp_path / "avro_payload"
    schema = "id INT, payload STRING, p STRING"
    rows = [(1, "one", "a"), (2, None, "b"), (3, "three", "a")]
    writer = spark.createDataFrame(rows, schema).repartition(2).write.format("avro")
    if partitioned:
        writer = writer.partitionBy("p")
    writer.save(str(path))

    read = spark.read.schema(schema).format("avro").load(str(path))
    assert [tuple(row) for row in read.orderBy("id").collect()] == rows
    assert [row.id for row in read.where("p = 'a'").orderBy("id").collect()] == [1, 3]
    files = [file for file in path.rglob("*") if file.is_file() and not file.name.startswith((".", "_"))]
    assert files
    assert all(file.suffix == ".avro" for file in files)
    assert {file.parent.name for file in files} == ({"p=a", "p=b"} if partitioned else {path.name})
