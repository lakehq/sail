# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Atomic Delta table replacement tests for HMS-backed catalog tables."""

from __future__ import annotations

import json
import socket
import threading
from contextlib import suppress
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import functions
from pyspark.sql.types import IntegerType

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.tests._dev.spark.catalog.hms.conftest import (
    _describe_extended_properties,
    _reference_catalog_table,
)
from pysail.tests._dev.spark.catalog.hms.test_lakehouse_ddl import _s3_client

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def _s3_delta_commits(location: str, env: dict[str, str]) -> list[tuple[int, list[dict]]]:
    url = urlparse(location)
    bucket = url.netloc
    prefix = url.path.lstrip("/").rstrip("/") + "/_delta_log/"
    client = _s3_client(env)
    commits: list[tuple[int, list[dict]]] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            name = key.rsplit("/", 1)[-1]
            if not name.endswith(".json"):
                continue
            stem = name.removesuffix(".json")
            if not stem.isdigit():
                continue
            body = client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
            actions = [json.loads(line) for line in body.splitlines() if line.strip()]
            commits.append((int(stem), actions))
    commits.sort(key=lambda item: item[0])
    return commits


def _latest_s3_delta_metadata(location: str, env: dict[str, str]) -> dict:
    latest = None
    for _, actions in _s3_delta_commits(location, env):
        for action in actions:
            if "metaData" in action:
                latest = action["metaData"]
    assert latest is not None, f"No metaData found at {location}"
    return latest


def _describe_table_comments(spark: SparkSession, table: str) -> dict[str, str | None]:
    result: dict[str, str | None] = {}
    for row in spark.sql(f"DESCRIBE TABLE {table}").collect():
        col_name = (row.col_name or "").strip()
        if not col_name or col_name.startswith("#"):
            break
        result[col_name] = row.comment
    return result


def test_hms_delta_rtas_and_spark_interop(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    table = "delta_rtas_interop"
    fqn = f"{hms_s3_database}.{table}"

    # 1. CREATE OR REPLACE TABLE ... AS SELECT on a missing HMS table
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {fqn}
        USING delta
        TBLPROPERTIES ('custom.ver' = '1')
        AS SELECT 1 AS id, 'a' AS name
        """
    )
    location = _describe_extended_properties(spark, fqn)["Location"]
    v0_meta = _latest_s3_delta_metadata(location, hms_s3_env)
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0]
    assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {fqn}").collect()] == [(1, "a")]
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.id, r.name) for r in jvm_spark.sql(f"SELECT id, name FROM {fqn}").collect()] == [(1, "a")]
    # HMS Delta tables store empty partition_keys so partition schemes can evolve on replace.
    assert _reference_catalog_table(jvm_spark, hms_s3_database, table).partitionColumnNames().isEmpty()

    # 2. Failed RTAS leaves existing HMS entry and _delta_log untouched
    with pytest.raises(PySparkException, match="boom"):
        spark.sql(
            f"""
            REPLACE TABLE {fqn}
            USING delta
            TBLPROPERTIES ('custom.ver' = 'failed')
            AS SELECT CASE WHEN id = 1 THEN raise_error('boom') ELSE id END AS broken
            FROM (SELECT 1 AS id)
            """
        ).collect()
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0]
    assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {fqn}").collect()] == [(1, "a")]
    assert {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {fqn}").collect()}["custom.ver"] == "1"

    # 3. CREATE OR REPLACE TABLE ... AS SELECT changing schema, partitioning, and properties
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {fqn}
        USING delta
        PARTITIONED BY (p)
        TBLPROPERTIES ('custom.ver' = '2')
        AS SELECT 2 AS k, 'x' AS p, 'b' AS label
        """
    )
    v1_meta = _latest_s3_delta_metadata(location, hms_s3_env)
    assert v1_meta["id"] != v0_meta["id"]
    assert v1_meta["partitionColumns"] == ["p"]
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0, 1]
    assert [(r.k, r.p, r.label) for r in spark.sql(f"SELECT k, p, label FROM {fqn}").collect()] == [(2, "x", "b")]
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.k, r.p, r.label) for r in jvm_spark.sql(f"SELECT k, p, label FROM {fqn}").collect()] == [(2, "x", "b")]
    assert {r.key: r.value for r in jvm_spark.sql(f"SHOW TBLPROPERTIES {fqn}").collect()}["custom.ver"] == "2"

    # 4. REPLACE TABLE ... AS SELECT changing partitioning again and verifying 0-row empty RTAS
    spark.sql(
        f"""
        REPLACE TABLE {fqn}
        USING delta
        PARTITIONED BY (q)
        AS SELECT 3 AS m, 'q1' AS q
        """
    )
    assert [(r.m, r.q) for r in spark.sql(f"SELECT m, q FROM {fqn}").collect()] == [(3, "q1")]
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.m, r.q) for r in jvm_spark.sql(f"SELECT m, q FROM {fqn}").collect()] == [(3, "q1")]

    # Empty 0-row RTAS clears table and updates schema in both _delta_log and HMS
    spark.sql(
        f"""
        REPLACE TABLE {fqn}
        USING delta
        AS SELECT CAST(1 AS BIGINT) AS z WHERE 1 = 0
        """
    )
    assert spark.sql(f"SELECT z FROM {fqn}").collect() == []
    jvm_spark.catalog.refreshTable(fqn)
    assert jvm_spark.sql(f"SELECT z FROM {fqn}").collect() == []

    # 5. Bidirectional Spark+Delta-Spark interop: JVM Spark replaces the Sail table, then Sail reads/replaces it
    jvm_spark.sql(f"REPLACE TABLE {fqn} USING delta AS SELECT 42 AS from_spark, 'ok' AS status")
    assert [(r.from_spark, r.status) for r in spark.sql(f"SELECT from_spark, status FROM {fqn}").collect()] == [
        (42, "ok")
    ]
    spark.createDataFrame([(99, "from_v2")], "n INT, src STRING").writeTo(fqn).using("delta").replace()
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.n, r.src) for r in jvm_spark.sql(f"SELECT n, src FROM {fqn}").collect()] == [(99, "from_v2")]

    # 6. REPLACE TABLE on a missing table fails cleanly
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {hms_s3_database}.missing_delta_rtas USING delta AS SELECT 1 AS id").collect()
    assert not spark.catalog.tableExists(f"{hms_s3_database}.missing_delta_rtas")


def test_hms_delta_empty_create_or_replace_and_replace(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    table = "delta_empty_replace"
    fqn = f"{hms_s3_database}.{table}"

    # 1. CREATE OR REPLACE TABLE (cols) on missing table
    spark.sql(f"CREATE OR REPLACE TABLE {fqn} (id INT NOT NULL, name STRING) USING delta")
    location = _describe_extended_properties(spark, fqn)["Location"]
    v0_meta = _latest_s3_delta_metadata(location, hms_s3_env)
    assert spark.sql(f"SELECT id, name FROM {fqn}").collect() == []
    spark.sql(f"INSERT INTO {fqn} VALUES (1, 'old')")
    assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {fqn}").collect()] == [(1, "old")]

    # 2. CREATE OR REPLACE TABLE (cols) on existing table truncates and replaces schema + partitions
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {fqn} (k BIGINT NOT NULL, p STRING)
        USING delta
        PARTITIONED BY (p)
        TBLPROPERTIES ('custom.empty' = 'yes')
        """
    )
    v2_meta = _latest_s3_delta_metadata(location, hms_s3_env)
    assert v2_meta["id"] != v0_meta["id"]
    assert v2_meta["partitionColumns"] == ["p"]
    assert spark.sql(f"SELECT k, p FROM {fqn}").collect() == []
    jvm_spark.catalog.refreshTable(fqn)
    assert jvm_spark.sql(f"SELECT k, p FROM {fqn}").collect() == []

    spark.sql(f"INSERT INTO {fqn} VALUES (99, 'new')")
    assert [(r.k, r.p) for r in spark.sql(f"SELECT k, p FROM {fqn}").collect()] == [(99, "new")]
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.k, r.p) for r in jvm_spark.sql(f"SELECT k, p FROM {fqn}").collect()] == [(99, "new")]

    # 3. REPLACE TABLE (cols) on existing table clears data and resets partitioning
    spark.sql(f"REPLACE TABLE {fqn} (z INT) USING delta")
    assert spark.sql(f"SELECT z FROM {fqn}").collect() == []
    jvm_spark.catalog.refreshTable(fqn)
    assert jvm_spark.sql(f"SELECT z FROM {fqn}").collect() == []

    # 4. REPLACE TABLE (cols) on missing table fails
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {hms_s3_database}.missing_delta_empty (id INT) USING delta").collect()
    assert not spark.catalog.tableExists(f"{hms_s3_database}.missing_delta_empty")


def test_hms_delta_replace_preserves_unspecified_comments_3351(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    table = "delta_comments_3351"
    fqn = f"{hms_s3_database}.{table}"

    spark.sql(
        f"""
        CREATE TABLE {fqn} (
          id INT COMMENT 'id comment',
          payload STRUCT<a: INT COMMENT 'nested a', b: STRING> COMMENT 'payload comment'
        )
        USING delta
        COMMENT 'hms table comment'
        """
    )
    location = _describe_extended_properties(spark, fqn)["Location"]
    spark.sql(f"INSERT INTO {fqn} VALUES (1, named_struct('a', 5, 'b', 'v'))")

    # Empty REPLACE omitting comments inherits table and column comments in _delta_log and HMS
    spark.sql(
        f"""
        REPLACE TABLE {fqn} (
          ID BIGINT,
          payload STRUCT<A: INT, b: STRING>
        )
        USING delta
        """
    )
    meta = _latest_s3_delta_metadata(location, hms_s3_env)
    assert meta.get("description") == "hms table comment"
    fields = {f["name"]: f for f in json.loads(meta["schemaString"])["fields"]}
    assert fields["ID"]["metadata"].get("comment") == "id comment"
    assert fields["payload"]["metadata"].get("comment") == "payload comment"
    nested = {f["name"]: f for f in fields["payload"]["type"]["fields"]}
    assert nested["A"]["metadata"].get("comment") == "nested a"
    assert _describe_table_comments(spark, fqn)["ID"] == "id comment"
    assert _describe_extended_properties(spark, fqn).get("Comment") == "hms table comment"
    jvm_spark.catalog.refreshTable(fqn)
    assert jvm_spark.table(fqn).schema["ID"].metadata.get("comment") == "id comment"

    # RTAS with overwriteSchema=true drops column comments while preserving unspecified table comment
    spark.sql(
        f"""
        REPLACE TABLE {fqn}
        USING delta
        OPTIONS ('overwriteSchema' = 'true')
        AS SELECT 2 AS id, 'plain' AS text
        """
    )
    meta2 = _latest_s3_delta_metadata(location, hms_s3_env)
    assert meta2.get("description") == "hms table comment"
    fields2 = {f["name"]: f for f in json.loads(meta2["schemaString"])["fields"]}
    assert "comment" not in fields2["id"]["metadata"]


def test_hms_delta_replace_rejects_mismatched_format_and_relocation(
    spark: SparkSession,
    hms_s3_database: str,
) -> None:
    parquet_fqn = f"{hms_s3_database}.parquet_not_delta"
    delta_fqn = f"{hms_s3_database}.delta_no_relocate"
    view_fqn = f"{hms_s3_database}.view_not_delta"

    spark.sql(f"CREATE TABLE {parquet_fqn} USING parquet AS SELECT 1 AS id")
    spark.sql(f"CREATE TABLE {delta_fqn} USING delta AS SELECT 1 AS id")
    spark.sql(f"CREATE VIEW {view_fqn} AS SELECT 1 AS id")

    # Replacing Parquet with Delta must fail cleanly without dropping the Parquet table
    with pytest.raises(PySparkException):
        spark.sql(f"CREATE OR REPLACE TABLE {parquet_fqn} (id INT) USING delta").collect()
    with pytest.raises(PySparkException):
        spark.sql(f"CREATE OR REPLACE TABLE {parquet_fqn} USING delta AS SELECT 2 AS id").collect()
    assert [(r.id,) for r in spark.sql(f"SELECT id FROM {parquet_fqn}").collect()] == [(1,)]

    # Replacing View with Delta must fail cleanly without dropping the View
    with pytest.raises(PySparkException):
        spark.sql(f"CREATE OR REPLACE TABLE {view_fqn} (id INT) USING delta").collect()
    assert [(r.id,) for r in spark.sql(f"SELECT id FROM {view_fqn}").collect()] == [(1,)]

    # Relocating an existing HMS Delta table must fail cleanly without modifying the existing table
    other_loc = f"s3://hms-warehouse/{hms_s3_database}/relocated_delta"
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {delta_fqn} (id INT) USING delta LOCATION '{other_loc}'").collect()
    with pytest.raises(PySparkException):
        spark.sql(f"REPLACE TABLE {delta_fqn} USING delta LOCATION '{other_loc}' AS SELECT 2 AS id").collect()
    assert [(r.id,) for r in spark.sql(f"SELECT id FROM {delta_fqn}").collect()] == [(1,)]


def test_hms_delta_replace_concurrent_write_conflict(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_env: dict[str, str],
) -> None:
    table = "delta_hms_conflict"
    fqn = f"{hms_s3_database}.{table}"

    spark.sql(f"CREATE TABLE {fqn} (id INT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {fqn} VALUES (1, 'initial')")
    location = _describe_extended_properties(spark, fqn)["Location"]
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0, 1]

    url = urlparse(location)
    bucket = url.netloc
    log_prefix = url.path.lstrip("/").rstrip("/") + "/_delta_log/"
    env_copy = dict(hms_s3_env)

    @functions.udf(IntegerType())
    def inject_s3_commit(val: int) -> int:
        import boto3

        client = boto3.client(
            "s3",
            endpoint_url=env_copy["AWS_ENDPOINT"],
            aws_access_key_id=env_copy["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=env_copy["AWS_SECRET_ACCESS_KEY"],
            region_name=env_copy["AWS_REGION"],
        )
        v1_body = client.get_object(Bucket=bucket, Key=f"{log_prefix}00000000000000000001.json")["Body"].read()
        client.put_object(Bucket=bucket, Key=f"{log_prefix}00000000000000000002.json", Body=v1_body)
        return val

    spark.range(1).select(
        inject_s3_commit(functions.col("id").cast("int")).alias("k"),
        functions.lit("conflict_replace").alias("new_col"),
    ).createOrReplaceTempView("hms_conflict_source")
    try:
        with pytest.raises(PySparkException):
            spark.sql(f"REPLACE TABLE {fqn} USING delta AS SELECT k, new_col FROM hms_conflict_source").collect()
    finally:
        spark.catalog.dropTempView("hms_conflict_source")

    # Neither _delta_log nor HMS catalog schema was corrupted by the conflicting replace.
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0, 1, 2]
    assert spark.table(fqn).columns == ["id", "label"]
    jvm_spark.catalog.refreshTable(fqn)
    assert jvm_spark.table(fqn).columns == ["id", "label"]


class _HmsDropProxy:
    """TCP proxy forwarding HMS Thrift traffic until an armed call arrives."""

    def __init__(self, upstream_host: str, upstream_port: int, method: bytes) -> None:
        self._method = method
        self._upstream = (upstream_host, upstream_port)
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind(("127.0.0.1", 0))
        self._server.listen(16)
        self.port = self._server.getsockname()[1]
        self.armed = False
        self.dropped_count = 0
        self._closed = False
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def _accept_loop(self) -> None:
        while not self._closed:
            try:
                client, _ = self._server.accept()
            except OSError:
                break
            threading.Thread(target=self._handle_client, args=(client,), daemon=True).start()

    def _handle_client(self, client: socket.socket) -> None:
        try:
            upstream = socket.create_connection(self._upstream, timeout=10)
        except OSError:
            client.close()
            return

        def forward(src: socket.socket, dst: socket.socket, *, inspect_request: bool) -> None:
            overlap = max(len(self._method) - 1, 0)
            tail = b""
            try:
                while True:
                    chunk = src.recv(65536)
                    if not chunk:
                        break
                    if inspect_request and self.armed:
                        window = tail + chunk
                        if self._method in window:
                            with self._lock:
                                if self.armed:
                                    self.dropped_count += 1
                                    self.armed = False
                                    break
                        tail = window[-overlap:] if overlap else b""
                    else:
                        tail = b""
                    dst.sendall(chunk)
            except OSError:
                pass
            finally:
                with suppress(OSError):
                    src.shutdown(socket.SHUT_RDWR)
                with suppress(OSError):
                    dst.shutdown(socket.SHUT_RDWR)

        t1 = threading.Thread(target=forward, args=(client, upstream), kwargs={"inspect_request": True}, daemon=True)
        t2 = threading.Thread(target=forward, args=(upstream, client), kwargs={"inspect_request": False}, daemon=True)
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        client.close()
        upstream.close()

    def close(self) -> None:
        self._closed = True
        with suppress(OSError):
            self._server.close()


def test_hms_delta_replace_publish_timeout_returns_unknown_state(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
    hms_s3_metastore_endpoint: str,
    hms_s3_env: dict[str, str],
) -> None:
    """When HMS `alter_table` drops after `_delta_log` commits, return CommitStateUnknown without dropping the table."""
    table = "delta_hms_publish_timeout"
    fqn = f"{hms_s3_database}.{table}"

    spark.sql(f"CREATE TABLE {fqn} (id INT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {fqn} VALUES (1, 'before')")
    location = _describe_extended_properties(spark, fqn)["Location"]
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0, 1]

    upstream_host, upstream_port_str = hms_s3_metastore_endpoint.rsplit(":", 1)
    proxy = _HmsDropProxy(upstream_host, int(upstream_port_str), b"alter_table")
    try:
        catalogs_config = f'[{{name="sail", type="hms", uris=["127.0.0.1:{proxy.port}"]}}]'
        with (
            spark_connect_server(envs={"SAIL_CATALOG__LIST": catalogs_config, **hms_s3_env}) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            faulty_spark = sessions.create()
            # Warm up the catalog connection before arming the alter_table fault.
            assert [(r.id, r.label) for r in faulty_spark.sql(f"SELECT id, label FROM {fqn}").collect()] == [
                (1, "before")
            ]

            proxy.armed = True
            with pytest.raises(PySparkException, match="updating HMS catalog metadata failed"):
                faulty_spark.sql(f"REPLACE TABLE {fqn} USING delta AS SELECT 2 AS k, 'after' AS v").collect()
            assert proxy.dropped_count == 1
    finally:
        proxy.close()

    # The Delta log commit succeeded atomically and the HMS table entry was NOT dropped.
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == [0, 1, 2]
    assert spark.catalog.tableExists(fqn)
    assert [(r.k, r.v) for r in spark.sql(f"SELECT k, v FROM {fqn}").collect()] == [(2, "after")]
    jvm_spark.catalog.refreshTable(fqn)
    assert [(r.k, r.v) for r in jvm_spark.sql(f"SELECT k, v FROM {fqn}").collect()] == [(2, "after")]


@pytest.mark.parametrize("kind", ["query", "schema"])
def test_hms_delta_replace_registration_failure_after_commit(
    spark: SparkSession,
    hms_s3_database: str,
    hms_s3_metastore_endpoint: str,
    hms_s3_env: dict[str, str],
    kind: str,
) -> None:
    table = f"delta_registration_failure_{kind}"
    fqn = f"{hms_s3_database}.{table}"
    location = f"s3://hms-warehouse/{hms_s3_database}/{table}"
    if kind == "query":
        spark.sql("SELECT 1 AS id").write.format("delta").save(location)
        sql = f"CREATE OR REPLACE TABLE {fqn} USING delta LOCATION '{location}' AS SELECT 8 AS id"
    else:
        sql = f"CREATE OR REPLACE TABLE {fqn} (id INT) USING delta LOCATION '{location}'"

    upstream_host, upstream_port = hms_s3_metastore_endpoint.rsplit(":", 1)
    proxy = _HmsDropProxy(upstream_host, int(upstream_port), b"create_table")
    try:
        catalogs_config = f'[{{name="sail", type="hms", uris=["127.0.0.1:{proxy.port}"]}}]'
        with (
            spark_connect_server(envs={"SAIL_CATALOG__LIST": catalogs_config, **hms_s3_env}) as server,
            spark_session_factory(server.remote) as sessions,
        ):
            faulty_spark = sessions.create()
            assert not faulty_spark.catalog.tableExists(fqn)
            proxy.armed = True
            with pytest.raises(PySparkException, match=r"Delta log commit succeeded.*catalog publication failed"):
                faulty_spark.sql(sql).collect()
            assert proxy.dropped_count == 1
    finally:
        proxy.close()

    assert not spark.catalog.tableExists(fqn)
    assert [v for v, _ in _s3_delta_commits(location, hms_s3_env)] == ([0, 1] if kind == "query" else [0])
    assert [row.id for row in spark.read.format("delta").load(location).collect()] == ([8] if kind == "query" else [])


def _hms_table_properties(jvm_spark: SparkSession, database: str, table: str) -> dict[str, str]:
    catalog_table = _reference_catalog_table(jvm_spark, database, table)
    java_map = jvm_spark._jvm.scala.jdk.javaapi.CollectionConverters.asJava(catalog_table.properties())  # noqa: SLF001
    return {str(k): str(v) for k, v in java_map.items()}


def _hms_partition_columns(jvm_spark: SparkSession, database: str, table: str) -> list[str]:
    catalog_table = _reference_catalog_table(jvm_spark, database, table)
    java_list = jvm_spark._jvm.scala.jdk.javaapi.CollectionConverters.asJava(catalog_table.partitionColumnNames())  # noqa: SLF001
    return [str(col) for col in java_list]


def test_hms_delta_replace_legacy_partitioned_table(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    """Replacing a legacy HMS Delta table with non-empty `partition_keys` stays readable and replaceable."""
    src_table = "delta_legacy_part_src"
    src_fqn = f"{hms_s3_database}.{src_table}"
    legacy_table = "delta_legacy_part_target"
    legacy_fqn = f"{hms_s3_database}.{legacy_table}"

    # Create a real partitioned Delta table on S3, then register a legacy HMS entry
    # pointing to the same location with non-empty HMS `partition_keys = [p]`.
    spark.sql(f"CREATE TABLE {src_fqn} (id INT, p STRING) USING delta PARTITIONED BY (p)")
    spark.sql(f"INSERT INTO {src_fqn} VALUES (1, 'p1')")
    location = _describe_extended_properties(spark, src_fqn)["Location"]

    jvm = jvm_spark._jvm  # noqa: SLF001
    ext_catalog = jvm_spark._jsparkSession.sessionState().catalog().externalCatalog()  # noqa: SLF001
    src_meta = ext_catalog.getTable(hms_s3_database, src_table)
    part_cols_java = jvm.java.util.Collections.singletonList("p")
    part_cols_scala = jvm.scala.jdk.javaapi.CollectionConverters.asScala(part_cols_java).toSeq()
    table_ident = jvm.org.apache.spark.sql.catalyst.TableIdentifier(legacy_table, jvm.scala.Some(hms_s3_database))
    external_type = jvm.org.apache.spark.sql.catalyst.catalog.CatalogTableType.EXTERNAL()
    legacy_meta = src_meta.copy(
        table_ident,
        external_type,
        src_meta.storage(),
        src_meta.schema(),
        src_meta.provider(),
        part_cols_scala,
        src_meta.bucketSpec(),
        src_meta.owner(),
        src_meta.createTime(),
        src_meta.lastAccessTime(),
        src_meta.createVersion(),
        src_meta.properties(),
        src_meta.stats(),
        src_meta.viewText(),
        src_meta.comment(),
        src_meta.collation(),
        src_meta.unsupportedFeatures(),
        src_meta.tracksPartitionsInCatalog(),
        src_meta.schemaPreservesCase(),
        src_meta.ignoredProperties(),
        src_meta.viewOriginalText(),
    )
    ext_catalog.createTable(legacy_meta, False)

    assert _hms_partition_columns(jvm_spark, hms_s3_database, legacy_table) == ["p"]
    assert [(r.id, r.p) for r in spark.sql(f"SELECT id, p FROM {legacy_fqn}").collect()] == [(1, "p1")]

    # 1. Replace dropping the legacy HMS partition column `p`.
    spark.sql(f"REPLACE TABLE {legacy_fqn} (a INT, b STRING) USING delta")
    assert spark.sql(f"SELECT a, b FROM {legacy_fqn}").collect() == []
    desc_cols = [
        row.col_name.strip()
        for row in spark.sql(f"DESCRIBE TABLE {legacy_fqn}").collect()
        if row.col_name and not row.col_name.strip().startswith("#") and row.col_name.strip()
    ]
    assert desc_cols == ["a", "b"]
    spark.sql(f"INSERT INTO {legacy_fqn} VALUES (10, 'hello')")
    assert [(r.a, r.b) for r in spark.sql(f"SELECT a, b FROM {legacy_fqn}").collect()] == [(10, "hello")]
    jvm_spark.catalog.refreshTable(legacy_fqn)
    assert [(r.a, r.b) for r in jvm_spark.sql(f"SELECT a, b FROM {legacy_fqn}").collect()] == [(10, "hello")]

    # 2. Replace with schema containing ONLY the legacy partition column `(p INT)`.
    spark.sql(f"REPLACE TABLE {legacy_fqn} (p INT) USING delta")
    assert spark.sql(f"SELECT p FROM {legacy_fqn}").collect() == []
    spark.sql(f"INSERT INTO {legacy_fqn} VALUES (7)")
    assert [(r.p,) for r in spark.sql(f"SELECT p FROM {legacy_fqn}").collect()] == [(7,)]
    jvm_spark.catalog.refreshTable(legacy_fqn)
    assert [(r.p,) for r in jvm_spark.sql(f"SELECT p FROM {legacy_fqn}").collect()] == [(7,)]

    # 3. Replace again via RTAS with new columns and verify location was preserved.
    spark.sql(f"REPLACE TABLE {legacy_fqn} USING delta AS SELECT 99 AS k, 'done' AS v")
    assert [(r.k, r.v) for r in spark.sql(f"SELECT k, v FROM {legacy_fqn}").collect()] == [(99, "done")]
    assert _describe_extended_properties(spark, legacy_fqn)["Location"] == location


def test_hms_delta_replace_preserves_hive4_managed_lifecycle_properties(
    spark: SparkSession,
    jvm_spark: SparkSession,
    hms_s3_database: str,
) -> None:
    """Replacing a Spark-created Hive 4 managed Delta table preserves TRANSLATED_TO_EXTERNAL and external.table.purge."""
    table = "delta_hive4_managed_lifecycle"
    fqn = f"{hms_s3_database}.{table}"

    jvm_spark.sql(f"CREATE TABLE {fqn} (id INT) USING delta")
    before_props = _hms_table_properties(jvm_spark, hms_s3_database, table)
    assert before_props.get("TRANSLATED_TO_EXTERNAL") == "TRUE"
    assert before_props.get("external.table.purge") == "TRUE"

    # 1. Empty REPLACE TABLE preserves Hive 4 managed lifecycle properties.
    spark.sql(f"REPLACE TABLE {fqn} (k BIGINT) USING delta")
    after_empty_props = _hms_table_properties(jvm_spark, hms_s3_database, table)
    assert after_empty_props.get("TRANSLATED_TO_EXTERNAL") == "TRUE"
    assert after_empty_props.get("external.table.purge") == "TRUE"
    assert spark.sql(f"SELECT k FROM {fqn}").collect() == []

    # 2. RTAS REPLACE TABLE also preserves Hive 4 managed lifecycle properties.
    spark.sql(f"REPLACE TABLE {fqn} USING delta AS SELECT 42 AS m, 'ok' AS v")
    after_rtas_props = _hms_table_properties(jvm_spark, hms_s3_database, table)
    assert after_rtas_props.get("TRANSLATED_TO_EXTERNAL") == "TRUE"
    assert after_rtas_props.get("external.table.purge") == "TRUE"
    assert [(r.m, r.v) for r in spark.sql(f"SELECT m, v FROM {fqn}").collect()] == [(42, "ok")]
