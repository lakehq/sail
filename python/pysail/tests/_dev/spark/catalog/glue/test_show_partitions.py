# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import contextlib
import json
import uuid
from http.server import BaseHTTPRequestHandler
from typing import TYPE_CHECKING

import boto3
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.types import IntegerType, Row, StringType, StructField, StructType

from pysail.testing._dev.containers.cloud_storage import read_request_body, serve_local_http
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession

SHOW_PARTITIONS_SCHEMA = StructType([StructField("partition", StringType(), False)])


def _glue_client(moto_endpoint: str):
    return boto3.client(
        "glue",
        region_name="us-east-1",
        endpoint_url=moto_endpoint,
    )


def _table_name(prefix: str) -> str:
    return f"test_db.{prefix}_{uuid.uuid4().hex[:8]}"


def test_show_partitions_lists_and_filters(spark: SparkSession, moto_endpoint: str, tmp_path: Path) -> None:
    glue = _glue_client(moto_endpoint)
    short_name = f"show_part_multi_{uuid.uuid4().hex[:8]}"
    table = f"test_db.{short_name}"
    root = tmp_path / short_name

    spark.sql(
        f"CREATE TABLE {table} (price INT, qty INT, year INT, month INT) USING parquet "
        f"PARTITIONED BY (year, month) LOCATION '{escape_sql_string_literal(str(root))}'"
    )
    try:
        # Before any partitions are registered, SHOW PARTITIONS returns an empty result with the expected schema.
        empty = spark.sql(f"SHOW PARTITIONS {table}")
        assert empty.schema == SHOW_PARTITIONS_SCHEMA
        assert empty.collect() == []
        empty_filtered = spark.sql(f"SHOW PARTITIONS {table} PARTITION (year = 2015)")
        assert empty_filtered.schema == SHOW_PARTITIONS_SCHEMA
        assert empty_filtered.collect() == []

        # Register partitions out of order via Glue to verify sorted output (SPARK-33777).
        for year, month in [("2016", "3"), ("2015", "2"), ("2016", "2"), ("2015", "1")]:
            part_dir = root / f"year={year}" / f"month={month}"
            part_dir.mkdir(parents=True, exist_ok=True)
            glue.create_partition(
                DatabaseName="test_db",
                TableName=short_name,
                PartitionInput={
                    "Values": [year, month],
                    "StorageDescriptor": {"Location": str(part_dir)},
                },
            )

        df = spark.sql(f"SHOW PARTITIONS {table}")
        assert df.schema == SHOW_PARTITIONS_SCHEMA
        assert df.collect() == [
            Row(partition="year=2015/month=1"),
            Row(partition="year=2015/month=2"),
            Row(partition="year=2016/month=2"),
            Row(partition="year=2016/month=3"),
        ]

        # 3-part qualified name.
        assert spark.sql(f"SHOW PARTITIONS sail.{table}").count() == 4

        # Partial and full partition specs.
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (year = 2015)").collect() == [
            Row(partition="year=2015/month=1"),
            Row(partition="year=2015/month=2"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (month = 2)").collect() == [
            Row(partition="year=2015/month=2"),
            Row(partition="year=2016/month=2"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (year = 2015, month = 1)").collect() == [
            Row(partition="year=2015/month=1"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (month = 1, year = 2015)").collect() == [
            Row(partition="year=2015/month=1"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (year = 2099)").collect() == []
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (year = 2099, month = 1)").collect() == []

        # Case sensitivity of partition spec keys (SPARK-33667).
        prev_case = spark.conf.get("spark.sql.caseSensitive")
        try:
            spark.conf.set("spark.sql.caseSensitive", "false")
            assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (YEAR = 2015, Month = 1)").collect() == [
                Row(partition="year=2015/month=1"),
            ]

            spark.conf.set("spark.sql.caseSensitive", "true")
            with pytest.raises(PySparkException, match="PARTITIONS_NOT_FOUND"):
                spark.sql(f"SHOW PARTITIONS {table} PARTITION (YEAR = 2015)").collect()
        finally:
            spark.conf.set("spark.sql.caseSensitive", prev_case)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_show_partitions_null_escaping_and_typed_values(spark: SparkSession, tmp_path: Path) -> None:
    table = _table_name("show_part_special")
    root = tmp_path / "special"

    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING, dt DATE, d DECIMAL(10, 2)) USING parquet "
        f"PARTITIONED BY (p, dt, d) LOCATION '{escape_sql_string_literal(str(root))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(1, 'a/b', DATE '2025-01-02', CAST(23.40 AS DECIMAL(10, 2))), "
            "(2, 'a=b', DATE '2025-01-03', CAST(10.00 AS DECIMAL(10, 2))), "
            "(3, NULL, DATE '2025-01-04', CAST(5.50 AS DECIMAL(10, 2)))"
        )

        rows = spark.sql(f"SHOW PARTITIONS {table}").collect()
        assert rows == [
            Row(partition="p=__HIVE_DEFAULT_PARTITION__/dt=2025-01-04/d=5.50"),
            Row(partition="p=a%2Fb/dt=2025-01-02/d=23.40"),
            Row(partition="p=a%3Db/dt=2025-01-03/d=10.00"),
        ]

        # Filtering by NULL, escaped characters, DATE, and DECIMAL values.
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (p = NULL)").collect() == [
            Row(partition="p=__HIVE_DEFAULT_PARTITION__/dt=2025-01-04/d=5.50"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (p = 'a/b')").collect() == [
            Row(partition="p=a%2Fb/dt=2025-01-02/d=23.40"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (p = 'a=b')").collect() == [
            Row(partition="p=a%3Db/dt=2025-01-03/d=10.00"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (dt = DATE '2025-01-02', d = 23.4)").collect() == [
            Row(partition="p=a%2Fb/dt=2025-01-02/d=23.40"),
        ]

        # Empty string partition value in spec is rejected.
        with pytest.raises(PySparkException, match="empty string"):
            spark.sql(f"SHOW PARTITIONS {table} PARTITION (p = '')").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_show_partitions_typed_null_marker(spark: SparkSession, tmp_path: Path) -> None:
    table = _table_name("show_part_null")
    spark.sql(
        f"CREATE TABLE {table} (id INT, n INT, dt DATE, b BINARY) USING parquet "
        f"PARTITIONED BY (n, dt, b) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(1, NULL, NULL, NULL), (2, 1, DATE '2025-01-01', X'61'), (3, 2, DATE '2025-01-02', X'FF')"
        )
        marker = "__HIVE_DEFAULT_PARTITION__"
        expected = [Row(partition=f"n={marker}/dt={marker}/b={marker}")]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (n = '{marker}')").collect() == expected
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (dt='{marker}', n=NULL, b=NULL)").collect() == expected
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b = X'61')").collect() == [
            Row(partition="n=1/dt=2025-01-01/b=a")
        ]
        for literal in ("X'FF'", "X'EDA080'", "X'E282'"):
            assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b = {literal})").collect() == [
                Row(partition="n=2/dt=2025-01-02/b=\ufffd")
            ]
        for literal in ("''", "X''"):
            with pytest.raises(PySparkException, match="INVALID_PARTITION_SPEC"):
                spark.sql(f"SHOW PARTITIONS {table} PARTITION (b = {literal})").collect()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_show_partitions_unicode_order(spark: SparkSession, tmp_path: Path) -> None:
    table = _table_name("show_part_unicode")
    spark.sql(
        f"CREATE TABLE {table} (id INT, p STRING) USING parquet "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        # JVM string ordering compares UTF-16 code units, including surrogate pairs.
        spark.sql(f"INSERT INTO {table} VALUES (1, '\ue000'), (2, '😀')")  # noqa: S608
        assert spark.sql(f"SHOW PARTITIONS {table}").collect() == [Row(partition="p=😀"), Row(partition="p=\ue000")]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_replace_columns_updates_partition_type(spark, moto_endpoint, tmp_path):
    table = _table_name("replace_keys")
    glue = _glue_client(moto_endpoint)
    spark.sql(
        f"CREATE TABLE {table} (id INT, p INT) USING parquet PARTITIONED BY (p) "
        f"LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
    )
    try:
        spark.sql(f"ALTER TABLE {table} REPLACE COLUMNS (id INT, p BIGINT)")
        keys = glue.get_table(DatabaseName="test_db", Name=table.split(".")[1])["Table"]["PartitionKeys"]
        assert [key["Type"] for key in keys] == ["bigint"]
        previous = spark.conf.get("spark.sql.caseSensitive")
        try:
            spark.conf.set("spark.sql.caseSensitive", "true")
            with pytest.raises(PySparkException, match="Duplicate partition column"):
                spark.sql(f"ALTER TABLE {table} ADD COLUMNS (P STRING)")
        finally:
            spark.conf.set("spark.sql.caseSensitive", previous)
        assert spark.table(table).columns == ["id", "p"]
    finally:
        spark.sql(f"DROP TABLE {table}")


def test_show_partitions_hive_character_keys(spark: SparkSession, moto_endpoint: str, tmp_path: Path) -> None:
    glue = _glue_client(moto_endpoint)
    name = f"show_char_{uuid.uuid4().hex[:8]}"
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {"Location": str(tmp_path), "Columns": [{"Name": "id", "Type": "int"}]},
            "PartitionKeys": [
                {"Name": "c", "Type": "char(3)"},
                {"Name": "v", "Type": "varchar(3)"},
                {"Name": "n", "Type": "int"},
            ],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["春  ", "b", "1"], "StorageDescriptor": {"Location": str(tmp_path / "part")}},
        )
        show = f"SHOW PARTITIONS test_db.{name}"
        expected = [Row(partition="c=春  /v=b/n=1")]
        assert spark.sql(f"{show} PARTITION (c='春', v='b', n='001')").collect() == expected
        with pytest.raises(PySparkException, match="EXCEED_LIMIT_LENGTH"):
            spark.sql(f"{show} PARTITION (v='long')").collect()
        for key in ("spark.sql.legacy.skipTypeValidationOnAlterPartition", "spark.sql.legacy.charVarcharAsString"):
            previous = spark.conf.get(key)
            try:
                spark.conf.set(key, "true")
                assert spark.sql(f"{show} PARTITION (n='001')").collect() == []
                assert spark.sql(f"{show} PARTITION (n='bad')").collect() == []
                assert spark.sql(f"{show} PARTITION (n='1')").collect() == expected
                padded = [] if key.endswith("charVarcharAsString") else expected
                assert spark.sql(f"{show} PARTITION (c='春')").collect() == padded
            finally:
                spark.conf.set(key, previous)
        assert spark.sql(f"{show} PARTITION (n='001')").collect() == expected
        spark.sql(f"COMMENT ON COLUMN test_db.{name}.id IS 'identifier'")
        keys = glue.get_table(DatabaseName="test_db", Name=name)["Table"]["PartitionKeys"]
        assert [key["Type"] for key in keys] == ["char(3)", "varchar(3)", "int"]
        assert spark.sql(f"{show} PARTITION (c='春')").collect() == expected
        with pytest.raises(PySparkException, match="EXCEED_LIMIT_LENGTH"):
            spark.sql(f"{show} PARTITION (v='long')").collect()
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


@pytest.mark.parametrize("key_type", ["char(0)", "char(256)", "varchar(65536)"])
def test_show_partitions_invalid_character_width(spark, moto_endpoint, tmp_path, key_type):
    glue = _glue_client(moto_endpoint)
    name = f"show_width_{uuid.uuid4().hex[:8]}"
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"classification": "parquet"},
            "StorageDescriptor": {"Location": str(tmp_path), "Columns": [{"Name": "id", "Type": "int"}]},
            "PartitionKeys": [{"Name": "p", "Type": key_type}],
        },
    )
    try:
        with pytest.raises(PySparkException, match="Invalid Hive partition type"):
            spark.sql(f"SHOW PARTITIONS test_db.{name} PARTITION (p='a')").collect()
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


@contextlib.contextmanager
def _glue_session(handler):
    with serve_local_http(handler) as endpoint:
        envs = {
            "SAIL_CATALOG__LIST": f'[{{name="sail", type="glue", region="us-east-1", endpoint_url="{endpoint}"}}]',
            "AWS_ACCESS_KEY_ID": "testing",
            "AWS_SECRET_ACCESS_KEY": "testing",
        }
        with isolated_spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
            yield sessions.create()


def test_show_partitions_bare_delta_path_on_catalog_error(spark, tmp_path, monkeypatch):
    class Unavailable(BaseHTTPRequestHandler):
        def do_POST(self):
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"__type":"InvalidInputException","Message":"catalog unavailable"}')

    spark.createDataFrame([(1, 2)], ["id", "p"]).write.format("delta").partitionBy("p").save(str(tmp_path / "events"))
    (tmp_path / "empty").mkdir()
    log = tmp_path / "broken" / "_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000000.json").write_text('{"metaData":', encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    with _glue_session(Unavailable) as session:
        for name in ("missing", "empty"):
            with pytest.raises(PySparkException, match="catalog unavailable"):
                session.sql(f"SHOW PARTITIONS delta.`{name}`").collect()
        for path in ("broken", "./broken"):
            with pytest.raises(PySparkException, match="Invalid JSON in log record"):
                session.sql(f"SHOW PARTITIONS delta.`{path}`").collect()
        assert session.sql("SHOW PARTITIONS delta.`events`").collect() == [(2,)]
        with pytest.raises(PySparkException, match="DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN"):
            session.sql("SHOW PARTITIONS delta.`events` PARTITION (id=1)").collect()


def test_show_partitions_uses_resource_link_name(tmp_path):
    lookups = []
    expressions = []
    tables = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(read_request_body(self))
            target = self.headers.get("X-Amz-Target")
            if target == "AWSGlue.GetTable":
                tables.append(body["Name"])
                # A resource link can return the target's name and database.
                response = {
                    "Table": {
                        "Name": "events",
                        "DatabaseName": "producer",
                        "Parameters": {"classification": "parquet"},
                        "StorageDescriptor": {"Location": str(tmp_path), "Columns": [{"Name": "id", "Type": "int"}]},
                        "PartitionKeys": [{"Name": "p", "Type": "string"}, {"Name": "n", "Type": "int"}],
                    }
                }
            elif target in ("AWSGlue.GetPartitions", "AWSGlue.GetPartition"):
                lookups.append((body["DatabaseName"], body["TableName"]))
                if target == "AWSGlue.GetPartitions":
                    expressions.append(body.get("Expression"))
                    if body.get("Expression") == "p = 'rejected'":
                        self.send_response(400)
                        self.send_header("Content-Type", "application/json")
                        self.end_headers()
                        self.wfile.write(b'{"__type":"InvalidInputException","Message":"invalid expression"}')
                        return
                # A Spark placeholder normally requires a second lookup for scan metadata.
                serde = {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"}
                partition = {"Values": ["x", "1"], "StorageDescriptor": {"SerdeInfo": serde}}
                if target == "AWSGlue.GetPartition":
                    response = {"Partition": partition}
                elif body.get("Expression") and "NextToken" not in body:
                    response = {"Partitions": [{"Values": ["other", "1"]}], "NextToken": "second"}
                else:
                    response = {"Partitions": [partition]}
            else:
                self.send_error(400)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(response).encode())

    with _glue_session(Handler) as spark:
        show = "SHOW PARTITIONS consumer.linked_events"
        for spec in ("", " PARTITION (p='x')"):
            assert spark.sql(show + spec).collect() == [("p=x/n=1",)]
        assert spark.sql(f"{show} PARTITION (p='x', n=1)").collect() == [("p=x/n=1",)]
        assert spark.sql(f"{show} PARTITION (n=2)").collect() == []
        assert spark.sql(f"{show} PARTITION (p='rejected')").collect() == []
        assert spark.sql(f"{show} PARTITION (p='a/b')").collect() == []
    assert expressions == [None, "p = 'x'", "p = 'x'", None, "p = 'rejected'", None, None]
    assert lookups == [("consumer", "linked_events")] * (len(expressions) + 1)
    assert tables == ["linked_events"] * 6


def test_show_partitions_database_named_delta(spark: SparkSession, tmp_path: Path) -> None:
    name = f"show_delta_{uuid.uuid4().hex[:8]}"
    spark.sql("CREATE DATABASE delta")
    try:
        spark.sql(
            f"CREATE TABLE sail.delta.{name} (id INT, k INT) USING delta "
            f"PARTITIONED BY (k) LOCATION '{escape_sql_string_literal(str(tmp_path))}'"
        )
        spark.sql(f"INSERT INTO sail.delta.{name} VALUES (1, 10)")  # noqa: S608
        assert spark.sql(f"SHOW PARTITIONS delta.{name}").collect() == [Row(k=10)]
    finally:
        spark.sql("DROP DATABASE delta CASCADE")


def test_show_partitions_errors_and_table_kinds(spark: SparkSession, tmp_path: Path) -> None:
    non_part = _table_name("show_part_plain")
    part_tbl = _table_name("show_part_err")
    view_name = _table_name("show_part_view")
    temp_view = f"temp_view_{uuid.uuid4().hex[:8]}"
    delta_tbl = _table_name("show_part_delta")
    iceberg_tbl = _table_name("show_part_iceberg")

    spark.sql(
        f"CREATE TABLE {non_part} (id INT) USING parquet LOCATION '{escape_sql_string_literal(str(tmp_path / 'plain'))}'"
    )
    spark.sql(
        f"CREATE TABLE {part_tbl} (id INT, p INT) USING parquet "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path / 'part_err'))}'"
    )
    spark.sql(f"CREATE VIEW {view_name} AS SELECT 1 AS id")
    spark.range(1).createOrReplaceTempView(temp_view)
    spark.sql(
        f"CREATE TABLE {delta_tbl} (id INT, p INT, k STRING) USING delta "
        f"PARTITIONED BY (p, k) LOCATION '{escape_sql_string_literal(str(tmp_path / 'delta_tbl'))}'"
    )
    spark.sql(
        f"CREATE TABLE {iceberg_tbl} (id INT, p INT) USING iceberg "
        f"PARTITIONED BY (p) LOCATION '{escape_sql_string_literal(str(tmp_path / 'iceberg_tbl'))}'"
    )
    try:
        with pytest.raises(PySparkException, match=r"INVALID_PARTITION_OPERATION\.PARTITION_SCHEMA_IS_EMPTY"):
            spark.sql(f"SHOW PARTITIONS {non_part}").collect()

        with pytest.raises(PySparkException, match="PARTITIONS_NOT_FOUND"):
            spark.sql(f"SHOW PARTITIONS {part_tbl} PARTITION (id = 1)").collect()

        with pytest.raises(PySparkException, match="DUPLICATE_KEY"):
            spark.sql(f"SHOW PARTITIONS {part_tbl} PARTITION (p = 1, p = 2)").collect()

        with pytest.raises(PySparkException, match=r"INVALID_SQL_SYNTAX\.EMPTY_PARTITION_VALUE"):
            spark.sql(f"SHOW PARTITIONS {part_tbl} PARTITION (p)").collect()

        with pytest.raises(PySparkException, match=r"EXPECT_TABLE_NOT_VIEW\.NO_ALTERNATIVE"):
            spark.sql(f"SHOW PARTITIONS {view_name}").collect()

        with pytest.raises(PySparkException, match=r"EXPECT_TABLE_NOT_VIEW\.NO_ALTERNATIVE"):
            spark.sql(f"SHOW PARTITIONS {temp_view}").collect()

        with pytest.raises(PySparkException, match="not supported"):
            spark.sql(f"SHOW PARTITIONS {iceberg_tbl}").collect()

        # Delta tables registered in Glue retain typed-column SHOW PARTITIONS semantics.
        spark.sql(f"INSERT INTO {delta_tbl} VALUES (1, 10, 'x'), (2, 20, NULL)")  # noqa: S608
        delta_df = spark.sql(f"SHOW PARTITIONS {delta_tbl}")
        assert delta_df.schema == StructType([StructField("p", IntegerType()), StructField("k", StringType())])
        assert delta_df.orderBy("p").collect() == [Row(p=10, k="x"), Row(p=20, k=None)]
    finally:
        with contextlib.suppress(Exception):
            spark.catalog.dropTempView(temp_view)
        for stmt in [
            f"DROP VIEW IF EXISTS {view_name}",
            f"DROP TABLE IF EXISTS {non_part}",
            f"DROP TABLE IF EXISTS {part_tbl}",
            f"DROP TABLE IF EXISTS {delta_tbl}",
            f"DROP TABLE IF EXISTS {iceberg_tbl}",
        ]:
            with contextlib.suppress(Exception):
                spark.sql(stmt)


def test_unregistered_partition_read_logs_warning(moto_endpoint: str, tmp_path: Path) -> None:
    db = f"warn_part_{uuid.uuid4().hex[:8]}"
    root = tmp_path / "events"
    stderr_log = tmp_path / "server_stderr.log"
    catalog_config = (
        f'[{{name="sail", type="glue", catalog_id="123456789012", region="us-east-1", endpoint_url="{moto_endpoint}"}}]'
    )
    envs = {
        "SAIL_CATALOG__LIST": catalog_config,
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": moto_endpoint,
        "AWS_ALLOW_HTTP": "true",
        "RUST_LOG": "sail_plan::resolver::query::catalog_partition=warn",
    }

    with (
        isolated_spark_connect_server(envs=envs, stderr_path=stderr_log) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        spark = sessions.create()
        spark.sql(f"CREATE DATABASE {db}")
        try:
            spark.sql(
                f"CREATE TABLE {db}.events (id INT, region STRING) USING parquet "
                f"PARTITIONED BY (region) LOCATION '{escape_sql_string_literal(str(root))}'"
            )
            # Reading a partitioned table with no registered partitions returns 0 rows and logs a warning.
            assert spark.table(f"{db}.events").collect() == []
            assert spark.sql(f"SHOW PARTITIONS {db}.events").collect() == []

            # Once a partition is registered, SHOW PARTITIONS and reads see it without logging another warning.
            spark.sql(f"INSERT INTO {db}.events VALUES (1, 'us')")  # noqa: S608
            assert spark.sql(f"SHOW PARTITIONS {db}.events").collect() == [Row(partition="region=us")]
            spark.sql(f"USE {db}")
            assert spark.sql("SHOW PARTITIONS events").collect() == [Row(partition="region=us")]
            assert spark.table(f"{db}.events").collect() == [Row(id=1, region="us")]
        finally:
            with contextlib.suppress(Exception):
                spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")

    log_text = stderr_log.read_text(encoding="utf-8")
    warn_lines = [line for line in log_text.splitlines() if "0 registered partitions" in line]
    assert len(warn_lines) == 1, f"Expected exactly 1 zero-partition WARN log, got:\n{log_text}"
    assert "WARN" in warn_lines[0]
    assert f"{db}.events" in warn_lines[0]
    assert "SHOW PARTITIONS" in warn_lines[0]


def test_show_partitions_timestamp_with_session_time_zone(spark: SparkSession, tmp_path: Path) -> None:
    table = _table_name("show_part_ts_tz")
    est_table = _table_name("show_part_ts_sysv")
    submin_table = _table_name("show_part_ts_submin")
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.sql("SET TIME ZONE 'America/New_York'")
        spark.sql(
            f"CREATE TABLE {table} (id INT, ts TIMESTAMP) USING parquet "
            f"PARTITIONED BY (ts) LOCATION '{escape_sql_string_literal(str(tmp_path / 'ny'))}'"
        )
        spark.sql(
            f"INSERT INTO {table} VALUES "  # noqa: S608
            "(1, TIMESTAMP '2024-07-15 12:30:00'), "
            "(2, TIMESTAMP '2024-11-03 08:00:00')"
        )
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (ts = '2024-07-15 12:30:00')").collect() == [
            Row(partition="ts=2024-07-15 12%3A30%3A00"),
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (ts = TIMESTAMP '2024-11-03 08:00:00')").collect() == [
            Row(partition="ts=2024-11-03 08%3A00%3A00"),
        ]

        spark.sql("SET TIME ZONE 'SystemV/EST5EDT'")
        spark.sql(
            f"CREATE TABLE {est_table} (id INT, ts TIMESTAMP) USING parquet "
            f"PARTITIONED BY (ts) LOCATION '{escape_sql_string_literal(str(tmp_path / 'sysv'))}'"
        )
        spark.sql(
            f"INSERT INTO {est_table} VALUES (1, TIMESTAMP '2024-07-15 12:30:45.123456')"  # noqa: S608
        )
        assert spark.sql(
            f"SHOW PARTITIONS {est_table} PARTITION (ts = TIMESTAMP '2024-07-15 12:30:45.123456')"
        ).collect() == [Row(partition="ts=2024-07-15 12%3A30%3A45.123456")]

        spark.sql("SET TIME ZONE '+05:30:45'")
        spark.sql(
            f"CREATE TABLE {submin_table} (id INT, ts TIMESTAMP) USING parquet "
            f"PARTITIONED BY (ts) LOCATION '{escape_sql_string_literal(str(tmp_path / 'submin'))}'"
        )
        spark.sql(
            f"INSERT INTO {submin_table} VALUES (1, TIMESTAMP '2024-07-15 22:00:45.123456')"  # noqa: S608
        )
        assert spark.sql(
            f"SHOW PARTITIONS {submin_table} PARTITION (ts = TIMESTAMP '2024-07-15 22:00:45.123456')"
        ).collect() == [Row(partition="ts=2024-07-15 22%3A00%3A45.123456")]

        delta_path = tmp_path / "delta"
        delta_loc = str(delta_path).replace("`", "``")
        spark.sql("SELECT 1 AS id, TIMESTAMP '2024-07-15 22:00:45' AS ts").write.format("delta").partitionBy("ts").save(
            str(delta_path)
        )
        assert (
            len(
                spark.sql(
                    f"SHOW PARTITIONS delta.`{delta_loc}` PARTITION (ts = TIMESTAMP '2024-07-15 22:00:45')"
                ).collect()
            )
            == 1
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
        for tbl in (table, est_table, submin_table):
            with contextlib.suppress(Exception):
                spark.sql(f"DROP TABLE IF EXISTS {tbl}")
