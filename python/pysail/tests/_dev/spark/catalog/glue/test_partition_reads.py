# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import contextlib
import io
import json
import uuid
from datetime import date
from decimal import Decimal
from http.server import BaseHTTPRequestHandler
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlsplit

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import HttpWaitStrategy, LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import assume_silo_role, serve_local_http
from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_ALIAS,
    SILO_IMAGE,
    SILO_INTERNAL_ENDPOINT,
    SILO_PORT,
    SILO_REGION,
    VENDED_ACCESS_DELEGATION,
    published_host,
    pull_image,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

JSON_PARTITION = {
    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
    "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
}


def add_partition(glue, name, value, descriptor):
    glue.create_partition(
        DatabaseName="test_db",
        TableName=name,
        PartitionInput={"Values": [value], "StorageDescriptor": descriptor},
    )


def add_parquet_partition(glue, name, tmp_path, value, row):
    path = tmp_path / f"parquet-{value}"
    path.mkdir()
    pq.write_table(pa.table({key: [x] for key, x in row.items()}), path / "data.parquet")
    add_partition(glue, name, value, {"Location": str(path)})


def add_json_partition(glue, name, tmp_path, value, row):
    path = tmp_path / f"json-{value}"
    path.mkdir()
    (path / "data.json").write_text(json.dumps(row))
    add_partition(glue, name, value, {"Location": f"file:{path}", **JSON_PARTITION})


def test_registered_partition_reads(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    table = "test_db.registered_partition_reads"
    root = tmp_path / "root"
    stale = root / "p=99" / "day=2000-01-01" / "label=old"
    stale.mkdir(parents=True)
    pq.write_table(pa.table({"id": [99]}), stale / "data.parquet")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, p INT, day DATE, label STRING) USING parquet "
        f"PARTITIONED BY (p, day, label) LOCATION '{root.as_uri()}'"
    )
    try:
        empty = spark.table(table)
        assert empty.collect() == []
        assert empty.where("p = 7").inputFiles() == []
        with pytest.raises(Exception, match="MULTI_SOURCES_UNSUPPORTED_FOR_EXPRESSION"):
            empty.alias("a").join(empty.alias("b"), "id", "left").selectExpr("input_file_name()").collect()
        parquet_dir = tmp_path / "outside[1]"
        parquet_dir.mkdir()
        pq.write_table(pa.table({"id": [1], "p": [999]}), parquet_dir / "data.parquet")
        (parquet_dir / "empty.parquet").touch()
        nested_stale = parquet_dir / "p=stale"
        nested_stale.mkdir()
        pq.write_table(pa.table({"id": [100]}), nested_stale / "data.parquet")
        second_dir = parquet_dir / "another=partition"
        second_dir.mkdir()
        pq.write_table(pa.table({"id": [3]}), second_dir / "data.parquet")
        json_dir = root / "p=wrong"
        json_dir.mkdir()
        (json_dir / "data.json").write_text(json.dumps({"ID": 2}))
        for values, descriptor in [
            (["007", "2025-02", "x%2Fy"], {"Location": str(parquet_dir)}),
            (
                ["8", "2025-01-02", "local"],
                {
                    "Location": str(second_dir),
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                },
            ),
            (
                ["__HIVE_DEFAULT_PARTITION__", "2025-01-03", "other"],
                {
                    "Location": f"file:{json_dir}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
                },
            ),
        ]:
            glue.create_partition(
                DatabaseName="test_db",
                TableName="registered_partition_reads",
                PartitionInput={"Values": values, "StorageDescriptor": descriptor},
            )
        frame = spark.table(table)
        assert frame.columns == ["id", "p", "day", "label"]
        assert frame.orderBy("id").collect() == [
            (1, 7, date(2025, 2, 1), "x%2Fy"),
            (2, None, date(2025, 1, 3), "other"),
            (3, 8, date(2025, 1, 2), "local"),
        ]
        assert frame.where("p = 7").select("id").collect() == [(1,)]
        assert frame.where("p IS NULL").select("id").collect() == [(2,)]
        assert {unquote(uri) for uri in frame.inputFiles()} == {
            unquote((parquet_dir / "data.parquet").as_uri()),
            unquote((parquet_dir / "empty.parquet").as_uri()),
            unquote((json_dir / "data.json").as_uri()),
            unquote((second_dir / "data.parquet").as_uri()),
        }
        # The filtered JSON scan must not sample a different partition in the same store.
        bad_json = root / "unreadable-json"
        bad_json.mkdir()
        (bad_json / "invalid.json.gz").write_bytes(b"invalid gzip")
        json_format = {"SerdeInfo": {"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"}}
        for value, location in [("9", str(bad_json)), ("10", "unavailable://other-store/data")]:
            glue.create_partition(
                DatabaseName="test_db",
                TableName="registered_partition_reads",
                PartitionInput={
                    "Values": [value, "2025-03", "unreadable"],
                    "StorageDescriptor": {"Location": location, **json_format},
                },
            )
        glue.create_partition(
            DatabaseName="test_db",
            TableName="registered_partition_reads",
            PartitionInput={
                "Values": ["11", "2025-03", "unsupported"],
                "StorageDescriptor": {
                    "Location": str(root / "orc"),
                    "InputFormat": "org.apache.hadoop.hive.ql.io.orc.OrcInputFormat",
                },
            },
        )
        selected = spark.table(table).where("p IS NULL")
        assert selected.select("id").collect() == [(2,)]
        assert [unquote(uri) for uri in selected.inputFiles()] == [unquote((json_dir / "data.json").as_uri())]
        with pytest.raises(Exception, match="unavailable"):
            spark.table(table).where("p = 10").collect()

        with pytest.raises(Exception, match="orc"):
            spark.table(table).where("p = 11").collect()

        glue.create_partition(
            DatabaseName="test_db",
            TableName="registered_partition_reads",
            PartitionInput={
                "Values": ["invalid", "bad-date", "legacy"],
                "StorageDescriptor": {"Location": str(parquet_dir)},
            },
        )
        ansi = "spark.sql.ansi.enabled"
        previous = spark.conf.get(ansi)
        try:
            spark.conf.set(ansi, "false")
            assert spark.table(table).where("label = 'legacy'").select("p", "day").collect() == [(None, None)]
        finally:
            spark.conf.set(ansi, previous)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_registered_decimal_with_nested_directory(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    root = tmp_path / "partition"
    nested = root / "child"
    nested.mkdir(parents=True)
    (root / "data.json").write_text('{"id":1}')
    (nested / "data.json").write_text('{"id":2}')
    table = "test_db.registered_decimal_partition"
    spark.sql(
        f"CREATE TABLE {table} (id INT, p DECIMAL(6,2)) USING json PARTITIONED BY (p) LOCATION '{tmp_path.as_uri()}'"
    )
    try:
        fullwidth_decimal = "９.９９５E-１"  # noqa: RUF001
        for value, path in [("1E+2", root), (fullwidth_decimal, nested)]:
            glue.create_partition(
                DatabaseName="test_db",
                TableName="registered_decimal_partition",
                PartitionInput={"Values": [value], "StorageDescriptor": {"Location": str(path)}},
            )
        assert spark.table(table).orderBy("id").collect() == [(1, Decimal("100.00")), (2, Decimal("1.00"))]
        mode = nested.stat().st_mode
        nested.chmod(0)
        try:
            parent = spark.table(table).where("p = 100")
            assert parent.collect() == [(1, Decimal("100.00"))]
            assert parent.inputFiles() == [(root / "data.json").as_uri()]
        finally:
            nested.chmod(mode)
        ansi = "spark.sql.ansi.enabled"
        previous = spark.conf.get(ansi)
        try:
            spark.conf.set(ansi, "false")
            for value in ["\u00a01.00", ".-1", "1E-2147483649", "\x1f3.25"]:
                glue.create_partition(
                    DatabaseName="test_db",
                    TableName="registered_decimal_partition",
                    PartitionInput={"Values": [value], "StorageDescriptor": {"Location": str(root)}},
                )
            assert spark.table(table).where("p IS NULL").count() == 3
            assert spark.table(table).where("p = 3.25").count() == 1
        finally:
            spark.conf.set(ansi, previous)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_registered_csv_partition_options(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    table = "test_db.registered_csv_partitions"
    spark.sql(
        f"CREATE TABLE {table} (id INT, value STRING, p INT) USING parquet PARTITIONED BY (p) LOCATION '{tmp_path.as_uri()}'"
    )
    try:
        for p, delimiter in [(1, "|"), (2, ";")]:
            path = tmp_path / str(p)
            path.mkdir()
            (path / "part.csv").write_text(f"{p}{delimiter}'a{delimiter}b'\n")
            glue.create_partition(
                DatabaseName="test_db",
                TableName="registered_csv_partitions",
                PartitionInput={
                    "Values": [str(p)],
                    "StorageDescriptor": {
                        "Location": str(path),
                        "SerdeInfo": {
                            "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                            "Parameters": {"separatorChar": delimiter, "quoteChar": "'"},
                        },
                    },
                },
            )
        assert spark.table(table).orderBy("p").collect() == [(1, "a|b", 1), (2, "a;b", 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_registered_binary_partition_reads_empty_file(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_binary_partition"
    path = tmp_path / "partition"
    path.mkdir()
    (path / "empty.bin").touch()
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "binaryFile"},
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "path", "Type": "string"},
                    {"Name": "modificationTime", "Type": "timestamp"},
                    {"Name": "length", "Type": "bigint"},
                    {"Name": "content", "Type": "binary"},
                ],
                "Location": str(tmp_path),
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["7"], "StorageDescriptor": {"Location": str(path)}},
        )
        assert spark.table(f"test_db.{name}").select("p", "length", "content").collect() == [(7, 0, b"")]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_registered_text_partitions(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_text_partitions"
    table = f"test_db.{name}"
    spark.sql(
        f"CREATE TABLE {table} (value STRING, p INT) USING parquet PARTITIONED BY (p) LOCATION '{tmp_path.as_uri()}'"
    )
    try:
        for p in (1, 2):
            path = tmp_path / str(p)
            path.mkdir()
            (path / "data.txt").write_text(f"line {p}\n")
            descriptor = {"Location": str(path), "InputFormat": "org.apache.hadoop.mapred.TextInputFormat"}
            if p == 2:
                descriptor["SerdeInfo"] = {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"}
            glue.create_partition(
                DatabaseName="test_db",
                TableName=name,
                PartitionInput={"Values": [str(p)], "StorageDescriptor": descriptor},
            )
        assert spark.table(table).orderBy("p").collect() == [("line 1", 1), ("line 2", 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_registered_csv_inherits_table_serde(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_csv_inherits_table_serde"
    table = f"test_db.{name}"
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "int"}, {"Name": "value", "Type": "string"}],
                "Location": str(tmp_path),
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": "|", "quoteChar": "'"},
                },
            },
        },
    )
    try:
        for p, separator in [(1, "|"), (2, ";")]:
            path = tmp_path / str(p)
            path.mkdir()
            (path / "data.csv").write_text(f"{p}{separator}'a{separator}b'\n")
            descriptor = {"Location": str(path)}
            if p == 2:
                descriptor["InputFormat"] = "org.apache.hadoop.mapred.TextInputFormat"
                descriptor["SerdeInfo"] = {"Parameters": {"separatorChar": separator}}
            glue.create_partition(
                DatabaseName="test_db",
                TableName=name,
                PartitionInput={"Values": [str(p)], "StorageDescriptor": descriptor},
            )
        assert spark.table(table).orderBy("p").collect() == [(1, "a|b", 1), (2, "a;b", 2)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.mark.spark(version=">=4.1", reason="Uses the Python range data source with filter pushdown")
def test_partitioned_python_table_keeps_its_reader(spark, moto_endpoint):
    from pysail.testing._dev.spark.datasource import RangeDataSource

    spark.dataSource.register(RangeDataSource)
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_python_table"
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": RangeDataSource.name(),
                "option.start": "42",
                "option.end": "43",
            },
            "StorageDescriptor": {"Columns": []},
            "PartitionKeys": [{"Name": "id", "Type": "bigint"}],
        },
    )
    try:
        assert spark.table(f"test_db.{name}").collect() == [(42,)]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_registered_json_provider_alias(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_json_provider_alias"
    (tmp_path / "data.json").write_text('{"id": 42}')
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "org.apache.spark.sql.json"},
            "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"}]},
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["3"],
                "StorageDescriptor": {
                    "Location": str(tmp_path),
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                },
            },
        )
        assert spark.table(f"test_db.{name}").collect() == [(42, 3)]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_registered_partition_supplies_format(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_partition_supplies_format"
    path = tmp_path / "partition"
    path.mkdir()
    pq.write_table(pa.table({"id": [42]}), path / "data.parquet")
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "bigint"}], "Location": str(tmp_path)},
            "PartitionKeys": [{"Name": "p", "Type": "float"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1.0000000596046448"],
                "StorageDescriptor": {
                    "Location": str(path),
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                },
            },
        )
        # This value rounds up when parsed directly to FLOAT. Narrowing a DOUBLE rounds it down.
        assert spark.table(f"test_db.{name}").where("p > 1.0").collect() == [(42, 1.0 + 2**-23)]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_temporary_views_read_the_current_registered_partitions(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_partition_views"
    table = f"test_db.{name}"
    root = tmp_path / "root"
    root.mkdir()
    spark.sql(f"CREATE TABLE {table} (id BIGINT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'")
    try:
        add_parquet_partition(glue, name, tmp_path, "1", {"id": 1})
        spark.sql(f"CREATE TEMPORARY VIEW one_scan AS SELECT id, p FROM {table}")  # noqa: S608
        assert sorted(spark.table("one_scan").collect()) == [(1, 1)]
        # The JSON partition is read in another scan than the Parquet partitions.
        add_json_partition(glue, name, tmp_path, "2", {"id": 2})
        assert sorted(spark.table("one_scan").collect()) == [(1, 1), (2, 2)]
        spark.sql(f"CREATE TEMPORARY VIEW two_scans AS SELECT id, p FROM {table}")  # noqa: S608
        assert sorted(spark.table("two_scans").collect()) == [(1, 1), (2, 2)]
        add_parquet_partition(glue, name, tmp_path, "3", {"id": 3})
        for view in ["one_scan", "two_scans"]:
            assert sorted(spark.table(view).collect()) == [(1, 1), (2, 2), (3, 3)]
    finally:
        spark.sql("DROP VIEW IF EXISTS one_scan")
        spark.sql("DROP VIEW IF EXISTS two_scans")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_view_over_one_scan_rejects_dropped_column_when_table_expands_to_several_scans(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "registered_partition_view_rescan"
    table = f"test_db.{name}"
    root = tmp_path / "root"
    root.mkdir()
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, b INT, p INT) USING parquet PARTITIONED BY (p) LOCATION '{root.as_uri()}'"
    )
    queries = {
        "rescan_plain": f"SELECT id, p FROM {table}",  # noqa: S608
        "rescan_filter": f"SELECT id, p FROM {table} WHERE b > 0",  # noqa: S608
        "rescan_star": f"SELECT * FROM {table}",  # noqa: S608
    }
    try:
        add_parquet_partition(glue, name, tmp_path, "1", {"id": 1, "b": 10})
        for view, query in queries.items():
            spark.sql(f"CREATE TEMPORARY VIEW {view} AS {query}")
        # Expanding to two scan formats with the same schema works seamlessly.
        add_json_partition(glue, name, tmp_path, "2", {"id": 2, "b": 20})
        assert sorted(spark.table("rescan_plain").collect()) == [(1, 1), (2, 2)]
        # Dropping column `b` is rejected under Spark V2Reference whole-schema validation.
        stored = glue.get_table(DatabaseName="test_db", Name=name)["Table"]
        table_input = {
            key: stored[key]
            for key in ["Name", "StorageDescriptor", "PartitionKeys", "TableType", "Parameters"]
            if key in stored
        }
        columns = table_input["StorageDescriptor"]["Columns"]
        table_input["StorageDescriptor"]["Columns"] = [column for column in columns if column["Name"] != "b"]
        glue.update_table(DatabaseName="test_db", TableInput=table_input)

        for view in queries:
            with pytest.raises(Exception, match="INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION"):
                spark.table(view).collect()
    finally:
        for view in queries:
            spark.sql(f"DROP VIEW IF EXISTS {view}")
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_read_spark_hive_provider_open_csv_and_reject_lazy_simple_csv(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "hive_open_csv"
    part_dir = tmp_path / "p=alpha"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("id|label\n1|first\n2|second\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": "hive",
                "classification": "csv",
                "skip.header.line.count": "1",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {
                        "separatorChar": "|",
                        "path": tmp_path.as_uri(),
                    },
                },
            },
            "PartitionKeys": [{"Name": "p"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["alpha"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        part_beta = tmp_path / "p=beta"
        part_beta.mkdir(parents=True)
        (part_beta / "data.csv").write_text("id|label\n3|third\n")
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["beta"],
                "StorageDescriptor": {
                    "Location": f"file://{part_beta}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                        "Parameters": {"separatorChar": "|"},
                    },
                },
            },
        )
        df = spark.table(f"test_db.{name}")
        rows = df.orderBy("id").collect()
        assert rows == [(1, "first", "alpha"), (2, "second", "alpha"), (3, "third", "beta")]
        assert spark.table(f"test_db.{name}").where("p = 'alpha'").count() == 2
        assert spark.table(f"test_db.{name}").where("p = 'beta'").collect() == [(3, "third", "beta")]
        assert spark.table(f"test_db.{name}").where("NULL").collect() == []

        # A LazySimpleSerDe partition on a CSV table must be rejected when selected,
        # while still allowing pruned reads of other partitions.
        part_lazy = tmp_path / "p=lazy"
        part_lazy.mkdir(parents=True)
        (part_lazy / "data.csv").write_text('MISSING|"quoted"\n')
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["lazy"],
                "StorageDescriptor": {
                    "Location": f"file://{part_lazy}",
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                        "Parameters": {"field.delim": "|", "serialization.null.format": "MISSING"},
                    },
                },
            },
        )
        assert spark.table(f"test_db.{name}").where("p = 'beta'").collect() == [(3, "third", "beta")]
        with pytest.raises(Exception, match="LazySimpleSerDe"):
            spark.table(f"test_db.{name}").where("p = 'lazy'").collect()
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)

    # A LazySimpleSerDe table classified as CSV must be rejected rather than silently misreading
    # null sentinels or stripping literal quotes.
    lazy_name = "lazy_simple_csv_rejected"
    lazy_dir = tmp_path / lazy_name
    lazy_dir.mkdir(parents=True)
    (lazy_dir / "data.csv").write_text('MISSING|"quoted"\n')
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": lazy_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": "hive",
                "classification": "csv",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "a", "Type": "string"},
                    {"Name": "b", "Type": "string"},
                ],
                "Location": f"file://{lazy_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
                    "Parameters": {
                        "field.delim": "|",
                        "serialization.null.format": "MISSING",
                    },
                },
            },
        },
    )
    try:
        with pytest.raises(Exception, match="LazySimpleSerDe"):
            spark.table(f"test_db.{lazy_name}").collect()
        with pytest.raises(Exception, match="LazySimpleSerDe"):
            spark.sql(f"INSERT INTO test_db.{lazy_name} VALUES ('x', 'y')")  # noqa: S608
    finally:
        glue.delete_table(DatabaseName="test_db", Name=lazy_name)


def test_read_spark_csv_provider_alias_with_options(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "spark_csv_provider_alias"
    part_dir = tmp_path / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("id;label\n10;ten\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "spark.sql.sources.provider": "org.apache.spark.sql.csv",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "Location": tmp_path.as_uri(),
                "SerdeInfo": {
                    "Parameters": {
                        "delimiter": ";",
                        "header": "true",
                    },
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        assert spark.table(f"test_db.{name}").collect() == [(10, "ten", 1)]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_read_binary_and_tinyint_ansi_overflow_partition(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "binary_and_tinyint_part"
    part_dir = tmp_path / "part"
    part_dir.mkdir()
    pq.write_table(pa.table({"id": pa.array([1], type=pa.int32())}), part_dir / "data.parquet")

    spark.sql(
        f"CREATE TABLE test_db.{name} (id INT, b BINARY, t TINYINT) USING parquet "
        f"PARTITIONED BY (b, t) LOCATION '{tmp_path.as_uri()}'"
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["hello", "7"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        rows = spark.table(f"test_db.{name}").collect()
        assert rows == [(1, bytearray(b"hello"), 7)]

        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["overflow", "200"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        ansi = "spark.sql.ansi.enabled"
        previous = spark.conf.get(ansi)
        try:
            spark.conf.set(ansi, "true")
            with pytest.raises(Exception, match=r"overflow|CAST|TINYINT|Int8|200"):
                spark.table(f"test_db.{name}").collect()
            spark.conf.set(ansi, "false")
            rows = sorted(
                ((r.id, bytes(r.b), r.t) for r in spark.table(f"test_db.{name}").collect()),
                key=lambda x: x[1],
            )
            assert rows == [(1, b"hello", 7), (1, b"overflow", None)]
        finally:
            spark.conf.set(ansi, previous)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS test_db.{name}")


def test_read_csv_partition_explicit_zero_header_overrides_table_header(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "csv_zero_header_override"
    part_with_header = tmp_path / "p=1"
    part_without_header = tmp_path / "p=2"
    part_with_header.mkdir(parents=True)
    part_without_header.mkdir(parents=True)
    (part_with_header / "data.csv").write_text("id,label\n1,one\n")
    (part_without_header / "data.csv").write_text("11,eleven\n12,twelve\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "csv",
                "skip.header.line.count": "1",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "Location": tmp_path.as_uri(),
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ","},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": f"file://{part_with_header}"},
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["2"],
                "Parameters": {"skip.header.line.count": "0"},
                "StorageDescriptor": {"Location": f"file://{part_without_header}"},
            },
        )
        assert spark.table(f"test_db.{name}").orderBy("id").collect() == [
            (1, "one", 1),
            (11, "eleven", 2),
            (12, "twelve", 2),
        ]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_read_spark_json_table_with_placeholder_lazy_simple_serde(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "spark_json_placeholder_serde"
    part_dir = tmp_path / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.json").write_text('{"id": 1, "label": "one"}\n')

    # Spark persists `USING json` Glue tables with placeholder LazySimpleSerDe and no classification.
    sd = {
        "Columns": [
            {"Name": "id", "Type": "int"},
            {"Name": "label", "Type": "string"},
        ],
        "Location": tmp_path.as_uri(),
        "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        "SerdeInfo": {
            "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "Parameters": {"path": tmp_path.as_uri()},
        },
    }
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "json"},
            "StorageDescriptor": sd,
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        part_sd = {**sd, "Location": f"file://{part_dir}"}
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["1"], "StorageDescriptor": part_sd},
        )
        assert spark.table(f"test_db.{name}").collect() == [(1, "one", 1)]

        # Appending via Sail into the existing partition and a new partition must both succeed.
        spark.sql(f"INSERT INTO test_db.{name} VALUES (2, 'two', 1), (3, 'three', 2)")  # noqa: S608
        spark.sql(f"INSERT INTO test_db.{name} VALUES (4, 'four', 2)")  # noqa: S608
        assert sorted(spark.table(f"test_db.{name}").collect()) == [
            (1, "one", 1),
            (2, "two", 1),
            (3, "three", 2),
            (4, "four", 2),
        ]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_read_csv_serde_multiline_option_preserved(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "csv_serde_multiline"
    part_dir = tmp_path / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text('1,"line1\nline2"\n')

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "csv"},
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "text", "Type": "string"},
                ],
                "Location": tmp_path.as_uri(),
                "SerdeInfo": {
                    "Parameters": {
                        "multiLine": "true",
                        "path": tmp_path.as_uri(),
                    },
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        assert spark.table(f"test_db.{name}").collect() == [(1, "line1\nline2", 1)]

        # Reader-only `multiLine` option must not block appending rows to the partition.
        spark.sql(f"INSERT INTO test_db.{name} VALUES (2, 'single', 1)")  # noqa: S608
        assert sorted(spark.table(f"test_db.{name}").collect()) == [
            (1, "line1\nline2", 1),
            (2, "single", 1),
        ]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


def test_read_csv_rejects_unsupported_skip_header_line_count(spark, moto_endpoint, tmp_path):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)

    table_name = "csv_skip_header_two_table"
    table_dir = tmp_path / table_name
    part_dir = table_dir / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.csv").write_text("meta1,meta2\nid,label\n1,one\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "csv",
                "skip.header.line.count": "2",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "Location": f"file://{table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ","},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": f"file://{part_dir}"},
            },
        )
        with pytest.raises(Exception, match=r"unsupported skip\.header\.line\.count=2"):
            spark.table(f"test_db.{table_name}").collect()
        with pytest.raises(Exception, match=r"unsupported skip\.header\.line\.count=2"):
            spark.sql(f"INSERT INTO test_db.{table_name} VALUES (2, 'two', 2)")  # noqa: S608
        assert not (table_dir / "p=2").exists()
    finally:
        spark.sql(f"DROP TABLE IF EXISTS test_db.{table_name}")

    part_table_name = "csv_skip_header_two_partition"
    part_table_dir = tmp_path / part_table_name
    p1_dir = part_table_dir / "p=1"
    p2_dir = part_table_dir / "p=2"
    p1_dir.mkdir(parents=True)
    p2_dir.mkdir(parents=True)
    (p1_dir / "data.csv").write_text("id,label\n1,one\n")
    (p2_dir / "data.csv").write_text("meta1,meta2\nid,label\n2,two\n")

    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": part_table_name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "classification": "csv",
                "skip.header.line.count": "1",
            },
            "StorageDescriptor": {
                "Columns": [
                    {"Name": "id", "Type": "int"},
                    {"Name": "label", "Type": "string"},
                ],
                "Location": f"file://{part_table_dir}",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ","},
                },
            },
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_table_name,
            PartitionInput={
                "Values": ["1"],
                "StorageDescriptor": {"Location": f"file://{p1_dir}"},
            },
        )
        glue.create_partition(
            DatabaseName="test_db",
            TableName=part_table_name,
            PartitionInput={
                "Values": ["2"],
                "Parameters": {"skip.header.line.count": "2"},
                "StorageDescriptor": {"Location": f"file://{p2_dir}"},
            },
        )
        assert spark.sql(f"SELECT id, label, p FROM test_db.{part_table_name} WHERE p = 1").collect() == [  # noqa: S608
            (1, "one", 1)
        ]
        with pytest.raises(Exception, match=r"unsupported skip\.header\.line\.count=2"):
            spark.table(f"test_db.{part_table_name}").collect()
        with pytest.raises(Exception, match="incompatible option 'header'"):
            spark.sql(f"INSERT INTO test_db.{part_table_name} VALUES (3, 'three', 2)")  # noqa: S608
        assert sorted(p.name for p in p2_dir.iterdir()) == ["data.csv"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS test_db.{part_table_name}")


@pytest.mark.parametrize("table_parameters", [{}, {"classification": "json"}], ids=["unclassified", "stale_table_hint"])
def test_spark_parquet_partition_classification_with_sequencefile_descriptor(
    spark, moto_endpoint, tmp_path, table_parameters
):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "classified_parquet_partition"
    part_dir = tmp_path / "p=1"
    part_dir.mkdir()
    pq.write_table(pa.table({"id": [42]}), part_dir / "data.parquet")
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "parquet", **table_parameters},
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
            "StorageDescriptor": {
                "Columns": [{"Name": "id", "Type": "bigint"}],
                "Location": tmp_path.as_uri(),
                "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
            },
        },
    )
    try:
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={
                "Values": ["1"],
                "Parameters": {"classification": "parquet"},
                "StorageDescriptor": {
                    "Location": str(part_dir),
                    "InputFormat": "org.apache.hadoop.mapred.SequenceFileInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
                    "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
                },
            },
        )
        table = spark.table(f"test_db.{name}")
        assert table.collect() == [(42, 1)]
        assert table.where("p = 1").collect() == [(42, 1)]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


@pytest.mark.parametrize(
    "table_parameters", [{}, {"classification": "parquet"}], ids=["unclassified", "stale_table_hint"]
)
def test_read_spark_json_table_with_sequence_file_placeholder_serde(spark, moto_endpoint, tmp_path, table_parameters):
    glue = boto3.client("glue", region_name="us-east-1", endpoint_url=moto_endpoint)
    name = "spark_json_sequence_file_placeholder"
    part_dir = tmp_path / "p=1"
    part_dir.mkdir(parents=True)
    (part_dir / "data.json").write_text('{"value": "one"}\n')

    sd = {
        "Columns": [{"Name": "value", "Type": "string"}],
        "Location": tmp_path.as_uri(),
        "InputFormat": "org.apache.hadoop.mapred.SequenceFileInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveSequenceFileOutputFormat",
        "SerdeInfo": {
            "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "Parameters": {"path": tmp_path.as_uri()},
        },
    }
    glue.create_table(
        DatabaseName="test_db",
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"spark.sql.sources.provider": "json", **table_parameters},
            "StorageDescriptor": sd,
            "PartitionKeys": [{"Name": "p", "Type": "int"}],
        },
    )
    try:
        part_sd = {
            **sd,
            "Location": f"file://{part_dir}",
            "OutputFormat": "org.apache.hadoop.mapred.SequenceFileOutputFormat",
        }
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["1"], "StorageDescriptor": part_sd},
        )
        text_dir = tmp_path / "p=3"
        text_dir.mkdir()
        (text_dir / "data.txt").write_text("plain text\n")
        text_sd = {
            **sd,
            "Location": f"file://{text_dir}",
            "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
        }
        glue.create_partition(
            DatabaseName="test_db",
            TableName=name,
            PartitionInput={"Values": ["3"], "StorageDescriptor": text_sd},
        )
        table = spark.table(f"test_db.{name}")
        assert sorted(table.collect()) == [("one", 1), ("plain text", 3)]
        assert table.where("p = 3").collect() == [("plain text", 3)]

        spark.sql(f"INSERT INTO test_db.{name} VALUES ('two', 1), ('three', 2)")  # noqa: S608
        assert sorted(spark.table(f"test_db.{name}").collect()) == [
            ("one", 1),
            ("plain text", 3),
            ("three", 2),
            ("two", 1),
        ]
    finally:
        glue.delete_table(DatabaseName="test_db", Name=name)


_ICEBERG_REST_IMAGE = "apache/iceberg-rest-fixture:1.10.1"
_ACCESS_DELEGATION_HEADER = "X-Iceberg-Access-Delegation"
_STRIP_STORAGE_PREFIXES = ("s3.", "client.", "io-impl")
_FORBIDDEN_RE = r"(?i)(403|Forbidden|AccessDenied|access denied)"


def _silo_s3_client(endpoint: str, *, access_key: str = SILO_ADMIN_USER, secret_key: str = SILO_ADMIN_PASSWORD) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=SILO_REGION,
        config=Config(signature_version="s3v4"),
    )


def _parquet_payload(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def _sts_credential_entry(prefix: str, sts: Mapping[str, Any], endpoint: str) -> dict[str, Any]:
    return {
        "prefix": prefix,
        "config": {
            "s3.access-key-id": str(sts["access_key_id"]),
            "s3.secret-access-key": str(sts["secret_access_key"]),
            "s3.session-token": str(sts["session_token"]),
            "s3.session-token-expires-at-ms": str(sts["expiration_ms"]),
            "s3.endpoint": endpoint,
            "client.region": SILO_REGION,
            "s3.path-style-access": "true",
        },
    }


@contextlib.contextmanager
def _subpartition_iceberg_vending_proxy(
    rest_target: str,
    silo_child_endpoint: str,
    *,
    child_partition_prefix: str,
    child_partition_sts: Mapping[str, Any],
) -> Iterator[str]:
    """Thin JSON vending proxy over real `apache/iceberg-rest-fixture` issuing `silo_child` STS routes."""
    table_locations: dict[tuple[str, str], str] = {}

    def _strip_props(props: dict[str, Any]) -> None:
        for key in [k for k in props if k.startswith(_STRIP_STORAGE_PREFIXES)]:
            props.pop(key, None)

    def _build_credentials(location: str) -> list[dict[str, Any]]:
        rest = location.split("://", 1)[1]
        ice_bucket, _, ice_key_prefix = rest.partition("/")
        ice_sts = assume_silo_role(silo_child_endpoint, ice_bucket, prefix=ice_key_prefix.strip("/"))
        return [
            _sts_credential_entry(location, ice_sts, silo_child_endpoint),
            _sts_credential_entry(child_partition_prefix, child_partition_sts, silo_child_endpoint),
        ]

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _send_json(self, status: int, content: bytes, *, head_only: bool = False) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if not head_only and content:
                self.wfile.write(content)

        def _handle(self) -> None:
            body_len = int(self.headers.get("content-length", "0"))
            body = self.rfile.read(body_len) if body_len else b""
            parsed_body = json.loads(body) if body else None
            clean_path = urlsplit(self.path).path
            parts = [unquote(p) for p in clean_path.strip("/").split("/") if p]
            delegation = self.headers.get(_ACCESS_DELEGATION_HEADER)

            if (
                self.command == "GET"
                and len(parts) == 6
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and parts[5] == "credentials"
            ):
                loc = table_locations.get((parts[2], parts[4]))
                if loc is None:
                    self._send_json(404, b'{"error":{"message":"Not found","type":"NoSuchTableException","code":404}}')
                    return
                creds = _build_credentials(loc)
                self._send_json(200, json.dumps({"storage-credentials": creds}).encode())
                return

            fwd_headers = {"Content-Type": "application/json"}
            if delegation is not None:
                fwd_headers[_ACCESS_DELEGATION_HEADER] = delegation
            resp = requests.request(
                self.command,
                f"{rest_target}{self.path}",
                data=body or None,
                headers=fwd_headers,
                timeout=30,
            )
            content = resp.content
            if resp.status_code == 200 and content:
                if self.command == "GET" and parts == ["v1", "config"]:
                    payload = resp.json()
                    for section in ("defaults", "overrides"):
                        if isinstance(payload.get(section), dict):
                            _strip_props(payload[section])
                    content = json.dumps(payload).encode()
                elif (
                    len(parts) in {4, 5}
                    and parts[0] == "v1"
                    and parts[1] == "namespaces"
                    and parts[3] == "tables"
                    and self.command in {"GET", "POST"}
                ):
                    tbl = (
                        parts[4]
                        if len(parts) == 5
                        else (parsed_body.get("name") if isinstance(parsed_body, dict) else None)
                    )
                    if isinstance(tbl, str):
                        payload = resp.json()
                        if isinstance(payload.get("config"), dict):
                            _strip_props(payload["config"])
                        loc = payload.get("metadata", {}).get("location")
                        if isinstance(loc, str):
                            table_locations[(parts[2], tbl)] = loc
                        has_vended = delegation is not None and VENDED_ACCESS_DELEGATION in {
                            tok.strip() for tok in delegation.split(",")
                        }
                        if has_vended and isinstance(loc, str):
                            payload["storage-credentials"] = _build_credentials(loc)
                        else:
                            payload.pop("storage-credentials", None)
                        content = json.dumps(payload).encode()
            self._send_json(resp.status_code, content, head_only=self.command == "HEAD")

        do_GET = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    with serve_local_http(Handler) as url:
        yield url


@pytest.mark.spark(skip_if_jvm=True, reason="Uses Sail multi-catalog Glue + Iceberg REST vended credentials")
def test_vended_subpartition_route_allows_authorized_partition_while_403_parent_blocks_sibling(
    moto_endpoint: str,
) -> None:
    """Verify Glue `RegisteredTableSource` reads authorized `WHERE p = '2'` from `silo_child`
    under a vended sub-partition route while ambient `silo_parent` (`wrong-key`/`wrong-secret`)
    genuinely returns HTTP 403 and blocks unauthorized sibling `WHERE p = '1'`.
    """
    pull_image(SILO_IMAGE)
    pull_image(_ICEBERG_REST_IMAGE)

    uid = uuid.uuid4().hex[:8]
    bucket = f"glue-subpart-{uid}"
    glue_db = f"vended_403_db_{uid}"
    tbl_name = f"part_403_tbl_{uid}"
    ice_ns = f"ice_anchor_ns_{uid}"
    anchor_name = f"route_anchor_{uid}"
    catalog_id = "123456789012"

    network = Network()
    network.create()
    try:
        silo_parent = (
            DockerContainer(SILO_IMAGE)
            .with_exposed_ports(SILO_PORT)
            .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
            .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
            .with_command("server /data")
            .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
        )
        silo_child = (
            DockerContainer(SILO_IMAGE)
            .with_exposed_ports(SILO_PORT)
            .with_env("MINIO_ROOT_USER", SILO_ADMIN_USER)
            .with_env("MINIO_ROOT_PASSWORD", SILO_ADMIN_PASSWORD)
            .with_command("server /data")
            .with_network(network)
            .with_network_aliases(SILO_ALIAS)
            .waiting_for(HttpWaitStrategy(SILO_PORT, "/minio/health/ready").with_startup_timeout(120))
        )
        with silo_parent, silo_child:
            silo_parent_endpoint = f"http://{published_host(silo_parent)}:{silo_parent.get_exposed_port(SILO_PORT)}"
            silo_child_endpoint = f"http://{published_host(silo_child)}:{silo_child.get_exposed_port(SILO_PORT)}"

            parent_s3 = _silo_s3_client(silo_parent_endpoint)
            parent_s3.create_bucket(Bucket=bucket)
            parent_s3.put_object(
                Bucket=bucket,
                Key="part_tbl/p=1/data.parquet",
                Body=_parquet_payload(pa.table({"id": pa.array([10], type=pa.int64())})),
            )

            # Confirm `silo_parent` genuinely returns HTTP 403 for `wrong-key` / `wrong-secret`.
            bad_parent_s3 = _silo_s3_client(
                silo_parent_endpoint,
                access_key="wrong-key",
                secret_key="wrong-secret",  # noqa: S106
            )
            with pytest.raises(ClientError) as bad_exc:
                bad_parent_s3.list_objects_v2(Bucket=bucket, Prefix="part_tbl/p=1/")
            assert bad_exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403

            child_s3 = _silo_s3_client(silo_child_endpoint)
            child_s3.create_bucket(Bucket="icebergdata")
            child_s3.create_bucket(Bucket=bucket)
            child_s3.put_object(
                Bucket=bucket,
                Key="part_tbl/p=2/data.parquet",
                Body=_parquet_payload(pa.table({"id": pa.array([20], type=pa.int64())})),
            )
            child_sts = assume_silo_role(silo_child_endpoint, bucket, prefix="part_tbl/p=2", session_name="glue-p2")

            rest_fixture = (
                DockerContainer(_ICEBERG_REST_IMAGE)
                .with_exposed_ports(8181)
                .with_env("AWS_ACCESS_KEY_ID", SILO_ADMIN_USER)
                .with_env("AWS_SECRET_ACCESS_KEY", SILO_ADMIN_PASSWORD)
                .with_env("AWS_REGION", SILO_REGION)
                .with_env("CATALOG_CATALOG__IMPL", "org.apache.iceberg.jdbc.JdbcCatalog")
                .with_env("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
                .with_env("CATALOG_WAREHOUSE", "s3://icebergdata/wh")
                .with_env("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
                .with_env("CATALOG_S3_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                .with_env("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                .with_network(network)
                .waiting_for(
                    LogMessageWaitStrategy("INFO org.eclipse.jetty.server.Server - Started ").with_startup_timeout(120)
                )
            )
            with rest_fixture:
                rest_endpoint = f"http://{published_host(rest_fixture)}:{rest_fixture.get_exposed_port(8181)}"
                child_partition_prefix = f"s3://{bucket}/part_tbl/p=2"

                glue = boto3.client(
                    "glue",
                    region_name="us-east-1",
                    endpoint_url=moto_endpoint,
                    aws_access_key_id="wrong-key",
                    aws_secret_access_key="wrong-secret",  # noqa: S106
                )
                glue.create_database(CatalogId=catalog_id, DatabaseInput={"Name": glue_db})
                try:
                    parquet_sd = {
                        "Columns": [{"Name": "id", "Type": "bigint"}],
                        "Location": f"s3://{bucket}/part_tbl",
                        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                        "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                        "SerdeInfo": {
                            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                        },
                    }
                    glue.create_table(
                        CatalogId=catalog_id,
                        DatabaseName=glue_db,
                        TableInput={
                            "Name": tbl_name,
                            "TableType": "EXTERNAL_TABLE",
                            "Parameters": {"spark.sql.sources.provider": "parquet"},
                            "StorageDescriptor": parquet_sd,
                            "PartitionKeys": [{"Name": "p", "Type": "string"}],
                        },
                    )
                    for part_val in ("1", "2"):
                        glue.create_partition(
                            CatalogId=catalog_id,
                            DatabaseName=glue_db,
                            TableName=tbl_name,
                            PartitionInput={
                                "Values": [part_val],
                                "StorageDescriptor": {
                                    **parquet_sd,
                                    "Location": f"s3://{bucket}/part_tbl/p={part_val}",
                                },
                            },
                        )

                    with (
                        _subpartition_iceberg_vending_proxy(
                            rest_endpoint,
                            silo_child_endpoint,
                            child_partition_prefix=child_partition_prefix,
                            child_partition_sts=child_sts,
                        ) as vending_url,
                        isolated_spark_connect_server(
                            mode="local",
                            envs={
                                "SAIL_CATALOG__LIST": (
                                    f'[{{name="glue", type="glue", catalog_id="{catalog_id}", '
                                    f'region="us-east-1", endpoint_url="{moto_endpoint}"}}, '
                                    f'{{name="ice", type="iceberg-rest", uri="{vending_url}", '
                                    f"vended_credentials=true}}]"
                                ),
                                "SAIL_CATALOG__DEFAULT_CATALOG": "glue",
                                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
                                "AWS_ENDPOINT_URL": silo_parent_endpoint,
                                "AWS_ACCESS_KEY_ID": "wrong-key",
                                "AWS_SECRET_ACCESS_KEY": "wrong-secret",
                                "AWS_REGION": SILO_REGION,
                                "AWS_ALLOW_HTTP": "true",
                                "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
                            },
                        ) as server,
                        spark_session_factory(server.remote) as sessions,
                    ):
                        sess = sessions.create()
                        glue_fqn = f"glue.{glue_db}.{tbl_name}"
                        anchor_fqn = f"ice.{ice_ns}.{anchor_name}"

                        # Before the sub-partition route is installed, `p = '2'` hits ambient `silo_parent` (403).
                        with pytest.raises(Exception, match=_FORBIDDEN_RE):
                            sess.sql(f"SELECT id, p FROM {glue_fqn} WHERE p = '2'").collect()  # noqa: S608

                        # Install the vended sub-partition route for `s3://{bucket}/part_tbl/p=2` via Iceberg REST.
                        sess.sql(f"CREATE NAMESPACE IF NOT EXISTS ice.{ice_ns}").collect()
                        sess.sql(f"CREATE TABLE {anchor_fqn} (id BIGINT) USING iceberg").collect()
                        sess.sql(f"SELECT id FROM {anchor_fqn}").collect()  # noqa: S608

                        # Pruned Glue `RegisteredTableSource` read of authorized `p = '2'` succeeds from `silo_child`.
                        rows_p2 = [
                            (r.id, r.p)
                            for r in sess.sql(f"SELECT id, p FROM {glue_fqn} WHERE p = '2'").collect()  # noqa: S608
                        ]
                        assert rows_p2 == [(20, "2")], rows_p2

                        # Pruned read of unauthorized sibling `p = '1'` hits `silo_parent` and raises HTTP 403.
                        with pytest.raises(Exception, match=_FORBIDDEN_RE):
                            sess.sql(f"SELECT id, p FROM {glue_fqn} WHERE p = '1'").collect()  # noqa: S608

                        # Unpruned read touching both partitions also fails closed with HTTP 403.
                        with pytest.raises(Exception, match=_FORBIDDEN_RE):
                            sess.sql(f"SELECT id, p FROM {glue_fqn}").collect()  # noqa: S608

                        # Authorized `p = '2'` remains readable, and dropping the Iceberg anchor evicts the route.
                        assert [
                            (r.id, r.p)
                            for r in sess.sql(f"SELECT id, p FROM {glue_fqn} WHERE p = '2'").collect()  # noqa: S608
                        ] == [(20, "2")]
                        sess.sql(f"DROP TABLE {anchor_fqn}").collect()
                        with pytest.raises(Exception, match=_FORBIDDEN_RE):
                            sess.sql(f"SELECT id, p FROM {glue_fqn} WHERE p = '2'").collect()  # noqa: S608
                finally:
                    with contextlib.suppress(Exception):
                        glue.delete_table(CatalogId=catalog_id, DatabaseName=glue_db, Name=tbl_name)
                    with contextlib.suppress(Exception):
                        glue.delete_database(CatalogId=catalog_id, Name=glue_db)
    finally:
        network.remove()
