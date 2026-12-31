# SPDX-License-Identifier: Apache-2.0

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pytest
from pandas.testing import assert_frame_equal
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    StructType,
    TimestampType,
)
from pyspark.sql import functions as sf
from pyspark.sql.types import (
    DecimalType as SparkDecimalType,
)
from pyspark.sql.types import (
    DoubleType as SparkDoubleType,
)
from pyspark.sql.types import (
    FloatType as SparkFloatType,
)
from pyspark.sql.types import (
    IntegerType as SparkIntegerType,
)
from pyspark.sql.types import (
    LongType as SparkLongType,
)
from pyspark.sql.types import (
    StringType as SparkStringType,
)
from pyspark.sql.types import (
    StructField as SparkStructField,
)
from pyspark.sql.types import (
    StructType as SparkStructType,
)

from pysail.testing._dev.spark.steps.iceberg import _find_latest_metadata
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.iceberg.utils import _local_file_path, pyiceberg_file_io_properties


def test_iceberg_write_overwrite_and_read(spark, sql_catalog):
    identifier = "default.write_overwrite"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="event", field_type=StringType(), required=False),
            NestedField(field_id=3, name="score", field_type=DoubleType(), required=False),
        ),
    )
    try:
        df = spark.createDataFrame(
            [(10, "A", 0.98), (11, "B", 0.54), (12, "A", 0.76)],
            schema="id LONG, event STRING, score DOUBLE",
        )
        df.write.format("iceberg").mode("overwrite").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).sort("id")
        expected = pd.DataFrame(
            {
                "id": [10, 11, 12],
                "event": ["A", "B", "A"],
                "score": [0.98, 0.54, 0.76],
            }
        )
        pdf = result_df.toPandas()
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_write_overwrite_existing_data(spark, sql_catalog):
    identifier = "default.write_overwrite_existing"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="event", field_type=StringType(), required=False),
            NestedField(field_id=3, name="score", field_type=DoubleType(), required=False),
        ),
    )
    try:
        seed_df = pd.DataFrame({"id": [1, 2, 3], "event": ["X", "Y", "Z"], "score": [0.1, 0.2, 0.3]})
        table.append(pa.Table.from_pandas(seed_df))

        df = spark.createDataFrame(
            [(10, "A", 0.98), (11, "B", 0.54), (12, "A", 0.76)],
            schema="id LONG, event STRING, score DOUBLE",
        )
        df.write.format("iceberg").mode("overwrite").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).sort("id")
        expected = pd.DataFrame(
            {
                "id": [10, 11, 12],
                "event": ["A", "B", "A"],
                "score": [0.98, 0.54, 0.76],
            }
        )
        pdf = result_df.toPandas()
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_write_append_mode(spark, sql_catalog):
    identifier = "default.write_append"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="event", field_type=StringType(), required=False),
        ),
    )
    try:
        seed_df = pd.DataFrame({"id": [1, 2], "event": ["a", "b"]})
        table.append(pa.Table.from_pandas(seed_df))

        df2 = spark.createDataFrame([(3, "c"), (4, "d")], schema="id LONG, event STRING")
        df2.write.format("iceberg").mode("append").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).sort("id")
        expected = pd.DataFrame({"id": [1, 2, 3, 4], "event": ["a", "b", "c", "d"]})
        assert_frame_equal(result_df.toPandas(), expected.astype(result_df.toPandas().dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_write_honors_absolute_data_path(spark, sql_catalog, tmp_path):
    identifier = "default.write_absolute_data_path"
    table_path = tmp_path / "absolute_data_path_table"
    data_path = tmp_path / "absolute_data_path_files"
    table = sql_catalog.create_table(
        identifier=identifier,
        location=table_path.as_uri(),
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=StringType(), required=False),
        ),
        properties={"write.data.path": data_path.as_uri()},
    )
    try:
        df = spark.createDataFrame([(1, "v0")], schema="id LONG, value STRING")
        df.write.format("iceberg").mode("append").save(table.location())

        data_files = set(data_path.rglob("*.parquet"))
        assert data_files
        assert not set(table_path.rglob("*.parquet"))

        static_table = StaticTable.from_metadata(table.location(), properties=pyiceberg_file_io_properties())
        manifest_data_files = {task.file.file_path for task in static_table.scan().plan_files()}
        assert manifest_data_files == {path.absolute().as_uri() for path in data_files}

        rows = [tuple(row) for row in spark.read.format("iceberg").load(table.location()).collect()]
        assert rows == [(1, "v0")]
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_sql_read_after_write(spark, sql_catalog):
    identifier = "default.write_sql_table"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        ),
    )
    try:
        seed_df = pd.DataFrame({"id": [1], "name": ["alice"]})
        table.append(pa.Table.from_pandas(seed_df))

        df = spark.createDataFrame([(2, "bob")], schema="id LONG, name STRING")
        df.write.format("iceberg").mode("append").save(table.location())

        table_path = table.location()
        spark.sql(f"CREATE TABLE tmp_ice USING iceberg LOCATION '{escape_sql_string_literal(table_path)}'")
        try:
            result_df = spark.sql("SELECT * FROM tmp_ice").sort("id")
            expected = pd.DataFrame({"id": [1, 2], "name": ["alice", "bob"]})
            assert_frame_equal(result_df.toPandas(), expected.astype(result_df.toPandas().dtypes))
        finally:
            spark.sql("DROP TABLE IF EXISTS tmp_ice")
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_append_bootstrap_first_snapshot(spark, sql_catalog):
    identifier = "default.append_bootstrap"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=StringType(), required=False),
        ),
    )
    try:
        df = spark.createDataFrame([(10, "x"), (20, "y")], schema="id LONG, value STRING")
        df.write.format("iceberg").mode("append").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).sort("id")
        expected = pd.DataFrame({"id": [10, 20], "value": ["x", "y"]})
        assert_frame_equal(result_df.toPandas(), expected.astype(result_df.toPandas().dtypes))

        static_table = StaticTable.from_metadata(table.location(), properties=pyiceberg_file_io_properties())
        assert static_table.current_snapshot() is not None

        table.refresh()
        assert table.current_snapshot() is None
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_append_adds_new_column(spark, sql_catalog):
    identifier = "default.merge_schema_append"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        ),
    )
    try:
        base_df = spark.createDataFrame([(1, "alice"), (2, "bob")], schema="id LONG, name STRING")
        base_df.write.format("iceberg").mode("overwrite").save(table.location())

        evolved_df = spark.createDataFrame(
            [(3, "carol", 30), (4, "dave", 34)],
            schema="id LONG, name STRING, age INT",
        )
        (evolved_df.write.format("iceberg").mode("append").option("mergeSchema", "true").save(table.location()))

        result_df = spark.read.format("iceberg").load(table.location()).sort("id")
        expected = pd.DataFrame(
            {
                "id": [1, 2, 3, 4],
                "name": ["alice", "bob", "carol", "dave"],
                "age": [None, None, 30, 34],
            }
        )
        pdf = result_df.toPandas()
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_missing_option_errors(spark, sql_catalog):
    identifier = "default.merge_schema_error"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        ),
    )
    try:
        spark.createDataFrame([(1, "alice")], schema="id LONG, name STRING").write.format("iceberg").mode(
            "overwrite"
        ).save(table.location())

        new_df = spark.createDataFrame([(2, "bob", 30)], schema="id LONG, name STRING, age INT")
        with pytest.raises(Exception, match=r"(?i)mergeSchema"):
            new_df.write.format("iceberg").mode("append").save(table.location())
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_nested_struct(spark, sql_catalog):
    identifier = "default.merge_schema_nested_struct"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(
                field_id=2,
                name="payload",
                field_type=StructType(NestedField(field_id=3, name="inner", field_type=LongType(), required=False)),
                required=False,
            ),
        ),
    )
    try:
        base_df = spark.createDataFrame(
            [(1, (10,))],
            schema="id LONG, payload STRUCT<inner: LONG>",
        )
        base_df.write.format("iceberg").mode("overwrite").save(table.location())

        evolved_df = spark.createDataFrame(
            [(2, (20, "note"))],
            schema="id LONG, payload STRUCT<inner: LONG, extra: STRING>",
        )
        (evolved_df.write.format("iceberg").mode("append").option("mergeSchema", "true").save(table.location()))

        result = (
            spark.read.format("iceberg")
            .load(table.location())
            .orderBy("id")
            .selectExpr("id", "payload.inner AS inner", "payload.extra AS extra")
        )
        expected = pd.DataFrame({"id": [1, 2], "inner": [10, 20], "extra": [None, "note"]})
        pdf = result.toPandas()
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_nested_struct_missing_option_errors(spark, sql_catalog):
    identifier = "default.merge_schema_nested_struct_error"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(
                field_id=2,
                name="payload",
                field_type=StructType(NestedField(field_id=3, name="inner", field_type=LongType(), required=False)),
                required=False,
            ),
        ),
    )
    try:
        spark.createDataFrame(
            [(1, (10,))],
            schema="id LONG, payload STRUCT<inner: LONG>",
        ).write.format("iceberg").mode("overwrite").save(table.location())

        evolved_df = spark.createDataFrame(
            [(2, (20, "note"))],
            schema="id LONG, payload STRUCT<inner: LONG, extra: STRING>",
        )
        with pytest.raises(Exception, match=r"(?i)mergeSchema"):
            evolved_df.write.format("iceberg").mode("append").save(table.location())
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_promotes_int_to_long(spark, sql_catalog):
    identifier = "default.merge_schema_int_to_long"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=IntegerType(), required=False),
        ),
    )
    try:
        initial_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("value", SparkIntegerType(), True),
            ]
        )
        spark.createDataFrame([(1, 100)], schema=initial_schema).write.format("iceberg").mode("overwrite").save(
            table.location()
        )

        promoted_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("value", SparkLongType(), True),
            ]
        )
        spark.createDataFrame([(2, 200)], schema=promoted_schema).write.format("iceberg").mode("append").option(
            "mergeSchema", "true"
        ).save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).orderBy("id")
        assert result_df.schema["value"].dataType == SparkLongType()

        pdf = result_df.toPandas().reset_index(drop=True)
        expected = pd.DataFrame({"id": [1, 2], "value": [100, 200]})
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_promotes_float_to_double(spark, sql_catalog):
    identifier = "default.merge_schema_float_to_double"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=FloatType(), required=False),
        ),
    )
    try:
        initial_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("value", SparkFloatType(), True),
            ]
        )
        spark.createDataFrame([(1, 1.5)], schema=initial_schema).write.format("iceberg").mode("overwrite").save(
            table.location()
        )

        promoted_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("value", SparkDoubleType(), True),
            ]
        )
        spark.createDataFrame([(2, 2.5)], schema=promoted_schema).write.format("iceberg").mode("append").option(
            "mergeSchema", "true"
        ).save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).orderBy("id")
        assert result_df.schema["value"].dataType == SparkDoubleType()

        pdf = result_df.toPandas().reset_index(drop=True)
        expected = pd.DataFrame({"id": [1, 2], "value": [1.5, 2.5]})
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_promotes_decimal_precision(spark, sql_catalog):
    identifier = "default.merge_schema_decimal_precision"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="amount", field_type=DecimalType(5, 2), required=False),
        ),
    )
    try:
        initial_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("amount", SparkDecimalType(5, 2), True),
            ]
        )
        spark.createDataFrame([(1, Decimal("12.34"))], schema=initial_schema).write.format("iceberg").mode(
            "overwrite"
        ).save(table.location())

        promoted_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("amount", SparkDecimalType(10, 2), True),
            ]
        )
        spark.createDataFrame([(2, Decimal("9876.54"))], schema=promoted_schema).write.format("iceberg").mode(
            "append"
        ).option("mergeSchema", "true").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).orderBy("id")
        assert result_df.schema["amount"].dataType == SparkDecimalType(10, 2)

        pdf = result_df.toPandas().reset_index(drop=True)
        expected = pd.DataFrame({"id": [1, 2], "amount": [Decimal("12.34"), Decimal("9876.54")]})
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_merge_schema_relaxes_nullability(spark, sql_catalog):
    identifier = "default.merge_schema_nullability"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=True),
            NestedField(field_id=2, name="status", field_type=StringType(), required=True),
        ),
    )
    try:
        initial_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), False),
                SparkStructField("status", SparkStringType(), False),
            ]
        )
        spark.createDataFrame([(1, "good")], schema=initial_schema).write.format("iceberg").mode("overwrite").save(
            table.location()
        )

        relaxed_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), False),
                SparkStructField("status", SparkStringType(), True),
            ]
        )
        spark.createDataFrame([(2, None)], schema=relaxed_schema).write.format("iceberg").mode("append").option(
            "mergeSchema", "true"
        ).save(table.location())

        result_df = spark.read.format("iceberg").load(table.location()).orderBy("id")
        assert result_df.schema["status"].nullable

        pdf = result_df.toPandas().reset_index(drop=True)
        expected = pd.DataFrame({"id": [1, 2], "status": ["good", None]})
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_append_missing_optional_columns(spark, sql_catalog):
    identifier = "default.append_missing_optional"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="note", field_type=StringType(), required=False),
        ),
    )
    try:
        initial_schema = SparkStructType(
            [
                SparkStructField("id", SparkLongType(), True),
                SparkStructField("note", SparkStringType(), True),
            ]
        )
        spark.createDataFrame([(1, "alpha"), (2, "beta")], schema=initial_schema).write.format("iceberg").mode(
            "overwrite"
        ).save(table.location())

        partial_schema = SparkStructType([SparkStructField("id", SparkLongType(), True)])
        spark.createDataFrame([(3,)], schema=partial_schema).write.format("iceberg").mode("append").save(
            table.location()
        )

        result_df = spark.read.format("iceberg").load(table.location()).orderBy("id")
        pdf = result_df.toPandas().reset_index(drop=True)
        expected = pd.DataFrame({"id": [1, 2, 3], "note": ["alpha", "beta", None]})
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_overwrite_schema_replaces_columns(spark, sql_catalog):
    identifier = "default.overwrite_schema"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="name", field_type=StringType(), required=False),
        ),
    )
    try:
        spark.createDataFrame([(1, "alice"), (2, "bob")], schema="id LONG, name STRING").write.format("iceberg").mode(
            "overwrite"
        ).save(table.location())

        replacement_df = spark.createDataFrame(
            [(10, True), (20, False)],
            schema="user_id LONG, active BOOLEAN",
        )
        (
            replacement_df.write.format("iceberg")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(table.location())
        )

        result_df = spark.read.format("iceberg").load(table.location()).sort("user_id")
        expected = pd.DataFrame({"user_id": [10, 20], "active": [True, False]})
        pdf = result_df.toPandas()
        assert_frame_equal(pdf, expected.astype(pdf.dtypes))
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_overwrite_schema_rejects_dropping_partition_column(spark, sql_catalog):
    identifier = "default.overwrite_schema_partition_error"
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=False),
        NestedField(field_id=2, name="event_ts", field_type=TimestampType(), required=False),
        NestedField(field_id=3, name="value", field_type=StringType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="event_ts_identity")
    )
    table = sql_catalog.create_table(identifier=identifier, schema=schema, partition_spec=spec)
    spark_table = "tmp_overwrite_schema_partition_error"
    spark.sql(f"DROP TABLE IF EXISTS {spark_table}")
    spark.sql(
        f"""
        CREATE TABLE {spark_table}
        USING iceberg
        LOCATION '{escape_sql_string_literal(table.location())}'
        """
    )
    try:
        seed_df = spark.createDataFrame(
            [(1, datetime(2023, 1, 1, 0, 0, 0, tzinfo=timezone.utc), "seed")],
            schema="id LONG, event_ts TIMESTAMP, value STRING",
        )
        seed_df.write.format("iceberg").mode("overwrite").save(table.location())

        replacement_df = spark.createDataFrame(
            [(10, "overwrite")],
            schema="id LONG, value STRING",
        )
        path = _local_file_path(table.location())
        before = _find_latest_metadata(path)
        before_files = {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()}
        seed_rows = spark.read.format("iceberg").load(table.location()).collect()
        seed_schema = spark.table(spark_table).schema
        with pytest.raises(Exception, match=r"(?i)Partition (?:field|column)"):
            (
                replacement_df.write.format("iceberg")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(table.location())
            )
        assert _find_latest_metadata(path) == before
        assert {file.relative_to(path): file.read_bytes() for file in path.rglob("*") if file.is_file()} == before_files
        assert spark.read.format("iceberg").load(table.location()).collect() == seed_rows
        assert spark.table(spark_table).schema == seed_schema
        assert spark.table(spark_table).collect() == seed_rows

    finally:
        spark.sql(f"DROP TABLE IF EXISTS {spark_table}")
        sql_catalog.drop_table(identifier)


def test_iceberg_write_allows_int_to_long_without_merge_schema(spark, sql_catalog):
    identifier = "default.safe_cast_int_to_long"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=LongType(), required=False),
        ),
    )
    try:
        df = spark.createDataFrame(
            [(1, 100)],
            schema="id LONG, value INT",
        )
        df.write.format("iceberg").mode("overwrite").save(table.location())

        result_df = spark.read.format("iceberg").load(table.location())
        assert isinstance(result_df.schema["value"].dataType, SparkLongType)
        rows = result_df.collect()
        assert len(rows) == 1
        assert rows[0].id == 1
        assert rows[0].value == 100
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_path_append_assigns_values_by_name(spark, tmp_path):
    path = tmp_path / "prices"
    spark.createDataFrame(
        [(0, Decimal("0.00"), None, (1, 2), [Decimal("0.00")])],
        "id INT, price DECIMAL(5,2), flag BOOLEAN, pair STRUCT<a:INT,b:INT>, amounts ARRAY<DECIMAL(5,2)>",
    ).write.format("iceberg").mode("overwrite").save(str(path))
    original = _find_latest_metadata(path)
    spark.sql("""
        SELECT 1.005D AS price, CAST(1 AS SMALLINT) AS id, NULL AS flag,
               named_struct('b', 3L, 'a', 4L) AS pair, array(-1.005D, NULL) AS amounts
    """).write.format("iceberg").mode("append").save(str(path))
    spark.createDataFrame([(2, Decimal("12.345"))], ["id", "price"]).write.format("iceberg").mode("append").save(
        str(path)
    )

    current = _find_latest_metadata(path)
    assert current["schemas"] == original["schemas"]
    rows = spark.read.format("iceberg").load(str(path)).orderBy("id").collect()
    assert [r.price for r in rows] == [Decimal("0.00"), Decimal("1.01"), Decimal("12.35")]
    assert rows[1].flag is None
    assert (rows[1].pair.a, rows[1].pair.b) == (4, 3)
    assert rows[1].amounts == [Decimal("-1.01"), None]


@pytest.mark.parametrize("value", ["2147483648L", "-2147483649L", "999.995", "1e30D"])
def test_iceberg_path_append_overflow_preserves_snapshot(spark, tmp_path, value):
    path = tmp_path / "prices"
    target = "INT" if value.endswith("L") else "DECIMAL(5,2)"
    spark.sql(f"SELECT CAST(1 AS {target}) AS price").write.format("iceberg").mode("overwrite").save(str(path))
    before = _find_latest_metadata(path)
    with pytest.raises(Exception, match=r"(?i)overflow|out.of.range|too large|can't cast value"):
        spark.sql(f"SELECT {value} AS price").write.format("iceberg").mode("append").save(str(path))
    assert _find_latest_metadata(path) == before
    assert [r.price for r in spark.read.format("iceberg").load(str(path)).collect()] == [1]


def test_iceberg_path_append_honors_assignment_policy(spark, tmp_path):
    path = tmp_path / "numbers"
    spark.sql("SELECT 0 AS id").write.format("iceberg").mode("overwrite").save(str(path))
    key = "spark.sql.storeAssignmentPolicy"
    original = spark.conf.get(key)
    try:
        spark.conf.set(key, "STRICT")
        small = spark.sql("SELECT CAST(1 AS SMALLINT) AS id")
        small.write.format("iceberg").mode("append").save(str(path))
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match=r"Column 'id' has type"):
            spark.sql("SELECT 2L AS id").write.format("iceberg").mode("append").save(str(path))
        spark.conf.set(key, "LEGACY")
        with pytest.raises(Exception, match="LEGACY store assignment policy"):
            small.write.format("iceberg").mode("append").save(str(path))
        assert _find_latest_metadata(path) == before
    finally:
        spark.conf.set(key, original)
    assert [r.id for r in spark.read.format("iceberg").load(str(path)).orderBy("id").collect()] == [0, 1]


def test_iceberg_path_append_legacy_accepts_same_spark_types(spark, tmp_path):
    path = tmp_path / "binary_values"
    values = spark.sql("SELECT X'FF' AS payload, array(named_struct('a', 1)) AS items")
    values.write.format("iceberg").save(str(path))
    key = "spark.sql.storeAssignmentPolicy"
    original = spark.conf.get(key)
    try:
        spark.conf.set(key, "LEGACY")
        values.write.format("iceberg").mode("append").save(str(path))
    finally:
        spark.conf.set(key, original)
    rows = spark.read.format("iceberg").load(str(path)).collect()
    assert rows == [(b"\xff", [(1,)])] * 2


def test_iceberg_path_append_checks_required_struct_values_after_cast(spark, tmp_path):
    path = tmp_path / "required"

    def write(value, mode):
        values = spark.sql(f"SELECT array(named_struct('price', {value})) AS items")
        values.write.format("iceberg").mode(mode).save(str(path))

    write("CAST(0 AS DECIMAL(5,2))", "overwrite")
    write("1.005D", "append")
    before = _find_latest_metadata(path)
    with pytest.raises(Exception, match=r"non-nullable|null values|not nullable"):
        write("CAST(NULL AS DOUBLE)", "append")
    assert _find_latest_metadata(path) == before
    rows = spark.read.format("iceberg").load(str(path)).collect()
    assert sorted(row.items[0].price for row in rows) == [Decimal("0.00"), Decimal("1.01")]


def test_iceberg_path_append_resolves_case_and_nested_fields(spark, tmp_path):
    path = tmp_path / "pairs"
    spark.sql("SELECT 0 AS id, named_struct('a', 1, 'b', 2) AS pair").write.format("iceberg").save(str(path))
    key = "spark.sql.caseSensitive"
    original = spark.conf.get(key)
    try:
        spark.conf.set(key, "false")
        query = "SELECT 1 AS ID, named_struct('B', 3L, 'A', 4L) AS pair"
        spark.sql(query).write.format("iceberg").mode("append").save(str(path))
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match="Missing field 'b'"):
            spark.sql("SELECT 2 AS id, named_struct('a', 5) AS pair").write.format("iceberg").mode("append").save(
                str(path)
            )
        spark.conf.set(key, "true")
        with pytest.raises(Exception, match=r"Missing field 'a'|Column 'ID' not found"):
            spark.sql(query).write.format("iceberg").mode("append").save(str(path))
        assert _find_latest_metadata(path) == before
    finally:
        spark.conf.set(key, original)
    assert spark.read.format("iceberg").load(str(path)).orderBy("id").collect() == [(0, (1, 2)), (1, (4, 3))]


def test_iceberg_path_append_with_merge_schema_assigns_existing_columns(spark, tmp_path):
    path = tmp_path / "prices"
    spark.sql("SELECT 0 AS id, CAST(0 AS DECIMAL(5,2)) AS price").write.format("iceberg").save(str(path))
    values = spark.sql("SELECT CAST(1 AS SMALLINT) AS id, 1.005D AS price, 'new' AS note")
    values.write.format("iceberg").mode("append").option("mergeSchema", "true").save(str(path))
    result = spark.read.format("iceberg").load(str(path))
    assert result.schema.simpleString() == "struct<id:int,price:decimal(5,2),note:string>"
    assert result.orderBy("id").collect() == [(0, Decimal("0.00"), None), (1, Decimal("1.01"), "new")]


def test_iceberg_path_append_and_insert_detect_map_key_collisions(spark, tmp_path):
    path = tmp_path / "maps"
    table = "iceberg_map_assignment"
    key = "spark.sql.mapKeyDedupPolicy"
    original = spark.conf.get(key)
    expr = "map(1.2D, 'x', 1.5D, 'y')"
    spark.sql(
        f"CREATE TABLE {table} (id INT, d MAP<INT, STRING>) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'"
    )
    try:
        spark.conf.set(key, "EXCEPTION")
        before = _find_latest_metadata(path)
        with pytest.raises(Exception, match="DUPLICATED_MAP_KEY"):
            spark.sql(f"INSERT INTO {table} SELECT 0, {expr}").collect()
        with pytest.raises(Exception, match="DUPLICATED_MAP_KEY"):
            spark.sql(f"SELECT 1 AS id, {expr} AS d").write.format("iceberg").mode("append").save(str(path))
        assert _find_latest_metadata(path) == before
        # Explicit casts preserve both entries, even if their converted keys collide.
        entries = spark.sql(f"SELECT map_entries(CAST({expr} AS MAP<INT, STRING>))").first()[0]
        assert entries == [(1, "x"), (1, "y")]
        spark.conf.set(key, "LAST_WIN")
        spark.sql(f"INSERT INTO {table} SELECT 0, {expr}").collect()
        spark.sql(f"SELECT 1 AS id, {expr} AS d").write.format("iceberg").mode("append").save(str(path))
        assert spark.read.format("iceberg").load(str(path)).orderBy("id").collect() == [(0, {1: "y"}), (1, {1: "y"})]
    finally:
        spark.conf.set(key, original)
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_write_rejects_incompatible_type_without_merge_schema(spark, sql_catalog):
    identifier = "default.safe_cast_incompatible"
    table = sql_catalog.create_table(
        identifier=identifier,
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=LongType(), required=False),
            NestedField(field_id=2, name="value", field_type=LongType(), required=False),
        ),
    )
    try:
        df = spark.createDataFrame(
            [(1, "bad")],
            schema="id LONG, value STRING",
        )
        with pytest.raises(Exception, match=r"(?i)Column 'value' has type"):
            df.write.format("iceberg").mode("overwrite").save(table.location())
    finally:
        sql_catalog.drop_table(identifier)


def test_iceberg_insert_that_reads_its_table_commits_after_an_append_while_it_runs(spark, tmp_path):
    """The catalog entry of a path table only mirrors the location of its latest metadata file. An insert
    that reads the table commits after another statement appends to the table while the insert runs, and the
    catalog entry then records the commit of the insert."""
    path = tmp_path / "t"
    spark.sql(f"CREATE TABLE t (x INT) USING iceberg LOCATION '{escape_sql_string_literal(str(path))}'")
    try:
        spark.sql("INSERT INTO t VALUES (1), (2)")
        ready = str(tmp_path / "writer-ready")
        release = str(tmp_path / "writer-release")

        @sf.udf("int")
        def blocked(value):
            import time
            from pathlib import Path

            Path(ready).touch()
            deadline = time.monotonic() + 30
            while not Path(release).exists():
                if time.monotonic() >= deadline:
                    message = "insert barrier timed out"
                    raise RuntimeError(message)
                time.sleep(0.01)
            return value

        spark.udf.register("blocked", blocked)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(lambda: spark.sql("INSERT INTO t SELECT blocked(x) + 10 FROM t").collect())
            try:
                deadline = time.monotonic() + 30
                while not (tmp_path / "writer-ready").exists() and time.monotonic() < deadline:
                    if future.done():
                        future.result()
                    time.sleep(0.01)
                assert (tmp_path / "writer-ready").exists()
                spark.sql("INSERT INTO t VALUES (100)")
            finally:
                (tmp_path / "writer-release").touch()
            future.result(timeout=30)

        expected = [(1,), (2,), (11,), (12,), (100,)]
        assert sorted(spark.table("t").collect()) == expected
        assert sorted(spark.read.format("iceberg").load(str(path)).collect()) == expected
        assert spark.sql("SELECT * FROM t.snapshots").count() == 3
        spark.sql("INSERT INTO t VALUES (7)")
        assert sorted(spark.table("t").collect()) == sorted([*expected, (7,)])
    finally:
        spark.sql("DROP TABLE IF EXISTS t")
