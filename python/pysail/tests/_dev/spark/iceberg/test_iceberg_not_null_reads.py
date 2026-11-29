# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import uuid
from contextlib import contextmanager
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.avro.file import AvroOutputFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.schema import Schema as IcebergSchema
from pyiceberg.typedef import Record
from pyiceberg.types import (
    IntegerType as IcebergIntegerType,
)
from pyiceberg.types import (
    LongType as IcebergLongType,
)
from pyiceberg.types import (
    NestedField,
)
from pyiceberg.types import (
    StructType as IcebergStructType,
)
from pyiceberg.types import (
    TimestampType as IcebergTimestampType,
)
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal

_TS_1 = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
_TS_2 = datetime(2025, 6, 7, 8, 9, 10, tzinfo=UTC)
_TS_1_MICROS = int(_TS_1.timestamp() * 1_000_000)
_TS_2_MICROS = int(_TS_2.timestamp() * 1_000_000)


@contextmanager
def _temp_iceberg_table(spark, prefix: str, ddl_template: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(ddl_template.format(name=name)).collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def _write_avro(path, schema: IcebergSchema, rows: list[Record]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with AvroOutputFile(PyArrowFileIO().new_output(str(path)), schema, "row") as writer:
        writer.write_block(rows)


def test_iceberg_situation1_optional_parquet_with_promotions(spark, tmp_path):
    """OPTIONAL Parquet file backing Iceberg REQUIRED columns with INT->LONG and struct TIMESTAMP."""
    source_dir = tmp_path / "parquet_source"
    source_dir.mkdir()
    optional_schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=True),
            pa.field(
                "c",
                pa.struct(
                    [
                        pa.field("y", pa.timestamp("us", tz="UTC"), nullable=True),
                        pa.field("z", pa.int32(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    optional_table = pa.Table.from_pylist(
        [
            {"id": 1, "c": {"y": _TS_1, "z": 10}},
            {"id": 2, "c": {"y": _TS_2, "z": 20}},
        ],
        schema=optional_schema,
    )
    pq.write_table(optional_table, source_dir / "data.parquet")

    target = tmp_path / "iceberg_pq_s1"
    loc = escape_sql_string_literal(str(target))
    src = escape_sql_string_literal(str(source_dir))
    with _temp_iceberg_table(
        spark,
        "iceberg_pq_s1",
        (
            "CREATE TABLE {name} ("
            "id BIGINT NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL"
            f") USING iceberg LOCATION '{loc}'"
        ),
    ) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()

        df = spark.table(table)
        assert df.schema["id"].nullable is False
        assert df.schema["c"].nullable is False
        assert df.schema["c"].dataType["y"].nullable is False
        assert df.schema["c"].dataType["z"].nullable is False

        rows = spark.sql(f"SELECT id, unix_micros(c.y) AS us, c.z AS z FROM {table} ORDER BY id").collect()
        assert rows == [
            Row(id=1, us=_TS_1_MICROS, z=10),
            Row(id=2, us=_TS_2_MICROS, z=20),
        ]


def test_iceberg_situation1_optional_avro_with_promotions(spark, tmp_path):
    """OPTIONAL Avro file backing Iceberg REQUIRED columns with INT->LONG and struct TIMESTAMP."""
    source_dir = tmp_path / "avro_source"
    avro_schema = IcebergSchema(
        NestedField(1, "id", IcebergIntegerType(), required=False),
        NestedField(
            2,
            "c",
            IcebergStructType(
                NestedField(3, "y", IcebergTimestampType(), required=False),
                NestedField(4, "z", IcebergIntegerType(), required=False),
            ),
            required=False,
        ),
    )
    _write_avro(
        source_dir / "data.avro",
        avro_schema,
        [
            Record(1, Record(_TS_1_MICROS, 10)),
            Record(2, Record(_TS_2_MICROS, 20)),
        ],
    )

    target = tmp_path / "iceberg_avro_s1"
    loc = escape_sql_string_literal(str(target))
    src = escape_sql_string_literal(str(source_dir))
    with _temp_iceberg_table(
        spark,
        "iceberg_avro_s1",
        (
            "CREATE TABLE {name} ("
            "id BIGINT NOT NULL, "
            "c STRUCT<y: TIMESTAMP NOT NULL, z: BIGINT NOT NULL> NOT NULL"
            f") USING iceberg LOCATION '{loc}'"
        ),
    ) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'avro.`{src}`')").collect()

        df = spark.table(table)
        assert df.schema["id"].nullable is False
        assert df.schema["c"].nullable is False
        assert df.schema["c"].dataType["y"].nullable is False
        assert df.schema["c"].dataType["z"].nullable is False

        rows = spark.sql(f"SELECT id, unix_micros(c.y) AS us, c.z AS z FROM {table} ORDER BY id").collect()
        assert rows == [
            Row(id=1, us=_TS_1_MICROS, z=10),
            Row(id=2, us=_TS_2_MICROS, z=20),
        ]


def test_iceberg_situation2_dirty_parquet_nulls_fail_cleanly(spark, tmp_path):
    """Dirty Parquet file with NULLs in Iceberg REQUIRED columns preserves schema and fails cleanly."""
    source_dir = tmp_path / "parquet_dirty_source"
    source_dir.mkdir()
    dirty_schema = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=True),
            pa.field("c", pa.int64(), nullable=True),
        ]
    )
    dirty = pa.Table.from_pylist([{"id": 1, "c": 10}, {"id": 2, "c": None}], schema=dirty_schema)
    pq.write_table(dirty, source_dir / "data.parquet")

    target = tmp_path / "iceberg_pq_s2"
    loc = escape_sql_string_literal(str(target))
    src = escape_sql_string_literal(str(source_dir))
    with _temp_iceberg_table(
        spark,
        "iceberg_pq_s2",
        f"CREATE TABLE {{name}} (id BIGINT NOT NULL, c BIGINT NOT NULL) USING iceberg LOCATION '{loc}'",
    ) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()

        df = spark.table(table)
        assert df.schema["id"].nullable is False
        assert df.schema["c"].nullable is False

        with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_c:
            df.select("c").collect()
        assert "panic" not in str(exc_c.value).lower()

        with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_struct:
            df.selectExpr("struct(c)").collect()
        assert "panic" not in str(exc_struct.value).lower()

        assert spark.sql("SELECT 1 AS ok").collect() == [Row(ok=1)]


def test_iceberg_situation2_dirty_avro_nulls_fail_cleanly(spark, tmp_path):
    """Dirty Avro file with NULLs in Iceberg REQUIRED column preserves schema and fails cleanly."""
    source_dir = tmp_path / "avro_dirty_source"
    avro_schema = IcebergSchema(
        NestedField(1, "c", IcebergLongType(), required=False),
        NestedField(2, "id", IcebergLongType(), required=False),
    )
    _write_avro(source_dir / "data.avro", avro_schema, [Record(10, 1), Record(None, 2)])

    target = tmp_path / "iceberg_avro_s2"
    loc = escape_sql_string_literal(str(target))
    src = escape_sql_string_literal(str(source_dir))
    with _temp_iceberg_table(
        spark,
        "iceberg_avro_s2",
        f"CREATE TABLE {{name}} (c BIGINT NOT NULL, id BIGINT NOT NULL) USING iceberg LOCATION '{loc}'",
    ) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'avro.`{src}`')").collect()

        df = spark.table(table)
        assert df.schema["c"].nullable is False
        assert df.schema["id"].nullable is False

        with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_c:
            df.select("c").collect()
        assert "panic" not in str(exc_c.value).lower()

        with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_struct:
            df.selectExpr("struct(c)").collect()
        assert "panic" not in str(exc_struct.value).lower()

        assert spark.sql("SELECT 1 AS ok").collect() == [Row(ok=1)]


def test_iceberg_situation2_missing_required_column_without_default_errors_cleanly(spark, tmp_path):
    """Missing REQUIRED column without default in a Parquet file errors cleanly without panicking."""
    source_dir = tmp_path / "parquet_missing_req"
    source_dir.mkdir()
    pq.write_table(pa.table({"id": pa.array([1, 2], type=pa.int64())}), source_dir / "data.parquet")

    target = tmp_path / "iceberg_pq_missing_req"
    loc = escape_sql_string_literal(str(target))
    src = escape_sql_string_literal(str(source_dir))
    with _temp_iceberg_table(
        spark,
        "iceberg_pq_missing_req",
        f"CREATE TABLE {{name}} (id BIGINT NOT NULL, req_missing BIGINT NOT NULL) USING iceberg LOCATION '{loc}'",
    ) as table:
        spark.sql(f"CALL system.add_files(table => '{table}', source_table => 'parquet.`{src}`')").collect()

        df = spark.table(table)
        assert df.schema["id"].nullable is False
        assert df.schema["req_missing"].nullable is False

        with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_missing:
            df.select("id", "req_missing").collect()
        assert "panic" not in str(exc_missing.value).lower()

        assert spark.sql("SELECT 1 AS ok").collect() == [Row(ok=1)]
