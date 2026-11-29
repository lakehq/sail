# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: S608

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from pathlib import Path

_TS_1 = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
_TS_2 = datetime(2025, 6, 7, 8, 9, 10, tzinfo=UTC)
_TS_1_MICROS = int(_TS_1.timestamp() * 1_000_000)
_TS_2_MICROS = int(_TS_2.timestamp() * 1_000_000)


@contextmanager
def _temp_delta_table(spark, prefix: str, ddl_template: str):
    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    spark.sql(ddl_template.format(name=name)).collect()
    try:
        yield name
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def _write_delta_table(
    path: Path,
    schema_fields: list[dict],
    parquet_table: pa.Table,
    *,
    reader_features: list[str] | None = None,
    writer_features: list[str] | None = None,
    configuration: dict[str, str] | None = None,
) -> None:
    path.mkdir(parents=True, exist_ok=True)
    data_file = path / "part-0.parquet"
    pq.write_table(parquet_table, data_file)

    r_features = reader_features or []
    w_features = writer_features or []
    protocol: dict = (
        {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": r_features,
            "writerFeatures": w_features,
        }
        if (r_features or w_features)
        else {"minReaderVersion": 1, "minWriterVersion": 2}
    )

    actions = [
        {"protocol": protocol},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps({"type": "struct", "fields": schema_fields}),
                "partitionColumns": [],
                "configuration": configuration or {},
                "createdTime": 1_700_000_000_000,
            }
        },
        {
            "add": {
                "path": data_file.name,
                "partitionValues": {},
                "size": data_file.stat().st_size,
                "modificationTime": 1_700_000_000_000,
                "dataChange": True,
                "stats": json.dumps({"numRecords": parquet_table.num_rows}),
            }
        },
    ]
    log_dir = path / "_delta_log"
    log_dir.mkdir(exist_ok=True)
    (log_dir / "00000000000000000000.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions),
        encoding="utf-8",
    )


def test_delta_optional_parquet_not_null_conversions(spark, tmp_path):
    """Delta table with NOT NULL columns backed by OPTIONAL Parquet needing type conversions."""
    path = tmp_path / "delta_not_null_conversions"
    schema_fields = [
        {"name": "k", "type": "integer", "nullable": False, "metadata": {}},
        {"name": "w", "type": "long", "nullable": False, "metadata": {}},
        {"name": "d", "type": "decimal(18,2)", "nullable": False, "metadata": {}},
        {
            "name": "c",
            "type": {
                "type": "struct",
                "fields": [
                    {"name": "y", "type": "timestamp", "nullable": False, "metadata": {}},
                    {"name": "z", "type": "long", "nullable": False, "metadata": {}},
                ],
            },
            "nullable": False,
            "metadata": {},
        },
    ]
    # Write OPTIONAL (nullable=True) Parquet columns with narrow physical types (INT32, DECIMAL(5,2)).
    parquet_schema = pa.schema(
        [
            pa.field("k", pa.int32(), nullable=True),
            pa.field("w", pa.int32(), nullable=True),
            pa.field("d", pa.decimal128(5, 2), nullable=True),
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
    parquet_table = pa.Table.from_pylist(
        [
            {"k": 1, "w": 100, "d": Decimal("12.34"), "c": {"y": _TS_1, "z": 10}},
            {"k": 2, "w": 200, "d": Decimal("56.78"), "c": {"y": _TS_2, "z": 20}},
        ],
        schema=parquet_schema,
    )
    _write_delta_table(
        path,
        schema_fields,
        parquet_table,
        reader_features=["typeWidening"],
        writer_features=["typeWidening"],
        configuration={"delta.enableTypeWidening": "true"},
    )

    df = spark.read.format("delta").load(str(path))
    assert df.schema["k"].nullable is False
    assert df.schema["w"].nullable is False
    assert df.schema["d"].nullable is False
    assert df.schema["c"].nullable is False
    assert df.schema["c"].dataType["y"].nullable is False
    assert df.schema["c"].dataType["z"].nullable is False

    rows = df.selectExpr("k", "w", "d", "unix_micros(c.y) AS us", "c.z AS z").orderBy("k").collect()
    assert rows == [
        Row(k=1, w=100, d=Decimal("12.34"), us=_TS_1_MICROS, z=10),
        Row(k=2, w=200, d=Decimal("56.78"), us=_TS_2_MICROS, z=20),
    ]


@pytest.mark.parametrize("column_mapping", ["name", "id"])
def test_delta_column_mapping_and_cdf_not_null_conversions(spark, tmp_path, column_mapping):
    """Delta column mapping (name/id) + CDF with OPTIONAL Parquet backing NOT NULL columns."""
    path = tmp_path / f"delta_cm_{column_mapping}"
    schema_fields = [
        {
            "name": "k",
            "type": "integer",
            "nullable": False,
            "metadata": {"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col_k"},
        },
        {
            "name": "w",
            "type": "long",
            "nullable": False,
            "metadata": {"delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "col_w"},
        },
        {
            "name": "c",
            "type": {
                "type": "struct",
                "fields": [
                    {
                        "name": "y",
                        "type": "timestamp",
                        "nullable": False,
                        "metadata": {"delta.columnMapping.id": 4, "delta.columnMapping.physicalName": "col_y"},
                    },
                    {
                        "name": "z",
                        "type": "long",
                        "nullable": False,
                        "metadata": {"delta.columnMapping.id": 5, "delta.columnMapping.physicalName": "col_z"},
                    },
                ],
            },
            "nullable": False,
            "metadata": {"delta.columnMapping.id": 3, "delta.columnMapping.physicalName": "col_c"},
        },
    ]
    parquet_schema = pa.schema(
        [
            pa.field("col_k", pa.int32(), nullable=True, metadata={"PARQUET:field_id": "1"}),
            pa.field("col_w", pa.int32(), nullable=True, metadata={"PARQUET:field_id": "2"}),
            pa.field(
                "col_c",
                pa.struct(
                    [
                        pa.field(
                            "col_y",
                            pa.timestamp("us", tz="UTC"),
                            nullable=True,
                            metadata={"PARQUET:field_id": "4"},
                        ),
                        pa.field("col_z", pa.int32(), nullable=True, metadata={"PARQUET:field_id": "5"}),
                    ]
                ),
                nullable=True,
                metadata={"PARQUET:field_id": "3"},
            ),
        ]
    )
    parquet_table = pa.Table.from_pylist(
        [
            {"col_k": 1, "col_w": 100, "col_c": {"col_y": _TS_1, "col_z": 10}},
            {"col_k": 2, "col_w": 200, "col_c": {"col_y": _TS_2, "col_z": 20}},
        ],
        schema=parquet_schema,
    )
    _write_delta_table(
        path,
        schema_fields,
        parquet_table,
        reader_features=["columnMapping", "typeWidening"],
        writer_features=["columnMapping", "changeDataFeed", "typeWidening"],
        configuration={
            "delta.columnMapping.mode": column_mapping,
            "delta.columnMapping.maxColumnId": "5",
            "delta.enableChangeDataFeed": "true",
            "delta.enableTypeWidening": "true",
        },
    )

    df = spark.read.format("delta").load(str(path))
    assert df.schema["k"].nullable is False
    assert df.schema["w"].nullable is False
    assert df.schema["c"].nullable is False
    expected = [
        Row(k=1, w=100, us=_TS_1_MICROS, z=10),
        Row(k=2, w=200, us=_TS_2_MICROS, z=20),
    ]
    assert df.selectExpr("k", "w", "unix_micros(c.y) AS us", "c.z AS z").orderBy("k").collect() == expected

    cdf = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 0).load(str(path))
    assert cdf.schema["k"].nullable is False
    assert cdf.schema["w"].nullable is False
    assert cdf.schema["c"].nullable is False
    assert cdf.selectExpr("k", "w", "unix_micros(c.y) AS us", "c.z AS z", "_change_type").orderBy("k").collect() == [
        Row(k=1, w=100, us=_TS_1_MICROS, z=10, _change_type="insert"),
        Row(k=2, w=200, us=_TS_2_MICROS, z=20, _change_type="insert"),
    ]


def test_delta_nulls_in_not_null_column_fail_cleanly(spark, tmp_path):
    """Dirty Parquet containing NULLs in Delta NOT NULL columns preserves schema and fails cleanly."""
    path = tmp_path / "delta_dirty_nulls"
    schema_fields = [
        {"name": "k", "type": "integer", "nullable": False, "metadata": {}},
        {"name": "c", "type": "integer", "nullable": False, "metadata": {}},
        {
            "name": "s",
            "type": {
                "type": "struct",
                "fields": [{"name": "a", "type": "integer", "nullable": False, "metadata": {}}],
            },
            "nullable": False,
            "metadata": {},
        },
    ]
    parquet_schema = pa.schema(
        [
            pa.field("k", pa.int32(), nullable=True),
            pa.field("c", pa.int32(), nullable=True),
            pa.field("s", pa.struct([pa.field("a", pa.int32(), nullable=True)]), nullable=True),
        ]
    )
    dirty_table = pa.Table.from_pylist(
        [
            {"k": 1, "c": 10, "s": {"a": 1}},
            {"k": 2, "c": None, "s": {"a": None}},
        ],
        schema=parquet_schema,
    )
    _write_delta_table(path, schema_fields, dirty_table)

    df = spark.read.format("delta").load(str(path))
    assert df.schema["k"].nullable is False
    assert df.schema["c"].nullable is False
    assert df.schema["s"].nullable is False
    assert df.schema["s"].dataType["a"].nullable is False

    with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_c:
        df.select("c").collect()
    assert "panic" not in str(exc_c.value).lower()

    with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_struct:
        df.selectExpr("struct(c)").collect()
    assert "panic" not in str(exc_struct.value).lower()

    with pytest.raises(Exception, match=r"(?i)non-nullable") as exc_nested:
        df.select("s").collect()
    assert "panic" not in str(exc_nested.value).lower()

    # Confirm the server session remains healthy after clean errors.
    assert spark.sql("SELECT 1 AS ok").collect() == [Row(ok=1)]


def test_delta_dml_enforces_not_null_constraints(spark, tmp_path):
    """INSERT, UPDATE, and MERGE still enforce NOT NULL constraints on Delta tables."""
    path = tmp_path / "delta_dml_nn"
    loc = escape_sql_string_literal(str(path))
    with _temp_delta_table(
        spark,
        "delta_dml_nn",
        f"CREATE TABLE {{name}} (id INT NOT NULL, v INT NOT NULL) USING delta LOCATION '{loc}'",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1, 10)").collect()

        not_null_err = r"(?i)(not.?null|non-nullable|null value)"
        with pytest.raises(Exception, match=not_null_err):
            spark.sql(f"INSERT INTO {table} VALUES (2, NULL)").collect()

        with pytest.raises(Exception, match=not_null_err):
            spark.sql(f"UPDATE {table} SET v = NULL WHERE id = 1").collect()

        with pytest.raises(Exception, match=not_null_err):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 1 AS id, CAST(NULL AS INT) AS v) s "
                "ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET t.v = s.v"
            ).collect()

        with pytest.raises(Exception, match=not_null_err):
            spark.sql(
                f"MERGE INTO {table} t "
                "USING (SELECT 2 AS id, CAST(NULL AS INT) AS v) s "
                "ON t.id = s.id "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
            ).collect()

        assert spark.table(table).orderBy("id").collect() == [Row(id=1, v=10)]
