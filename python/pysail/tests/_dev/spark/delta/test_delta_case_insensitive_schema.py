# SPDX-License-Identifier: Apache-2.0

"""Integration tests for case-insensitive Delta Lake schema merge and write adaptation."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import Row
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _commits, _effective, _temp_delta_table

if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import SparkSession


def _delta_field(struct_schema: dict, name: str) -> dict:
    for field in struct_schema["fields"]:
        if field["name"] == name:
            return field
    msg = f"field {name!r} not found in {struct_schema!r}"
    raise AssertionError(msg)


def _column_mapping_ids(struct_schema: dict) -> dict[str, tuple[int, str]]:
    mapping: dict[str, tuple[int, str]] = {}

    def walk(schema: dict, prefix: str = "") -> None:
        for field in schema["fields"]:
            path = f"{prefix}.{field['name']}" if prefix else field["name"]
            meta = field.get("metadata", {})
            if "delta.columnMapping.id" in meta and "delta.columnMapping.physicalName" in meta:
                mapping[path] = (meta["delta.columnMapping.id"], meta["delta.columnMapping.physicalName"])
            field_type = field["type"]
            if isinstance(field_type, dict):
                kind = field_type.get("type")
                if kind == "struct":
                    walk(field_type, path)
                elif kind == "array" and isinstance(field_type.get("elementType"), dict):
                    elem = field_type["elementType"]
                    if elem.get("type") == "struct":
                        walk(elem, f"{path}[]")
                elif kind == "map":
                    for part in ("keyType", "valueType"):
                        sub = field_type.get(part)
                        if isinstance(sub, dict) and sub.get("type") == "struct":
                            walk(sub, f"{path}.{part}")

    walk(struct_schema)
    return mapping


def test_delta_top_level_case_insensitive_writes_preserve_table_casing(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "top_level_ci"
    initial_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("name", StringType(), nullable=True),
        ]
    )
    spark.createDataFrame([(1, "alpha")], schema=initial_schema).write.format("delta").save(str(delta_path))

    # 1. mergeSchema=false accepts case-mismatched column names without writing a new metaData action.
    upper_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField("NAME", StringType(), nullable=True),
        ]
    )
    spark.createDataFrame([(2, "beta")], schema=upper_schema).write.format("delta").mode("append").save(str(delta_path))
    commits = _commits(delta_path)
    assert not any("metaData" in action for action in commits[1])
    assert [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]] == [
        "id",
        "name",
    ]

    # 2. mergeSchema=true with only case-mismatched columns does NOT duplicate columns or emit metaData.
    (
        spark.createDataFrame([(3, "gamma")], schema=upper_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(delta_path))
    )
    commits = _commits(delta_path)
    assert not any("metaData" in action for action in commits[2])
    assert [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]] == [
        "id",
        "name",
    ]

    # 3. mergeSchema=true adding a new column preserves existing table casing and appends new column at the end.
    evolved_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField("NAME", StringType(), nullable=True),
            StructField("Extra", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(4, "delta", "tag")], schema=evolved_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(delta_path))
    )
    assert [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]] == [
        "id",
        "name",
        "Extra",
    ]

    result = spark.read.format("delta").load(str(delta_path)).orderBy("id")
    assert [f.name for f in result.schema.fields] == ["id", "name", "Extra"]
    assert [(r.id, r.name, r.Extra) for r in result.collect()] == [
        (1, "alpha", None),
        (2, "beta", None),
        (3, "gamma", None),
        (4, "delta", "tag"),
    ]


def test_delta_nested_struct_array_map_case_insensitive_writes(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "nested_ci"
    initial_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField(
                "s",
                StructType(
                    [
                        StructField("a", IntegerType(), nullable=True),
                        StructField("b", StringType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            StructField(
                "arr",
                ArrayType(
                    StructType(
                        [
                            StructField("x", IntegerType(), nullable=True),
                            StructField("y", StringType(), nullable=True),
                        ]
                    ),
                    containsNull=True,
                ),
                nullable=True,
            ),
            StructField(
                "m",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("k", IntegerType(), nullable=True),
                            StructField("v", StringType(), nullable=True),
                        ]
                    ),
                    valueContainsNull=True,
                ),
                nullable=True,
            ),
        ]
    )
    spark.createDataFrame(
        [(1, Row(a=10, b="b1"), [Row(x=100, y="y1")], {"m1": Row(k=1000, v="v1")})],
        schema=initial_schema,
    ).write.format("delta").save(str(delta_path))

    # 1. mergeSchema=false accepts case-mismatched AND reordered nested struct fields across Struct/Array/Map.
    reordered_upper_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField(
                "S",
                StructType(
                    [
                        StructField("B", StringType(), nullable=True),
                        StructField("A", IntegerType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            StructField(
                "ARR",
                ArrayType(
                    StructType(
                        [
                            StructField("Y", StringType(), nullable=True),
                            StructField("X", IntegerType(), nullable=True),
                        ]
                    ),
                    containsNull=True,
                ),
                nullable=True,
            ),
            StructField(
                "M",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("V", StringType(), nullable=True),
                            StructField("K", IntegerType(), nullable=True),
                        ]
                    ),
                    valueContainsNull=True,
                ),
                nullable=True,
            ),
        ]
    )
    spark.createDataFrame(
        [(2, Row(B="b2", A=20), [Row(Y="y2", X=200)], {"m2": Row(V="v2", K=2000)})],
        schema=reordered_upper_schema,
    ).write.format("delta").mode("append").save(str(delta_path))
    assert not any("metaData" in action for action in _commits(delta_path)[1])

    # 2. mergeSchema=false still rejects a genuine new nested struct field.
    extra_nested_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField(
                "S",
                StructType(
                    [
                        StructField("A", IntegerType(), nullable=True),
                        StructField("B", StringType(), nullable=True),
                        StructField("c", IntegerType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    with pytest.raises(PySparkException, match="mergeSchema"):
        (
            spark.createDataFrame([(99, Row(A=1, B="x", c=2))], schema=extra_nested_schema)
            .write.format("delta")
            .mode("append")
            .save(str(delta_path))
        )

    # 3. mergeSchema=true merges case-mismatched nested fields without duplicating them and appends new nested fields.
    evolved_nested_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField(
                "S",
                StructType(
                    [
                        StructField("A", IntegerType(), nullable=True),
                        StructField("B", StringType(), nullable=True),
                        StructField("c", IntegerType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
            StructField(
                "ARR",
                ArrayType(
                    StructType(
                        [
                            StructField("X", IntegerType(), nullable=True),
                            StructField("z", IntegerType(), nullable=True),
                        ]
                    ),
                    containsNull=True,
                ),
                nullable=True,
            ),
            StructField(
                "M",
                MapType(
                    StringType(),
                    StructType(
                        [
                            StructField("K", IntegerType(), nullable=True),
                            StructField("w", StringType(), nullable=True),
                        ]
                    ),
                    valueContainsNull=True,
                ),
                nullable=True,
            ),
        ]
    )
    (
        spark.createDataFrame(
            [(3, Row(A=30, B="b3", c=300), [Row(X=301, z=302)], {"m3": Row(K=3000, w="w3")})],
            schema=evolved_nested_schema,
        )
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(delta_path))
    )

    logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
    assert [f["name"] for f in logged["fields"]] == ["id", "s", "arr", "m"]
    assert [f["name"] for f in _delta_field(logged, "s")["type"]["fields"]] == ["a", "b", "c"]
    assert [f["name"] for f in _delta_field(logged, "arr")["type"]["elementType"]["fields"]] == ["x", "y", "z"]
    assert [f["name"] for f in _delta_field(logged, "m")["type"]["valueType"]["fields"]] == ["k", "v", "w"]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r.id, (r.s.a, r.s.b, r.s.c)) for r in rows] == [
        (1, (10, "b1", None)),
        (2, (20, "b2", None)),
        (3, (30, "b3", 300)),
    ]
    assert [[(e.x, e.y, e.z) for e in r.arr] for r in rows] == [
        [(100, "y1", None)],
        [(200, "y2", None)],
        [(301, None, 302)],
    ]
    assert [{k: (v.k, v.v, v.w) for k, v in r.m.items()} for r in rows] == [
        {"m1": (1000, "v1", None)},
        {"m2": (2000, "v2", None)},
        {"m3": (3000, None, "w3")},
    ]


def test_delta_partition_column_case_mismatch_preserves_table_partition_casing(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "partitioned_ci"
    initial_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("val", StringType(), nullable=True),
            StructField("p", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(1, "one", "east")], schema=initial_schema)
        .write.format("delta")
        .partitionBy("p")
        .save(str(delta_path))
    )

    upper_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField("VAL", StringType(), nullable=True),
            StructField("P", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(2, "two", "west")], schema=upper_schema)
        .write.format("delta")
        .mode("append")
        .partitionBy("P")
        .save(str(delta_path))
    )
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]
    assert [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]] == [
        "id",
        "val",
        "p",
    ]

    evolved_schema = StructType(
        [
            StructField("ID", IntegerType(), nullable=True),
            StructField("VAL", StringType(), nullable=True),
            StructField("P", StringType(), nullable=True),
            StructField("extra", IntegerType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(3, "three", "east", 99)], schema=evolved_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("P")
        .save(str(delta_path))
    )
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]
    assert [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]] == [
        "id",
        "val",
        "p",
        "extra",
    ]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r.id, r.val, r.p, r.extra) for r in rows] == [
        (1, "one", "east", None),
        (2, "two", "west", None),
        (3, "three", "east", 99),
    ]

    # Overwrite without overwriteSchema with partitionBy("P") also preserves existing partition casing.
    (
        spark.createDataFrame([(4, "four", "north", 7)], schema=evolved_schema)
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("P")
        .save(str(delta_path))
    )
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]
    assert [(r.id, r.val, r.p, r.extra) for r in spark.read.format("delta").load(str(delta_path)).collect()] == [
        (4, "four", "north", 7)
    ]


@pytest.mark.parametrize("mapping_mode", ["name", "id"])
def test_delta_column_mapping_case_insensitive_writes_and_merge(
    spark: SparkSession,
    tmp_path: Path,
    mapping_mode: str,
) -> None:
    delta_path = tmp_path / f"cm_{mapping_mode}_ci"
    with _temp_delta_table(
        spark,
        f"delta_cm_{mapping_mode}_ci_tbl",
        f"""
        CREATE TABLE {{name}} (
            id INT,
            p STRING,
            s STRUCT<a: INT, b: STRING>,
            arr ARRAY<STRUCT<x: INT>>,
            m MAP<STRING, STRUCT<v: INT>>
        )
        USING DELTA
        PARTITIONED BY (p)
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping_mode}')
        """,
    ) as table_name:
        spark.sql(
            f"""
            INSERT INTO {table_name}
            VALUES (1, 'p1', named_struct('a', 10, 'b', 'x'), array(named_struct('x', 100)), map('k', named_struct('v', 1000)))
            """  # noqa: S608
        )
        initial_ids = _column_mapping_ids(json.loads(_effective(delta_path, "metaData")["schemaString"]))

        # 1. Case-mismatched append without mergeSchema (including reordered nested struct and partitionBy("P")).
        append_schema = StructType(
            [
                StructField("ID", IntegerType(), nullable=True),
                StructField("P", StringType(), nullable=True),
                StructField(
                    "S",
                    StructType(
                        [
                            StructField("B", StringType(), nullable=True),
                            StructField("A", IntegerType(), nullable=True),
                        ]
                    ),
                    nullable=True,
                ),
                StructField(
                    "ARR",
                    ArrayType(StructType([StructField("X", IntegerType(), nullable=True)]), containsNull=True),
                    nullable=True,
                ),
                StructField(
                    "M",
                    MapType(StringType(), StructType([StructField("V", IntegerType(), nullable=True)]), True),
                    nullable=True,
                ),
            ]
        )
        (
            spark.createDataFrame(
                [(2, "p2", Row(B="y", A=20), [Row(X=200)], {"k2": Row(V=2000)})],
                schema=append_schema,
            )
            .write.format("delta")
            .mode("append")
            .partitionBy("P")
            .save(str(delta_path))
        )
        assert _column_mapping_ids(json.loads(_effective(delta_path, "metaData")["schemaString"])) == initial_ids

        # 2. Case-mismatched append with mergeSchema=true adding nested s.c and top-level extra preserves existing IDs.
        evolved_schema = StructType(
            [
                StructField("ID", IntegerType(), nullable=True),
                StructField("P", StringType(), nullable=True),
                StructField(
                    "S",
                    StructType(
                        [
                            StructField("A", IntegerType(), nullable=True),
                            StructField("B", StringType(), nullable=True),
                            StructField("c", StringType(), nullable=True),
                        ]
                    ),
                    nullable=True,
                ),
                StructField("extra", IntegerType(), nullable=True),
            ]
        )
        (
            spark.createDataFrame([(3, "p1", Row(A=30, B="z", c="added"), 42)], schema=evolved_schema)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .partitionBy("P")
            .save(str(delta_path))
        )

        evolved_schema_json = json.loads(_effective(delta_path, "metaData")["schemaString"])
        assert [f["name"] for f in evolved_schema_json["fields"]] == ["id", "p", "s", "arr", "m", "extra"]
        assert [f["name"] for f in _delta_field(evolved_schema_json, "s")["type"]["fields"]] == ["a", "b", "c"]
        evolved_ids = _column_mapping_ids(evolved_schema_json)
        for path, mapping in initial_ids.items():
            assert evolved_ids[path] == mapping
        assert "s.c" in evolved_ids
        assert "extra" in evolved_ids

        rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
        assert [(r.id, r.p, (r.s.a, r.s.b, r.s.c), r.extra) for r in rows] == [
            (1, "p1", (10, "x", None), None),
            (2, "p2", (20, "y", None), None),
            (3, "p1", (30, "z", "added"), 42),
        ]


def test_delta_type_widening_with_case_mismatch(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "type_widening_ci"
    with _temp_delta_table(
        spark,
        "delta_type_widening_ci_tbl",
        f"""
        CREATE TABLE {{name}} (
            id INT,
            amount INT,
            ratio FLOAT,
            nested STRUCT<score: INT>
        )
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        TBLPROPERTIES ('delta.enableTypeWidening' = 'true')
        """,
    ) as table_name:
        spark.sql(f"INSERT INTO {table_name} VALUES (1, 100, CAST(1.5 AS FLOAT), named_struct('score', 5))")  # noqa: S608

        widened_schema = StructType(
            [
                StructField("ID", IntegerType(), nullable=True),
                StructField("AMOUNT", LongType(), nullable=True),
                StructField("RATIO", DoubleType(), nullable=True),
                StructField("NESTED", StructType([StructField("SCORE", LongType(), nullable=True)]), nullable=True),
            ]
        )
        (
            spark.createDataFrame([(2, 5_000_000_000, 2.25, Row(SCORE=9_000_000_000))], schema=widened_schema)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(str(delta_path))
        )

        logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
        assert [f["name"] for f in logged["fields"]] == ["id", "amount", "ratio", "nested"]
        assert [f["name"] for f in _delta_field(logged, "nested")["type"]["fields"]] == ["score"]

        amount_changes = _delta_field(logged, "amount")["metadata"]["delta.typeChanges"]
        assert amount_changes[-1]["fromType"] == "integer"
        assert amount_changes[-1]["toType"] == "long"

        ratio_changes = _delta_field(logged, "ratio")["metadata"]["delta.typeChanges"]
        assert ratio_changes[-1]["fromType"] == "float"
        assert ratio_changes[-1]["toType"] == "double"

        nested_score = _delta_field(_delta_field(logged, "nested")["type"], "score")
        score_changes = nested_score["metadata"]["delta.typeChanges"]
        assert score_changes[-1]["fromType"] == "integer"
        assert score_changes[-1]["toType"] == "long"

        df = spark.read.format("delta").load(str(delta_path)).orderBy("id")
        assert df.schema["amount"].dataType == LongType()
        assert df.schema["ratio"].dataType == DoubleType()
        assert df.schema["nested"].dataType["score"].dataType == LongType()
        assert [(r.id, r.amount, r.ratio, r.nested.score) for r in df.collect()] == [
            (1, 100, 1.5, 5),
            (2, 5_000_000_000, 2.25, 9_000_000_000),
        ]


def test_delta_replace_where_with_case_mismatched_columns(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "replace_where_ci"
    initial_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("p", StringType(), nullable=True),
            StructField("val", StringType(), nullable=True),
            StructField(
                "s",
                StructType(
                    [
                        StructField("a", IntegerType(), nullable=True),
                        StructField("b", StringType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    (
        spark.createDataFrame(
            [
                (1, "keep", "k1", Row(a=10, b="x1")),
                (2, "replace", "old", Row(a=20, b="x2")),
            ],
            schema=initial_schema,
        )
        .write.format("delta")
        .partitionBy("p")
        .save(str(delta_path))
    )
    initial_fields = [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]]
    assert initial_fields == ["id", "val", "s", "p"]

    upper_schema = StructType(
        [
            StructField("VAL", StringType(), nullable=True),
            StructField("ID", IntegerType(), nullable=True),
            StructField("P", StringType(), nullable=True),
            StructField(
                "S",
                StructType(
                    [
                        StructField("A", IntegerType(), nullable=True),
                        StructField("B", StringType(), nullable=True),
                    ]
                ),
                nullable=True,
            ),
        ]
    )
    (
        spark.createDataFrame([("new", 3, "replace", Row(A=30, B="x3"))], schema=upper_schema)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "p = 'replace'")
        .partitionBy("P")
        .save(str(delta_path))
    )

    logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
    assert [f["name"] for f in logged["fields"]] == initial_fields
    assert [f["name"] for f in _delta_field(logged, "s")["type"]["fields"]] == ["a", "b"]
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r.id, r.p, r.val, (r.s.a, r.s.b)) for r in rows] == [
        (1, "keep", "k1", (10, "x1")),
        (3, "replace", "new", (30, "x3")),
    ]

    # Nested struct predicate in replaceWhere with uppercase input columns preserves casing.
    (
        spark.createDataFrame([("nested_new", 4, "replace", Row(A=30, B="x4"))], schema=upper_schema)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "p = 'replace' AND s.a = 30")
        .partitionBy("P")
        .save(str(delta_path))
    )

    logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
    assert [f["name"] for f in logged["fields"]] == initial_fields
    assert [f["name"] for f in _delta_field(logged, "s")["type"]["fields"]] == ["a", "b"]
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r.id, r.p, r.val, (r.s.a, r.s.b)) for r in rows] == [
        (1, "keep", "k1", (10, "x1")),
        (4, "replace", "nested_new", (30, "x4")),
    ]


def test_delta_unicode_case_folding_schema_merge(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    delta_path = tmp_path / "unicode_ci"
    initial_schema = StructType(
        [
            StructField("Éclair", IntegerType(), nullable=True),
            StructField("pastry", StructType([StructField("Éclair", StringType(), nullable=True)]), nullable=True),
        ]
    )
    spark.createDataFrame([(1, Row(Éclair="vanilla"))], schema=initial_schema).write.format("delta").save(
        str(delta_path)
    )

    lower_unicode_schema = StructType(
        [
            StructField("éclair", IntegerType(), nullable=True),
            StructField("PASTRY", StructType([StructField("éclair", StringType(), nullable=True)]), nullable=True),
        ]
    )
    spark.createDataFrame([(2, Row(éclair="chocolate"))], schema=lower_unicode_schema).write.format("delta").mode(
        "append"
    ).save(str(delta_path))
    assert not any("metaData" in action for action in _commits(delta_path)[1])

    evolved_unicode_schema = StructType(
        [
            StructField("éclair", IntegerType(), nullable=True),
            StructField("PASTRY", StructType([StructField("éclair", StringType(), nullable=True)]), nullable=True),
            StructField("crème", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(3, Row(éclair="coffee"), "rich")], schema=evolved_unicode_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(str(delta_path))
    )

    logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
    assert [f["name"] for f in logged["fields"]] == ["Éclair", "pastry", "crème"]
    assert [f["name"] for f in _delta_field(logged, "pastry")["type"]["fields"]] == ["Éclair"]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy(F.col("`Éclair`")).collect()
    assert [(r["Éclair"], r["pastry"]["Éclair"], r["crème"]) for r in rows] == [
        (1, "vanilla", None),
        (2, "chocolate", None),
        (3, "coffee", "rich"),
    ]


def test_delta_rejects_duplicate_case_columns_at_any_nesting_level(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    base_path = tmp_path / "dup_target"
    base_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("s", StructType([StructField("a", IntegerType(), nullable=True)]), nullable=True),
        ]
    )
    spark.createDataFrame([(1, Row(a=10))], schema=base_schema).write.format("delta").save(str(base_path))
    commits_before = len(_commits(base_path))

    dup_cases = [
        (
            "top_level_ascii",
            StructType([StructField("id", IntegerType(), True), StructField("ID", IntegerType(), True)]),
            [(1, 2)],
        ),
        (
            "top_level_unicode",
            StructType([StructField("Éclair", IntegerType(), True), StructField("éclair", IntegerType(), True)]),
            [(1, 2)],
        ),
        (
            "nested_struct",
            StructType(
                [
                    StructField("id", IntegerType(), True),
                    StructField(
                        "s",
                        StructType([StructField("a", IntegerType(), True), StructField("A", IntegerType(), True)]),
                        True,
                    ),
                ]
            ),
            [(1, (10, 20))],
        ),
        (
            "array_of_struct",
            StructType(
                [
                    StructField("id", IntegerType(), True),
                    StructField(
                        "arr",
                        ArrayType(
                            StructType([StructField("x", IntegerType(), True), StructField("X", IntegerType(), True)]),
                            containsNull=True,
                        ),
                        True,
                    ),
                ]
            ),
            [(1, [(10, 20)])],
        ),
        (
            "map_of_struct",
            StructType(
                [
                    StructField("id", IntegerType(), True),
                    StructField(
                        "m",
                        MapType(
                            StringType(),
                            StructType([StructField("k", IntegerType(), True), StructField("K", IntegerType(), True)]),
                            valueContainsNull=True,
                        ),
                        True,
                    ),
                ]
            ),
            [(1, {"key": (10, 20)})],
        ),
    ]

    for suffix, dup_schema, data in dup_cases:
        dup_df = spark.createDataFrame(data, schema=dup_schema)
        # Creating a new table with duplicate-case columns must fail.
        new_path = tmp_path / f"dup_create_{suffix}"
        with pytest.raises(PySparkException, match="duplicate"):
            dup_df.write.format("delta").save(str(new_path))
        assert not (new_path / "_delta_log").exists()

        # Appending with mergeSchema=true to an existing table must also fail without committing.
        with pytest.raises(PySparkException, match="duplicate"):
            dup_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(base_path))

    assert len(_commits(base_path)) == commits_before


@pytest.mark.spark(version=">=4", reason="Uses VARIANT SQL functions")
@pytest.mark.parametrize("mapping_mode", ["none", "name"])
def test_delta_nullable_variant_preserved_during_case_insensitive_schema_merge(
    spark: SparkSession,
    tmp_path: Path,
    mapping_mode: str,
) -> None:
    delta_path = tmp_path / f"variant_ci_{mapping_mode}"
    tbl_props = "" if mapping_mode == "none" else f"TBLPROPERTIES ('delta.columnMapping.mode' = '{mapping_mode}')"
    with _temp_delta_table(
        spark,
        f"delta_variant_ci_{mapping_mode}_tbl",
        f"""
        CREATE TABLE {{name}} (
            id INT,
            payload VARIANT,
            nested STRUCT<v: VARIANT, a: INT>
        )
        USING DELTA
        LOCATION '{escape_sql_string_literal(str(delta_path))}'
        {tbl_props}
        """,
    ) as table_name:
        spark.sql(
            f"""
            INSERT INTO {table_name}
            SELECT 1 AS id, parse_json('{{"k":1}}') AS payload, named_struct('v', parse_json('{{"n":10}}'), 'a', 100) AS nested
            """
        )

        # 1. Append case-mismatched VARIANT (non-null and null) without mergeSchema.
        append_source = spark.createDataFrame(
            [(2, '{"n":20}', 200)],
            schema=StructType(
                [
                    StructField("ID", IntegerType(), nullable=True),
                    StructField("raw_n", StringType(), nullable=True),
                    StructField("A", IntegerType(), nullable=True),
                ]
            ),
        ).select(
            F.col("ID"),
            F.expr("CAST(NULL AS VARIANT)").alias("PAYLOAD"),
            F.struct(F.expr("parse_json(raw_n)").alias("V"), F.col("A")).alias("NESTED"),
        )
        append_source.write.format("delta").mode("append").save(str(delta_path))

        # 2. Append case-mismatched VARIANT with mergeSchema=true adding a nullable extra column.
        evolve_source = spark.createDataFrame(
            [(3, '{"k":3}', 300, "extra_val")],
            schema=StructType(
                [
                    StructField("ID", IntegerType(), nullable=True),
                    StructField("raw_k", StringType(), nullable=True),
                    StructField("A", IntegerType(), nullable=True),
                    StructField("extra_col", StringType(), nullable=True),
                ]
            ),
        ).select(
            F.col("ID"),
            F.expr("parse_json(raw_k)").alias("PAYLOAD"),
            F.struct(F.expr("CAST(NULL AS VARIANT)").alias("V"), F.col("A")).alias("NESTED"),
            F.col("extra_col"),
        )
        (evolve_source.write.format("delta").mode("append").option("mergeSchema", "true").save(str(delta_path)))

        # 3. Merging an ordinary struct into a VARIANT column must be rejected (Variant is not a struct).
        bad_struct_schema = StructType(
            [
                StructField("ID", IntegerType(), nullable=True),
                StructField("PAYLOAD", StructType([StructField("a", IntegerType(), nullable=True)]), nullable=True),
            ]
        )
        with pytest.raises(PySparkException):
            (
                spark.createDataFrame([(4, Row(a=1))], schema=bad_struct_schema)
                .write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(str(delta_path))
            )

        logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
        assert [f["name"] for f in logged["fields"]] == ["id", "payload", "nested", "extra_col"]
        payload_field = _delta_field(logged, "payload")
        assert payload_field["type"] == "variant"
        assert payload_field["nullable"] is True
        nested_fields = _delta_field(logged, "nested")["type"]["fields"]
        assert [f["name"] for f in nested_fields] == ["v", "a"]
        assert nested_fields[0]["type"] == "variant"
        assert nested_fields[0]["nullable"] is True

        rows = (
            spark.read.format("delta")
            .load(str(delta_path))
            .select(
                "id",
                F.expr("variant_get(payload, '$.k', 'int')").alias("pk"),
                F.expr("variant_get(nested.v, '$.n', 'int')").alias("nv"),
                F.col("nested.a").alias("na"),
                "extra_col",
            )
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.pk, r.nv, r.na, r.extra_col) for r in rows] == [
            (1, 1, 10, 100, None),
            (2, None, 20, 200, None),
            (3, 3, None, 300, "extra_val"),
        ]


def test_delta_reordered_and_subset_nested_struct_with_not_null_constraints(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Reordered and subset nested structs on tables with NOT NULL constraints map by name, not position."""
    delta_path = tmp_path / "nested_struct_not_null_reorder_subset"
    loc = escape_sql_string_literal(str(delta_path))
    with _temp_delta_table(
        spark,
        "delta_nested_nn_ci",
        f"CREATE TABLE {{name}} (id INT NOT NULL, s STRUCT<a: STRING NOT NULL, b: STRING>) USING delta LOCATION '{loc}'",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1, named_struct('a', 'init_a', 'b', 'init_b'))").collect()  # noqa: S608

        # 1. Reordered, case-mismatched nested struct (mergeSchema=false) maps fields by name, not position.
        reordered_schema = StructType(
            [
                StructField("ID", IntegerType(), nullable=True),
                StructField(
                    "S",
                    StructType(
                        [
                            StructField("B", StringType(), nullable=True),
                            StructField("A", StringType(), nullable=True),
                        ]
                    ),
                    nullable=True,
                ),
            ]
        )
        (
            spark.createDataFrame([(2, Row(B="from_b", A="from_a"))], schema=reordered_schema)
            .write.format("delta")
            .mode("append")
            .save(str(delta_path))
        )

        # 2. Subset nested struct omitting nullable `b` (mergeSchema=false) fills `b` with NULL.
        subset_schema = StructType(
            [
                StructField("id", IntegerType(), nullable=True),
                StructField(
                    "s",
                    StructType([StructField("a", StringType(), nullable=True)]),
                    nullable=True,
                ),
            ]
        )
        (
            spark.createDataFrame([(3, Row(a="only_a"))], schema=subset_schema)
            .write.format("delta")
            .mode("append")
            .save(str(delta_path))
        )

        # 3. Reordered struct with A=None (even though B is non-null at position 0) must still violate s.a NOT NULL.
        commits_before = _commits(delta_path)
        with pytest.raises(PySparkException, match=r"DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*s\.a"):
            (
                spark.createDataFrame([(4, Row(B="non_null_b", A=None))], schema=reordered_schema)
                .write.format("delta")
                .mode("append")
                .save(str(delta_path))
            )
        assert _commits(delta_path) == commits_before

        rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
        assert [(r.id, r.s.a, r.s.b) for r in rows] == [
            (1, "init_a", "init_b"),
            (2, "from_a", "from_b"),
            (3, "only_a", None),
        ]


def test_delta_unicode_case_insensitive_constraints_partitions_and_save_as_table(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Unicode case folding (`Éclair`/`éclair`) works through constraint, partition, and saveAsTable paths."""
    # 1. NOT NULL Unicode column from spark.range() + mergeSchema=true append with lowercase Unicode column.
    range_path = tmp_path / "unicode_range_not_null"
    spark.range(1).select(F.col("id").alias("Éclair")).write.format("delta").save(str(range_path))
    append_df = spark.createDataFrame(
        [(1, "extra_val")],
        schema=StructType(
            [
                StructField("éclair", LongType(), nullable=True),
                StructField("extra", StringType(), nullable=True),
            ]
        ),
    )
    append_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(range_path))
    range_logged = json.loads(_effective(range_path, "metaData")["schemaString"])
    assert [f["name"] for f in range_logged["fields"]] == ["Éclair", "extra"]
    range_rows = spark.read.format("delta").load(str(range_path)).orderBy(F.col("`Éclair`")).collect()
    assert [(r["Éclair"], r["extra"]) for r in range_rows] == [(0, None), (1, "extra_val")]

    # 2. Table partitioned by `Éclair` accepts lowercase `éclair` in schema and partitionBy().
    part_path = tmp_path / "unicode_partitioned"
    (
        spark.range(1)
        .select(F.col("id"), F.lit("vanilla").alias("Éclair"))
        .write.format("delta")
        .partitionBy("Éclair")
        .save(str(part_path))
    )
    append_part_schema = StructType(
        [
            StructField("id", LongType(), nullable=True),
            StructField("éclair", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(1, "chocolate")], schema=append_part_schema)
        .write.format("delta")
        .mode("append")
        .partitionBy("éclair")
        .save(str(part_path))
    )
    evolved_part_schema = StructType(
        [
            StructField("id", LongType(), nullable=True),
            StructField("éclair", StringType(), nullable=True),
            StructField("extra", StringType(), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(2, "coffee", "rich")], schema=evolved_part_schema)
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("éclair")
        .save(str(part_path))
    )
    assert _effective(part_path, "metaData")["partitionColumns"] == ["Éclair"]
    part_logged = json.loads(_effective(part_path, "metaData")["schemaString"])
    assert [f["name"] for f in part_logged["fields"]] == ["id", "Éclair", "extra"]
    part_rows = spark.read.format("delta").load(str(part_path)).orderBy("id").collect()
    assert [(r["id"], r["Éclair"], r["extra"]) for r in part_rows] == [
        (0, "vanilla", None),
        (1, "chocolate", None),
        (2, "coffee", "rich"),
    ]

    # 3. Catalog table (`Éclair` INT) accepts lowercase `éclair` via saveAsTable(mergeSchema=false).
    table_path = tmp_path / "unicode_catalog_table"
    loc = escape_sql_string_literal(str(table_path))
    with _temp_delta_table(
        spark,
        "delta_unicode_save_as_table",
        f"CREATE TABLE {{name}} (`Éclair` INT) USING delta LOCATION '{loc}'",
    ) as table:
        spark.sql(f"INSERT INTO {table} VALUES (1)").collect()  # noqa: S608
        lower_df = spark.createDataFrame(
            [(2,)],
            schema=StructType([StructField("éclair", IntegerType(), nullable=True)]),
        )
        lower_df.write.format("delta").mode("append").saveAsTable(table)
        table_logged = json.loads(_effective(table_path, "metaData")["schemaString"])
        assert [f["name"] for f in table_logged["fields"]] == ["Éclair"]
        table_rows = spark.table(table).orderBy(F.col("`Éclair`")).collect()
        assert [r["Éclair"] for r in table_rows] == [1, 2]


def test_delta_replace_where_unicode_jdk17_nested_struct(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """JDK-17 Unicode case-equivalent nested struct fields (`I`/dotless-i and `İ`/`i`) work in replaceWhere."""
    delta_path = tmp_path / "replace_where_unicode_jdk17"
    initial_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("p", StringType(), nullable=True),
            StructField("s", StructType([StructField("I", IntegerType(), nullable=True)]), nullable=True),
            StructField("t", StructType([StructField("İ", StringType(), nullable=True)]), nullable=True),
        ]
    )
    (
        spark.createDataFrame(
            [
                (1, "keep", (10,), ("keep_val",)),
                (2, "replace", (20,), ("old_val",)),
            ],
            schema=initial_schema,
        )
        .write.format("delta")
        .partitionBy("p")
        .save(str(delta_path))
    )
    initial_fields = [f["name"] for f in json.loads(_effective(delta_path, "metaData")["schemaString"])["fields"]]
    assert initial_fields == ["id", "s", "t", "p"]

    replace_schema = StructType(
        [
            StructField("id", IntegerType(), nullable=True),
            StructField("p", StringType(), nullable=True),
            StructField("s", StructType([StructField("\u0131", IntegerType(), nullable=True)]), nullable=True),
            StructField("t", StructType([StructField("i", StringType(), nullable=True)]), nullable=True),
        ]
    )
    (
        spark.createDataFrame([(3, "replace", (30,), ("new_val",))], schema=replace_schema)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "p = 'replace'")
        .partitionBy("p")
        .save(str(delta_path))
    )

    logged = json.loads(_effective(delta_path, "metaData")["schemaString"])
    assert [f["name"] for f in logged["fields"]] == initial_fields
    assert [f["name"] for f in _delta_field(logged, "s")["type"]["fields"]] == ["I"]
    assert [f["name"] for f in _delta_field(logged, "t")["type"]["fields"]] == ["İ"]
    assert _effective(delta_path, "metaData")["partitionColumns"] == ["p"]

    rows = spark.read.format("delta").load(str(delta_path)).orderBy("id").collect()
    assert [(r["id"], r["p"], r["s"]["I"], r["t"]["İ"]) for r in rows] == [
        (1, "keep", 10, "keep_val"),
        (3, "replace", 30, "new_val"),
    ]
