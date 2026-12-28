# SPDX-License-Identifier: Apache-2.0

import json
from datetime import date
from decimal import Decimal
from urllib.parse import unquote

import pandas as pd
import pyarrow.parquet as pq
import pytest
from pandas.testing import assert_frame_equal
from pyspark.errors import PySparkException
from pyspark.sql.functions import lit
from pyspark.sql.types import IntegerType, Row, StringType, StructField, StructType

from pysail.testing.spark.utils.sql import escape_sql_identifier, escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import _active_files, _effective, _settings, _table_name, _tree


@pytest.fixture(scope="module")
def delta_test_data():
    """Test data"""
    return [
        Row(id=10, event="A", score=0.98),
        Row(id=11, event="B", score=0.54),
        Row(id=12, event="A", score=0.76),
    ]


def test_delta_partitioning_by_single_column(spark, tmp_path):
    """Test Delta Lake partitioning functionality"""
    delta_path = tmp_path / "delta_table"
    delta_table_path = f"{delta_path}"
    # Create partition data
    partition_data = [
        Row(id=1, event="A", year=2025, score=0.8),
        Row(id=2, event="B", year=2025, score=0.9),
        Row(id=3, event="A", year=2026, score=0.7),
        Row(id=4, event="B", year=2026, score=0.6),
    ]
    df = spark.createDataFrame(partition_data)

    # Write partitioned table
    df.write.format("delta").mode("overwrite").partitionBy("year").save(str(delta_path))

    # Read entire table
    result_df = spark.read.format("delta").load(delta_table_path).sort("id")

    expected_data = pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "event": ["A", "B", "A", "B"],
            "year": [2025, 2025, 2026, 2026],
            "score": [0.8, 0.9, 0.7, 0.6],
        }
    ).astype({"id": "int32", "event": "string", "year": "int32", "score": "float64"})

    assert_frame_equal(result_df.toPandas(), expected_data.sort_values("id").reset_index(drop=True), check_dtype=False)

    filtered_df = spark.read.format("delta").load(delta_table_path).filter("year = 2025").sort("id")
    expected_filtered = expected_data[expected_data["year"] == 2025].sort_values("id").reset_index(drop=True)

    assert_frame_equal(filtered_df.toPandas(), expected_filtered, check_dtype=False)
    assert filtered_df.count() == 2, "Partition pruning should return exactly 2 records for year=2025"

    filtered_df_ne = spark.read.format("delta").load(delta_table_path).filter("year != 2025")
    assert filtered_df_ne.count() == 2, "NOT EQUAL filter should return 2 records for year!=2025"

    filtered_df_gt = spark.read.format("delta").load(delta_table_path).filter("year > 2025")
    assert filtered_df_gt.count() == 2, "GREATER THAN filter should return 2 records for year>2025"


def test_delta_constant_partition_uses_multiple_writers(spark, tmp_path):
    """Writers are not funneled through a single task per table partition.

    Every row lands in the same table partition, so a plan that shards by partition key would
    write a single file. Writer count follows the input plan instead, which has four partitions.
    """
    delta_path = tmp_path / "constant_partitioned_delta_table"
    row_count = 32_768
    input_partitions = 4
    df = spark.range(0, row_count, 1, input_partitions).withColumn("day", lit("2026-09-06"))

    df.write.format("delta").mode("overwrite").partitionBy("day").save(str(delta_path))

    data_files = list((delta_path / "day=2026-09-06").glob("*.parquet"))
    assert len(data_files) == input_partitions, "each input partition should write its own file"
    assert spark.read.format("delta").load(str(delta_path)).count() == row_count


def test_delta_partitioning_creates_correct_directory_structure(spark, delta_test_data, tmp_path):
    delta_path = tmp_path / "partitioned_delta_table"
    delta_table_path = f"{delta_path}"

    df = spark.createDataFrame(delta_test_data)

    df.write.format("delta").mode("overwrite").partitionBy("id").save(str(delta_path))

    result_df = spark.read.format("delta").load(delta_table_path).sort("id")

    expected_data = pd.DataFrame({"id": [10, 11, 12], "event": ["A", "B", "A"], "score": [0.98, 0.54, 0.76]}).astype(
        {"id": "int32", "event": "string", "score": "float64"}
    )

    result_pandas = result_df.toPandas()
    result_pandas = result_pandas.sort_values("id").reset_index(drop=True)
    expected_data = expected_data.sort_values("id").reset_index(drop=True)

    assert_frame_equal(result_pandas, expected_data, check_dtype=False)


@pytest.mark.parametrize(
    ("column_mapping_mode", "schema_partition_name", "requested_partition_name"),
    [
        pytest.param("none", "EventDate", "eventdate", id="ascii-none"),
        pytest.param("name", "EventDate", "eventdate", id="ascii-name"),
        pytest.param("none", "ÄDate", "ädate", id="unicode-none"),
        pytest.param("none", "ΣDate", "ςdate", id="unicode-final-sigma-none"),
    ],
)
def test_delta_partition_name_resolution_canonicalizes_case(
    spark,
    tmp_path,
    column_mapping_mode,
    schema_partition_name,
    requested_partition_name,
):
    delta_path = tmp_path / "case_insensitive_partition_name"
    source = spark.createDataFrame([(1, "2026-08-06")], ["id", schema_partition_name])

    (
        source.write.format("delta")
        .mode("overwrite")
        .option("delta.columnMapping.mode", column_mapping_mode)
        .partitionBy(requested_partition_name)
        .save(str(delta_path))
    )

    rows = spark.read.format("delta").load(str(delta_path)).collect()
    assert [row.asDict() for row in rows] == [{"id": 1, schema_partition_name: "2026-08-06"}]

    first_commit = delta_path / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(line) for line in first_commit.read_text(encoding="utf-8").splitlines()]
    first_metadata = next(action["metaData"] for action in actions if "metaData" in action)
    assert first_metadata["partitionColumns"] == [schema_partition_name]
    if column_mapping_mode == "name":
        assert first_metadata["configuration"]["delta.columnMapping.mode"] == "name"


def test_delta_partitioning_by_multiple_columns(spark, tmp_path):
    """Test multi-column partitioning behavior."""
    delta_path = tmp_path / "multi_partitioned_delta_table"

    multi_partition_data = [
        Row(id=1, region=1, category=1, value=100),
        Row(id=2, region=1, category=2, value=200),
        Row(id=3, region=2, category=1, value=300),
        Row(id=4, region=2, category=2, value=400),
    ]

    df = spark.createDataFrame(multi_partition_data)

    df.write.format("delta").mode("overwrite").partitionBy("region", "category").save(str(delta_path))

    result_df = spark.read.format("delta").load(f"{delta_path}").sort("id")

    expected_data = pd.DataFrame(
        {"id": [1, 2, 3, 4], "region": [1, 1, 2, 2], "category": [1, 2, 1, 2], "value": [100, 200, 300, 400]}
    ).astype({"id": "int32", "region": "int32", "category": "int32", "value": "int32"})

    result_pandas = result_df.toPandas().sort_values("id").reset_index(drop=True)
    expected_data = expected_data.sort_values("id").reset_index(drop=True)

    assert_frame_equal(result_pandas, expected_data, check_dtype=False)

    df_region1 = spark.read.format("delta").load(f"{delta_path}").filter("region = 1")
    assert df_region1.count() == 2, "Region 1 should have 2 records"

    df_region2_cat2 = spark.read.format("delta").load(f"{delta_path}").filter("region = 2 AND category = 2")
    assert df_region2_cat2.count() == 1, "Region 2, Category 2 should have 1 record"

    df_region_ge2 = spark.read.format("delta").load(f"{delta_path}").filter("region >= 2")
    assert df_region_ge2.count() == 2, "Region >= 2 should have 2 records"


def test_delta_append_uses_existing_partition_metadata(spark, tmp_path):
    """Ensure append inherits partitioning when user omits partitionBy."""
    delta_path = tmp_path / "append_partitioned_table"

    initial_data = [
        Row(id=1, category="A", value=10),
        Row(id=2, category="B", value=20),
    ]
    append_data = [
        Row(id=3, category="A", value=30),
        Row(id=4, category="C", value=40),
    ]

    spark.createDataFrame(initial_data).write.format("delta").mode("overwrite").partitionBy("category").save(
        str(delta_path)
    )

    # Append rows without specifying partitionBy; writer should reuse table metadata.
    spark.createDataFrame(append_data).write.format("delta").mode("append").save(str(delta_path))

    result_df = spark.read.format("delta").load(str(delta_path)).sort("id")
    expected = (
        pd.DataFrame(
            {
                "id": [1, 2, 3, 4],
                "value": [10, 20, 30, 40],
                "category": ["A", "B", "A", "C"],
            }
        )
        .astype({"id": "int32", "value": "int32", "category": "string"})
        .sort_values("id")
        .reset_index(drop=True)
    )

    result_pdf = result_df.toPandas().sort_values("id").reset_index(drop=True)
    result_pdf = result_pdf[["id", "value", "category"]]
    assert_frame_equal(result_pdf, expected, check_dtype=False)


def test_delta_negative_decimal_partition_values(spark, tmp_path):
    """Negative fractional DECIMAL partition values are written with one sign, as Delta Lake on Spark
    writes them, so they read back, filter and survive rewrites of their files."""
    path = tmp_path / "table"
    values = [Decimal("-1.25"), Decimal("-0.01"), Decimal("2.25"), None]

    def append(offset):
        rows = [(offset + index, offset + index, value) for index, value in enumerate(values, 1)]
        spark.createDataFrame(rows, "id INT, v INT, p DECIMAL(5, 2)").write.format("delta").mode("append").partitionBy(
            "p"
        ).save(str(path))

    def rows():
        frame = spark.read.format("delta").load(str(path))
        return sorted((row.id, row.v, row.p) for row in frame.collect())

    # Two files per partition, so that OPTIMIZE rewrites each partition.
    append(0)
    append(4)
    expected = [(index, index, values[(index - 1) % 4]) for index in range(1, 9)]
    assert rows() == expected
    logs = sorted((path / "_delta_log").glob("*.json"))
    spellings = {
        action["add"]["partitionValues"]["p"]
        for log in logs
        for action in map(json.loads, log.read_text().splitlines())
        if "add" in action
    }
    assert spellings == {"-1.25", "-0.01", "2.25", None}
    frame = spark.read.format("delta").load(str(path))
    assert sorted(row.id for row in frame.where("p < 0").collect()) == [1, 2, 5, 6]
    spark.sql(f"OPTIMIZE delta.`{path}`").collect()
    assert rows() == expected
    spark.sql(f"UPDATE delta.`{path}` SET v = v + 100 WHERE id IN (1, 2)").collect()  # noqa: S608
    assert rows() == [(id_, v + 100 if id_ in {1, 2} else v, p) for id_, v, p in expected]


# Delta Spark 4.5 derives the internal writePartitionColumns option from table state.
@pytest.mark.parametrize(
    ("option", "properties", "materialized", "feature"),
    [
        pytest.param("false", {}, True, False, id="default"),
        pytest.param("true", {"delta.writePartitionColumnsToParquet": "false"}, False, False, id="opt-out"),
        pytest.param("invalid", {"delta.writePartitionColumnsToParquet": "true"}, True, False, id="opt-in"),
        pytest.param(
            "false",
            {"delta.writePartitionColumnsToParquet": "false", "delta.feature.materializePartitionColumns": "supported"},
            True,
            True,
            id="writer-feature",
        ),
    ],
)
def test_partition_columns_in_parquet(spark, tmp_path, option, properties, materialized, feature):
    path = tmp_path / "partitions"
    frame = spark.createDataFrame([("a", 1, 2), ("", 2, 3), (None, 3, 4)], "p STRING, id INT, k INT")
    frame.write.format("delta").option("writePartitionColumns", option).options(**properties).partitionBy(
        "k", "p"
    ).save(str(path))
    metadata = _effective(path, "metaData")
    assert metadata["partitionColumns"] == ["k", "p"]
    assert metadata["configuration"] == {
        key: value for key, value in properties.items() if not key.startswith("delta.feature.")
    }
    protocol = _effective(path, "protocol")
    if feature:
        assert set(protocol.pop("writerFeatures")) == {"appendOnly", "invariants", "materializePartitionColumns"}
    assert protocol == {"minReaderVersion": 1, "minWriterVersion": 7 if feature else 2}
    expected = [("a", 1, 2), (None, 2, 3), (None, 3, 4)]
    files = _active_files(path)
    assert {path / unquote(add.path) for add in files} == set(path.glob("k=*/p=*/*.parquet"))
    observed = []
    for add in files:
        file = path / unquote(add.path)
        assert file.stat().st_size == add.size
        table = pq.ParquetFile(file).read()
        assert table.column_names == (["id", "k", "p"] if materialized else ["id"])
        (row,) = table.to_pylist()
        value = row["id"]
        p, _, k = expected[value - 1]
        observed.append(value)
        assert add.partitionValues == {"k": str(k), "p": p}
        if materialized:
            assert row == {"id": value, "k": k, "p": p}
        assert json.loads(add.stats) == {
            "numRecords": 1,
            "minValues": {"id": value},
            "maxValues": {"id": value},
            "nullCount": {"id": 0},
        }
    assert sorted(observed) == [1, 2, 3]
    reopened = spark.read.format("delta").load(str(path))
    assert reopened.schema == frame.schema
    assert reopened.orderBy("id").collect() == expected


# Delta Spark MaterializePartitionColumnsFeatureSuite, writer-only upgrade of an existing table.
def test_partition_materialization_upgrade_and_rewrite(spark, semantic_table):
    name, path = semantic_table
    spark.sql(
        f"ALTER TABLE {name} SET TBLPROPERTIES "
        "('DELTA.WRITEPARTITIONCOLUMNSTOPARQUET'='false', 'delta.enableMaterializePartitionColumnsFeature'='false')"
    ).collect()
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a')").collect()  # noqa: S608
    assert _effective(path, "protocol") == {"minReaderVersion": 1, "minWriterVersion": 2}
    (old,) = _active_files(path)
    old_file = path / unquote(old.path)
    before = old_file.read_bytes()
    assert pq.ParquetFile(old_file).read().to_pydict() == {"id": [1]}

    for value, enabled in [(2, "true"), (3, "false")]:
        spark.sql(
            f"ALTER TABLE {name} SET TBLPROPERTIES ('delta.enableMaterializePartitionColumnsFeature'='{enabled}')"
        ).collect()
        protocol = _effective(path, "protocol")
        assert set(protocol.pop("writerFeatures")) == {"appendOnly", "invariants", "materializePartitionColumns"}
        assert protocol == {"minReaderVersion": 1, "minWriterVersion": 7}
        spark.sql(f"INSERT INTO {name} VALUES ({value}, 'a')").collect()  # noqa: S608

    assert old_file.read_bytes() == before
    assert old in _active_files(path)
    new = [pq.ParquetFile(path / unquote(add.path)).read().to_pylist() for add in _active_files(path) if add != old]
    assert sorted(new, key=lambda rows: rows[0]["id"]) == [[{"id": 2, "part": "a"}], [{"id": 3, "part": "a"}]]
    expected = [(1, "a"), (2, "a"), (3, "a")]
    for replay in ("false", "true"):
        frame = spark.read.format("delta").option("metadataAsDataRead", replay).load(str(path))
        assert frame.where("part = 'a'").orderBy("id").collect() == expected
    spark.sql(f"OPTIMIZE {name}").collect()
    (rewritten,) = _active_files(path)
    assert sorted(pq.ParquetFile(path / unquote(rewritten.path)).read().to_pylist(), key=lambda row: row["id"]) == [
        {"id": value, "part": part} for value, part in expected
    ]
    assert spark.table(name).orderBy("id").collect() == expected


def test_partition_values_from_log_override_parquet(spark, tmp_path):
    path = tmp_path / "partition_constants"
    frame = spark.createDataFrame([(1, "physical")], "id INT, part STRING")
    frame.write.format("delta").option("delta.writeChecksumFile.enabled", "false").partitionBy("part").save(str(path))
    # Simulate an external writer with stale partition data in the file.
    commit = path / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(line) for line in commit.read_text().splitlines()]
    (add,) = [action["add"] for action in actions if "add" in action]
    assert pq.ParquetFile(path / unquote(add["path"])).read().to_pydict() == {"id": [1], "part": ["physical"]}
    add["partitionValues"]["part"] = None
    commit.write_text("".join(json.dumps(action) + "\n" for action in actions))

    for replay in ("false", "true"):
        reopened = spark.read.format("delta").option("metadataAsDataRead", replay).load(str(path))
        assert reopened.where("part IS NULL").collect() == [(1, None)]


@pytest.mark.parametrize("feature", [False, True])
def test_binary_partition_values_match_log_and_parquet(spark, tmp_path, feature):
    path = tmp_path / "binary_partitions"
    source = [(1, b"ab"), (2, b"\x01\x02"), (3, "café".encode()), (4, rb"\u0061"), (5, b"")]
    schema = "id INT, part BINARY"
    writer = spark.createDataFrame(source, schema).write.format("delta").partitionBy("part")
    writer.option("delta.writePartitionColumnsToParquet", "false").option(
        "delta.enableMaterializePartitionColumnsFeature", feature
    ).save(str(path))

    expected = [(i, part or None) for i, part in source]
    files = _active_files(path)
    for add in files:
        (row,) = pq.ParquetFile(path / unquote(add.path)).read().to_pylist()
        part = expected[row["id"] - 1][1]
        assert ("part" in row) == feature
        if feature:
            assert row["part"] == part
        assert add.partitionValues == {"part": part.decode() if part is not None else None}
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == expected

    # A lossy UTF-8 replacement would make the log disagree with the Parquet bytes.
    before = _tree(path)
    invalid = spark.createDataFrame([(6, b"\xff")], schema)
    with pytest.raises(PySparkException, match="UTF-8"):
        invalid.write.format("delta").mode("append").save(str(path))
    assert _tree(path) == before


@pytest.mark.parametrize(
    "properties",
    [
        pytest.param({}, id="default"),
        pytest.param({"delta.writePartitionColumnsToParquet": "false"}, id="opt-out"),
        pytest.param({"delta.enableMaterializePartitionColumnsFeature": "true"}, id="writer-feature"),
    ],
)
def test_materialization_requires_a_non_partition_column(spark, tmp_path, properties):
    path = tmp_path / "all_partitions"
    frame = spark.createDataFrame([(1, "a")], "id INT, part STRING")
    with pytest.raises(PySparkException, match="Cannot use all columns for partition columns"):
        frame.write.format("delta").options(**properties).partitionBy("part", "id").save(str(path))
    assert _tree(path) == {}


@pytest.mark.parametrize(
    ("schema", "row", "error"),
    [
        ("p INT", (1,), "DELTA_NON_PARTITION_COLUMN_ABSENT"),
        ("id INT, p ARRAY<INT>", (1, [2]), "INVALID_PARTITION_COLUMN_DATA_TYPE"),
    ],
)
def test_append_inherits_invalid_partitions(spark, tmp_path, schema, row, error):
    path = tmp_path / "invalid_partitions"
    # Existing tables can supply partition columns without a new partition declaration.
    spark.sql(
        f"CREATE TABLE delta.`{path}` ({schema}) USING DELTA TBLPROPERTIES ('delta.writeChecksumFile.enabled'='false')"
    ).collect()
    commit = path / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(line) for line in commit.read_text().splitlines()]
    metadata = next(action["metaData"] for action in actions if "metaData" in action)
    metadata["partitionColumns"] = ["p"]
    commit.write_text("".join(json.dumps(action) + "\n" for action in actions))

    before = _tree(path)
    with pytest.raises(PySparkException, match=error):
        spark.createDataFrame([row], schema).write.format("delta").mode("append").save(str(path))
    assert _tree(path) == before


@pytest.mark.parametrize("data_type", ["STRUCT<a: INT>", "ARRAY<INT>", "MAP<INT, INT>"])
def test_materialized_partition_requires_a_primitive_type(spark, tmp_path, data_type):
    path = tmp_path / "nested_partition"
    with pytest.raises(PySparkException, match="INVALID_PARTITION_COLUMN_DATA_TYPE"):
        spark.sql(
            f"CREATE TABLE delta.`{path}` (id INT, p {data_type}) USING DELTA PARTITIONED BY (p) "
            "TBLPROPERTIES ('delta.enableMaterializePartitionColumnsFeature'='true')"
        ).collect()
    assert _tree(path) == {}


@pytest.mark.parametrize("feature", ["false", "true"])
@pytest.mark.parametrize(("data_type", "value"), [("BINARY", b"a"), ("STRING", "a")])
def test_empty_partition_respects_not_null(spark, tmp_path, feature, data_type, value):
    path = tmp_path / "required_partition"
    table = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT, p {data_type} NOT NULL) USING DELTA PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', 'delta.writePartitionColumnsToParquet'='false', "
        f"'delta.enableMaterializePartitionColumnsFeature'='{feature}')"
    ).collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, CAST('a' AS {data_type}))").collect()  # noqa: S608
    before = _tree(path)
    with pytest.raises(PySparkException, match=r"DELTA_NOT_NULL_CONSTRAINT_VIOLATED.*column: p"):
        spark.sql(f"INSERT INTO {table} VALUES (2, CAST('' AS {data_type}))").collect()  # noqa: S608
    assert _tree(path) == before
    assert spark.read.format("delta").load(str(path)).collect() == [(1, value)]


def test_show_delta_partitions(spark, tmp_path):
    # Delta 4.5.0 ShowDeltaPartitionsSuite returns typed, distinct logical columns.
    name = _table_name("show_partitions")
    path = tmp_path / "mapped"
    by_path = f"delta.`{escape_sql_identifier(str(path))}`"
    try:
        spark.sql(
            f"CREATE TABLE {name} (id INT, p INT, k STRING) USING delta PARTITIONED BY (p, k) "
            f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('delta.columnMapping.mode'='name')"
        ).collect()
        show = f"SHOW PARTITIONS {name}"
        empty = spark.sql(show)
        assert empty.schema == StructType([StructField("p", IntegerType()), StructField("k", StringType())])
        assert empty.collect() == []
        spark.sql(f"INSERT INTO {name} VALUES (1,1,'a/b'),(2,2,NULL)").collect()  # noqa: S608
        spark.sql(f"INSERT INTO {name} VALUES (3,1,'a/b'),(4,1,'x')").collect()  # noqa: S608
        assert spark.sql(show).orderBy("p", "k").collect() == [Row(1, "a/b"), Row(1, "x"), Row(2, None)]
        assert spark.sql(f"{show} PARTITION (k=NULL)").collect() == [Row(2, None)]
        assert spark.sql(f"{show} PARTITION (k='x', p=1)").collect() == [Row(1, "x")]
        assert spark.sql(f"{show} PARTITION (p=3)").collect() == []
        for column in ("id", "P"):
            with pytest.raises(Exception, match="DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN"):
                spark.sql(f"{show} PARTITION ({column}=1)").collect()
        spark.sql(f"DELETE FROM {name} WHERE p=2").collect()  # noqa: S608
        assert spark.sql(f"SHOW PARTITIONS {by_path} PARTITION (p=1)").orderBy("k").collect() == [
            Row(1, "a/b"),
            Row(1, "x"),
        ]
        assert spark.sql(show).count() == 2
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {name}").collect()


def test_show_delta_partitions_requires_partitioning(spark, tmp_path):
    path = tmp_path / "plain"
    spark.range(1).write.format("delta").save(str(path))
    with pytest.raises(Exception, match="DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE"):
        spark.sql(f"SHOW PARTITIONS delta.`{escape_sql_identifier(str(path))}`").collect()


def test_show_delta_partitions_preserves_declared_types(spark, tmp_path):
    path = tmp_path / "typed"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(
        f"CREATE TABLE {table} (id INT, dt DATE, ts TIMESTAMP, n DECIMAL(10,2)) USING delta PARTITIONED BY (dt, ts, n)"
    ).collect()
    spark.sql(
        f"INSERT INTO {table} VALUES (1, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05', 23.45)"  # noqa: S608
    ).collect()
    result = spark.sql(f"SHOW PARTITIONS {table} PARTITION (dt='2024-01-02', n=23.45)")
    assert result.schema.simpleString() == "struct<dt:date,ts:timestamp,n:decimal(10,2)>"
    assert all(field.nullable for field in result.schema)
    assert result.selectExpr("dt", "unix_micros(ts)", "n").collect() == [
        Row(date(2024, 1, 2), 1704164645000000, Decimal("23.45"))
    ]


@pytest.mark.parametrize(
    ("ansi", "spec", "expected"),
    [
        ("true", "m=3.141", []),
        ("true", "n='2147483648'", []),
        ("false", "n='invalid'", [Row(None, None)]),
        ("false", "n='1.2'", [Row(1, Decimal("3.14"))]),
    ],
)
def test_show_delta_partitions_comparison_casts(spark, tmp_path, ansi, spec, expected):
    path = tmp_path / "comparisons"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    spark.sql(f"CREATE TABLE {table} (id INT, n INT, m DECIMAL(6,2)) USING delta PARTITIONED BY (n, m)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1,1,3.14),(2,NULL,NULL)").collect()  # noqa: S608
    with _settings(spark, **{"spark.sql.ansi.enabled": ansi}):
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION ({spec})").collect() == expected


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_show_delta_partitions_binary_hive_default_literal(spark, tmp_path, ansi):
    path = tmp_path / "binary_default_marker"
    table = f"delta.`{escape_sql_identifier(str(path))}`"
    marker = "__HIVE_DEFAULT_PARTITION__"
    spark.sql(f"CREATE TABLE {table} (id INT, b BINARY) USING delta PARTITIONED BY (b)").collect()
    spark.sql(f"INSERT INTO {table} VALUES (1, CAST('abc' AS BINARY)), (2, NULL)").collect()  # noqa: S608
    with _settings(spark, **{"spark.sql.ansi.enabled": ansi}):
        # The quoted Hive marker is literal binary data, not a null marker.
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b='{marker}')").collect() == []
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b=NULL)").collect() == [Row(None)]
    spark.sql(f"INSERT INTO {table} VALUES (3, CAST('{marker}' AS BINARY))").collect()  # noqa: S608
    with _settings(spark, **{"spark.sql.ansi.enabled": ansi}):
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b='{marker}')").collect() == [
            Row(bytearray(marker.encode("utf-8")))
        ]
        assert spark.sql(f"SHOW PARTITIONS {table} PARTITION (b=NULL)").collect() == [Row(None)]
