# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.sql.types import TimestampType

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.tests._dev.spark.delta.test_delta_metadata_grouping import _write_partitioned_table
from pysail.tests._dev.spark.delta.utils import _active_files


@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
def test_delta_timestamp_partition_log_uses_utc(spark, tmp_path, session_timezone):
    _ = session_timezone
    path = tmp_path / "timestamps"
    df = spark.sql("""
        SELECT * FROM VALUES
            (1, TIMESTAMP '1969-12-31 15:59:59.999999'),
            (2, TIMESTAMP '2024-07-01 00:00:00.123456'),
            (3, CAST(NULL AS TIMESTAMP))
        AS t(id, p)
    """)
    df.write.format("delta").partitionBy("p").save(str(path))
    assert {add.partitionValues["p"] for add in _active_files(path)} == {
        "1969-12-31T23:59:59.999999Z",
        "2024-07-01T07:00:00.123456Z",
        None,
    }

    table = spark.read.format("delta").load(str(path))
    assert table.selectExpr("id", "unix_micros(p)").orderBy("id").collect() == [
        (1, -1),
        (2, 1719817200123456),
        (3, None),
    ]
    assert table.where("p = TIMESTAMP '2024-07-01 00:00:00.123456'").select("id").collect() == [(2,)]


def _write_timestamp_partitions(path):
    # Delta Spark with write.utcTimestampPartitionValues disabled emitted unzoned strings.
    _write_partitioned_table(
        path,
        [
            ("2024-11-03 01:30:00.123456", 1, [0], True),
            ("2024-11-03T08:30:00.123456Z", 1, [1], True),
        ],
        p_type=TimestampType(),
    )


@pytest.mark.parametrize("metadata_as_data", ["false", "true"])
@pytest.mark.parametrize(
    ("session_timezone", "local_micros"),
    [("UTC", 1730597400123456), ("America/Los_Angeles", 1730622600123456)],
    indirect=["session_timezone"],
)
def test_delta_legacy_timestamp_partitions_use_reader_timezone(
    spark, tmp_path, session_timezone, local_micros, metadata_as_data
):
    _ = session_timezone
    path = tmp_path / "legacy"
    _write_timestamp_partitions(path)
    table = spark.read.format("delta").option("metadataAsDataRead", metadata_as_data).load(str(path))
    # During the DST overlap Spark chooses the earlier offset (PDT) for the local value.
    utc_micros = 1730622600123456
    assert table.selectExpr("v", "unix_micros(p)").orderBy("v").collect() == [(0, local_micros), (1, utc_micros)]
    ids = table.where("p = TIMESTAMP '2024-11-03 01:30:00.123456'").select("v").orderBy("v").collect()
    assert ids == ([(0,), (1,)] if local_micros == utc_micros else [(0,)])
    assert table.selectExpr("unix_micros(min(p))", "unix_micros(max(p))").collect() == [(local_micros, utc_micros)]
    groups = table.groupBy("p").count().selectExpr("unix_micros(p)", "count").collect()
    assert sorted(groups) == ([(utc_micros, 2)] if local_micros == utc_micros else [(local_micros, 1), (utc_micros, 1)])


def test_delta_float_partition_paths_use_spark_scientific_notation(spark, tmp_path):
    path = tmp_path / "floats"
    df = spark.sql("""
        SELECT * FROM VALUES
            (1, CAST('4.9E-324' AS DOUBLE), CAST('1.4E-45' AS FLOAT)),
            (2, CAST('1.0E300' AS DOUBLE), CAST('-1.0E10' AS FLOAT))
        AS t(id, d, f)
    """)
    df.write.format("delta").partitionBy("d", "f").save(str(path))
    files = _active_files(path)
    assert {(add.partitionValues["d"], add.partitionValues["f"]) for add in files} == {
        ("4.9E-324", "1.4E-45"),
        ("1.0E300", "-1.0E10"),
    }
    for add in files:
        assert add.path.startswith(f"d={add.partitionValues['d']}/f={add.partitionValues['f']}/")
    assert spark.read.format("delta").load(str(path)).orderBy("id").collect() == df.orderBy("id").collect()


@pytest.mark.integration
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
def test_delta_spark_reads_sail_append_to_legacy_timestamp_partitions(
    delta_jvm_spark, spark, tmp_path, session_timezone
):
    _ = session_timezone
    path = str(tmp_path / "mixed")
    with classic_spark_mode():
        jvm = delta_jvm_spark.newSession()
        jvm.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        jvm.conf.set("spark.databricks.delta.write.utcTimestampPartitionValues", "false")
        source = jvm.sql("SELECT 1 AS id, TIMESTAMP '2024-07-01 00:00:00.123456' AS p")
        source.write.format("delta").partitionBy("p").save(path)

    legacy = spark.read.format("delta").load(path)
    assert legacy.selectExpr("unix_micros(p)").collect() == [(1719817200123456,)]
    row = spark.sql("SELECT 2 AS id, TIMESTAMP '2024-07-01 00:00:00.123456' AS p")
    row.write.format("delta").mode("append").partitionBy("p").save(path)

    with classic_spark_mode():
        table = jvm.read.format("delta").load(path)
        ids = table.where("p = TIMESTAMP '2024-07-01 00:00:00.123456'").select("id").orderBy("id").collect()
        assert ids == [(1,), (2,)]


@pytest.mark.parametrize(
    ("session_timezone", "expected_ids"),
    [("UTC", [1, 2]), ("America/Los_Angeles", [2])],
    indirect=["session_timezone"],
)
def test_delta_dynamic_overwrite_matches_legacy_timestamp_partitions(spark, tmp_path, session_timezone, expected_ids):
    _ = session_timezone
    path = tmp_path / "legacy"
    _write_timestamp_partitions(path)
    replacement = spark.sql("SELECT TIMESTAMP '2024-11-03 01:30:00.123456' AS p, 1 AS q, 2L AS v")
    replacement.write.format("delta").mode("overwrite").option("partitionOverwriteMode", "dynamic").save(str(path))
    table = spark.read.format("delta").load(str(path))
    assert [row.v for row in table.orderBy("v").collect()] == expected_ids
    assert len(_active_files(path)) == len(expected_ids)
