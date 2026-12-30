# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.sql.types import Row


@pytest.mark.usefixtures("session_timezone")
@pytest.mark.parametrize(
    ("session_timezone", "epoch_micros", "midnight_micros"),
    [
        ("Asia/Shanghai", 1592107200000000, 1592064000000000),
        ("America/Los_Angeles", 1592161200000000, 1592118000000000),
    ],
    indirect=["session_timezone"],
)
def test_iceberg_path_append_uses_session_wall_clock(spark, tmp_path, epoch_micros, midnight_micros):
    path = (tmp_path / "timestamp_ntz").as_uri()
    spark.sql("""
        SELECT 1 AS id, TIMESTAMP_NTZ '2020-06-14 12:00:00' AS local_time,
               TIMESTAMP '2020-06-14 12:00:00' AS instant, TIMESTAMP '2020-06-14 00:00:00' AS midnight
    """).write.format("iceberg").mode("overwrite").save(path)
    spark.sql("""
        SELECT 2 AS id, TIMESTAMP '2020-06-14 12:00:00' AS local_time,
               TIMESTAMP_NTZ '2020-06-14 12:00:00' AS instant, DATE '2020-06-14' AS midnight
    """).write.format("iceberg").mode("append").save(path)

    rows = (
        spark.read.format("iceberg")
        .load(path)
        .orderBy("id")
        .selectExpr("CAST(local_time AS STRING) AS ts", "unix_micros(instant) AS us", "unix_micros(midnight) AS start")
        .collect()
    )
    assert rows == [Row(ts="2020-06-14 12:00:00", us=epoch_micros, start=midnight_micros)] * 2
