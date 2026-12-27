# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.sql.types import Row


@pytest.mark.usefixtures("session_timezone")
@pytest.mark.parametrize("session_timezone", ["Asia/Shanghai"], indirect=True)
def test_iceberg_path_append_converts_timestamp_for_timestamp_ntz_column(spark, tmp_path):
    path = (tmp_path / "timestamp_ntz").as_uri()
    spark.sql("SELECT TIMESTAMP_NTZ '2020-06-14 12:00:00' AS ts").write.format("iceberg").mode("overwrite").save(path)

    spark.sql("SELECT TIMESTAMP '2020-06-14 15:30:00' AS ts").write.format("iceberg").mode("append").save(path)

    rows = spark.read.format("iceberg").load(path).selectExpr("CAST(ts AS STRING) AS ts").orderBy("ts").collect()
    assert rows == [Row(ts="2020-06-14 12:00:00"), Row(ts="2020-06-14 15:30:00")]
