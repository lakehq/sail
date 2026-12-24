# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from datetime import date

import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.utils.sql import escape_sql_string_literal

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail lake-format file pruning")


@pytest.mark.parametrize(
    ("provider", "property_"),
    [
        pytest.param("iceberg", "'write.merge.mode' = 'merge-on-read'", id="iceberg-mor"),
        pytest.param("iceberg", "'write.merge.mode' = 'copy-on-write'", id="iceberg-cow"),
        pytest.param("delta", "'delta.enableDeletionVectors' = 'true'", id="delta-mor"),
        pytest.param("delta", "'delta.enableDeletionVectors' = 'false'", id="delta-cow"),
    ],
)
@pytest.mark.parametrize(
    ("partitioned", "gap", "stored_source"),
    [
        pytest.param(False, False, False, id="one-file"),
        pytest.param(False, True, False, id="separated-keys"),
        pytest.param(True, False, False, id="one-day"),
        pytest.param(True, True, False, id="late-arrival"),
        pytest.param(False, True, True, id="filtered-parquet-source"),
    ],
)
def test_merge_skips_unrelated_files(spark, tmp_path, provider, property_, partitioned, gap, stored_source):
    path = tmp_path / "target"
    name = "merge_file_pruning"
    partition_by = "PARTITIONED BY (d)" if partitioned else ""
    properties = f"TBLPROPERTIES ({property_})"
    spark.sql(f"""CREATE TABLE {name} (id BIGINT, v BIGINT, d DATE) USING {provider} {partition_by}
                  LOCATION '{escape_sql_string_literal(str(path))}' {properties}""")
    try:
        expected = {}
        files = {}
        for day in range(1, 5):
            # Overlapping id bounds on the partitioned table require pruning by day.
            base = 0 if partitioned else (day - 1) * 10
            ids = [base + i for i in (1, 2, 3)]
            values = ", ".join(f"({i}, {10 * i}, DATE '2026-01-{day:02}')" for i in ids)
            before = set(path.rglob("*.parquet"))
            spark.sql(f"INSERT INTO {name} SELECT /*+ COALESCE(1) */ * FROM VALUES {values}")
            (files[day],) = set(path.rglob("*.parquet")) - before
            expected.update({(date(2026, 1, day), i): 10 * i for i in ids})

        days = [1, 4] if gap else [3]
        batch = [(day, 2 if partitioned else 10 * (day - 1) + 2) for day in days]
        if not gap:
            batch.append((3, 4 if partitioned else 24))
        source_values = ", ".join(f"({i}, 777, '2026-01-{day:02}')" for day, i in batch)
        source = f"SELECT CAST(k AS BIGINT) AS k, v, CAST(day AS DATE) AS d FROM VALUES {source_values} AS b(k, v, day)"
        if stored_source:
            source_path = tmp_path / "source"
            spark.sql(source).write.parquet(str(source_path))
            spark.read.parquet(str(source_path)).createOrReplaceTempView("pruning_source")
            source = "SELECT * FROM pruning_source WHERE k IN (2L, 32L)"
        on = "t.id = s.k AND t.d = s.d" if partitioned else "t.id = s.k"
        hidden = [file for day, file in files.items() if day not in days]
        for file in hidden:
            file.rename(file.with_suffix(".hidden"))
        try:
            with pytest.raises(PySparkException, match=r"(?i)not found|no such file"):
                spark.sql(f"SELECT sum(v) FROM {name}").collect()
            spark.sql(f"""MERGE INTO {name} t USING ({source}) s ON {on}
                          WHEN MATCHED THEN UPDATE SET v = s.v
                          WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES (s.k, s.v, s.d)""").collect()
        finally:
            for file in hidden:
                file.with_suffix(".hidden").rename(file)

        expected.update({(date(2026, 1, day), i): 777 for day, i in batch})
        assert spark.sql(f"SELECT d, id, v FROM {name} ORDER BY d, id").collect() == [
            (d, i, v) for (d, i), v in sorted(expected.items())
        ]
    finally:
        if stored_source:
            spark.catalog.dropTempView("pruning_source")
        spark.sql(f"DROP TABLE IF EXISTS {name}")
