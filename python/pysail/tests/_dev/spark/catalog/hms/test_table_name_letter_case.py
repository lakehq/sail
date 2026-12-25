# SPDX-License-Identifier: Apache-2.0

"""The Hive Metastore ignores the letter case of table names.

One statement can name a table in two ways that differ in letter case. Sail asks the
metastore for each name, and the metastore returns the same table for both. The
statement then uses the first answer for both names, so that it reads and writes
one version of the table.
"""

from __future__ import annotations

import pytest
from pyspark.errors.exceptions.connect import AnalysisException

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

_BUCKET = "hms-warehouse"


@pytest.mark.parametrize("table_format", ["iceberg", "delta"])
def test_table_names_that_differ_in_letter_case_share_one_table_load(spark, table_format):
    database = f"letter_case_{table_format}"
    spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")
    spark.sql(f"CREATE DATABASE {database} LOCATION 's3://{_BUCKET}/{database}'")
    try:
        spark.sql(f"CREATE TABLE {database}.t (id INT) USING {table_format}")
        spark.sql(f"INSERT INTO {database}.t VALUES (1), (2)").collect()  # noqa: S608

        # The plan of the write prints the name of the table load that the write uses.
        # The statement reads `t` first, so the write to `T` uses the load of `t`.
        plan = spark.sql(f"EXPLAIN EXTENDED INSERT INTO {database}.T SELECT id + 10 FROM {database}.t").collect()[0][0]  # noqa: S608
        assert f'catalog_table: ["sail", "{database}", "t"]' in plan
        assert f'catalog_table: ["sail", "{database}", "T"]' not in plan

        spark.sql(f"INSERT INTO {database}.T SELECT id + 10 FROM {database}.t").collect()  # noqa: S608
        rows = spark.sql(
            f"SELECT a.id FROM {database}.t a JOIN {database}.T b ON a.id = b.id ORDER BY a.id"  # noqa: S608
        ).collect()
        assert [row.id for row in rows] == [1, 2, 11, 12]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {database} CASCADE")


def test_hms_view_preserves_dependency_in_case_sensitive_catalog(hms_s3_metastore_endpoint, hms_s3_env):
    config = (
        '[{name="mem", type="memory", initial_database=["default"]},'
        f'{{name="hms", type="hms", uris=["{hms_s3_metastore_endpoint}"]}}]'
    )
    envs = {"SAIL_CATALOG__LIST": config, "SAIL_CATALOG__DEFAULT_CATALOG": "mem", **hms_s3_env}
    with spark_connect_server(envs=envs) as server, spark_session_factory(server.remote) as sessions:
        spark = sessions.create()
        spark.sql("CREATE DATABASE hms.cs_bindings")
        try:
            spark.conf.set("spark.sql.caseSensitive", "true")
            spark.sql("CREATE VIEW mem.default.Source AS SELECT 11 AS id")
            spark.sql("CREATE VIEW mem.default.source AS SELECT 22 AS id")
            spark.sql("CREATE VIEW hms.cs_bindings.bound_v AS SELECT * FROM mem.default.Source")
            assert spark.table("hms.cs_bindings.bound_v").collect() == [(11,)]
            spark.sql("DROP VIEW mem.default.Source")
            spark.conf.set("spark.sql.caseSensitive", "false")
            with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
                spark.table("hms.cs_bindings.bound_v").collect()
            assert spark.table("mem.default.source").collect() == [(22,)]
        finally:
            spark.sql("DROP DATABASE IF EXISTS hms.cs_bindings CASCADE")
