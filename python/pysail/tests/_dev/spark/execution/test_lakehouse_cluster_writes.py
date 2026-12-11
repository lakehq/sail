# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

from __future__ import annotations

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.execution.cluster_write_utils import (
    LAKEHOUSE_FORMATS,
    NON_LAKEHOUSE_FORMATS,
    ctas_write_topology,
    read_ids,
    server_session_id,
    single_stage_write_topology,
    verify_write_execution,
)

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode only")


@pytest.fixture(scope="module", params=["flight", "storage"])
def shuffle_backend(request):
    return request.param


@pytest.fixture(scope="module")
def remote(shuffle_backend, tmp_path_factory):
    envs = {"SAIL_MODE": "local-cluster"}
    if shuffle_backend == "storage":
        shuffle_path = tmp_path_factory.mktemp("lakehouse_cluster_shuffle")
        envs.update(
            {
                "SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE": "storage",
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH": shuffle_path.as_uri(),
                "SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__COMPRESSION": "lz4",
            }
        )
    with spark_connect_server(envs=envs) as server:
        yield server.remote


@pytest.fixture(scope="module")
def observer_spark(remote):
    # Query `system.execution.*` from a separate observer session so observation
    # queries do not register jobs inside the session under test.
    with spark_session_factory(remote) as sessions:
        yield sessions.create()


@pytest.fixture(scope="module")
def session_id(observer_spark, spark) -> str:
    return server_session_id(observer_spark, spark)


@LAKEHOUSE_FORMATS
def test_single_partition_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        for sql in [
            f"INSERT INTO {table} VALUES (42)",
            f"INSERT INTO {table} SELECT CAST(1 AS BIGINT) AS id WHERE false",
        ]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=single_stage_write_topology(shuffle_backend, 1),
            )
        assert read_ids(spark, table) == [42]

        repartition_1p_expected = (
            [
                ("Worker", "Pipelined", 4, []),
                ("Worker", "Blocking", 1, [0]),
                ("Worker", "Pipelined", 1, [1]),
                ("Worker", "Blocking", 1, [2]),
                ("Driver", "Pipelined", 1, [3]),
            ]
            if shuffle_backend == "storage"
            else [
                ("Worker", "Pipelined", 4, []),
                ("Worker", "Pipelined", 1, [0]),
                ("Driver", "Pipelined", 1, [1]),
            ]
        )
        for op_sql in [
            f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ id FROM range(0, 8, 1, 4)",
            f"INSERT INTO {table} SELECT /*+ REPARTITION(1) */ id + 100 FROM range(0, 8, 1, 4)",
        ]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                op_sql,
                writer_op=writer_op,
                commit_op=commit_op,
                expected_stages=repartition_1p_expected,
            )

        assert read_ids(spark, table) == [0, 1, 2, 3, 4, 5, 6, 7, 42, 100, 101, 102, 103, 104, 105, 106, 107]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_iceberg_metadata_only_commits_stay_on_driver(spark, observer_spark, session_id, tmp_path):
    table = "iceberg_metadata_driver_commits"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE false",
            writer_op="IcebergWriterExec",
            commit_op="IcebergCommitExec",
            expected_stages=[("Driver", "Pipelined", 1, [])],
            expect_writer=False,
        )
        assert read_ids(spark, table) == [1, 2]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"TRUNCATE TABLE {table}",
            writer_op="IcebergWriterExec",
            commit_op="IcebergCommitExec",
            expected_stages=[
                ("Driver", "Pipelined", 1, []),
                ("Worker", "Pipelined", 1, [0]),
            ],
            expect_writer=False,
            commit_stage_index=0,
        )
        assert read_ids(spark, table) == []
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_single_partition_ctas_and_insert_overwrite(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_ctas"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    try:
        planned = verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"CREATE TABLE {table} USING {table_format} LOCATION '{loc}' AS SELECT 1 AS id",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=ctas_write_topology(shuffle_backend),
        )
        assert "CatalogCommandExec" in planned[0].body
        assert "BarrierExec" in planned[-1].body
        assert read_ids(spark, table) == [1]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT OVERWRITE {table} VALUES (99)",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [99]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_single_partition_row_level_dml_separates_worker_and_driver(
    spark, observer_spark, session_id, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_single_partition_dml"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1), (2), (3)")

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"UPDATE {table} SET id = id + 10 WHERE id = 2",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [1, 3, 12]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"DELETE FROM {table} WHERE id = 1",
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [3, 12]

        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"""
            MERGE INTO {table} t
            USING (SELECT 3 AS id UNION ALL SELECT 4 AS id) s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET id = 30
            WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)
            """,
            writer_op=writer_op,
            commit_op=commit_op,
        )
        assert read_ids(spark, table) == [4, 12, 30]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@LAKEHOUSE_FORMATS
def test_multi_partition_lakehouse_writes_keep_exact_stage_topology(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, table_format, writer_op, commit_op
):
    table = f"{table_format}_multi_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING {table_format} LOCATION '{loc}'")
    try:
        verify_write_execution(
            spark,
            observer_spark,
            session_id,
            f"INSERT INTO {table} SELECT id FROM range(0, 8, 1, 4)",
            writer_op=writer_op,
            commit_op=commit_op,
            expected_stages=single_stage_write_topology(shuffle_backend, 4),
        )
        assert read_ids(spark, table) == list(range(8))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


@NON_LAKEHOUSE_FORMATS
def test_single_partition_non_lakehouse_writes_separate_worker_and_driver_stages(
    spark, observer_spark, session_id, shuffle_backend, tmp_path, case
):
    table = f"{case.table_format}_single_partition_writes"
    loc = escape_sql_string_literal((tmp_path / table).as_uri())
    spark.sql(
        f"CREATE TABLE {table} ({case.schema_ddl}) USING {case.table_format} {case.partition_clause} LOCATION '{loc}'"
    )
    try:
        for insert_sql in [case.insert_row_sql, case.insert_empty_sql]:
            verify_write_execution(
                spark,
                observer_spark,
                session_id,
                f"INSERT INTO {table} {insert_sql}",
                writer_op=case.writer_op,
                commit_op=case.commit_op,
                expected_stages=single_stage_write_topology(shuffle_backend, 1),
            )
        assert read_ids(spark, table) == [42]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
