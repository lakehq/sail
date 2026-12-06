# SPDX-License-Identifier: Apache-2.0

"""Listing cache invalidation on listing-table writes and catalog DDL."""

from __future__ import annotations

import contextlib
import shutil
import sys
import uuid
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.sql import escape_sql_string_literal

if TYPE_CHECKING:
    from collections.abc import Iterator

    from pyspark.sql import DataFrame, SparkSession

    from pysail.testing.spark.session import _SparkSessionFactory

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail file listing cache")

_CACHE_MODES = ("global", "session", "local_cluster")
_DDL_FORMATS = ("parquet", "csv", "json")
_NON_PARQUET_FORMATS = ("csv", "json", "text", "arrow", "avro")
# AvroSink is not yet serialized by Sail's distributed physical-plan codec (`local-cluster`).
_LOCAL_CLUSTER_NON_PARQUET_FORMATS = ("csv", "json", "text", "arrow")


@pytest.fixture(scope="module")
def global_cache_sessions() -> Iterator[_SparkSessionFactory]:
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions


@pytest.fixture(scope="module")
def global_cache_spark(global_cache_sessions: _SparkSessionFactory) -> SparkSession:
    return global_cache_sessions.create()


@pytest.fixture(scope="module")
def session_cache_sessions() -> Iterator[_SparkSessionFactory]:
    with (
        spark_connect_server(envs={"SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "session"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions


@pytest.fixture(scope="module")
def session_cache_spark(session_cache_sessions: _SparkSessionFactory) -> SparkSession:
    return session_cache_sessions.create()


@pytest.fixture(scope="module")
def local_cluster_global_cache_sessions() -> Iterator[_SparkSessionFactory]:
    with (
        spark_connect_server(
            envs={
                "SAIL_MODE": "local-cluster",
                "SAIL_EXECUTION__FILE_LISTING_CACHE__TYPE": "global",
            }
        ) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions


@pytest.fixture(scope="module")
def local_cluster_global_cache_spark(local_cluster_global_cache_sessions: _SparkSessionFactory) -> SparkSession:
    return local_cluster_global_cache_sessions.create()


@pytest.fixture(params=_CACHE_MODES)
def cache_sessions(
    request: pytest.FixtureRequest,
    global_cache_sessions: _SparkSessionFactory,
    session_cache_sessions: _SparkSessionFactory,
    local_cluster_global_cache_sessions: _SparkSessionFactory,
) -> _SparkSessionFactory:
    factories = {
        "global": global_cache_sessions,
        "session": session_cache_sessions,
        "local_cluster": local_cluster_global_cache_sessions,
    }
    return factories[request.param]


@contextlib.contextmanager
def _new_session(sessions: _SparkSessionFactory, *, warehouse_dir: str | None = None) -> Iterator[SparkSession]:
    spark = sessions.create()
    if warehouse_dir is not None:
        spark.conf.set("spark.sql.warehouse.dir", warehouse_dir)
    try:
        yield spark
    finally:
        with contextlib.suppress(Exception):
            spark.stop()


def _unique_name(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def _sql_literal(value: str | Path) -> str:
    return f"'{escape_sql_string_literal(str(value))}'"


def _target(path: Path, *, use_uri: bool) -> str:
    return path.as_uri() if use_uri else str(path)


def _location_to_path(location: str) -> Path:
    parsed = urlparse(location)
    if parsed.scheme.lower() == "file":
        return Path(url2pathname(parsed.path))
    return Path(location)


def _table_location(spark: SparkSession, table: str) -> str:
    rows = spark.sql(f"DESCRIBE EXTENDED {table}").collect()
    for row in rows:
        if str(row["col_name"]).strip() == "Location":
            location = str(row["data_type"]).strip()
            assert location, f"table {table} has an empty location"
            return location
    pytest.fail(f"Location row not found in DESCRIBE EXTENDED {table}")


def _reset_dir(directory: Path) -> None:
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True, exist_ok=True)


def _replace_dir(target: Path, source: Path) -> None:
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(source, target)


def _sorted_ids(spark: SparkSession, location: str, *, schema: str | None = None) -> list[int]:
    reader = spark.read.schema(schema) if schema is not None else spark.read
    return sorted(row.id for row in reader.parquet(location).collect())


def _write_format_rows(
    spark: SparkSession,
    fmt: str,
    location: str,
    ids: list[int],
    *,
    mode: str,
) -> None:
    if fmt == "text":
        df = spark.createDataFrame([(f"v{i}",) for i in ids], schema="value STRING")
    else:
        df = spark.createDataFrame([(i, f"v{i}") for i in ids], schema="id INT, label STRING")
    df.coalesce(1).write.mode(mode).format(fmt).save(location)


def _read_format_df(spark: SparkSession, fmt: str, location: str, *, partitioned: bool = False) -> DataFrame:
    if fmt == "text":
        schema = "value STRING, p INT" if partitioned else "value STRING"
        return spark.read.schema(schema).format("text").load(location)
    if fmt == "csv":
        schema = "id INT, label STRING, p INT" if partitioned else "id INT, label STRING"
        return spark.read.schema(schema).format("csv").load(location)
    return spark.read.format(fmt).load(location)


def _read_format_values(spark: SparkSession, fmt: str, location: str) -> list[tuple[int, str] | str]:
    df = _read_format_df(spark, fmt, location)
    if fmt == "text":
        return sorted(row.value for row in df.collect())
    return sorted((int(row.id), row.label) for row in df.collect())


def _expected_format_values(fmt: str, ids: list[int]) -> list[tuple[int, str] | str]:
    if fmt == "text":
        return sorted(f"v{i}" for i in ids)
    return sorted((i, f"v{i}") for i in ids)


def _write_format_partitioned(
    spark: SparkSession,
    fmt: str,
    location: str,
    pairs: list[tuple[int, int]],
    *,
    mode: str,
) -> None:
    if fmt == "text":
        df = spark.createDataFrame([(f"v{i}", p) for i, p in pairs], schema="value STRING, p INT")
    else:
        df = spark.createDataFrame([(i, f"v{i}", p) for i, p in pairs], schema="id INT, label STRING, p INT")
    df.write.mode(mode).partitionBy("p").format(fmt).save(location)


def _read_format_partitioned_values(
    spark: SparkSession,
    fmt: str,
    location: str,
    *,
    filter_expr: str | None = None,
) -> list[tuple[int, str, int] | tuple[str, int]]:
    df = _read_format_df(spark, fmt, location, partitioned=True)
    if filter_expr is not None:
        df = df.filter(filter_expr)
    if fmt == "text":
        return sorted((row.value, int(row.p)) for row in df.collect())
    return sorted((int(row.id), row.label, int(row.p)) for row in df.collect())


def _expected_format_partitioned_values(
    fmt: str, pairs: list[tuple[int, int]]
) -> list[tuple[int, str, int] | tuple[str, int]]:
    if fmt == "text":
        return sorted((f"v{i}", p) for i, p in pairs)
    return sorted((i, f"v{i}", p) for i, p in pairs)


# ---------------------------------------------------------------------------
# Existing Parquet listing-table write invalidation tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("use_uri", [False, True], ids=["path", "file_uri"])
def test_global_cache_parquet_overwrite_after_read(
    global_cache_spark: SparkSession, tmp_path: Path, *, use_uri: bool
) -> None:
    location = _target(tmp_path / "overwrite_table", use_uri=use_uri)

    global_cache_spark.range(0, 5).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2, 3, 4]

    global_cache_spark.range(10, 13).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [10, 11, 12]


def test_global_cache_parquet_append_after_read(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "append_table")

    global_cache_spark.range(0, 3).write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2]

    global_cache_spark.range(3, 6).write.mode("append").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [0, 1, 2, 3, 4, 5]


def test_global_cache_parquet_overwrite_schema_change(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "schema_change_table")

    v1 = global_cache_spark.createDataFrame([(1,), (2,)], schema="id INT")
    v1.write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [1, 2]

    v2 = global_cache_spark.createDataFrame([(10, "a"), (20, "b")], schema="id INT, label STRING")
    v2.write.mode("overwrite").parquet(location)
    df = global_cache_spark.read.parquet(location)
    assert df.columns == ["id", "label"]
    assert sorted((row.id, row.label) for row in df.collect()) == [(10, "a"), (20, "b")]


def test_global_cache_parquet_empty_overwrite(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "empty_overwrite_table")

    global_cache_spark.createDataFrame([(1,), (2,), (3,)], schema="id INT").write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location) == [1, 2, 3]

    empty = global_cache_spark.createDataFrame([], schema="id INT")
    empty.write.mode("overwrite").parquet(location)
    assert _sorted_ids(global_cache_spark, location, schema="id INT") == []


def test_global_cache_input_files_reflect_overwrite_and_append(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    location = str(tmp_path / "input_files_table")

    global_cache_spark.range(0, 2).coalesce(1).write.mode("overwrite").parquet(location)
    files_v1 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert len(files_v1) == 1

    global_cache_spark.range(10, 12).coalesce(1).write.mode("overwrite").parquet(location)
    files_v2 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert len(files_v2) == 1
    assert files_v2.isdisjoint(files_v1)

    global_cache_spark.range(20, 22).coalesce(1).write.mode("append").parquet(location)
    files_v3 = set(global_cache_spark.read.parquet(location).inputFiles())
    assert files_v2 < files_v3
    assert len(files_v3) == 2


def test_global_cache_partitioned_pruned_read_and_full_overwrite(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    table_dir = tmp_path / "partitioned_full_overwrite"
    location = str(table_dir)
    part_location = str(table_dir / "p=1")

    v1 = global_cache_spark.createDataFrame([(1, 1), (2, 1), (3, 2)], schema="id INT, p INT")
    v1.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted(row.id for row in global_cache_spark.read.parquet(location).filter("p = 1").collect()) == [1, 2]
    assert _sorted_ids(global_cache_spark, part_location) == [1, 2]

    v2 = global_cache_spark.createDataFrame([(10, 1), (20, 2), (30, 3)], schema="id INT, p INT")
    v2.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted(row.id for row in global_cache_spark.read.parquet(location).filter("p = 1").collect()) == [10]
    assert _sorted_ids(global_cache_spark, part_location) == [10]
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (10, 1),
        (20, 2),
        (30, 3),
    ]


def test_global_cache_partitioned_parent_read_and_child_partition_writes(
    global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    table_dir = tmp_path / "partitioned_child_writes"
    location = str(table_dir)
    part_location = str(table_dir / "p=1")

    v1 = global_cache_spark.createDataFrame([(1, 1), (2, 2)], schema="id INT, p INT")
    v1.write.mode("overwrite").partitionBy("p").parquet(location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (1, 1),
        (2, 2),
    ]

    # Overwrite child partition directory directly while parent listing is cached.
    global_cache_spark.createDataFrame([(10,)], schema="id INT").write.mode("overwrite").parquet(part_location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (2, 2),
        (10, 1),
    ]

    # Append to child partition directory while parent listing is cached.
    global_cache_spark.createDataFrame([(11,)], schema="id INT").write.mode("append").parquet(part_location)
    assert sorted((row.id, int(row.p)) for row in global_cache_spark.read.parquet(location).collect()) == [
        (2, 2),
        (10, 1),
        (11, 1),
    ]


def test_global_cache_cross_session_visibility(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    location = str(tmp_path / "cross_session_table")

    with _new_session(global_cache_sessions) as session_a, _new_session(global_cache_sessions) as session_b:
        session_a.range(0, 3).write.mode("overwrite").parquet(location)
        assert _sorted_ids(session_a, location) == [0, 1, 2]

        session_b.range(10, 12).write.mode("overwrite").parquet(location)
        assert _sorted_ids(session_a, location) == [10, 11]

        session_b.range(20, 22).write.mode("append").parquet(location)
        assert _sorted_ids(session_a, location) == [10, 11, 20, 21]


def test_global_cache_sql_catalog_table_dml(global_cache_spark: SparkSession, tmp_path: Path) -> None:
    table = _unique_name("listing_cache_tbl")
    location = str(tmp_path / table)

    try:
        (
            global_cache_spark.createDataFrame([(1,), (2,)], schema="id INT")
            .write.format("parquet")
            .mode("overwrite")
            .option("path", location)
            .saveAsTable(table)
        )
        assert sorted(row.id for row in global_cache_spark.table(table).collect()) == [1, 2]

        global_cache_spark.sql(f"INSERT INTO {table} VALUES (3), (4)")  # noqa: S608
        assert sorted(row.id for row in global_cache_spark.table(table).collect()) == [1, 2, 3, 4]

        global_cache_spark.sql(f"INSERT OVERWRITE {table} VALUES (10), (20)")  # noqa: S608
        assert sorted(row.id for row in global_cache_spark.table(table).collect()) == [10, 20]
    finally:
        global_cache_spark.sql(f"DROP TABLE IF EXISTS {table}")


def _assert_overwrite_append_and_partitioned_overwrite(spark: SparkSession, tmp_path: Path, prefix: str) -> None:
    location = str(tmp_path / f"{prefix}_table")
    spark.range(0, 3).write.mode("overwrite").parquet(location)
    assert _sorted_ids(spark, location) == [0, 1, 2]

    spark.range(10, 12).write.mode("overwrite").parquet(location)
    assert _sorted_ids(spark, location) == [10, 11]

    spark.range(12, 14).write.mode("append").parquet(location)
    assert _sorted_ids(spark, location) == [10, 11, 12, 13]

    part_location = str(tmp_path / f"{prefix}_partitioned")
    spark.createDataFrame([(1, 1), (2, 2)], schema="id INT, p INT").write.mode("overwrite").partitionBy("p").parquet(
        part_location
    )
    assert sorted(row.id for row in spark.read.parquet(part_location).filter("p = 1").collect()) == [1]

    spark.createDataFrame([(10, 1), (20, 2)], schema="id INT, p INT").write.mode("overwrite").partitionBy("p").parquet(
        part_location
    )
    assert sorted((row.id, int(row.p)) for row in spark.read.parquet(part_location).collect()) == [
        (10, 1),
        (20, 2),
    ]


def test_session_cache_overwrite_append_and_partitioned_overwrite(
    session_cache_spark: SparkSession, tmp_path: Path
) -> None:
    _assert_overwrite_append_and_partitioned_overwrite(session_cache_spark, tmp_path, "session")


def test_local_cluster_global_cache_overwrite_append_and_partitioned_overwrite(
    local_cluster_global_cache_spark: SparkSession, tmp_path: Path
) -> None:
    _assert_overwrite_append_and_partitioned_overwrite(local_cluster_global_cache_spark, tmp_path, "cluster")


# ---------------------------------------------------------------------------
# Area 1: TRUNCATE TABLE listing cache invalidation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", _DDL_FORMATS)
def test_truncate_table_managed_formats(cache_sessions: _SparkSessionFactory, tmp_path: Path, fmt: str) -> None:
    warehouse = tmp_path / f"truncate_{fmt}_warehouse"
    table = _unique_name(f"truncate_{fmt}_t")

    with _new_session(cache_sessions, warehouse_dir=str(warehouse)) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT, label STRING) USING {fmt}")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")  # noqa: S608

        assert spark.table(table).count() == 2
        assert len(spark.table(table).inputFiles()) >= 1

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0
        assert spark.table(table).inputFiles() == []

        spark.sql(f"INSERT INTO {table} VALUES (10, 'x')")  # noqa: S608
        assert sorted((row.id, row.label) for row in spark.table(table).collect()) == [(10, "x")]


def test_truncate_table_partitioned(cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    warehouse = tmp_path / "truncate_part_warehouse"
    table = _unique_name("truncate_part_t")

    with _new_session(cache_sessions, warehouse_dir=str(warehouse)) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING PARQUET PARTITIONED BY (p)")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 1), (3, 2)")  # noqa: S608

        table_loc = _location_to_path(_table_location(spark, table))
        part_loc = str(table_loc / "p=1")

        # Populate table-root, pruned-partition, and direct partition-directory cache entries.
        assert spark.table(table).count() == 3
        assert sorted(row.id for row in spark.table(table).filter("p = 1").collect()) == [1, 2]
        assert _sorted_ids(spark, part_loc) == [1, 2]

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0
        assert spark.table(table).filter("p = 1").collect() == []
        assert _sorted_ids(spark, part_loc, schema="id INT") == []

        spark.sql(f"INSERT INTO {table} VALUES (10, 1)")  # noqa: S608
        assert sorted((row.id, int(row.p)) for row in spark.table(table).collect()) == [(10, 1)]


def test_truncate_table_cross_session_global_cache(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    warehouse = str(tmp_path / "truncate_cross_session_wh")
    table = _unique_name("truncate_xsession_t")

    with (
        _new_session(global_cache_sessions, warehouse_dir=warehouse) as session_a,
        _new_session(global_cache_sessions, warehouse_dir=warehouse) as session_b,
    ):
        session_b.sql(f"CREATE TABLE {table} (id INT) USING PARQUET")
        session_b.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        location = _table_location(session_b, table)

        # Session A populates the shared global listing cache for the table location.
        assert _sorted_ids(session_a, location) == [1, 2]

        # Session B truncates the managed table; Session A must observe empty state without stale files.
        session_b.sql(f"TRUNCATE TABLE {table}")
        assert _sorted_ids(session_a, location, schema="id INT") == []
        assert session_a.read.schema("id INT").parquet(location).inputFiles() == []

        session_b.sql(f"INSERT INTO {table} VALUES (99)")  # noqa: S608
        assert _sorted_ids(session_a, location) == [99]


@pytest.mark.parametrize(
    "warehouse_kind",
    [
        "space",
        pytest.param(
            "localhost_uri",
            marks=pytest.mark.skipif(
                sys.platform == "win32",
                reason="Windows object_store directory HEAD fails on file://localhost URIs without trailing slash",
            ),
        ),
        pytest.param(
            "upper_scheme_uri",
            marks=pytest.mark.skipif(
                sys.platform == "win32",
                reason="Windows object_store directory HEAD fails on FILE:/// URIs without trailing slash",
            ),
        ),
    ],
)
def test_truncate_table_tricky_warehouse_paths(
    global_cache_sessions: _SparkSessionFactory, tmp_path: Path, warehouse_kind: str
) -> None:
    if warehouse_kind == "space":
        warehouse_dir = str(tmp_path / "warehouse with space")
    elif warehouse_kind == "localhost_uri":
        warehouse_dir = (tmp_path / "localhost_wh").as_uri().replace("file://", "file://localhost", 1)
    else:
        warehouse_dir = (tmp_path / "upper_scheme_wh").as_uri().replace("file:", "FILE:", 1)

    table = _unique_name(f"truncate_{warehouse_kind}_t")
    with _new_session(global_cache_sessions, warehouse_dir=warehouse_dir) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT) USING PARQUET")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [1, 2]

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0

        spark.sql(f"INSERT INTO {table} VALUES (10)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [10]


def test_truncate_table_escaped_and_null_partitions(
    global_cache_sessions: _SparkSessionFactory, tmp_path: Path
) -> None:
    warehouse = str(tmp_path / "truncate_escaped_wh")
    table = _unique_name("truncate_escaped_t")

    with _new_session(global_cache_sessions, warehouse_dir=warehouse) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT, `My Col` STRING) USING PARQUET PARTITIONED BY (`My Col`)")
        spark.sql(
            f"INSERT INTO {table} VALUES (1, 'a/b'), (2, 'x y'), (3, NULL), (4, '100%'), (5, 'a=b')"  # noqa: S608
        )

        assert spark.table(table).count() == 5
        assert [row.id for row in spark.sql(f"SELECT id FROM {table} WHERE `My Col` = 'a/b'").collect()] == [1]  # noqa: S608
        assert [row.id for row in spark.sql(f"SELECT id FROM {table} WHERE `My Col` IS NULL").collect()] == [3]  # noqa: S608

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0
        assert spark.table(table).inputFiles() == []

        spark.sql(f"INSERT INTO {table} VALUES (10, 'a/b'), (11, NULL)")  # noqa: S608
        assert sorted(
            ((row.id, row["My Col"]) for row in spark.table(table).collect()),
            key=lambda item: item[0],
        ) == [(10, "a/b"), (11, None)]


def test_truncate_table_error_paths_preserve_data(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    warehouse = str(tmp_path / "truncate_errors_wh")
    ext_table = _unique_name("truncate_ext_t")
    ext_loc = tmp_path / ext_table
    shadowed_table = _unique_name("truncate_shadowed_t")

    with _new_session(global_cache_sessions, warehouse_dir=warehouse) as spark:
        spark.sql(f"CREATE TABLE {ext_table} (id INT) USING PARQUET LOCATION {_sql_literal(ext_loc)}")
        spark.sql(f"INSERT INTO {ext_table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(ext_table).collect()) == [1, 2]

        with pytest.raises(Exception, match="CANNOT_TRUNCATE_EXTERNAL_TABLE"):
            spark.sql(f"TRUNCATE TABLE {ext_table}")
        assert sorted(row.id for row in spark.table(ext_table).collect()) == [1, 2]

        spark.sql(f"CREATE TABLE {shadowed_table} (id INT) USING PARQUET")
        spark.sql(f"INSERT INTO {shadowed_table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(shadowed_table).collect()) == [1, 2]

        spark.sql(f"CREATE TEMPORARY VIEW {shadowed_table} AS SELECT 99 AS id")
        with pytest.raises(Exception, match="EXPECT_TABLE_NOT_VIEW"):
            spark.sql(f"TRUNCATE TABLE {shadowed_table}")

        spark.sql(f"DROP VIEW {shadowed_table}")
        assert sorted(row.id for row in spark.table(shadowed_table).collect()) == [1, 2]


def test_truncate_table_repeated_cycles(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    warehouse = str(tmp_path / "truncate_cycles_wh")
    table = _unique_name("truncate_cycles_t")

    with _new_session(global_cache_sessions, warehouse_dir=warehouse) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT) USING PARQUET")

        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [1, 2]

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0
        # Second consecutive TRUNCATE on an empty table must remain idempotent.
        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0

        spark.sql(f"INSERT INTO {table} VALUES (3), (4)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [3, 4]

        spark.sql(f"TRUNCATE TABLE {table}")
        assert spark.table(table).count() == 0

        spark.sql(f"INSERT INTO {table} VALUES (5)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [5]


# ---------------------------------------------------------------------------
# Area 2: DROP TABLE listing cache invalidation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fmt", _DDL_FORMATS)
def test_drop_table_external_disk_replace_and_recreate(
    cache_sessions: _SparkSessionFactory, tmp_path: Path, fmt: str
) -> None:
    table = _unique_name(f"drop_ext_{fmt}_t")
    loc = tmp_path / table
    staging_v2 = tmp_path / f"{table}_v2"

    with _new_session(cache_sessions) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt} LOCATION {_sql_literal(loc)}")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [1, 2]

        # Prepare v2 files in a separate staging directory so Sail never writes to `loc` after DROP TABLE.
        spark.createDataFrame([(10, "x"), (20, "y")], schema="id INT, label STRING").coalesce(1).write.mode(
            "overwrite"
        ).format(fmt).save(str(staging_v2))

        spark.sql(f"DROP TABLE {table}")
        _replace_dir(loc, staging_v2)

        spark.sql(f"CREATE TABLE {table} (id INT, label STRING) USING {fmt} LOCATION {_sql_literal(loc)}")
        df = spark.table(table)
        assert df.columns == ["id", "label"]
        assert sorted((int(row.id), row.label) for row in df.collect()) == [(10, "x"), (20, "y")]


@pytest.mark.parametrize("fmt", _DDL_FORMATS)
def test_drop_table_managed_disk_clear_and_recreate(
    cache_sessions: _SparkSessionFactory, tmp_path: Path, fmt: str
) -> None:
    db = _unique_name(f"drop_managed_{fmt}_db")
    db_dir = tmp_path / db
    table = f"{db}.managed_t"

    with _new_session(cache_sessions) as spark:
        spark.sql(f"CREATE DATABASE {db} LOCATION {_sql_literal(db_dir)}")
        spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt}")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [1, 2]

        table_dir = _location_to_path(_table_location(spark, table))
        spark.sql(f"DROP TABLE {table}")
        _reset_dir(table_dir)

        spark.sql(f"CREATE TABLE {table} (id INT) USING {fmt}")
        assert spark.table(table).count() == 0
        assert spark.table(table).inputFiles() == []

        spark.sql(f"INSERT INTO {table} VALUES (42)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [42]


def test_drop_table_cross_session_global_cache(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    table_replace = _unique_name("drop_xsession_replace")
    loc_replace = tmp_path / table_replace
    staging_v2 = tmp_path / f"{table_replace}_v2"

    table_empty = _unique_name("drop_xsession_empty")
    loc_empty = tmp_path / table_empty

    with _new_session(global_cache_sessions) as session_a, _new_session(global_cache_sessions) as session_b:
        session_b.sql(f"CREATE TABLE {table_replace} (id INT) USING PARQUET LOCATION {_sql_literal(loc_replace)}")
        session_b.sql(f"INSERT INTO {table_replace} VALUES (1), (2)")  # noqa: S608
        assert _sorted_ids(session_a, str(loc_replace)) == [1, 2]

        session_b.createDataFrame([(10,), (20,)], schema="id INT").coalesce(1).write.mode("overwrite").parquet(
            str(staging_v2)
        )
        session_b.sql(f"DROP TABLE {table_replace}")
        _replace_dir(loc_replace, staging_v2)
        assert _sorted_ids(session_a, str(loc_replace)) == [10, 20]

        session_b.sql(f"CREATE TABLE {table_empty} (id INT) USING PARQUET LOCATION {_sql_literal(loc_empty)}")
        session_b.sql(f"INSERT INTO {table_empty} VALUES (3), (4)")  # noqa: S608
        assert _sorted_ids(session_a, str(loc_empty)) == [3, 4]

        session_b.sql(f"DROP TABLE {table_empty}")
        _reset_dir(loc_empty)
        assert _sorted_ids(session_a, str(loc_empty), schema="id INT") == []


def test_drop_table_shadowed_by_temp_view(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    table = _unique_name("drop_shadowed_t")
    loc = tmp_path / table

    with _new_session(global_cache_sessions) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT) USING PARQUET LOCATION {_sql_literal(loc)}")
        spark.sql(f"INSERT INTO {table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(table).collect()) == [1, 2]

        # Temp view shadows the catalog table, but DROP TABLE drops the catalog table (not the temp view)
        # and must still invalidate the catalog table's cached listing.
        spark.sql(f"CREATE TEMPORARY VIEW {table} AS SELECT 99 AS id")
        spark.sql(f"DROP TABLE {table}")
        _reset_dir(loc)

        assert [row.id for row in spark.sql(f"SELECT id FROM {table}").collect()] == [99]  # noqa: S608
        assert _sorted_ids(spark, str(loc), schema="id INT") == []


def test_drop_table_if_exists_missing(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    existing_table = _unique_name("drop_if_exists_keep")
    loc = tmp_path / existing_table

    with _new_session(global_cache_sessions) as spark:
        spark.sql(f"CREATE TABLE {existing_table} (id INT) USING PARQUET LOCATION {_sql_literal(loc)}")
        spark.sql(f"INSERT INTO {existing_table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(existing_table).collect()) == [1, 2]

        spark.sql(f"DROP TABLE IF EXISTS {_unique_name('missing_tbl')}")
        spark.sql(f"DROP TABLE IF EXISTS {_unique_name('missing_db')}.missing_tbl")
        assert sorted(row.id for row in spark.table(existing_table).collect()) == [1, 2]


def test_drop_table_partitioned_invalidates_child_partitions(
    cache_sessions: _SparkSessionFactory, tmp_path: Path
) -> None:
    table = _unique_name("drop_part_t")
    loc = tmp_path / table
    part1_dir = loc / "p=1"

    with _new_session(cache_sessions) as spark:
        spark.sql(f"CREATE TABLE {table} (id INT, p INT) USING PARQUET PARTITIONED BY (p) LOCATION {_sql_literal(loc)}")
        spark.sql(f"INSERT INTO {table} VALUES (1, 1), (2, 1), (3, 2)")  # noqa: S608

        # Populate both parent-table and direct child-partition cache entries.
        assert sorted((row.id, int(row.p)) for row in spark.read.parquet(str(loc)).collect()) == [
            (1, 1),
            (2, 1),
            (3, 2),
        ]
        assert _sorted_ids(spark, str(part1_dir)) == [1, 2]

        spark.sql(f"DROP TABLE {table}")
        _reset_dir(part1_dir)

        assert _sorted_ids(spark, str(part1_dir), schema="id INT") == []
        assert sorted((row.id, int(row.p)) for row in spark.read.parquet(str(loc)).collect()) == [(3, 2)]


# ---------------------------------------------------------------------------
# Area 3: DROP DATABASE ... CASCADE listing cache invalidation
# ---------------------------------------------------------------------------


def test_drop_database_cascade_cross_session_global_cache(
    global_cache_sessions: _SparkSessionFactory, tmp_path: Path
) -> None:
    db = _unique_name("drop_cascade_xsession_db")
    db_dir = tmp_path / "db_root" / db
    ext_parquet_dir = tmp_path / "outside" / "ext_parquet"
    ext_csv_dir = tmp_path / "outside" / "ext_csv"
    ext_json_dir = tmp_path / "outside" / "ext_json"

    with _new_session(global_cache_sessions) as session_a, _new_session(global_cache_sessions) as session_b:
        session_b.sql(f"CREATE DATABASE {db} LOCATION {_sql_literal(db_dir)}")
        session_b.sql(f"CREATE TABLE {db}.managed_t (id INT) USING PARQUET")
        session_b.sql(f"INSERT INTO {db}.managed_t VALUES (1), (2)")  # noqa: S608
        managed_dir = _location_to_path(_table_location(session_b, f"{db}.managed_t"))

        session_b.sql(f"CREATE TABLE {db}.ext_parquet (id INT) USING PARQUET LOCATION {_sql_literal(ext_parquet_dir)}")
        session_b.sql(f"INSERT INTO {db}.ext_parquet VALUES (3), (4)")  # noqa: S608

        session_b.sql(
            f"CREATE TABLE {db}.ext_csv (id INT, label STRING) USING CSV LOCATION {_sql_literal(ext_csv_dir)}"
        )
        session_b.sql(f"INSERT INTO {db}.ext_csv VALUES (5, 'e')")  # noqa: S608

        session_b.sql(
            f"CREATE TABLE {db}.ext_json (id INT, label STRING) USING JSON LOCATION {_sql_literal(ext_json_dir)}"
        )
        session_b.sql(f"INSERT INTO {db}.ext_json VALUES (6, 'f')")  # noqa: S608

        # Session A populates global cache for the managed table and all external tables outside `db_dir`.
        assert _sorted_ids(session_a, str(managed_dir)) == [1, 2]
        assert _sorted_ids(session_a, str(ext_parquet_dir)) == [3, 4]
        assert _read_format_values(session_a, "csv", str(ext_csv_dir)) == [(5, "e")]
        assert _read_format_values(session_a, "json", str(ext_json_dir)) == [(6, "f")]

        session_b.sql(f"DROP DATABASE {db} CASCADE")
        for directory in (managed_dir, ext_parquet_dir, ext_csv_dir, ext_json_dir):
            _reset_dir(directory)

        assert _sorted_ids(session_a, str(managed_dir), schema="id INT") == []
        assert _sorted_ids(session_a, str(ext_parquet_dir), schema="id INT") == []
        assert session_a.read.schema("id INT, label STRING").format("csv").load(str(ext_csv_dir)).collect() == []
        assert session_a.read.schema("id INT, label STRING").format("json").load(str(ext_json_dir)).collect() == []


@pytest.mark.parametrize("mode", ["session", "local_cluster"])
def test_drop_database_cascade_session_and_local_cluster(
    mode: str,
    session_cache_sessions: _SparkSessionFactory,
    local_cluster_global_cache_sessions: _SparkSessionFactory,
    tmp_path: Path,
) -> None:
    sessions = session_cache_sessions if mode == "session" else local_cluster_global_cache_sessions
    db = _unique_name(f"drop_cascade_{mode}_db")
    db_dir = tmp_path / "db_root" / db
    ext_dir = tmp_path / "outside" / "ext_tbl"

    with _new_session(sessions) as spark:
        spark.sql(f"CREATE DATABASE {db} LOCATION {_sql_literal(db_dir)}")
        spark.sql(f"CREATE TABLE {db}.managed_t (id INT) USING PARQUET")
        spark.sql(f"INSERT INTO {db}.managed_t VALUES (1), (2)")  # noqa: S608
        managed_dir = _location_to_path(_table_location(spark, f"{db}.managed_t"))

        spark.sql(f"CREATE TABLE {db}.ext_t (id INT) USING PARQUET LOCATION {_sql_literal(ext_dir)}")
        spark.sql(f"INSERT INTO {db}.ext_t VALUES (3), (4)")  # noqa: S608

        assert _sorted_ids(spark, str(managed_dir)) == [1, 2]
        assert _sorted_ids(spark, str(ext_dir)) == [3, 4]

        spark.sql(f"DROP DATABASE {db} CASCADE")
        _reset_dir(managed_dir)
        _reset_dir(ext_dir)

        assert _sorted_ids(spark, str(managed_dir), schema="id INT") == []
        assert _sorted_ids(spark, str(ext_dir), schema="id INT") == []


def test_drop_database_non_cascade_error_preserves_table(
    global_cache_sessions: _SparkSessionFactory, tmp_path: Path
) -> None:
    db = _unique_name("drop_nocascade_db")
    db_dir = tmp_path / db

    with _new_session(global_cache_sessions) as spark:
        spark.sql(f"CREATE DATABASE {db} LOCATION {_sql_literal(db_dir)}")
        spark.sql(f"CREATE TABLE {db}.t (id INT) USING PARQUET")
        spark.sql(f"INSERT INTO {db}.t VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(f"{db}.t").collect()) == [1, 2]

        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.sql(f"DROP DATABASE {db}")

        assert sorted(row.id for row in spark.table(f"{db}.t").collect()) == [1, 2]


def test_drop_database_if_exists_cascade_missing(global_cache_sessions: _SparkSessionFactory, tmp_path: Path) -> None:
    keep_table = _unique_name("drop_db_keep_t")
    loc = tmp_path / keep_table

    with _new_session(global_cache_sessions) as spark:
        spark.sql(f"CREATE TABLE {keep_table} (id INT) USING PARQUET LOCATION {_sql_literal(loc)}")
        spark.sql(f"INSERT INTO {keep_table} VALUES (1), (2)")  # noqa: S608
        assert sorted(row.id for row in spark.table(keep_table).collect()) == [1, 2]

        spark.sql(f"DROP DATABASE IF EXISTS {_unique_name('missing_db')} CASCADE")
        assert sorted(row.id for row in spark.table(keep_table).collect()) == [1, 2]


# ---------------------------------------------------------------------------
# Area 4: Non-Parquet listing formats (csv, json, text, arrow, avro)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("cache_mode", ["global", "session"])
@pytest.mark.parametrize("fmt", _NON_PARQUET_FORMATS)
def test_non_parquet_overwrite_after_read(
    cache_mode: str,
    fmt: str,
    global_cache_spark: SparkSession,
    session_cache_spark: SparkSession,
    tmp_path: Path,
) -> None:
    spark = global_cache_spark if cache_mode == "global" else session_cache_spark
    location = str(tmp_path / f"{cache_mode}_{fmt}_overwrite")

    _write_format_rows(spark, fmt, location, [1, 2], mode="overwrite")
    assert _read_format_values(spark, fmt, location) == _expected_format_values(fmt, [1, 2])
    files_v1 = set(_read_format_df(spark, fmt, location).inputFiles())
    assert len(files_v1) >= 1

    _write_format_rows(spark, fmt, location, [10, 20, 30], mode="overwrite")
    assert _read_format_values(spark, fmt, location) == _expected_format_values(fmt, [10, 20, 30])
    files_v2 = set(_read_format_df(spark, fmt, location).inputFiles())
    assert len(files_v2) >= 1
    assert files_v2.isdisjoint(files_v1)


@pytest.mark.parametrize("cache_mode", ["global", "session"])
@pytest.mark.parametrize("fmt", _NON_PARQUET_FORMATS)
def test_non_parquet_append_after_read(
    cache_mode: str,
    fmt: str,
    global_cache_spark: SparkSession,
    session_cache_spark: SparkSession,
    tmp_path: Path,
) -> None:
    spark = global_cache_spark if cache_mode == "global" else session_cache_spark
    location = str(tmp_path / f"{cache_mode}_{fmt}_append")

    _write_format_rows(spark, fmt, location, [1, 2], mode="overwrite")
    assert _read_format_values(spark, fmt, location) == _expected_format_values(fmt, [1, 2])
    files_v1 = set(_read_format_df(spark, fmt, location).inputFiles())
    assert len(files_v1) >= 1

    _write_format_rows(spark, fmt, location, [3, 4], mode="append")
    assert _read_format_values(spark, fmt, location) == _expected_format_values(fmt, [1, 2, 3, 4])
    files_v2 = set(_read_format_df(spark, fmt, location).inputFiles())
    assert files_v1 < files_v2


@pytest.mark.parametrize("fmt", _NON_PARQUET_FORMATS)
def test_non_parquet_partitioned_overwrite_and_child_writes(
    global_cache_spark: SparkSession, tmp_path: Path, fmt: str
) -> None:
    table_dir = tmp_path / f"{fmt}_partitioned"
    location = str(table_dir)
    part1_location = str(table_dir / "p=1")

    # (a) Full partitioned overwrite after pruned & direct child-partition reads.
    _write_format_partitioned(global_cache_spark, fmt, location, [(1, 1), (2, 1), (3, 2)], mode="overwrite")
    assert _read_format_partitioned_values(
        global_cache_spark, fmt, location, filter_expr="p = 1"
    ) == _expected_format_partitioned_values(fmt, [(1, 1), (2, 1)])
    assert _read_format_values(global_cache_spark, fmt, part1_location) == _expected_format_values(fmt, [1, 2])

    _write_format_partitioned(global_cache_spark, fmt, location, [(10, 1), (20, 2)], mode="overwrite")
    assert _read_format_partitioned_values(
        global_cache_spark, fmt, location, filter_expr="p = 1"
    ) == _expected_format_partitioned_values(fmt, [(10, 1)])
    assert _read_format_values(global_cache_spark, fmt, part1_location) == _expected_format_values(fmt, [10])
    assert _read_format_partitioned_values(global_cache_spark, fmt, location) == _expected_format_partitioned_values(
        fmt, [(10, 1), (20, 2)]
    )

    # (b) Direct child-partition overwrite & append while parent listing is cached.
    _write_format_rows(global_cache_spark, fmt, part1_location, [100], mode="overwrite")
    assert _read_format_partitioned_values(global_cache_spark, fmt, location) == _expected_format_partitioned_values(
        fmt, [(20, 2), (100, 1)]
    )

    _write_format_rows(global_cache_spark, fmt, part1_location, [101], mode="append")
    assert _read_format_partitioned_values(global_cache_spark, fmt, location) == _expected_format_partitioned_values(
        fmt, [(20, 2), (100, 1), (101, 1)]
    )


@pytest.mark.parametrize("fmt", _NON_PARQUET_FORMATS)
def test_non_parquet_cross_session_global_cache(
    global_cache_sessions: _SparkSessionFactory, tmp_path: Path, fmt: str
) -> None:
    location = str(tmp_path / f"{fmt}_cross_session")

    with _new_session(global_cache_sessions) as session_a, _new_session(global_cache_sessions) as session_b:
        _write_format_rows(session_a, fmt, location, [1, 2], mode="overwrite")
        assert _read_format_values(session_a, fmt, location) == _expected_format_values(fmt, [1, 2])

        _write_format_rows(session_b, fmt, location, [10, 20], mode="overwrite")
        assert _read_format_values(session_a, fmt, location) == _expected_format_values(fmt, [10, 20])

        _write_format_rows(session_b, fmt, location, [30], mode="append")
        assert _read_format_values(session_a, fmt, location) == _expected_format_values(fmt, [10, 20, 30])


@pytest.mark.parametrize("fmt", _LOCAL_CLUSTER_NON_PARQUET_FORMATS)
def test_non_parquet_local_cluster_global_cache(
    local_cluster_global_cache_spark: SparkSession, tmp_path: Path, fmt: str
) -> None:
    location = str(tmp_path / f"{fmt}_local_cluster")

    _write_format_rows(local_cluster_global_cache_spark, fmt, location, [1, 2], mode="overwrite")
    assert _read_format_values(local_cluster_global_cache_spark, fmt, location) == _expected_format_values(fmt, [1, 2])

    # Worker DataSinkExec writes new files; driver-stage ListingCacheInvalidationExec invalidates driver cache.
    _write_format_rows(local_cluster_global_cache_spark, fmt, location, [10, 20], mode="overwrite")
    assert _read_format_values(local_cluster_global_cache_spark, fmt, location) == _expected_format_values(
        fmt, [10, 20]
    )

    _write_format_rows(local_cluster_global_cache_spark, fmt, location, [30], mode="append")
    assert _read_format_values(local_cluster_global_cache_spark, fmt, location) == _expected_format_values(
        fmt, [10, 20, 30]
    )


@pytest.mark.parametrize("fmt", ["csv", "json"])
def test_non_parquet_empty_overwrite_and_sql_dml(global_cache_spark: SparkSession, tmp_path: Path, fmt: str) -> None:
    table = _unique_name(f"listing_cache_{fmt}_dml")
    location = str(tmp_path / table)

    try:
        global_cache_spark.sql(
            f"CREATE TABLE {table} (id INT, label STRING) USING {fmt} LOCATION {_sql_literal(location)}"
        )
        global_cache_spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")  # noqa: S608
        assert sorted((row.id, row.label) for row in global_cache_spark.table(table).collect()) == [(1, "a"), (2, "b")]

        global_cache_spark.sql(f"INSERT INTO {table} VALUES (3, 'c')")  # noqa: S608
        assert sorted((row.id, row.label) for row in global_cache_spark.table(table).collect()) == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
        ]

        global_cache_spark.sql(f"INSERT OVERWRITE {table} VALUES (10, 'x')")  # noqa: S608
        assert sorted((row.id, row.label) for row in global_cache_spark.table(table).collect()) == [(10, "x")]

        empty = global_cache_spark.createDataFrame([], schema="id INT, label STRING")
        empty.write.mode("overwrite").format(fmt).save(location)
        assert global_cache_spark.read.schema("id INT, label STRING").format(fmt).load(location).collect() == []
    finally:
        global_cache_spark.sql(f"DROP TABLE IF EXISTS {table}")
