# SPDX-License-Identifier: Apache-2.0

import uuid

import pytest
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import Row
from pyspark.sql.connect.session import SparkSession

from pysail.testing.spark.session import patch_spark_connect_session, spark_connect_server
from pysail.testing.spark.utils.common import is_jvm_spark

TEMP_VIEW_METHODS = [
    ("createTempView", ""),
    ("createOrReplaceTempView", ""),
    ("createGlobalTempView", "global_temp."),
    ("createOrReplaceGlobalTempView", "global_temp."),
]


@pytest.fixture(scope="module")
def remote():
    # Temporary views do not depend on the package's custom catalog configuration.
    with spark_connect_server() as server:
        yield server.remote


@pytest.fixture(scope="module")
def observer(spark, remote):
    endpoint = "sc://localhost" if is_jvm_spark() else remote
    session = SparkSession.builder.remote(endpoint).create()
    patch_spark_connect_session(session)
    try:
        assert session.session_id != spark.session_id
        yield session
    finally:
        # The module's primary session owns the local JVM server.
        with pytest.MonkeyPatch.context() as patch:
            patch.delenv("SPARK_LOCAL_REMOTE", raising=False)
            session.stop()


# Ported from Spark 3 (3.5.9): pyspark/sql/tests/connect/test_connect_basic.py,
# SparkConnectBasicTests.test_create_global_temp_view; both sessions use the same server.
def test_global_temp_view_is_shared_by_sessions_on_same_server(spark, observer):
    name = f"global_view_{uuid.uuid4().hex}"
    qualified = f"global_temp.{name}"
    try:
        spark.sql("SELECT 1 AS value").createGlobalTempView(name)
        assert observer.catalog.tableExists(qualified)
        assert observer.table(qualified).collect() == [Row(value=1)]
        with pytest.raises(AnalysisException):
            spark.sql("SELECT 2 AS value").createGlobalTempView(name)
        observer.sql("SELECT 2 AS value").createOrReplaceGlobalTempView(name)
        assert spark.table(qualified).collect() == [Row(value=2)]
        assert spark.catalog.dropGlobalTempView(name)
        assert not observer.catalog.tableExists(qualified)
    finally:
        spark.catalog.dropGlobalTempView(name)


# Regression extending Spark 3 (3.5.9): pyspark/sql/tests/connect/test_connect_basic.py,
# SparkConnectBasicTests.test_create_global_temp_view; local views must remain session-private.
def test_local_temp_view_is_private_to_session(spark, observer):
    name = f"local_view_{uuid.uuid4().hex}"
    try:
        spark.sql("SELECT 1 AS value").createTempView(name)
        assert spark.catalog.tableExists(name)
        assert not observer.catalog.tableExists(name)
    finally:
        spark.catalog.dropTempView(name)


@pytest.mark.parametrize(("method", "namespace"), TEMP_VIEW_METHODS)
@pytest.mark.parametrize(
    ("name", "resolved_name"),
    [
        ("dataframe_view", "dataframe_view"),
        ("`quoted_dataframe_view`", "quoted_dataframe_view"),
        ("`dataframe.view`", "dataframe.view"),
        ("`dataframe``view`", "dataframe`view"),
        ("`dataframe view`", "dataframe view"),
    ],
)
def test_dataframe_temp_view_name_is_parsed(spark, method, namespace, name, resolved_name):
    quoted_name = "`" + resolved_name.replace("`", "``") + "`"
    qualified = namespace + quoted_name
    try:
        getattr(spark.sql("SELECT 1 AS x"), method)(name)
        assert spark.table(qualified).collect() == [Row(x=1)]
        if "OrReplace" in method:
            getattr(spark.sql("SELECT 2 AS x"), method)(quoted_name)
            assert spark.table(qualified).collect() == [Row(x=2)]
        else:
            with pytest.raises(AnalysisException):
                getattr(spark.sql("SELECT 2 AS x"), method)(quoted_name)
    finally:
        spark.sql(f"DROP VIEW IF EXISTS {qualified}")


@pytest.mark.parametrize("method", [method for method, _ in TEMP_VIEW_METHODS])
@pytest.mark.parametrize(
    "name",
    ["schema.view", "global_temp.view", "catalog.schema.view", "", "`unterminated", "unquoted name"],
)
def test_dataframe_temp_view_rejects_invalid_names(spark, method, name):
    with pytest.raises(PySparkException):
        getattr(spark.sql("SELECT 1 AS x"), method)(name)


# Regression extending Spark 3 (3.5.9): pyspark/sql/tests/connect/test_connect_basic.py,
# SparkConnectBasicTests.test_create_global_temp_view; verify the missing-view drop result.
@pytest.mark.xfail(
    not is_jvm_spark(),
    reason="dropGlobalTempView currently reports True even when the view does not exist",
    raises=AssertionError,
    strict=True,
)
def test_drop_missing_global_temp_view_returns_false(spark):
    assert not spark.catalog.dropGlobalTempView(f"missing_global_view_{uuid.uuid4().hex}")


def test_rename_shadowing_temp_view_preserves_permanent_view(spark):
    name = f"shadow_{uuid.uuid4().hex}"
    renamed = f"{name}_renamed"
    try:
        spark.sql(f"CREATE VIEW default.{name} AS SELECT 1 AS value")
        spark.sql(f"CREATE TEMP VIEW {name} AS SELECT 2 AS value")
        with pytest.raises(PySparkException):
            spark.sql(f"ALTER VIEW {name} RENAME TO default.{renamed}")
        spark.sql(f"ALTER VIEW {name} RENAME TO {renamed}")
        assert spark.table(renamed).collect() == [Row(value=2)]
        assert spark.sql(f"SELECT {renamed}.value FROM {renamed}").collect() == [Row(value=2)]  # noqa: S608
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT {name}.value FROM {renamed}").collect()  # noqa: S608
        assert spark.table(name).collect() == [Row(value=1)]
        assert spark.sql(f"SELECT {name}.value FROM {name}").collect() == [Row(value=1)]  # noqa: S608
        assert spark.table(f"default.{name}").collect() == [Row(value=1)]
        assert not spark.catalog.tableExists(f"default.{renamed}")
    finally:
        for view in (name, renamed):
            spark.sql(f"DROP VIEW IF EXISTS {view}")
            spark.sql(f"DROP VIEW IF EXISTS default.{view}")


def test_rename_global_temp_view_preserves_scope_and_rejects_conflict(spark, observer):
    name = f"global_{uuid.uuid4().hex}"
    renamed = f"{name}_renamed"
    try:
        spark.sql("SELECT 1 AS value").createGlobalTempView(name)
        spark.sql("SELECT 2 AS value").createGlobalTempView(renamed)
        with pytest.raises(PySparkException):
            spark.sql(f"ALTER VIEW global_temp.{name} RENAME TO {renamed}")
        assert observer.table(f"global_temp.{renamed}").collect() == [Row(value=2)]
        spark.catalog.dropGlobalTempView(renamed)
        spark.sql(f"ALTER VIEW global_temp.{name} RENAME TO global_temp.{renamed}")
        assert not observer.catalog.tableExists(f"global_temp.{name}")
        assert observer.table(f"global_temp.{renamed}").collect() == [Row(value=1)]
        assert observer.sql(f"SELECT {renamed}.value FROM global_temp.{renamed}").collect() == [  # noqa: S608
            Row(value=1)
        ]
        assert observer.sql(f"SELECT global_temp.{renamed}.value FROM global_temp.{renamed}").collect() == [  # noqa: S608
            Row(value=1)
        ]
        with pytest.raises(AnalysisException):
            observer.sql(f"SELECT {name}.value FROM global_temp.{renamed}").collect()  # noqa: S608
        with pytest.raises(AnalysisException):
            observer.sql(f"SELECT global_temp.{name}.value FROM global_temp.{renamed}").collect()  # noqa: S608
        assert not observer.catalog.tableExists(renamed)
    finally:
        for view in (name, renamed):
            spark.catalog.dropGlobalTempView(view)
