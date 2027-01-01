# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import Row
from pyspark.sql.functions import udtf
from pyspark.sql.types import StringType, StructField, StructType

from pysail.testing.spark.session import spark_session_factory

try:
    from pyspark.util import PythonEvalType
except ImportError:
    from pyspark.rdd import PythonEvalType


@pytest.fixture
def config_sessions(spark, remote, monkeypatch):
    if remote.startswith("local"):
        remote = f"sc://{spark.client._builder.endpoint}"  # noqa: SLF001
        monkeypatch.setenv("SPARK_REMOTE", remote)
        monkeypatch.delenv("SPARK_LOCAL_REMOTE", raising=False)
    with spark_session_factory(remote) as sessions:
        yield sessions


@pytest.mark.parametrize("value", ["False", "org.apache.spark.sql.json", "Asia/Tokyo", "'hello world'", ""])
def test_sql_set_preserves_config_value(spark, value):
    key = "sail.test.config.value"
    try:
        result = spark.sql(f"SET {key}={value};")
        assert spark.conf.get(key) == value
        assert result.schema == StructType(
            [StructField("key", StringType(), False), StructField("value", StringType(), False)]
        )
        assert result.collect() == [Row(key=key, value=value)]
    finally:
        spark.sql(f"RESET {key}")
    assert spark.conf.get(key, None) is None


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("spark.sql.optimizer.disableHints", " TrUe "),
        ("spark.sql.optimizer.pullHintsIntoSubqueries", " FaLsE "),
        ("spark.sql.adaptive.enabled", " FaLsE "),
    ],
)
def test_invalid_hint_config_preserves_previous_value(config_sessions, key, value):
    session = config_sessions.create()
    session.conf.set(key, value)
    with pytest.raises(PySparkException, match="boolean"):
        session.conf.set(key, "oops")
    with pytest.raises(PySparkException, match="boolean"):
        session.sql(f"SET {key}=oops").collect()
    assert session.conf.get(key) == value
    query = session.sql("SELECT 1 AS one")
    assert query.schema.names == ["one"]
    assert query.collect() == [Row(one=1)]


@pytest.mark.parametrize(
    ("key", "value", "hint"),
    [
        ("spark.sql.optimizer.disableHints", "true", "BROADCAST(42)"),
        ("spark.sql.adaptive.enabled", "false", "REBALANCE(missing)"),
    ],
)
def test_hint_parameter_validation_is_session_local(config_sessions, key, value, hint):
    first, second = config_sessions.create(), config_sessions.create()
    query = f"SELECT /*+ {hint} */ id FROM range(1)"  # noqa: S608
    first.sql(f"SET {key}={value}")
    assert first.sql(query).collect() == [Row(id=0)]
    with pytest.raises(AnalysisException):
        second.sql(query).collect()
    first.sql(f"RESET {key}")
    with pytest.raises(AnalysisException):
        first.sql(query).collect()


@pytest.mark.spark(version=">=4.3", cross_version=True, reason="Uses a Spark 4.3 configuration default")
def test_spark_4_3_configuration_default_and_reset(spark):
    key = "spark.sql.experimental.optimizer.pyTranspilers"
    original = spark.conf.get(key)
    try:
        assert original == "catalyst"
        spark.conf.set(key, "custom")
        assert spark.conf.get(key) == "custom"
        spark.conf.unset(key)
        assert spark.conf.get(key) == "catalyst"
    finally:
        spark.conf.set(key, original)


@pytest.mark.spark(cross_version=True)
def test_sql_set_controls_arrow_udtf(spark):
    class TestUDTF:
        def eval(self):
            yield (1,)

    key = "spark.sql.execution.pythonUDTF.arrow.enabled"
    original = spark.conf.get(key, None)
    try:
        for value, eval_type in [("False", PythonEvalType.SQL_TABLE_UDF), ("True", PythonEvalType.SQL_ARROW_TABLE_UDF)]:
            spark.sql(f"SET {key}={value}")
            function = udtf(TestUDTF, returnType="x: int")
            assert function.evalType == eval_type
            assert function().collect() == [Row(x=1)]
    finally:
        if original is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, original)


def test_sql_reset_restores_default_and_isolates_sessions(config_sessions):
    key = "spark.sql.sources.default"
    first, second = config_sessions.create(), config_sessions.create()
    default = first.conf.get(key)
    first.conf.set(key, "json")
    second.conf.set(key, "csv")
    result = first.sql(f"RESET {key}")
    assert result.schema == StructType([])
    assert result.collect() == []
    assert first.conf.get(key) == default
    assert second.conf.get(key) == "csv"


def test_sql_reset_all(config_sessions):
    session = config_sessions.create()
    default = session.conf.get("spark.sql.sources.default")
    session.sql("SET spark.sql.sources.default=json")
    session.conf.set("sail.test.config.value", "custom")
    session.sql("SET TIME ZONE 'Pacific/Kiritimati'")
    result = session.sql("RESET")
    assert result.schema == StructType([])
    assert result.collect() == []
    assert session.conf.get("spark.sql.sources.default") == default
    assert session.conf.get("sail.test.config.value", None) is None
    assert session.sql("SELECT current_timezone()").first()[0] != "Pacific/Kiritimati"


def test_sql_set_timezone_changes_planning(spark):
    key = "spark.sql.session.timeZone"
    original = spark.conf.get(key)
    try:
        spark.sql(f"SET {key}=Asia/Tokyo")
        assert spark.conf.get(key) == "Asia/Tokyo"
        assert spark.sql("SELECT current_timezone() AS timezone").collect() == [Row(timezone="Asia/Tokyo")]
        spark.sql(f"SET {key}=UTC")
        assert spark.sql("SELECT current_timezone() AS timezone").collect() == [Row(timezone="UTC")]
    finally:
        spark.conf.set(key, original)


@pytest.mark.spark(skip_if_jvm=True, reason="DataFusion configuration is specific to Sail")
@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("datafusion.execution.batch_size", "'1024'"),
        ("datafusion.execution.batch_size", "1024 /*comment*/"),
        ("datafusion.execution.batch_size", "/*comment*/+1024"),
        ("datafusion.execution.batch_size", "'1024' /*comment*/"),
        ("datafusion.execution.parquet.pushdown_filters", "TRUE /*comment*/"),
        ("datafusion.execution.parquet.bloom_filter_fpp", "0.05 /*comment*/"),
    ],
)
def test_datafusion_set_value(config_sessions, key, value):
    session = config_sessions.create()
    assert session.sql(f"SET {key}={value}").collect() == []
    assert session.range(3).collect() == [Row(id=0), Row(id=1), Row(id=2)]


@pytest.mark.spark(skip_if_jvm=True, reason="DataFusion configuration is specific to Sail")
def test_datafusion_reset_rejects_unknown_config(config_sessions):
    session = config_sessions.create()
    for statement in [
        "SET datafusion.execution.unknown_config=1",
        "RESET datafusion.execution.unknown_config",
        "RESET datafusion.runtime.unknown_config",
    ]:
        with pytest.raises(Exception, match="unknown_config"):
            session.sql(statement).collect()
    assert session.sql("RESET").collect() == []


@pytest.mark.parametrize(
    ("sql_value", "expected"),
    [
        pytest.param("`json`", "json", id="backtick-value"),
        pytest.param("`a``b`", "a`b", id="escaped-backtick"),
        pytest.param("` a;b `;", " a;b ", id="quoted-spaces-and-semicolon"),
        pytest.param("/*before*/`json` /*after*/;", "json", id="comments-around-quoted-value"),
        pytest.param("`json`tail", "`json`tail", id="backtick-in-raw-value"),
        pytest.param("a/*b*/c", "a/*b*/c", id="block-comment-text"),
        pytest.param("a--b", "a--b", id="line-comment-text"),
        pytest.param("/*b*/abc;", "/*b*/abc", id="leading-block-comment-text"),
        pytest.param(" --b;;;", "--b", id="leading-line-comment-text"),
        pytest.param("a--b\nc;", "a--b\nc", id="line-comment-with-newline"),
    ],
)
def test_sql_set_configuration_value_syntax(spark, sql_value, expected):
    key = "sail.test.config.raw_value"
    original = spark.conf.get(key, None)
    try:
        result = spark.sql(f"SET {key}={sql_value}")
        assert spark.conf.get(key) == expected
        assert result.collect() == [Row(key=key, value=expected)]
    finally:
        if original is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, original)


def test_sql_set_backtick_default_format(spark, tmp_path):
    key = "spark.sql.sources.default"
    original = spark.conf.get(key, None)
    path = str(tmp_path / "quoted_default_format")
    try:
        spark.sql(f"SET {key}=`json`")
        spark.range(2).write.save(path)
        assert list((tmp_path / "quoted_default_format").glob("*.json"))
        assert spark.read.load(path).orderBy("id").collect() == [Row(id=0), Row(id=1)]
    finally:
        if original is None:
            spark.conf.unset(key)
        else:
            spark.conf.set(key, original)
