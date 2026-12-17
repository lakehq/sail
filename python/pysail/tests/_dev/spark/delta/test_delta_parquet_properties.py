# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing._dev.spark.utils.jvm import classic_spark_mode
from pysail.testing.spark.utils.sql import escape_sql_string_literal
from pysail.tests._dev.spark.delta.utils import (
    _active_files,
    _check_parquet_pages,
    _effective,
    _settings,
    _table_name,
    _tree,
)

_FORMAT = "delta.parquet.format.version"
_PREFIX = "delta.dataSkippingStringPrefixLength"
_WRITER = "parquet.writer.version"
_SESSION_PREFIX = "spark.databricks.io.skipping.stringPrefixLength"


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/DeltaParquetFormatVersionSuite.scala
@pytest.mark.parametrize(
    ("version", "v2"),
    [("1.0.0", False), ("2.11.9", False), ("2.12.0-rc1", False), ("2.12.0", True), ("99.99.99", True)],
)
def test_parquet_format_version(spark, tmp_path, version, v2):
    path = tmp_path / "table"
    value = "漢" * 100
    with _settings(spark, **{_WRITER: "v1" if v2 else "v2", _SESSION_PREFIX: "1"}):
        spark.createDataFrame([(1, value)], "id BIGINT, s STRING").write.format("delta").options(
            **{_FORMAT.upper(): version, _PREFIX.upper(): "64"}
        ).save(str(path))
    assert _effective(path, "metaData")["configuration"] == {_FORMAT: version, _PREFIX: "64"}
    (add,) = _active_files(path)
    assert _check_parquet_pages(path, add, v2=v2) == [{"id": 1, "s": value}]
    stats = json.loads(add.stats)
    assert stats["minValues"] == {"id": 1, "s": value[:64]}
    assert stats["maxValues"] == {"id": 1, "s": value[:64] + chr(0x10FFFF)}
    data = spark.read.format("delta").load(str(path))
    assert data.selectExpr("min(s)", "max(s)").collect() == [(value, value)]
    assert data.where(f"s = '{value}'").collect() == [Row(id=1, s=value)]


def test_parquet_writer_precedence_and_alter(spark, tmp_path):
    path = tmp_path / "table"
    table = _table_name("parquet_properties")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, s STRING) USING DELTA LOCATION '{escape_sql_string_literal(str(path))}' "
        f"TBLPROPERTIES ('{_FORMAT}' = '2.12.0', '{_PREFIX}' = '2')"
    ).collect()
    try:
        with _settings(spark, **{_WRITER: "v1", _SESSION_PREFIX: "3"}):
            spark.sql(f"INSERT INTO {table} VALUES (1, 'abcd')").collect()  # noqa: S608
            spark.createDataFrame([(2, "abcd")], "id BIGINT, s STRING").write.format("delta").mode("append").option(
                _WRITER, "v1"
            ).save(str(path))
            spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('{_FORMAT}', '{_PREFIX}')").collect()
            spark.sql(f"INSERT INTO {table} VALUES (3, 'abcd')").collect()  # noqa: S608
        with _settings(spark, **{_WRITER: "v2"}):
            spark.sql(f"INSERT INTO {table} VALUES (4, 'abcd')").collect()  # noqa: S608
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{_FORMAT}' = '1.0.0', '{_PREFIX}' = '0')").collect()
        spark.sql(f"INSERT INTO {table} VALUES (5, 'abcd')").collect()  # noqa: S608
        assert _effective(path, "metaData")["configuration"] == {_FORMAT: "1.0.0", _PREFIX: "0"}
        expected = [
            (True, "ab", "ab\x7f"),
            (False, "ab", "ab\x7f"),
            (False, "abc", "abc\x7f"),
            (True, "abcd", "abcd"),
            (False, "", None),
        ]
        for i, (add, (v2, low, high)) in enumerate(zip(_active_files(path), expected, strict=True), 1):
            assert _check_parquet_pages(path, add, v2=v2) == [{"id": i, "s": "abcd"}]
            stats = json.loads(add.stats)
            assert stats["minValues"] == {"id": i, "s": low}
            assert stats["maxValues"] == ({"id": i} if high is None else {"id": i, "s": high})
        assert spark.table(table).orderBy("id").collect() == [Row(id=i, s="abcd") for i in range(1, 6)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


@pytest.mark.parametrize("ctas", [False, True])
def test_parquet_create_options(spark, tmp_path, ctas):
    table = _table_name("parquet_options")
    path = tmp_path / "table"
    schema = "" if ctas else "(id BIGINT, s STRING)"
    query = "AS SELECT 1L AS id, repeat('a', 56) AS s" if ctas else ""
    spark.sql(
        f"CREATE TABLE {table} {schema} USING DELTA OPTIONS ('{_WRITER}'='v2') "
        f"LOCATION '{escape_sql_string_literal(str(path))}' TBLPROPERTIES ('{_FORMAT}'='1.0.0') {query}"
    ).collect()
    try:
        spark.sql(f"INSERT INTO {table} SELECT 2L, repeat('a', 56)").collect()
        expected = {_FORMAT: "1.0.0"}
        if not ctas:
            expected.update({_WRITER: "v2", f"option.{_WRITER}": "v2"})
        assert _effective(path, "metaData")["configuration"] == expected
        for i, add in zip([1, 2] if ctas else [2], _active_files(path), strict=True):
            assert _check_parquet_pages(path, add, v2=not ctas or i == 1) == [{"id": i, "s": "a" * 56}]
            stats = json.loads(add.stats)
            assert stats["minValues"]["s"] == "a" * 32
            assert stats["maxValues"]["s"] == "a" * 32 + "\x7f"
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


# SPDX-SnippetEnd


@pytest.mark.parametrize(
    ("key", "value"),
    [(_FORMAT, "2.12"), (_FORMAT, "2.12.0-2147483648"), (_FORMAT, "0.9.0"), (_PREFIX, "-1"), (_PREFIX, "2147483648")],
)
def test_invalid_parquet_property_is_atomic(spark, tmp_path, key, value):
    path = tmp_path / "table"
    with pytest.raises(Exception, match=key):
        spark.range(1).write.format("delta").option(key, value).save(str(path))
    assert not _tree(path)
    spark.range(1).write.format("delta").save(str(path))
    before = _tree(path)
    with pytest.raises(Exception, match=key):
        spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('{key}' = '{value}')").collect()
    assert _tree(path) == before


def test_nested_string_bounds(spark, tmp_path):
    path = tmp_path / "table"
    top = chr(0x10FFFF)
    values = ("😄abc", "a😄b", f"ab{top}x", f"ab{top}{top}x", "ab\x7f", "", None)
    names = list("abcdefg")
    schema = "nested STRUCT<" + ",".join(f"{name}:STRING" for name in names) + ">"
    spark.createDataFrame([(values,)], schema).write.format("delta").option(_PREFIX, "2").save(str(path))
    (add,) = _active_files(path)
    assert _check_parquet_pages(path, add, v2=False) == [{"nested": dict(zip(names, values, strict=True))}]
    stats = json.loads(add.stats)
    assert stats["minValues"] == {"nested": {"a": "😄a", "b": "a😄", "c": "ab", "d": "ab", "e": "ab", "f": ""}}
    assert stats["maxValues"] == {
        "nested": {"a": "😄\x7f", "b": "a😄\x7f", "c": f"ab{top}\x7f", "e": f"ab{top}", "f": ""}
    }
    assert stats["nullCount"] == {"nested": {name: int(name == "g") for name in names}}
    data = spark.read.format("delta").load(str(path))
    expected_nested = Row(**dict(zip(names, values, strict=True)))
    assert data.selectExpr("min(nested)", "max(nested)", "min(nested.a)", "max(nested.a)").collect() == [
        (expected_nested, expected_nested, "😄abc", "😄abc")
    ]
    assert data.where("nested.a = '😄abc'").collect() == [Row(nested=expected_nested)]


def test_convert_collects_string_bounds_across_row_groups(spark, tmp_path):
    path = tmp_path / "table"
    path.mkdir()
    file = path / "input.parquet"
    data = pa.table({"s": ["middle", None, "zebra", "alpha"]})
    pq.write_table(data, file, row_group_size=2, data_page_version="2.0")
    before = file.read_bytes()
    with _settings(spark, **{_SESSION_PREFIX: "2"}):
        spark.sql(f"CONVERT TO DELTA parquet.`{path}`").collect()
    (add,) = _active_files(path)
    assert file.read_bytes() == before
    assert _check_parquet_pages(path, add, v2=True) == data.to_pylist()
    assert json.loads(add.stats) == {
        "numRecords": 4,
        "minValues": {"s": "al"},
        "maxValues": {"s": "ze\x7f"},
        "nullCount": {"s": 1},
    }


@pytest.mark.integration
@pytest.mark.spark(version=">=4.2", reason="Spark 4.2 supports per-write Parquet options")
def test_parquet_properties_alternating_writes(spark, delta_jvm_spark, tmp_path):
    path = tmp_path / "table"
    table = f"delta.`{path}`"
    first = Row(id=1, s="abcdef")
    second = Row(id=2, s="uvwxyz")
    spark.createDataFrame([first]).write.format("delta").options(**{_FORMAT: "2.12.0", _PREFIX: "2"}).save(str(path))
    with classic_spark_mode():
        assert delta_jvm_spark.table(table).collect() == [first]
        delta_jvm_spark.sql(f"INSERT INTO {table} VALUES (2, 'uvwxyz')").collect()  # noqa: S608
    assert spark.table(table).orderBy("id").collect() == [first, second]
    for row, add in zip([first, second], _active_files(path), strict=True):
        assert _check_parquet_pages(path, add, v2=True) == [row.asDict()]
        stats = json.loads(add.stats)
        assert stats["minValues"]["s"] == row.s[:2]
        assert stats["maxValues"]["s"] == row.s[:2] + "\x7f"


# SPDX-SnippetBegin
# SPDX-License-Identifier: Apache-2.0
# SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/v4.5.0/spark/src/test/scala/org/apache/spark/sql/delta/stats/StatsCollectionSuite.scala#L1391-L1432
def test_replace_table_uses_new_parquet_properties(spark, tmp_path):
    path = tmp_path / "table"
    table = _table_name("parquet_replace")
    location = escape_sql_string_literal(str(path))
    spark.sql(
        f"CREATE TABLE {table} (s STRING) USING DELTA LOCATION '{location}' "
        f"TBLPROPERTIES ('{_FORMAT}' = '2.12.0', '{_PREFIX}' = '2')"
    ).collect()
    try:
        spark.createDataFrame([("abcdef",)], "s STRING").write.format("delta").mode("append").saveAsTable(table)
        (old,) = _active_files(path)
        assert _check_parquet_pages(path, old, v2=True) == [{"s": "abcdef"}]
        assert json.loads(old.stats)["minValues"] == {"s": "ab"}

        spark.sql(
            f"REPLACE TABLE {table} USING DELTA LOCATION '{location}' "
            f"TBLPROPERTIES ('{_FORMAT}' = '1.0.0', '{_PREFIX}' = '4') AS SELECT 'uvwxyz' AS s"
        ).collect()
        assert spark.table(table).collect() == [Row(s="uvwxyz")]
        assert _effective(path, "metaData")["configuration"] == {_FORMAT: "1.0.0", _PREFIX: "4"}
        (new,) = _active_files(path)
        assert _check_parquet_pages(path, new, v2=False) == [{"s": "uvwxyz"}]
        stats = json.loads(new.stats)
        assert stats["minValues"] == {"s": "uvwx"}
        assert stats["maxValues"] == {"s": "uvwx\x7f"}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}").collect()


# SPDX-SnippetEnd
