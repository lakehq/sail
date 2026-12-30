# SPDX-License-Identifier: Apache-2.0

import pytest
from pyspark.errors import PySparkException

from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.fixture
def char_table(spark, tmp_path):
    location = str(tmp_path / "char_table")
    spark.sql(
        "CREATE TABLE char_table (id INT, c CHAR(5), v VARCHAR(3)) USING parquet "
        f"LOCATION '{escape_sql_string_literal(location)}'"
    )
    try:
        yield location
    finally:
        spark.sql("DROP TABLE char_table")


def test_char_varchar_write(spark, char_table):
    spark.sql(
        "INSERT INTO char_table VALUES (0, 'abc', 'ab  '), (1, '雪😀', '雪雪雪'), (2, '12345  ', 'a'), (3, NULL, NULL)"
    )
    table = spark.table("char_table")
    assert table.schema["c"].metadata["__CHAR_VARCHAR_TYPE_STRING"] == "char(5)"
    assert table.schema["v"].metadata["__CHAR_VARCHAR_TYPE_STRING"] == "varchar(3)"
    assert [(row.col_name, row.data_type) for row in spark.sql("DESCRIBE TABLE char_table").collect()] == [
        ("id", "int"),
        ("c", "char(5)"),
        ("v", "varchar(3)"),
    ]
    for statement in [
        "INSERT INTO char_table VALUES (4, '123456', 'a')",
        "INSERT INTO char_table VALUES (4, 'ab', '雪雪雪雪')",
        "INSERT INTO char_table VALUES (4, 'ab', 'abc\u00a0')",
    ]:
        with pytest.raises(PySparkException, match="EXCEED_LIMIT_LENGTH"):
            spark.sql(statement).collect()
    expected = [(0, "abc  ", "ab "), (1, "雪😀   ", "雪雪雪"), (2, "12345", "a"), (3, None, None)]
    assert table.orderBy("id").collect() == expected
    # Check physical padding separately from the read-side CHAR rule.
    assert spark.read.parquet(char_table).orderBy("id").collect() == expected


def test_char_read_pads_without_truncation(spark, tmp_path):
    location = str(tmp_path / "unconstrained")
    spark.createDataFrame([("A",), ("ABCDE",)], "c STRING").write.parquet(location)
    spark.sql(f"CREATE TABLE short_char (c CHAR(3)) USING parquet LOCATION '{escape_sql_string_literal(location)}'")
    try:
        assert spark.sql("SELECT c FROM short_char ORDER BY c").collect() == [("A  ",), ("ABCDE",)]
    finally:
        spark.sql("DROP TABLE short_char")


def test_legacy_char_varchar_as_string(spark, char_table):
    key = "spark.sql.legacy.charVarcharAsString"
    previous = spark.conf.get(key)
    try:
        spark.conf.set(key, "true")
        spark.sql("INSERT INTO char_table VALUES (1, 'a', '1234')")
        assert spark.sql("SELECT c, v FROM char_table").collect() == [("a", "1234")]
        assert spark.read.parquet(char_table).collect() == [(1, "a", "1234")]
    finally:
        spark.conf.set(key, previous)


def test_nested_char_varchar(spark, tmp_path):
    location = str(tmp_path / "nested")
    spark.sql(
        "CREATE TABLE nested_char (id INT, c STRUCT<a:CHAR(5),b:VARCHAR(2),d:INT>, "
        "v ARRAY<CHAR(3)>, w MAP<STRING,VARCHAR(2)>) USING parquet "
        f"LOCATION '{escape_sql_string_literal(location)}'"
    )
    try:
        spark.sql(
            "INSERT INTO nested_char VALUES "
            "(0, named_struct('a', 'ab', 'b', 'cd  ', 'd', 1), array('x', 'xyz  '), map('k', 'v2  '))"
        )
        spark.sql("INSERT INTO nested_char VALUES (1, NULL, NULL, NULL)")
        with pytest.raises(PySparkException, match="EXCEED_LIMIT_LENGTH"):
            spark.sql("INSERT INTO nested_char VALUES (2, NULL, array('abcd'), NULL)").collect()
        table = spark.table("nested_char")
        assert table.schema["c"].metadata["__CHAR_VARCHAR_TYPE_STRING"] == "struct<a:char(5),b:varchar(2),d:int>"
        assert table.schema["v"].metadata["__CHAR_VARCHAR_TYPE_STRING"] == "array<char(3)>"
        assert table.schema["w"].metadata["__CHAR_VARCHAR_TYPE_STRING"] == "map<string,varchar(2)>"
        assert table.orderBy("id").collect() == [
            (0, ("ab   ", "cd", 1), ["x  ", "xyz"], {"k": "v2"}),
            (1, None, None, None),
        ]
    finally:
        spark.sql("DROP TABLE nested_char")


def test_char_comparisons_keep_string_semantics(spark, tmp_path):
    location = str(tmp_path / "comparison")
    spark.sql(
        "CREATE TABLE char_cmp (c CHAR(2), d CHAR(5), v VARCHAR(3), plain STRING) USING parquet "
        f"LOCATION '{escape_sql_string_literal(location)}'"
    )
    try:
        spark.sql("INSERT INTO char_cmp VALUES ('a', 'a', 'a', 'a'), ('雪', '雪', '雪', '雪   ')")
        assert spark.sql(
            "SELECT c, plain FROM char_cmp WHERE c = 'a' AND 'a' = c AND c = 'a  ' AND c = d AND "
            "c IN ('a', 'b') AND c IN (d) AND c <> plain AND c <> v AND NOT (c > 'a')"
        ).collect() == [("a ", "a")]
        assert spark.sql("SELECT c, plain FROM char_cmp WHERE c IN ('雪', 'b')").collect() == [("雪 ", "雪   ")]
        assert spark.sql("SELECT plain FROM char_cmp WHERE plain = '雪'").collect() == []
        assert spark.sql("SELECT CAST('abc' AS CHAR(2)), CAST('abc' AS VARCHAR(2))").collect() == [("abc", "abc")]
    finally:
        spark.sql("DROP TABLE char_cmp")
