# SPDX-License-Identifier: Apache-2.0

import datetime
import os
import shutil
from decimal import Decimal

import pytest

_DEFAULT_PARTITION = "__HIVE_DEFAULT_PARTITION__"
_FORMATS = ["parquet", "csv", "json"]
_SPACE = "%20" if os.name == "nt" else " "


def partition_directories(path):
    """Returns the names of the directories under the path that have data files."""
    files = (p for p in path.rglob("*") if p.is_file() and not p.name.startswith(("_", ".")))
    return {p.parent.relative_to(path).as_posix() for p in files}


def _is_default_partition_value(value):
    return value is None or value == "" or value == bytearray(b"")


@pytest.mark.parametrize(
    ("data_type", "values", "names"),
    [
        ("TINYINT", [0, -3, None, 0], ["0", "-3"]),
        ("SMALLINT", [0, -3, None, 0], ["0", "-3"]),
        ("INT", [0, 2147483647, None, 0], ["0", "2147483647"]),
        ("BIGINT", [0, -9223372036854775808, None, 0], ["0", "-9223372036854775808"]),
        ("FLOAT", [1.0, 1.5, None, -0.5, 1.0], ["1.0", "1.5", "-0.5"]),
        ("DOUBLE", [1.0, 1e-05, None, 1e20, 1.0], ["1.0", "1.0E-5", "1.0E20"]),
        ("DECIMAL(10, 2)", [Decimal("1.50"), Decimal("-0.05"), None, Decimal("1.50")], ["1.50", "-0.05"]),
        ("BOOLEAN", [True, False, None, True], ["true", "false"]),
        (
            "DATE",
            [datetime.date(2024, 2, 29), datetime.date(1969, 12, 31), None, datetime.date(2024, 2, 29)],
            ["2024-02-29", "1969-12-31"],
        ),
        (
            "TIMESTAMP_NTZ",
            [
                datetime.datetime(2024, 1, 2, 3, 4, 5),  # noqa: DTZ001
                datetime.datetime(2024, 1, 2, 3, 4, 5, 500000),  # noqa: DTZ001
                None,
            ],
            [f"2024-01-02{_SPACE}03%3A04%3A05", f"2024-01-02{_SPACE}03%3A04%3A05.5"],
        ),
        (
            "STRING",
            ["a", "", None, "a:b", "a b", "a/b", "a=b", "é", "50%", "it's", "x<y>", "日本", "a"],
            [
                "a",
                "a%3Ab",
                f"a{_SPACE}b",
                "a%2Fb",
                "a%3Db",
                "é",
                "50%25",
                "it%27s",
                "x%3Cy%3E" if os.name == "nt" else "x<y>",
                "日本",
            ],
        ),
        (
            "BINARY",
            [bytearray(b"a b"), bytearray(b""), None, bytearray(b"a b")],
            [f"a{_SPACE}b"],
        ),
    ],
)
def test_partition_directory_names(spark, tmp_path, data_type, values, names):
    schema = f"id LONG, k {data_type}"
    rows = list(enumerate(values))
    df = spark.createDataFrame(rows, schema=schema)
    expected = {f"k={name}" for name in [*names, _DEFAULT_PARTITION]}
    expected_rows = [(i, None if _is_default_partition_value(v) else v) for i, v in rows]
    if data_type == "BINARY" and os.name == "nt":
        expected_rows = [(i, b"a%20b" if v is not None else None) for i, v in expected_rows]
    null_ids = [i for i, v in expected_rows if v is None]

    for file_format in _FORMATS:
        path = tmp_path / file_format
        df.repartition(2).write.partitionBy("k").format(file_format).save(str(path))
        assert partition_directories(path) == expected, file_format

        actual = spark.read.schema(schema).format(file_format).load(str(path))
        assert sorted(((r.id, r.k) for r in actual.collect()), key=lambda r: r[0]) == expected_rows, file_format
        assert sorted(r.id for r in actual.filter("k IS NULL").collect()) == null_ids, file_format


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_pruning_and_escaped_column_names(spark, tmp_path, file_format):
    path = tmp_path / f"pruning_{file_format}"
    rows = [
        (0, "a 5"),
        (1, "a:b"),
        (2, "a=b"),
        (3, "é"),
        (4, "a@b.com"),
        (5, ""),
        (6, None),
    ]
    writer = (
        spark.createDataFrame(rows, schema="id LONG, `a=b:k` STRING").write.partitionBy("a=b:k").format(file_format)
    )
    if file_format == "csv":
        writer = writer.option("header", "true")
    writer.save(str(path))
    assert partition_directories(path) == {
        f"a%3Db%3Ak=a{_SPACE}5",
        "a%3Db%3Ak=a%3Ab",
        "a%3Db%3Ak=a%3Db",
        "a%3Db%3Ak=é",
        "a%3Db%3Ak=a@b.com",
        f"a%3Db%3Ak={_DEFAULT_PARTITION}",
    }

    for with_base_path in (False, True):
        reader = spark.read.format(file_format)
        if file_format == "csv":
            reader = reader.option("header", "true").option("inferSchema", "true")
        if with_base_path:
            reader = reader.option("basePath", str(path))
        df = reader.load(str(path))
        assert df.columns == ["id", "a=b:k"]
        for expected_id, probe in [(0, "a 5"), (1, "a:b"), (2, "a=b"), (3, "é"), (4, "a@b.com")]:
            matched = df.where(df["`a=b:k`"] == probe).collect()
            assert [(r.id, r["a=b:k"]) for r in matched] == [(expected_id, probe)]
        assert df.where(df["`a=b:k`"] == "").collect() == []
        assert sorted(r.id for r in df.where(df["`a=b:k`"].isNull()).collect()) == [5, 6]


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_directory_timestamp_session_timezone(spark, tmp_path, file_format):
    path = tmp_path / f"ts_{file_format}"
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Asia/Shanghai")
        df = spark.sql("SELECT 1L AS id, TIMESTAMP '1970-01-01 08:00:01.5' AS k")
        df.write.partitionBy("k").format(file_format).save(str(path))
        assert partition_directories(path) == {f"k=1970-01-01{_SPACE}08%3A00%3A01.5"}

        actual = spark.read.schema("id LONG, k TIMESTAMP").format(file_format).load(str(path))
        assert actual.selectExpr("id", "CAST(k AS STRING) AS ks").collect() == [(1, "1970-01-01 08:00:01.5")]

        # Explicit reader `.option("timeZone", ...)` applies to TIMESTAMP partition parsing even without `basePath`.
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        tokyo = (
            spark.read.option("timeZone", "Asia/Tokyo")
            .schema("id LONG, k TIMESTAMP")
            .format(file_format)
            .load(str(path))
        )
        # 1970-01-01 08:00:01.5 in Asia/Tokyo (+09:00) is 1969-12-31 23:00:01.5 UTC.
        assert tokyo.selectExpr("id", "CAST(k AS STRING) AS ks").collect() == [(1, "1969-12-31 23:00:01.5")]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_partition_directory_binary_preserves_escapes(spark, tmp_path):
    path = tmp_path / "binary"
    schema = "id LONG, k BINARY"
    rows = [(0, bytearray(b"a:b")), (1, bytearray(b"x=y")), (2, None)]
    spark.createDataFrame(rows, schema=schema).write.partitionBy("k").parquet(str(path))
    assert partition_directories(path) == {"k=a%3Ab", "k=x%3Dy", f"k={_DEFAULT_PARTITION}"}

    actual = spark.read.schema(schema).parquet(str(path))
    assert sorted(((r.id, r.k) for r in actual.collect()), key=lambda r: r[0]) == [
        (0, b"a%3Ab"),
        (1, b"x%3Dy"),
        (2, None),
    ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Spark DynamicPartitionDataSingleWriter fails with FileAlreadyExistsException when NULL and __HIVE_DEFAULT_PARTITION__ collide in one task",
)
@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_directory_of_the_default_partition_name(spark, tmp_path, file_format):
    # The name of the default partition as a value has the directory of the rows without a value.
    path = tmp_path / "table"
    schema = "id LONG, k STRING"
    rows = [(0, "a"), (1, _DEFAULT_PARTITION), (2, None)]
    spark.createDataFrame(rows, schema=schema).coalesce(1).write.partitionBy("k").format(file_format).save(str(path))
    assert partition_directories(path) == {"k=a", f"k={_DEFAULT_PARTITION}"}

    df = spark.read.schema(schema).format(file_format).load(str(path))
    assert sorted((r.id, r.k) for r in df.collect()) == [(0, "a"), (1, None), (2, None)]


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_directories_of_several_columns(spark, tmp_path, file_format):
    path = tmp_path / "table"
    schema = "id LONG, a INT, b STRING"
    rows = [(0, 1, "x"), (1, None, "x"), (2, 1, None), (3, None, None), (4, 0, "y"), (5, None, "x")]
    spark.createDataFrame(rows, schema=schema).write.partitionBy("a", "b").format(file_format).save(str(path))
    assert partition_directories(path) == {
        "a=1/b=x",
        f"a={_DEFAULT_PARTITION}/b=x",
        f"a=1/b={_DEFAULT_PARTITION}",
        f"a={_DEFAULT_PARTITION}/b={_DEFAULT_PARTITION}",
        "a=0/b=y",
    }

    df = spark.read.schema(schema).format(file_format).load(str(path))
    assert sorted(((r.id, r.a, r.b) for r in df.collect()), key=lambda r: r[0]) == rows


def test_partition_pruning_non_canonical_directories(spark, tmp_path):
    """Equality filters must not drop rows in non-canonical partition directories."""
    seed_dir = tmp_path / "seed"
    spark.createDataFrame([(1,)], schema="id LONG").coalesce(1).write.parquet(str(seed_dir))
    part_file = next(p for p in seed_dir.iterdir() if p.suffix == ".parquet")

    cases = [
        ("k=a=b", "a=b"),
        ("k=a%2fb", "a/b"),
        ("k=a%ZZb", "a%ZZb"),
        ("k=a%2", "a%2"),
        ("k=%%41", "%A"),
        ("k=%C3%A9", "Ã©"),
        ("k=%41", "A"),
        ("%6B=abc", "abc"),
        ("k=a%205", "a 5"),
        ("k=x%3Cy%3E", "x<y>"),
        ("k=a%7Cb", "a|b"),
        ("k=a%60b", "a`b"),
        ("k=a%7Eb", "a~b"),
        ("k=a%7Db", "a}b"),
    ]
    if os.name != "nt":
        cases.append(("k=a:b", "a:b"))

    table = tmp_path / "non_canonical"
    for raw_dir, _ in cases:
        dest = table / raw_dir
        dest.mkdir(parents=True)
        shutil.copy2(part_file, dest / "part-0.parquet")

    for with_base_path in (False, True):
        reader = spark.read.schema("id LONG, k STRING")
        if with_base_path:
            reader = reader.option("basePath", str(table))
        df = reader.parquet(str(table))
        expected = [value for _, value in cases]
        assert sorted((r.id, r.k) for r in df.collect()) == sorted((1, val) for val in expected)
        for val in expected:
            matched = df.where(df["k"] == val).collect()
            assert [(r.id, r.k) for r in matched] == [(1, val)], (with_base_path, val)

    # Lowercase hex in both column name and value: `a%3db=x%2fy/`.
    col_table = tmp_path / "non_canonical_col"
    col_dir = col_table / "a%3db=x%2fy"
    col_dir.mkdir(parents=True)
    shutil.copy2(part_file, col_dir / "part-0.parquet")
    for with_base_path in (False, True):
        reader = spark.read.schema("id LONG, `a=b` STRING")
        if with_base_path:
            reader = reader.option("basePath", str(col_table))
        df = reader.parquet(str(col_table))
        matched = df.where(df["`a=b`"] == "x/y").collect()
        assert [(r.id, r["a=b"]) for r in matched] == [(1, "x/y")], with_base_path


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_writer_time_zone_option(spark, tmp_path, file_format):
    path = tmp_path / file_format
    df = spark.sql("SELECT 1 AS id, timestamp_micros(0) AS k")
    df.write.option("timeZone", "Asia/Tokyo").partitionBy("k").format(file_format).save(str(path))
    assert partition_directories(path) == {f"k=1970-01-01{_SPACE}09%3A00%3A00"}

    read = spark.read.option("timeZone", "Asia/Tokyo").schema("id INT, k TIMESTAMP").format(file_format)
    assert read.load(str(path)).selectExpr("unix_micros(k)").collect() == [(0,)]


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_binary_invalid_utf8(spark, tmp_path, file_format):
    path = tmp_path / file_format
    rows = spark.sql("SELECT 1 AS id, X'FF' AS k UNION ALL SELECT 2, X'61EDA080' UNION ALL SELECT 3, X'62EDA0'")
    rows.write.partitionBy("k").format(file_format).save(str(path))
    assert partition_directories(path) == {"k=�", "k=a�", "k=b�"}


@pytest.mark.spark(skip_if_jvm=True, reason="Ordinary Sail scans skip excluded files before casting partition keys")
def test_partition_filter_ignores_excluded_files(spark, tmp_path):
    for key, name in [("1", "keep.json"), ("bad", "ignore.txt")]:
        directory = tmp_path / f"k={key}"
        directory.mkdir()
        (directory / name).write_text('{"id":1}', encoding="utf-8")
    df = spark.read.option("pathGlobFilter", "*.json").schema("id INT, k INT").json(str(tmp_path))
    assert df.where("k = 1").collect() == [(1, 1)]


@pytest.mark.spark(skip_if_jvm=True, reason="Ordinary Sail scans prune typed equality prefixes")
def test_selective_scan_skips_malformed_sibling(spark, tmp_path):
    for parent, child in [("1", "2"), ("001", "3"), ("bad", "4"), ("2", "bad")]:
        directory = tmp_path / f"k={parent}" / f"s={child}"
        directory.mkdir(parents=True)
        (directory / "part.json").write_text('{"id":1}', encoding="utf-8")
    df = spark.read.schema("id INT, k INT, s INT").json(str(tmp_path))
    assert sorted(df.where("k = 1").select("s").collect()) == [(2,), (3,)]
    with pytest.raises(Exception, match="bad"):
        df.collect()


@pytest.mark.parametrize("invalid_files", [1, 12])
@pytest.mark.parametrize(
    ("valid_dir", "invalid_dir", "schema"),
    [
        ("k=1/s=ok", "k=0/s=", "id INT, k INT, s STRING"),
        ("k=1", "k=0/=extra", "id INT, k INT"),
        ("k=1", "=extra", "id INT, k INT"),
        ("k=1/s=ok", "k=0/=extra", "id INT, k INT, s STRING"),
    ],
)
def test_discovery_rejects_malformed_partition_components(
    spark, tmp_path, invalid_files, valid_dir, invalid_dir, schema
):
    valid = tmp_path / valid_dir
    invalid = tmp_path / invalid_dir
    valid.mkdir(parents=True)
    invalid.mkdir(parents=True)
    (valid / "row.json").write_text('{"id":1}', encoding="utf-8")
    for index in range(invalid_files):
        (invalid / f"{index}.json").write_text('{"id":2}', encoding="utf-8")
    with pytest.raises(Exception, match=r"(?i)empty partition column (name|value)"):
        spark.read.schema(schema).json(str(tmp_path)).where("k = 1").collect()


@pytest.mark.parametrize("base_path", [False, True])
def test_physical_column_with_equals_in_directory(spark, tmp_path, base_path):
    directory = tmp_path / "a=b=c"
    directory.mkdir()
    (directory / "part.json").write_text('{"a=b":"payload"}', encoding="utf-8")
    options = {"basePath": str(tmp_path)} if base_path else {}
    df = spark.read.options(**options).schema("`a=b` STRING").json(str(tmp_path))
    assert df.select("a=b").collect() == [("payload",)]
    if base_path:
        assert df.select("a").collect() == [("b=c",)]


@pytest.mark.parametrize("file_format", ["csv", "json"])
def test_staged_write_of_long_escaped_partition(spark, tmp_path, file_format):
    key = ":" * 60
    table = tmp_path / "table"
    spark.createDataFrame([(1, key)], "id INT, k STRING").write.format(file_format).partitionBy("k").save(str(table))
    assert (table / ("k=" + "%3A" * 60)).is_dir()
    assert spark.read.format(file_format).schema("id INT, k STRING").load(str(table)).collect() == [(1, key)]


@pytest.mark.parametrize(
    ("ty", "token", "expected"),
    [
        ("TINYINT", "256", "0"),
        ("SMALLINT", "65536", "0"),
        ("FLOAT", "1.0000000596046448", "1.0"),
        ("DECIMAL(3,0)", "1000", None),
        ("TIMESTAMP_NTZ", "2024-01-02T03%3A04%3A05%2B02%3A00", "2024-01-02 03:04:05"),
        ("INTERVAL SECOND", "1000000", "INTERVAL '1000000' SECOND"),
        ("INTERVAL MONTH", "2", "INTERVAL '2' MONTH"),
    ],
)
def test_typed_partition_literals(spark, tmp_path, ty, token, expected):
    directory = tmp_path / f"k={token}"
    directory.mkdir()
    (directory / "part.json").write_text('{"id":1}', encoding="utf-8")
    df = spark.read.schema(f"id INT, k {ty}").json(str(tmp_path))
    assert df.selectExpr("CAST(k AS STRING)").collect() == [(expected,)]


@pytest.mark.parametrize("mode", ["static", "dynamic"])
@pytest.mark.parametrize("file_format", _FORMATS)
def test_overwrite_exact_directory(spark, tmp_path, mode, file_format):
    table = f"physical_overwrite_{file_format}_{mode}"
    path = tmp_path / "table"
    spark.sql(f"CREATE TABLE {table} (id INT, k INT) USING {file_format} PARTITIONED BY (k) LOCATION '{path}'")
    try:
        spark.sql(f"INSERT INTO {table} VALUES (1, 1)")  # noqa: S608
        (path / "k=1").rename(path / "k=001")
        spark.sql(f"INSERT INTO {table} VALUES (2, 1)")  # noqa: S608
        if mode == "static":
            spark.sql(f"INSERT OVERWRITE TABLE {table} PARTITION (k=1) SELECT 3")
        else:
            spark.sql("SELECT 3 AS id, 1 AS k").write.mode("overwrite").option(
                "partitionOverwriteMode", "dynamic"
            ).partitionBy("k").format(file_format).save(str(path))
        df = spark.read.schema("id INT, k INT").format(file_format).load(str(path))
        assert sorted(df.where("k = 1").collect()) == [(1, 1), (3, 1)]
    finally:
        spark.sql(f"DROP TABLE {table}")


@pytest.mark.parametrize("mode", ["static", "dynamic"])
def test_timestamp_overwrite_during_dst_overlap(spark, tmp_path, mode):
    table = f"dst_overlap_{mode}"
    path = tmp_path / "table"
    zone = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        spark.sql(f"CREATE TABLE {table} (id INT, k TIMESTAMP) USING json PARTITIONED BY (k) LOCATION '{path}'")
        for offset, row_id in [("04", 1), ("05", 2)]:
            directory = path / f"k=2024-11-03T01%3A30%3A00-{offset}%3A00"
            directory.mkdir(parents=True)
            (directory / "row.json").write_text(f'{{"id":{row_id}}}', encoding="utf-8")
        canonical = path / f"k=2024-11-03{_SPACE}01%3A30%3A00"
        canonical.mkdir()
        (canonical / "old.json").write_text('{"id":3}', encoding="utf-8")
        instant = "TIMESTAMP '2024-11-03 06:30:00Z'"
        if mode == "static":
            spark.sql(f"INSERT OVERWRITE TABLE {table} PARTITION (k={instant}) SELECT 4")
        else:
            spark.sql(f"SELECT 4 AS id, {instant} AS k").write.mode("overwrite").option(
                "partitionOverwriteMode", "dynamic"
            ).partitionBy("k").json(str(path))
        for offset in ["04", "05"]:
            assert (path / f"k=2024-11-03T01%3A30%3A00-{offset}%3A00" / "row.json").is_file()
        assert spark.read.json(str(canonical)).select("id").collect() == [(4,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.conf.set("spark.sql.session.timeZone", zone)


@pytest.mark.parametrize("file_format", _FORMATS)
@pytest.mark.parametrize("ansi", [True, False])
def test_partition_decimal_format(spark, tmp_path, file_format, ansi):
    option = "spark.sql.ansi.enabled"
    previous = spark.conf.get(option)
    try:
        spark.conf.set(option, str(ansi).lower())
        df = spark.sql("""
            SELECT id, CAST(value AS DECIMAL(10,8)) AS k FROM VALUES
              (1, '0.00000001'), (2, '0'), (3, '-0.00000010'), (4, '0.00000100') AS t(id, value)
        """)
        df.write.partitionBy("k").format(file_format).save(str(tmp_path / "table"))
        names = ["0.00000001", "0.00000000", "-0.00000010"] if ansi else ["1E-8", "0E-8", "-1.0E-7"]
        assert partition_directories(tmp_path / "table") == {f"k={name}" for name in [*names, "0.00000100"]}
    finally:
        spark.conf.set(option, previous)


@pytest.mark.parametrize("file_format", _FORMATS)
def test_partition_with_nul(spark, tmp_path, file_format):
    path = tmp_path / "table"
    df = spark.sql("SELECT 1 AS id, concat('a', chr(0), 'b') AS k")
    with pytest.raises(Exception, match=r"(?is)(nul|invalid|control character|zero byte|%00)"):
        df.write.partitionBy("k").format(file_format).save(str(path))
    assert not partition_directories(path)


@pytest.mark.parametrize("ansi", [True, False])
def test_static_decimal_overwrite(spark, tmp_path, ansi):
    option = "spark.sql.ansi.enabled"
    previous = spark.conf.get(option)
    table = "static_decimal_overwrite"
    path = tmp_path / "table"
    try:
        spark.conf.set(option, str(ansi).lower())
        spark.sql(f"CREATE TABLE {table} (id INT, k DECIMAL(10,8)) USING parquet PARTITIONED BY (k) LOCATION '{path}'")
        spark.sql(f"INSERT INTO {table} SELECT 1, CAST('0.00000001' AS DECIMAL(10,8))")
        spark.sql(f"INSERT OVERWRITE TABLE {table} PARTITION (k=0.00000001) SELECT 2")
        assert partition_directories(path) == {"k=0.00000001" if ansi else "k=1E-8"}
        assert spark.read.parquet(str(path)).select("id").collect() == [(2,)]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.conf.set(option, previous)


@pytest.mark.parametrize("file_format", _FORMATS)
def test_static_timestamp_overwrite_with_writer_time_zone(spark, tmp_path, file_format):
    table = f"static_timestamp_overwrite_{file_format}"
    path = tmp_path / "table"
    option = "spark.sql.session.timeZone"
    previous = spark.conf.get(option)
    try:
        spark.conf.set(option, "UTC")
        spark.sql(
            f"CREATE TABLE {table} (id INT, k TIMESTAMP) USING {file_format} OPTIONS (timeZone 'Asia/Tokyo') "
            f"PARTITIONED BY (k) LOCATION '{path}'"
        )
        spark.sql(f"INSERT INTO {table} VALUES (11, timestamp_micros(0)), (12, timestamp_micros(-32400000000))")  # noqa: S608
        spark.sql(f"INSERT OVERWRITE TABLE {table} PARTITION (k=TIMESTAMP '1970-01-01 00:00:00') SELECT 13")
        assert partition_directories(path) == {f"k=1970-01-01{_SPACE}09%3A00%3A00"}
        df = spark.read.schema("id INT, k TIMESTAMP").format(file_format).load(str(path))
        assert sorted(row.id for row in df.select("id").collect()) == [11, 13]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        spark.conf.set(option, previous)


@pytest.mark.parametrize("base_path", [False, True])
def test_date_partitions_cover_full_epoch_day_range(spark, tmp_path, base_path):
    dates = [("-5877641-06-23", -2147483648), ("+2739877-01-03", 1000000000), ("+5881580-07-11", 2147483647)]
    for value, _ in dates:
        directory = tmp_path / f"k={value}"
        directory.mkdir()
        (directory / "row.json").write_text('{"id":1}', encoding="utf-8")
    options = {"basePath": str(tmp_path)} if base_path else {}
    df = spark.read.options(**options).schema("id INT, k DATE").json(str(tmp_path))
    assert sorted(row.days for row in df.selectExpr("unix_date(k) AS days").collect()) == [days for _, days in dates]


@pytest.mark.parametrize("file_format", _FORMATS)
def test_empty_partition_column_name_on_write(spark, tmp_path, file_format):
    path = tmp_path / "table"
    spark.sql("SELECT 1 AS id, 2 AS ``").write.partitionBy("").format(file_format).save(str(path))
    assert partition_directories(path) == {"=2"}
    with pytest.raises(Exception, match=r"(?i)empty partition column name"):
        spark.read.format(file_format).load(str(path)).collect()
