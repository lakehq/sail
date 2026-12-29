# SPDX-License-Identifier: Apache-2.0

import pyarrow as pa
import pyspark.sql.functions as F  # noqa: N812
import pytest
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import Row
from pyspark.sql.types import LongType, StructField, StructType


def test_struct_preserves_lambda_field_name(spark):
    observations = spark.createDataFrame(
        [([(-2.5,), (6.0,)],), ([(8.0,), (16.5,)],)],
        "readings array<struct<temperature:double>>",
    )

    result = observations.select(
        F.exists("readings", lambda reading: F.struct(reading.temperature).temperature < 0).alias("freezing")
    )

    assert result.collect() == [Row(freezing=True), Row(freezing=False)]


@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize(
    ("left_wrapper", "right_wrapper"),
    [("{}", "{}"), ("named_struct('left', {})", "named_struct('right', {})"), ("array({})", "array({})")],
)
def test_struct_comparison_ignores_names_and_nullability(spark, case_sensitive, left_wrapper, right_wrapper):
    previous = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", str(case_sensitive).lower())
        left = left_wrapper.format("named_struct('a', id, 'b', id + 1)")
        right = right_wrapper.format("named_struct('b', id, 'a', CASE WHEN id != 1 THEN id + 1 END)")
        reordered = right_wrapper.format("named_struct('b', id + 1, 'a', id)")
        result = spark.range(3).selectExpr(
            f"{left} = {right} AS eq", f"{left} IN ({right}) AS matched", f"{left} = {reordered} AS reordered"
        )
        assert result.collect() == [Row(eq=value, matched=value, reordered=False) for value in (True, False, True)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)


def test_struct_comparison_preserves_repeated_field_positions(spark):
    rows = spark.range(2).selectExpr(
        "named_struct('x', id, 'x', id + 1) AS a",
        "named_struct('y', id, 'z', CASE WHEN id = 0 THEN id + 1 END) AS b",
    )
    assert rows.selectExpr("a = b", "a IN (b)").collect() == [(True, True), (False, False)]


def test_struct_comparison_preserves_operand_nullability(spark):
    result = spark.range(3).selectExpr(
        "named_struct('a', id) = named_struct('b', id) AS eq",
        "named_struct('a', id) = CASE WHEN id > 0 THEN named_struct('b', id) END AS nullable_eq",
    )
    assert not result.schema["eq"].nullable
    assert result.schema["nullable_eq"].nullable
    assert result.collect() == [(True, None), (True, True), (True, True)]


def test_struct_membership_in_subquery(spark):
    result = spark.sql("""
        SELECT id FROM range(3)
        WHERE named_struct('a', id, 'b', id + 1) IN (
            SELECT named_struct('b', x, 'a', x + 1) FROM range(2) AS r(x)
        ) ORDER BY id
    """)
    assert [row.id for row in result.collect()] == [0, 1]


@pytest.mark.parametrize(
    "comparison",
    [
        "l = r",
        "l IN (r)",
        "l IN (SELECT r FROM structs)",
        "NULL <=> r",
        "NULL IN (r)",
        "NULL IN (SELECT r FROM structs)",
    ],
)
def test_struct_comparison_rejects_nested_map(spark, comparison):
    query = f"""
        WITH structs AS (
            SELECT named_struct('a', map(1, id), 'b', id) AS l,
                   named_struct('b', map(1, id), 'a', id) AS r FROM range(2)
        )
        SELECT {comparison} FROM structs
    """  # noqa: S608
    with pytest.raises(AnalysisException, match=r"(?i)map|order"):
        spark.sql(query).collect()


@pytest.mark.spark(version=">=4.0", reason="Uses VARIANT")
@pytest.mark.parametrize("comparison", ["v = s", "s = v", "v IN (s)", "s IN (SELECT v FROM operands)"])
def test_struct_comparison_rejects_variant_storage(spark, comparison):
    query = f"""
        WITH operands AS (
            SELECT parse_json('1') AS v, named_struct('a', X'00', 'b', X'00') AS s
        )
        SELECT {comparison} FROM operands
    """  # noqa: S608
    with pytest.raises(AnalysisException, match=r"(?i)variant|order"):
        spark.sql(query).collect()


@pytest.mark.parametrize("names", [("x", "x"), ("", ""), ("a", "b")])
@pytest.mark.parametrize("wrapper", ["{}", "named_struct('s', {})", "array({})"])
def test_struct_comparison_coerces_each_position(spark, names, wrapper):
    left = wrapper.format(f"named_struct('{names[0]}', cast(id AS int), '{names[1]}', id + 1)")
    equal = wrapper.format(f"named_struct('{names[0]}', id, '{names[1]}', cast(id + 1 AS int))")
    different = wrapper.format(f"named_struct('{names[0]}', id, '{names[1]}', cast(id + 2 AS int))")
    result = spark.range(3).selectExpr(
        f"{left} = {equal} AS eq", f"{left} IN ({different}) AS mismatch", f"{left} IN ({equal}) AS matched"
    )
    assert result.collect() == [Row(eq=True, mismatch=False, matched=True)] * 3


@pytest.mark.parametrize("case_sensitive", [False, True])
@pytest.mark.parametrize("operator", ["=", "IN"])
@pytest.mark.parametrize(("lower", "upper"), [("x", "X"), ("é", "É")])
def test_struct_comparison_uses_configured_resolver(spark, case_sensitive, operator, lower, upper):
    previous = spark.conf.get("spark.sql.caseSensitive")
    try:
        spark.conf.set("spark.sql.caseSensitive", str(case_sensitive).lower())
        left = f"named_struct('{lower}', cast(id AS int), '{lower}', id + 1)"
        # An Arrow name-based cast could incorrectly read the second field twice.
        right = f"named_struct('{upper}', id, '{lower}', cast(id + 1 AS int))"
        expression = f"{left} {operator} ({right}) AS matched"
        if case_sensitive:
            with pytest.raises(PySparkException, match=r"(?i)(struct|data type)"):
                _ = spark.range(3).selectExpr(expression).schema
        else:
            assert spark.range(3).selectExpr(expression).collect() == [Row(matched=True)] * 3
        with pytest.raises(PySparkException, match=r"(?i)(struct|data type)"):
            _ = (
                spark.range(3)
                .selectExpr(
                    f"named_struct('a', cast(id AS int), 'b', id + 1) {operator} (named_struct('b', id, 'a', id + 1))"
                )
                .schema
            )
    finally:
        spark.conf.set("spark.sql.caseSensitive", previous)


def test_struct_in_finishes_numeric_widening_before_comparison(spark):
    source = spark.range(3).selectExpr(
        "named_struct('x', cast(id + 16777216 AS float), 'x', cast(id + 1 AS int)) AS l",
        "named_struct('x', id + 16777216, 'x', id + 1) AS r",
    )
    assert source.selectExpr("l IN (r) AS matched").collect() == [Row(matched=value) for value in (True, False, True)]


def test_struct_comparison_with_declared_child_nullability(spark):
    left = StructType([StructField("x", LongType(), False), StructField("x", LongType(), False)])
    right = StructType([StructField("a", LongType(), False), StructField("b", LongType(), True)])
    frame = spark.createDataFrame(
        [((1, 2), (1, 2)), ((1, 4), (1, None))], StructType([StructField("l", left), StructField("r", right)])
    )
    assert frame.selectExpr("l = r", "l IN (r)").collect() == [(True, True), (False, False)]


def test_struct_subquery_widens_duplicate_fields_by_position(spark):
    result = spark.sql("""
        SELECT id FROM range(3) WHERE named_struct('x', CAST(id AS INT), 'x', id + 1) IN (
            SELECT named_struct('x', x, 'x', CAST(x + 1 AS INT)) FROM range(2) AS r(x)
        ) ORDER BY id
    """)
    assert [row.id for row in result.collect()] == [0, 1]


@pytest.mark.spark(skip_if_jvm=True, reason="Reads physical Arrow layouts from the Sail IPC source")
@pytest.mark.parametrize(
    ("data_type", "values", "rhs"),
    [
        (pa.large_string(), ["1", "0"], "'1'"),
        (pa.large_binary(), [b"1", b"0"], "X'31'"),
        (pa.binary(1), [b"1", b"0"], "X'31'"),
        (pa.large_list(pa.string()), [["1"], ["0"]], "array('1')"),
        (
            pa.large_list(pa.struct([("x", pa.large_string())])),
            [[{"x": "1"}], [{"x": "0"}]],
            "array(named_struct('y', '1'))",
        ),
    ],
)
def test_struct_comparison_with_arrow_storage_layouts(spark, tmp_path, data_type, values, rhs):
    source = tmp_path / "input.arrow"
    table = pa.table({"id": [0, 1], "v": pa.array(values, type=data_type)})
    with pa.ipc.new_file(str(source), table.schema) as writer:
        writer.write_table(table)
    expressions = ("named_struct('a', v)", f"named_struct('b', {rhs})")
    frame = spark.read.format("arrow").load(str(source)).orderBy("id")
    for left, right in (expressions, expressions[::-1]):
        assert frame.selectExpr(f"{left} = {right}", f"{left} IN ({right})").collect() == [(True, True), (False, False)]


@pytest.mark.spark(skip_if_jvm=True, reason="Reads list views from the Sail IPC source")
@pytest.mark.parametrize("large", [False, True])
def test_struct_comparison_inside_arrow_list_view(spark, tmp_path, large):
    layout = pa.large_list_view if large else pa.list_view
    left = pa.array([[{"a": 1}], [{"a": 0}], None], type=layout(pa.struct([("a", pa.int32())])))
    right = pa.array([[{"b": 1}], [{"b": 1}], None], type=layout(pa.struct([("b", pa.int32())])))
    table = pa.table({"id": [0, 1, 2], "l": left, "r": right})
    source = tmp_path / "list_views.arrow"
    with pa.ipc.new_file(str(source), table.schema) as writer:
        writer.write_table(table)
    frame = spark.read.format("arrow").load(str(source)).orderBy("id")
    assert frame.selectExpr("l = r", "r = l", "named_struct('a', l) <=> named_struct('b', r)").collect() == [
        (True, True, True),
        (False, False, False),
        (None, None, True),
    ]


def test_union_by_name_reorders_nested_struct_fields_with_session_timestamps(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        df1 = spark.sql("SELECT 1 AS id, named_struct('a', 1, 'b', 'hello') AS s")
        df2 = spark.sql("SELECT 2 AS id, named_struct('b', 'world', 'a', 2) AS s")
        for allow_missing in [False, True]:
            rows = df1.unionByName(df2, allowMissingColumns=allow_missing).orderBy("id").collect()
            assert rows == [
                Row(id=1, s=Row(a=1, b="hello")),
                Row(id=2, s=Row(a=2, b="world")),
            ]

        ts_df1 = spark.sql("SELECT 1 AS id, named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 'hello') AS s")
        ts_df2 = spark.sql("SELECT 2 AS id, named_struct('b', 'world', 'a', TIMESTAMP_NTZ '2024-01-15 01:02:03') AS s")
        ts_rows = [
            tuple(r)
            for r in ts_df1.unionByName(ts_df2)
            .selectExpr("id", "typeof(s) AS ty", "CAST(s AS STRING) AS s_str", "unix_seconds(s.a) AS epoch")
            .orderBy("id")
            .collect()
        ]
        assert ts_rows == [
            (1, "struct<a:timestamp,b:string>", "{2024-07-15 12:34:56, hello}", 1721061296),
            (2, "struct<a:timestamp,b:string>", "{2024-01-15 01:02:03, world}", 1705298523),
        ]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail by-name struct coercion for permuted unique-field structs in UNION ALL, CASE WHEN, COALESCE, and ARRAY",
)
def test_by_name_coercion_for_reordered_unique_field_structs(spark):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")

        union_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT branch, s.a AS a, s.b AS b
                FROM (
                    SELECT 1 AS branch, named_struct('a', 1, 'b', 'hello') AS s
                    UNION ALL
                    SELECT 2 AS branch, named_struct('b', 'world', 'a', 2) AS s
                )
                ORDER BY branch
                """
            ).collect()
        ]
        assert union_rows == [(1, 1, "hello"), (2, 2, "world")]

        case_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, s.a AS a, s.b AS b
                FROM (
                    SELECT
                        id,
                        CASE WHEN id = 0
                            THEN named_struct('a', 1, 'b', 'hello')
                            ELSE named_struct('b', 'world', 'a', 2)
                        END AS s
                    FROM VALUES (0), (1) AS t(id)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert case_rows == [(0, 1, "hello"), (1, 2, "world")]

        coal_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, s.a AS a, s.b AS b
                FROM (
                    SELECT
                        id,
                        coalesce(
                            CASE WHEN id = 0 THEN named_struct('a', 1, 'b', 'hello') END,
                            named_struct('b', 'world', 'a', 2)
                        ) AS s
                    FROM VALUES (0), (1) AS t(id)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert coal_rows == [(0, 1, "hello"), (1, 2, "world")]

        arr_row = spark.sql(
            """
            SELECT
                a[0].a AS a0, a[0].b AS b0,
                a[1].a AS a1, a[1].b AS b1
            FROM (
                SELECT array(
                    named_struct('a', 1, 'b', 'hello'),
                    named_struct('b', 'world', 'a', 2)
                ) AS a
            )
            """
        ).first()
        assert (arr_row.a0, arr_row.b0, arr_row.a1, arr_row.b1) == (1, "hello", 2, "world")

        tz_row = spark.sql(
            """
            SELECT
                typeof(u_s) AS u_ty,
                CAST(u_s AS STRING) AS u_str,
                unix_seconds(u_s.a) AS u_epoch,
                typeof(c_s) AS c_ty,
                CAST(c_s AS STRING) AS c_str,
                unix_seconds(c_s.a) AS c_epoch,
                typeof(arr_s) AS arr_ty,
                CAST(arr_s AS STRING) AS arr_str,
                unix_seconds(arr_s[1].a) AS arr_epoch
            FROM (
                SELECT
                    (
                        SELECT s FROM (
                            SELECT 1 AS branch, named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 10) AS s
                            UNION ALL
                            SELECT 2 AS branch, named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-01-15 01:02:03') AS s
                        ) WHERE branch = 2
                    ) AS u_s,
                    CASE WHEN false
                        THEN named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 'hello')
                        ELSE named_struct('b', 'world', 'a', TIMESTAMP_NTZ '2024-01-15 01:02:03')
                    END AS c_s,
                    array(
                        named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 'hello'),
                        named_struct('b', 'world', 'a', TIMESTAMP_NTZ '2024-01-15 01:02:03')
                    ) AS arr_s
            )
            """
        ).first()
        assert (
            tz_row.u_ty,
            tz_row.u_str,
            tz_row.u_epoch,
            tz_row.c_ty,
            tz_row.c_str,
            tz_row.c_epoch,
            tz_row.arr_ty,
            tz_row.arr_str,
            tz_row.arr_epoch,
        ) == (
            "struct<a:timestamp,b:int>",
            "{2024-01-15 01:02:03, 20}",
            1705298523,
            "struct<a:timestamp,b:string>",
            "{2024-01-15 01:02:03, world}",
            1705298523,
            "array<struct<a:timestamp,b:string>>",
            "[{2024-07-15 12:34:56, hello}, {2024-01-15 01:02:03, world}]",
            1705298523,
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_duplicate_field_struct_nullif_and_comparisons(spark):
    row = spark.sql(
        """
        SELECT
            CAST(
                nullif(
                    CAST(named_struct('x', 1, 'y', 2) AS STRUCT<a: INT, a: INT>),
                    CAST(named_struct('x', 1L, 'y', 1) AS STRUCT<a: BIGINT, a: INT>)
                ) AS STRING
            ) AS nullif_diff,
            nullif(
                CAST(named_struct('x', 1, 'y', 2) AS STRUCT<a: INT, a: INT>),
                CAST(named_struct('x', 1L, 'y', 2) AS STRUCT<a: BIGINT, a: INT>)
            ) IS NULL AS nullif_same,
            CAST(named_struct('x', 1, 'y', 2) AS STRUCT<a: INT, a: INT>)
                = CAST(named_struct('x', 1L, 'y', 1) AS STRUCT<a: BIGINT, a: INT>) AS eq_diff,
            CAST(named_struct('x', 1, 'y', 2) AS STRUCT<a: INT, a: INT>)
                IN (CAST(named_struct('x', 1L, 'y', 1) AS STRUCT<a: BIGINT, a: INT>)) AS in_diff,
            CAST(named_struct('x', 1, 'y', 2) AS STRUCT<a: INT, a: INT>)
                BETWEEN CAST(named_struct('x', 1L, 'y', 0) AS STRUCT<a: BIGINT, a: INT>)
                    AND CAST(named_struct('x', 1L, 'y', 1) AS STRUCT<a: BIGINT, a: INT>) AS between_diff
        """
    ).first()
    assert (row.nullif_diff, row.nullif_same, row.eq_diff, row.in_diff, row.between_diff) == (
        "{1, 2}",
        True,
        False,
        False,
        False,
    )


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail by-name struct coercion with nested timestamps, dates, strings, and Parquet UTC structs",
)
def test_reordered_nested_struct_temporal_coercion_and_parquet_timezone(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")

        # 1. 2-level reordered struct unionByName mixing TIMESTAMP and STRING leaf.
        df1 = spark.sql(
            "SELECT 1 AS id, named_struct('x', named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 'hello'), 'y', 1) AS s"
        )
        df2 = spark.sql(
            "SELECT 2 AS id, named_struct('y', 2, 'x', named_struct('b', 'world', 'a', '2024-01-15 01:02:03')) AS s"
        )
        nested_rows = [
            tuple(r)
            for r in df1.unionByName(df2)
            .selectExpr("id", "unix_seconds(s.x.a) AS epoch", "s.x.b AS b", "s.y AS y")
            .orderBy("id")
            .collect()
        ]
        assert nested_rows == [
            (1, 1721061296, "hello", 1),
            (2, 1705298523, "world", 2),
        ]

        # 2. CASE WHEN mixing STRUCT<a: TIMESTAMP, b: INT> with STRUCT<b: BIGINT, a: DATE>.
        case_date_rows = [
            tuple(r)
            for r in spark.sql(
                """
                SELECT id, typeof(s) AS ty, CAST(s.a AS STRING) AS a_str, s.b AS b
                FROM (
                    SELECT
                        id,
                        CASE WHEN id = 0
                            THEN named_struct('a', TIMESTAMP '2024-07-15 12:34:56', 'b', 1)
                            ELSE named_struct('b', 2L, 'a', DATE '2024-01-15')
                        END AS s
                    FROM VALUES (0), (1) AS t(id)
                )
                ORDER BY id
                """
            ).collect()
        ]
        assert case_date_rows == [
            (0, "struct<b:bigint,a:timestamp_ntz>", "2024-07-15 16:34:56", 1),
            (1, "struct<b:bigint,a:timestamp_ntz>", "2024-01-15 00:00:00", 2),
        ]

        # 3. Parquet UTC struct combined with reordered TIMESTAMP_NTZ struct under non-UTC session timezones.
        pq_dir = tmp_path / "pq_utc_struct"
        spark.sql("SET TIME ZONE 'UTC'").collect()
        spark.sql("SELECT 1 AS id, named_struct('a', TIMESTAMP '2024-07-15 16:34:56', 'b', 10) AS s").write.parquet(
            str(pq_dir)
        )
        for zone in ["America/New_York", "SystemV/EST5EDT"]:
            spark.sql(f"SET TIME ZONE '{zone}'").collect()
            pq_df = spark.read.parquet(str(pq_dir))
            ntz_df = spark.sql("SELECT 2 AS id, named_struct('b', 20, 'a', TIMESTAMP_NTZ '2024-01-15 01:02:03') AS s")
            ubn_rows = [
                tuple(r)
                for r in pq_df.unionByName(ntz_df)
                .selectExpr("id", "CAST(s AS STRING) AS s_str", "unix_seconds(s.a) AS epoch")
                .orderBy("id")
                .collect()
            ]
            assert ubn_rows == [
                (1, "{2024-07-15 12:34:56, 10}", 1721061296),
                (2, "{2024-01-15 01:02:03, 20}", 1705298523),
            ], zone
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
