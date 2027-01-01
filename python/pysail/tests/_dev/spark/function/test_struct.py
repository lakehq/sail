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


def test_union_by_name_reorders_nested_struct_fields(spark):
    df1 = spark.sql("SELECT 1 AS id, named_struct('a', 1, 'b', 'hello') AS s")
    df2 = spark.sql("SELECT 2 AS id, named_struct('b', 'world', 'a', 2) AS s")
    for allow_missing in [False, True]:
        rows = df1.unionByName(df2, allowMissingColumns=allow_missing).orderBy("id").collect()
        assert rows == [
            Row(id=1, s=Row(a=1, b="hello")),
            Row(id=2, s=Row(a=2, b="world")),
        ]

    nested1 = spark.sql("SELECT 1 AS id, named_struct('x', named_struct('a', 1, 'b', 'hello'), 'y', 10) AS s")
    nested2 = spark.sql("SELECT 2 AS id, named_struct('y', 20L, 'x', named_struct('b', 'world', 'a', 2L)) AS s")
    for allow_missing in [False, True]:
        nested_rows = nested1.unionByName(nested2, allowMissingColumns=allow_missing).orderBy("id").collect()
        assert nested_rows == [
            Row(id=1, s=Row(x=Row(a=1, b="hello"), y=10)),
            Row(id=2, s=Row(x=Row(a=2, b="world"), y=20)),
        ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail by-name struct coercion for permuted unique-field structs in UNION ALL, CASE WHEN, COALESCE, and ARRAY",
)
def test_by_name_coercion_for_reordered_unique_field_structs(spark):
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


@pytest.mark.spark(skip_if_jvm=True, reason="Reads Arrow IPC Map with ('keys', 'values') entry fields")
def test_arrow_ipc_map_keys_values_entry_struct_session_cast(spark, tmp_path):
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    arrow_rs_map_ty = pa.map_(
        pa.field("keys", pa.int32(), nullable=False),
        pa.field("values", pa.timestamp("us", tz=None), nullable=True),
    )
    overlap_us = 1_730_597_400_000_000  # 2024-11-03 01:30:00 (America/New_York fall-back overlap)
    beyond_chrono_us = 9_000_000_000_000_000_000
    m_arr = pa.MapArray.from_buffers(
        arrow_rs_map_ty,
        2,
        [None, pa.array([0, 1, 2], pa.int32()).buffers()[1]],
        children=[
            pa.StructArray.from_arrays(
                [
                    pa.array([1, 2], pa.int32()),
                    pa.array([overlap_us, beyond_chrono_us], pa.timestamp("us", tz=None)),
                ],
                fields=[arrow_rs_map_ty.key_field, arrow_rs_map_ty.item_field],
            )
        ],
    )
    ipc_path = tmp_path / "arrow_rs_map.arrow"
    tbl = pa.table({"id": pa.array([1, 2], pa.int32()), "m": m_arr})
    with pa.OSFile(str(ipc_path), "wb") as sink, pa.ipc.new_file(sink, tbl.schema) as writer:
        writer.write_table(tbl)

    try:
        df = spark.read.format("arrow").load(str(ipc_path))
        spark.sql("SET TIME ZONE 'America/New_York'").collect()
        r_ovl = df.where("id = 1").selectExpr("unix_micros(CAST(m AS MAP<INT, TIMESTAMP>)[1]) AS um").collect()[0][0]
        assert r_ovl == 1_730_611_800_000_000

        spark.sql("SET TIME ZONE '+05:30'").collect()
        r_wide = df.where("id = 2").selectExpr("unix_micros(CAST(m AS MAP<INT, TIMESTAMP>)[2]) AS um").collect()[0][0]
        assert r_wide == beyond_chrono_us - 19_800_000_000
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail SQL INSERT rejecting mismatched nested struct arities inside ARRAY/MAP and STRUCT -> INT",
)
def test_insert_rejects_mismatched_nested_struct_arity_and_incompatible_struct_cast(spark):
    try:
        spark.sql("CREATE TABLE t_ins_top_struct (id INT, s STRUCT<a: INT, b: BIGINT>) USING parquet")
        spark.sql("CREATE TABLE t_ins_nested_struct (id INT, arr ARRAY<STRUCT<a: INT, b: BIGINT>>) USING parquet")

        spark.sql("INSERT OVERWRITE t_ins_nested_struct SELECT 1, array(named_struct('b', 20, 'a', 10))")
        assert spark.sql("SELECT id, arr[0].a, arr[0].b FROM t_ins_nested_struct").collect() == [Row(id=1, a=10, b=20)]

        spark.sql("INSERT OVERWRITE t_ins_nested_struct SELECT 2, array(named_struct('x', 10, 'y', 20))")
        assert spark.sql("SELECT id, arr[0].a, arr[0].b FROM t_ins_nested_struct").collect() == [Row(id=2, a=10, b=20)]

        for bad_sql in [
            "INSERT OVERWRITE t_ins_top_struct SELECT named_struct('a', 1), named_struct('a', 10, 'b', 20L)",
            "INSERT OVERWRITE t_ins_nested_struct SELECT 3, array(named_struct('a', 10))",
            "INSERT OVERWRITE t_ins_nested_struct SELECT 4, array(named_struct('a', 10, 'b', 20L, 'c', 30))",
        ]:
            with pytest.raises(Exception, match="Cannot automatically convert"):
                spark.sql(bad_sql)
    finally:
        spark.sql("DROP TABLE IF EXISTS t_ins_top_struct")
        spark.sql("DROP TABLE IF EXISTS t_ins_nested_struct")


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Asserts Sail DataFusion physical EXPLAIN plan for multi-level Parquet nested leaf pruning, predicate pushdown, and spark_concat flattening",
)
def test_parquet_nested_struct_pruning_pushdown_and_concat_flattening(spark, tmp_path):
    pq_dir = tmp_path / "nested_pruning_pq"
    spark.sql(
        """
        SELECT
            named_struct('sub', named_struct('leaf', id * 100 + 42, 'b', id * 10)) AS s
        FROM RANGE(3)
        """
    ).write.parquet(str(pq_dir))
    spark.read.parquet(str(pq_dir)).createOrReplaceTempView("v_nested_pq_prune")

    query = "SELECT s.sub.leaf FROM v_nested_pq_prune WHERE s.sub.b = 10"
    assert [tuple(r) for r in spark.sql(query).collect()] == [(142,)]

    explain_pq = "\n".join(r[0] for r in spark.sql(f"EXPLAIN {query}").collect())
    assert "spark_struct_rename" not in explain_pq, explain_pq
    assert "get_field(s@0, sub, leaf)" in explain_pq, explain_pq
    assert "predicate=get_field(s@0, sub, b) = 10" in explain_pq, explain_pq

    concat_query = "SELECT concat(concat(array(CASE WHEN id = 0 THEN 1 END), array(1)), array(2)) FROM RANGE(2)"
    assert [r[0] for r in spark.sql(concat_query).collect()] == [[1, 1, 2], [None, 1, 2]]
    explain_concat = "\n".join(r[0] for r in spark.sql(f"EXPLAIN {concat_query}").collect())
    physical_section = explain_concat.split("physical_plan")[-1]
    assert physical_section.count("spark_concat(") == 1, explain_concat


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Sail StructRename null-key hidden children compaction on Arrow Dictionary<Int32, Struct>",
)
def test_dictionary_struct_null_key_hidden_children_cast(spark, tmp_path):
    from pyspark.sql.types import IntegerType

    dict_struct_vals = pa.StructArray.from_arrays(
        [pa.array([42, None], type=pa.int32())],
        fields=[pa.field("a", pa.int32(), nullable=True)],
    )
    dict_tighten = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        dict_struct_vals,
    )

    dup_vals = pa.StructArray.from_arrays(
        [
            pa.array(["42", "bad"], type=pa.string()),
            pa.array(["7", "bad"], type=pa.string()),
        ],
        fields=[
            pa.field("a", pa.string(), nullable=False),
            pa.field("b", pa.string(), nullable=False),
        ],
    )
    dup_dict = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        dup_vals,
    )
    arr_dup = pa.ListArray.from_arrays([0, 2, 2], dup_dict)

    ipc_path = tmp_path / "dict_struct_hidden.arrow"
    tbl = pa.table(
        {
            "id": pa.array([0, 1], type=pa.int32()),
            "d": dict_tighten,
            "arr_dup": arr_dup,
        }
    )
    with pa.ipc.new_file(str(ipc_path), tbl.schema) as writer:
        writer.write_table(tbl)

    df = spark.read.format("arrow").load(str(ipc_path))
    tight_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("d", StructType([StructField("a", IntegerType(), False)]), True),
        ]
    )
    tight_rows = df.select("id", "d").to(tight_schema).orderBy("id").collect()
    assert tight_rows == [Row(id=0, d=Row(a=42)), Row(id=1, d=None)]

    dup_rows = (
        df.selectExpr("id", "CAST(CAST(arr_dup AS ARRAY<STRUCT<a: INT, a: INT>>) AS STRING) AS s")
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in dup_rows] == [(0, "[{42, 7}, null]"), (1, "[]")]
