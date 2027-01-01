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


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers single-pass nested nullability preservation across map_concat, depth > 6 nesting, and linear aggregate folding",
)
def test_nested_nullability_preservation_map_concat_and_deep_nesting(spark):
    # map_concat combining constant-folded maps and dynamic nullable nested maps.
    map_rows = (
        spark.range(2)
        .selectExpr(
            "id",
            "CAST(map_concat(map('a', 1), map('b', CASE WHEN id = 0 THEN 2 END)) AS STRING) AS m1",
            "CAST(map_concat("
            "map('a', named_struct('x', CASE WHEN true THEN 1 ELSE NULL END)), "
            "map('b', named_struct('x', CASE WHEN id = 0 THEN 2 END))"
            ") AS STRING) AS m2",
        )
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in map_rows] == [
        (0, "{a -> 1, b -> 2}", "{a -> {1}, b -> {2}}"),
        (1, "{a -> 1, b -> null}", "{a -> {1}, b -> {null}}"),
    ]

    # 8-level deep constant-folded vs dynamic nested structs (depth > 6).
    const_leaf = "CASE WHEN true THEN 1 ELSE NULL END"
    dyn_leaf = "CASE WHEN id = 0 THEN 1 END"
    const_deep = const_leaf
    dyn_deep = dyn_leaf
    for level in range(8):
        const_deep = f"named_struct('l{level}', {const_deep})"
        dyn_deep = f"named_struct('l{level}', {dyn_deep})"

    deep_rows = (
        spark.range(2)
        .selectExpr(
            "id",
            f"CASE WHEN id = 0 THEN {const_deep} ELSE {dyn_deep} END AS c",
            f"{const_deep} = {dyn_deep} AS eq",
            f"{dyn_deep} IN ({const_deep}) AS in_match",
            f"size(array_intersect(array({const_deep}), array({dyn_deep}))) AS inter_sz",
        )
        .orderBy("id")
        .collect()
    )
    assert deep_rows[0].eq is True
    assert deep_rows[0].in_match is True
    assert deep_rows[0].inter_sz == 1
    assert deep_rows[1].eq is False
    assert deep_rows[1].in_match is False
    assert deep_rows[1].inter_sz == 0

    # INTERSECT, VALUES, Window, IF, and HigherOrderFunction (lambda) with nested nullability preservation.
    intersect_rows = (
        spark.range(1)
        .selectExpr(f"{const_deep} AS s")
        .intersect(spark.range(2).selectExpr(f"{dyn_deep} AS s"))
        .collect()
    )
    assert len(intersect_rows) == 1

    extra_rows = (
        spark.range(2)
        .selectExpr(
            "id",
            "IF(id = 0, named_struct('a', CASE WHEN true THEN 1 ELSE NULL END), named_struct('a', CASE WHEN id = 1 THEN 2 END)).a AS if_a",
            "first_value(named_struct('a', CASE WHEN true THEN 1 ELSE NULL END)) OVER (ORDER BY id).a AS win_a",
            "transform(array(0, 1), x -> IF(x = 0, named_struct('a', CASE WHEN true THEN 1 ELSE NULL END), named_struct('a', CASE WHEN x = 9 THEN 2 END)).a) AS lam_a",
        )
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in extra_rows] == [(0, 1, 1, [1, None]), (1, 2, 1, [1, None])]

    values_rows = spark.sql(
        "SELECT s.a FROM VALUES (named_struct('a', CASE WHEN true THEN 1 ELSE NULL END)), (named_struct('a', CAST(NULL AS INT))) AS t(s)"
    ).collect()
    assert [tuple(r) for r in values_rows] == [(1,), (None,)]

    # Linear aggregate folding still applies on flat plans and coexists with nested aggregates.
    explain_linear = "\n".join(
        r[0] for r in spark.sql("EXPLAIN SELECT SUM(id + 1L), SUM(id + 2L) FROM RANGE(5)").collect()
    )
    assert "count(range.id)" in explain_linear.lower() or "count(" in explain_linear.lower(), explain_linear
    linear_res = spark.sql("SELECT SUM(id + 1L), SUM(id + 2L) FROM RANGE(5)").collect()
    assert [tuple(r) for r in linear_res] == [(15, 20)]

    mixed_agg = spark.sql(
        "SELECT SUM(id + 1L), SUM(id + 2L), "
        "size(collect_list(named_struct('a', CASE WHEN true THEN 1 ELSE NULL END))) "
        "FROM RANGE(3)"
    ).collect()
    assert [tuple(r) for r in mixed_agg] == [(6, 9, 3)]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers Struct<Union> (Sparse/Dense), nullable Struct<RunEndEncoded>, MapArray all-valid null buffer compaction, and Dictionary unreferenced nested nulls",
)
def test_struct_union_ree_map_null_buffer_and_dict_unreferenced_nested_cast(spark, tmp_path):
    from pyspark.sql.types import IntegerType

    # 1. Sparse & Dense Struct<Union> positional rename via UNION (different struct field names).
    sparse_u = pa.UnionArray.from_sparse(
        pa.array([0, 1], type=pa.int8()),
        [
            pa.array([10, None], type=pa.int32()),
            pa.array([None, "hi"], type=pa.string()),
        ],
        field_names=["a", "b"],
    )
    dense_u = pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()),
        pa.array([0, 0], type=pa.int32()),
        [
            pa.array([20, None], type=pa.int32()),
            pa.array(["yo"], type=pa.string()),
        ],
        field_names=["a", "b"],
    )
    s_sparse_l = pa.StructArray.from_arrays(
        [sparse_u],
        fields=[pa.field("u", sparse_u.type, nullable=True)],
        mask=pa.array([False, True], type=pa.bool_()),
    )
    s_sparse_r = pa.StructArray.from_arrays(
        [sparse_u],
        fields=[pa.field("u_renamed", sparse_u.type, nullable=True)],
    )
    s_dense_l = pa.StructArray.from_arrays(
        [dense_u],
        fields=[pa.field("u", dense_u.type, nullable=True)],
        mask=pa.array([False, True], type=pa.bool_()),
    )
    s_dense_r = pa.StructArray.from_arrays(
        [dense_u],
        fields=[pa.field("u_renamed", dense_u.type, nullable=True)],
    )
    u_l_path = tmp_path / "struct_union_l.arrow"
    u_r_path = tmp_path / "struct_union_r.arrow"
    for path, sp, dn in ((u_l_path, s_sparse_l, s_dense_l), (u_r_path, s_sparse_r, s_dense_r)):
        tbl = pa.table({"id": pa.array([0, 1], type=pa.int32()), "sp": sp, "dn": dn})
        with pa.ipc.new_file(str(path), tbl.schema) as writer:
            writer.write_table(tbl)

    u_out_dir = tmp_path / "struct_union_out"
    (
        spark.read.format("arrow")
        .load(str(u_l_path))
        .unionAll(spark.read.format("arrow").load(str(u_r_path)))
        .orderBy("id")
        .coalesce(1)
        .write.format("arrow")
        .save(str(u_out_dir))
    )
    u_files = sorted(u_out_dir.glob("*.arrow"))
    assert len(u_files) >= 1
    u_tables = []
    for f in u_files:
        with pa.ipc.open_file(str(f)) as reader:
            u_tables.append(reader.read_all())
    u_tbl = pa.concat_tables(u_tables)
    assert u_tbl.num_rows == 4
    assert u_tbl.column("sp").null_count == 1
    assert u_tbl.column("dn").null_count == 1

    # 2. Nullable Struct<RunEndEncoded> with hidden NULL run tightened via df.to(...)
    #    and Dictionary<Int32, Struct<a: nullable>> with unreferenced NULL value (values.len() < len).
    ree_col = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2], type=pa.int32()),
        pa.array([42, None], type=pa.int32()),
    )
    struct_ree = pa.StructArray.from_arrays(
        [ree_col],
        fields=[pa.field("r", ree_col.type, nullable=True)],
        mask=pa.array([False, True], type=pa.bool_()),
    )
    dict_struct_vals = pa.StructArray.from_arrays(
        [pa.array([7, None], type=pa.int32())],
        fields=[pa.field("a", pa.int32(), nullable=True)],
    )
    # 3 rows referencing only index 0 (values.len() == 2 < len == 3); index 1 has NULL a.
    dict_unreferenced = pa.DictionaryArray.from_arrays(
        pa.array([0, 0, 0], type=pa.int32()),
        dict_struct_vals,
    )
    sr_path = tmp_path / "struct_ree.arrow"
    sr_tbl = pa.table({"id": pa.array([0, 1], type=pa.int32()), "sr": struct_ree})
    with pa.ipc.new_file(str(sr_path), sr_tbl.schema) as writer:
        writer.write_table(sr_tbl)

    du_path = tmp_path / "dict_unreferenced.arrow"
    du_tbl = pa.table({"id": pa.array([0, 1, 2], type=pa.int32()), "d": dict_unreferenced})
    with pa.ipc.new_file(str(du_path), du_tbl.schema) as writer:
        writer.write_table(du_tbl)

    sr_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("sr", StructType([StructField("r", IntegerType(), False)]), True),
        ]
    )
    assert spark.read.format("arrow").load(str(sr_path)).to(sr_schema).orderBy("id").collect() == [
        Row(id=0, sr=Row(r=42)),
        Row(id=1, sr=None),
    ]
    assert (
        spark.read.format("arrow")
        .load(str(sr_path))
        .selectExpr("id", "CAST(sr AS STRUCT<r: INT>).r AS r", "CAST(sr AS STRUCT<x: INT>).x AS x")
        .orderBy("id")
        .collect()
    ) == [Row(id=0, r=42, x=42), Row(id=1, r=None, x=None)]

    du_schema = StructType(
        [
            StructField("id", IntegerType(), False),
            StructField("d", StructType([StructField("a", IntegerType(), False)]), True),
        ]
    )
    assert spark.read.format("arrow").load(str(du_path)).to(du_schema).orderBy("id").collect() == [
        Row(id=0, d=Row(a=7)),
        Row(id=1, d=Row(a=7)),
        Row(id=2, d=Row(a=7)),
    ]

    # 3. MapArray with explicit all-valid NullBuffer on entries undergoing TRY_CAST overflow compaction.
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    map_ty = pa.map_(
        pa.field("key", pa.timestamp("us", tz=None), nullable=False),
        pa.field("value", pa.int32(), nullable=True),
    )
    ok_us = 1_700_000_000_000_000
    overflow_us = -(2**63)  # overflows when subtracting +05:30 offset in local->UTC shift
    entries_with_valid_nullbuf = pa.StructArray.from_arrays(
        [
            pa.array([ok_us, overflow_us, ok_us + 1_000_000], type=pa.timestamp("us", tz=None)),
            pa.array([10, 20, 30], type=pa.int32()),
        ],
        fields=[map_ty.key_field, map_ty.item_field],
        mask=pa.array([False, False, False], type=pa.bool_()),
    )
    assert entries_with_valid_nullbuf.buffers()[0] is not None
    assert entries_with_valid_nullbuf.null_count == 0
    m_arr = pa.MapArray.from_buffers(
        map_ty,
        3,
        [None, pa.array([0, 1, 2, 3], type=pa.int32()).buffers()[1]],
        children=[entries_with_valid_nullbuf],
    )
    m_path = tmp_path / "map_entries_nullbuf.arrow"
    m_tbl = pa.table({"id": pa.array([0, 1, 2], type=pa.int32()), "m": m_arr})
    with pa.ipc.new_file(str(m_path), m_tbl.schema) as writer:
        writer.write_table(m_tbl)

    try:
        spark.conf.set("spark.sql.session.timeZone", "+05:30")
        m_rows = (
            spark.read.format("arrow")
            .load(str(m_path))
            .selectExpr("id", "TRY_CAST(m AS MAP<TIMESTAMP, INT>) IS NULL AS is_null")
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in m_rows] == [(0, False), (1, True), (2, False)]
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Covers lambda-body nested nullability preservation across HOFs and same-name Dictionary<Struct> coercion with unreferenced invalid entries",
)
def test_lambda_nested_nullability_and_dict_struct_same_name_coercion(spark, tmp_path):
    # 1. Lambda-body nested nullability preservation across HOF shapes (both constant and dynamic inputs).
    hof_rows = (
        spark.range(2)
        .selectExpr(
            "id",
            # filter with folded struct referencing lambda var vs nullable struct
            "filter(array(1, 2), x -> named_struct('a', CASE WHEN true THEN x ELSE NULL END) = named_struct('a', CASE WHEN x = 1 THEN 1 END)) AS f_eq",
            # filter with array_intersect / array_except inside lambda body
            "filter(array(1, 2), x -> size(array_intersect(array(named_struct('a', CASE WHEN true THEN x ELSE NULL END)), array(named_struct('a', CASE WHEN x = 1 THEN 1 END)))) = 1) AS f_inter",
            "filter(array(1, 2), x -> size(array_except(array(named_struct('a', CASE WHEN true THEN x ELSE NULL END)), array(named_struct('a', CASE WHEN x = 1 THEN 1 END)))) = 1) AS f_exc",
            # transform with IF / CASE mixing folded nested struct referencing lambda var and nullable struct
            "transform(array(id, id + 1L), x -> IF(x = 0L, named_struct('a', CASE WHEN true THEN x ELSE NULL END), named_struct('a', CASE WHEN x = 9L THEN 2L END)).a) AS tr_if",
            # transform with array_intersect / array_except over folded structs referencing lambda var
            "transform(array(id, id + 1L), x -> size(array_intersect(array(named_struct('a', CASE WHEN true THEN x ELSE NULL END)), array(named_struct('a', CASE WHEN x = 1L THEN 1L END))))) AS tr_inter",
            "transform(array(id, id + 1L), x -> size(array_except(array(named_struct('a', CASE WHEN true THEN x ELSE NULL END)), array(named_struct('a', CASE WHEN x = 1L THEN 1L END))))) AS tr_exc",
            # transform_values on map with folded nested struct referencing lambda var
            "CAST(transform_values(map('a', id, 'b', id + 1L), (k, v) -> IF(v = 0L, named_struct('x', CASE WHEN true THEN v ELSE NULL END), named_struct('x', CASE WHEN v = 9L THEN 2L END))) AS STRING) AS tv_map",
            # exists / forall with folded nested struct referencing lambda var
            "exists(array(id, id + 1L), x -> named_struct('a', CASE WHEN true THEN x ELSE NULL END) = named_struct('a', CASE WHEN x = 1L THEN 1L END)) AS ex_eq",
            "forall(array(id, id + 1L), x -> named_struct('a', CASE WHEN true THEN x ELSE NULL END) = named_struct('a', CASE WHEN x >= 0L THEN x END)) AS fa_eq",
            # zip_with with folded nested struct referencing both lambda vars
            "zip_with(array(id, id + 1L), array(10L, 20L), (x, y) -> IF(x = 0L, named_struct('s', CASE WHEN true THEN x + y ELSE NULL END), named_struct('s', CASE WHEN y = 99L THEN 0L END)).s) AS zw_if",
            # aggregate (reduce) with folded nested struct accumulator referencing lambda vars
            "aggregate(array(id, id + 1L), named_struct('s', CAST(NULL AS BIGINT)), (acc, x) -> IF(x = 0L, named_struct('s', CASE WHEN true THEN x ELSE NULL END), named_struct('s', CASE WHEN x = 9L THEN 2L END))).s AS agg_s",
            # nested lambdas referencing both outer and inner lambda vars
            "transform(array(id, id + 1L), x -> transform(array(10L, 20L), y -> IF(x = 0L, named_struct('s', CASE WHEN true THEN x + y ELSE NULL END), named_struct('s', CASE WHEN y = 99L THEN 0L END)).s)) AS nested_lam",
            # all-constant HOF still constant-folds cleanly with preserved nullability
            "transform(array(1, 2), x -> named_struct('a', CASE WHEN true THEN x ELSE NULL END).a) AS const_hof",
        )
        .orderBy("id")
        .collect()
    )
    assert [tuple(r) for r in hof_rows] == [
        (
            0,
            [1],
            [1],
            [2],
            [0, None],
            [0, 1],
            [1, 0],
            "{a -> {0}, b -> {null}}",
            True,
            True,
            [10, None],
            None,
            [[10, 20], [None, None]],
            [1, 2],
        ),
        (
            1,
            [1],
            [1],
            [2],
            [None, None],
            [1, 0],
            [0, 1],
            "{a -> {null}, b -> {null}}",
            True,
            True,
            [None, None],
            None,
            [[None, None], [None, None]],
            [1, 2],
        ),
    ]

    # 2. Same-name UNION ALL and array() of Dictionary<Int32, Struct<x: nullable Utf8>>
    #    with an unreferenced invalid dictionary entry ("not_an_int") + Struct<x: Int64>.
    dict_struct_vals = pa.StructArray.from_arrays(
        [pa.array(["42", "not_an_int"], type=pa.string())],
        fields=[pa.field("x", pa.string(), nullable=True)],
    )
    dict_struct = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        dict_struct_vals,
    )
    dict_path = tmp_path / "dict_same_name_unreferenced.arrow"
    dict_tbl = pa.table({"id": pa.array([0, 1], type=pa.int32()), "s": dict_struct})
    with pa.ipc.new_file(str(dict_path), dict_tbl.schema) as writer:
        writer.write_table(dict_tbl)

    left_df = spark.read.format("arrow").load(str(dict_path))
    right_df = spark.range(1).selectExpr("CAST(2 AS INT) AS id", "named_struct('x', CAST(7 AS BIGINT)) AS s")
    union_rows = left_df.unionAll(right_df).orderBy("id").collect()
    assert union_rows == [
        Row(id=0, s=Row(x=42)),
        Row(id=1, s=None),
        Row(id=2, s=Row(x=7)),
    ]

    arr_rows = left_df.selectExpr("id", "array(s, named_struct('x', CAST(7 AS BIGINT))) AS arr").orderBy("id").collect()
    assert arr_rows == [
        Row(id=0, arr=[Row(x=42), Row(x=7)]),
        Row(id=1, arr=[None, Row(x=7)]),
    ]

    # 3. Struct<x: Dictionary<Int32, nullable Utf8>> with an unreferenced invalid entry ("not_an_int")
    #    coerced to Struct<x: Int64> across UNION ALL, array(), and CAST.
    dict_leaf = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int32()),
        pa.array(["42", "not_an_int"], type=pa.string()),
    )
    struct_with_dict_leaf = pa.StructArray.from_arrays(
        [dict_leaf],
        fields=[pa.field("x", dict_leaf.type, nullable=True)],
    )
    dict_leaf_path = tmp_path / "struct_dict_leaf_unreferenced.arrow"
    dict_leaf_tbl = pa.table({"id": pa.array([0, 1], type=pa.int32()), "s": struct_with_dict_leaf})
    with pa.ipc.new_file(str(dict_leaf_path), dict_leaf_tbl.schema) as writer:
        writer.write_table(dict_leaf_tbl)

    leaf_df = spark.read.format("arrow").load(str(dict_leaf_path))
    assert leaf_df.unionAll(right_df).orderBy("id").collect() == [
        Row(id=0, s=Row(x=42)),
        Row(id=1, s=Row(x=None)),
        Row(id=2, s=Row(x=7)),
    ]
    assert leaf_df.selectExpr("id", "array(s, named_struct('x', CAST(7 AS BIGINT))) AS arr").orderBy(
        "id"
    ).collect() == [
        Row(id=0, arr=[Row(x=42), Row(x=7)]),
        Row(id=1, arr=[Row(x=None), Row(x=7)]),
    ]
    assert leaf_df.selectExpr("id", "CAST(s AS STRUCT<x: BIGINT>) AS c").orderBy("id").collect() == [
        Row(id=0, c=Row(x=42)),
        Row(id=1, c=Row(x=None)),
    ]


def test_to_schema_orderby_does_not_hang_on_struct_rename(spark):
    # Regression test: rebase_to_projection_input must not recursively revisit a qualified column
    # inside StructRename(Column(q.#0)) AS q.#0 when sorting after df.to(schema).
    target_schema = StructType(
        [
            StructField("id", LongType(), False),
            StructField(
                "s",
                StructType([StructField("a", LongType(), True), StructField("b", LongType(), True)]),
                True,
            ),
        ]
    )
    df = spark.sql(
        """
        SELECT 2L AS id, named_struct('a', 20L, 'b', 200L) AS s
        UNION ALL
        SELECT 1L AS id, named_struct('a', 10L, 'b', 100L) AS s
        """
    )
    result = df.to(target_schema).orderBy("id").collect()
    assert result == [Row(id=1, s=Row(a=10, b=100)), Row(id=2, s=Row(a=20, b=200))]
    by_struct = df.to(target_schema).orderBy("s").collect()
    assert by_struct == [Row(id=1, s=Row(a=10, b=100)), Row(id=2, s=Row(a=20, b=200))]


def test_mismatched_struct_field_names_rejected_except_structurally_equal_union(spark):
    # Spark rejects mismatched struct field names in VALUES, UNPIVOT, CASE, ARRAY, INTERSECT,
    # EXCEPT, and structurally-unequal UNION, while allowing structurally-equal UNION preserving
    # the left branch's field names.
    for query in [
        "SELECT * FROM VALUES (named_struct('a', 1)), (named_struct('b', 2)) AS t(s)",
        "SELECT * FROM (SELECT named_struct('a', 1) AS s1, named_struct('b', 2) AS s2) UNPIVOT (v FOR k IN (s1, s2))",
        "SELECT CASE WHEN id = 0 THEN named_struct('a', 1) ELSE named_struct('b', 2) END FROM range(2)",
        "SELECT array(named_struct('a', 1), named_struct('b', 2))",
        "SELECT named_struct('a', 1) AS s INTERSECT SELECT named_struct('b', 1) AS s",
        "SELECT named_struct('a', 1) AS s EXCEPT SELECT named_struct('b', 1) AS s",
        "SELECT named_struct('a', 1) AS s UNION ALL SELECT named_struct('b', 2L) AS s",
    ]:
        with pytest.raises(AnalysisException):
            spark.sql(query).collect()

    union_df = spark.sql(
        """
        SELECT 1 AS id, named_struct('a', 10, 'c', 'x') AS s
        UNION ALL
        SELECT 2 AS id, named_struct('b', 20, 'd', 'y') AS s
        """
    ).orderBy("id")
    assert union_df.schema["s"].dataType.fieldNames() == ["a", "c"]
    assert union_df.collect() == [Row(id=1, s=Row(a=10, c="x")), Row(id=2, s=Row(a=20, c="y"))]

    union_distinct_df = spark.sql(
        """
        SELECT named_struct('a', 10) AS s
        UNION
        SELECT named_struct('b', 10) AS s
        """
    )
    assert union_distinct_df.schema["s"].dataType.fieldNames() == ["a"]
    assert union_distinct_df.collect() == [Row(s=Row(a=10))]
