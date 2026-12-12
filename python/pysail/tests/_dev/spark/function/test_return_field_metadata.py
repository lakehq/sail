# SPDX-License-Identifier: Apache-2.0

"""Two-tier metadata rules across scalar UDFs, UDAFs, UDWFs, and HOFs.

1. Column/catalog metadata (e.g. ``comment`` / custom Spark metadata) is stripped on
   every UDF, UDAF, UDWF, and HOF output.
2. Untouched struct child field metadata is preserved across ``struct``, ``withField``,
   ``dropFields``, and type-preserving expressions over structs; replacing a struct field
   drops stale old-field metadata and adopts the replacement expression's metadata.
3. Sail logical-type metadata (Variant, GeoArrow WKB, qualified Spark intervals) is
   preserved across type-preserving expressions and widened/dropped where Spark requires.
"""

import pyarrow as pa
import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql import types as T  # noqa: N812

from pysail.testing.spark.utils.common import is_jvm_spark, pyspark_version

WKB_POINT_1_2 = bytes.fromhex("0101000000000000000000F03F0000000000000040")
WKB_POINT_3_4 = bytes.fromhex("010100000000000000000008400000000000001040")
COL_META = {"comment": "secret", "custom": "v"}


def _is_marked_variant_arrow_field(field: pa.Field) -> bool:
    if not pa.types.is_struct(field.type):
        return False
    meta_field = field.type.field("metadata")
    return meta_field.metadata is not None and meta_field.metadata.get(b"variant") == b"true"


@pytest.fixture
def meta_df(spark):
    schema = T.StructType(
        [
            T.StructField("id", T.LongType(), False, metadata=COL_META),
            T.StructField("a", T.LongType(), True, metadata=COL_META),
            T.StructField("b", T.LongType(), True, metadata={"comment": "other"}),
            T.StructField("s", T.StringType(), True, metadata=COL_META),
            T.StructField("arr", T.ArrayType(T.LongType(), True), True, metadata=COL_META),
            T.StructField("arr_s", T.ArrayType(T.StringType(), True), True, metadata=COL_META),
            T.StructField("mp", T.MapType(T.StringType(), T.LongType(), True), True, metadata=COL_META),
        ]
    )
    return spark.createDataFrame(
        [
            (1, -10, 2, "abc", [1, None, 3], ["x", "y"], {"k": 10}),
            (2, 20, 4, "def", [2, 4], ["z"], {"k": 20}),
        ],
        schema,
    )


# ---------------------------------------------------------------------------
# Tier 1: Column metadata stripped on UDF / UDAF / UDWF / HOF outputs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("expr", "name"),
    [
        (lambda: F.shuffle("arr"), "shuffle"),
        (lambda: F.reverse("s"), "reverse_str"),
        (lambda: F.reverse("arr"), "reverse_arr"),
        (lambda: F.abs("a"), "abs"),
        (lambda: -F.col("a"), "unary_minus"),
        (lambda: F.array_compact("arr"), "array_compact"),
        (lambda: F.array_min("arr"), "array_min"),
        (lambda: F.array_max("arr"), "array_max"),
        (lambda: F.concat("s", "s"), "concat_str"),
        (lambda: F.concat("arr", "arr"), "concat_arr"),
        (lambda: F.coalesce("a"), "coalesce_1arg"),
        (lambda: F.coalesce("a", "b"), "coalesce"),
        (lambda: F.element_at("arr", 1), "element_at_arr"),
        (lambda: F.element_at("mp", F.lit("k")), "element_at_map"),
        (lambda: F.array_intersect("arr", "arr"), "array_intersect"),
        (lambda: F.arrays_zip("arr", "arr_s"), "arrays_zip"),
        (lambda: F.map_entries("mp"), "map_entries"),
        (lambda: F.expr("transform(arr, x -> x)"), "hof_transform"),
        (lambda: F.expr("filter(arr, x -> x IS NOT NULL)"), "hof_filter"),
        (lambda: F.expr("aggregate(arr, CAST(0 AS BIGINT), (acc, x) -> acc + coalesce(x, 0))"), "hof_aggregate"),
        (lambda: F.expr("zip_with(arr, arr, (x, y) -> x + y)"), "hof_zip_with"),
        (lambda: F.expr("transform_keys(mp, (k, v) -> k)"), "hof_transform_keys"),
        (lambda: F.expr("transform_values(mp, (k, v) -> v)"), "hof_transform_values"),
        (lambda: F.expr("map_zip_with(mp, mp, (k, v1, v2) -> v1 + v2)"), "hof_map_zip_with"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_scalar_and_hof_outputs_strip_column_metadata(meta_df, expr, name):
    out = meta_df.select(expr().alias(name))
    assert out.schema[name].metadata == {}


def test_arrays_zip_strips_column_metadata_from_struct_children(meta_df):
    out = meta_df.select(F.arrays_zip("arr", "arr_s").alias("z"))
    assert out.schema["z"].metadata == {}
    elem_struct = out.schema["z"].dataType.elementType
    assert isinstance(elem_struct, T.StructType)
    assert all(f.metadata == {} for f in elem_struct.fields)


def test_array_struct_field_and_scalar_subquery_strip_column_metadata(spark, meta_df):
    out_arr = meta_df.select(F.array(F.struct(F.col("a"))).alias("items")).selectExpr("items.a AS extracted")
    assert out_arr.schema["extracted"].metadata == {}

    meta_df.createOrReplaceTempView("meta_subquery_src")
    try:
        out_sub = spark.sql(
            "SELECT o.id, (SELECT i.a FROM meta_subquery_src i WHERE i.id = o.id) AS sub FROM meta_subquery_src o"
        )
        assert out_sub.schema["sub"].metadata == {}
        assert [r["sub"] for r in out_sub.orderBy("id").collect()] == [-10, 20]
    finally:
        spark.catalog.dropTempView("meta_subquery_src")


@pytest.mark.parametrize(
    ("expr", "name"),
    [
        (lambda: F.first("a"), "first"),
        (lambda: F.last("a"), "last"),
        (lambda: F.min("a"), "min"),
        (lambda: F.max("a"), "max"),
        (lambda: F.mode("a"), "mode"),
        (lambda: F.max_by("a", "id"), "max_by"),
        (lambda: F.min_by("a", "id"), "min_by"),
        (lambda: F.collect_list("a"), "collect_list"),
        (lambda: F.collect_set("a"), "collect_set"),
        (lambda: F.expr("histogram_numeric(a, 2)"), "histogram_numeric"),
    ],
    ids=lambda x: x if isinstance(x, str) else None,
)
def test_udaf_outputs_strip_column_metadata(meta_df, expr, name):
    out = meta_df.select(expr().alias(name))
    assert out.schema[name].metadata == {}


def test_udwf_first_last_value_strip_column_metadata(meta_df):
    w = Window.orderBy("id")
    out = meta_df.select(
        F.first_value("a").over(w).alias("fv"),
        F.last_value("a").over(w).alias("lv"),
    )
    assert out.schema["fv"].metadata == {}
    assert out.schema["lv"].metadata == {}


# ---------------------------------------------------------------------------
# Tier 1b: Untouched struct child metadata preserved; replaced field adopts new metadata
# ---------------------------------------------------------------------------


def test_struct_with_field_and_drop_fields_metadata_rules(spark):
    schema = T.StructType(
        [
            T.StructField("a", T.IntegerType(), False, metadata={"comment": "meta_a", "k": "1"}),
            T.StructField("b", T.IntegerType(), True, metadata={"comment": "meta_b"}),
            T.StructField("c", T.IntegerType(), False, metadata={"comment": "fresh_c"}),
        ]
    )
    df = spark.createDataFrame([(1, 2, 3)], schema)

    # struct(): top-level is {}, column children keep metadata, computed expression child drops it
    created = df.select(F.struct(F.col("a"), F.col("b"), F.abs("c").alias("abs_c")).alias("s"))
    assert created.schema["s"].metadata == {}
    s_type = created.schema["s"].dataType
    assert s_type["a"].metadata == {"comment": "meta_a", "k": "1"}
    assert s_type["b"].metadata == {"comment": "meta_b"}
    assert s_type["abs_c"].metadata == {}

    # withField replacing with a literal drops old stale metadata while untouched sibling keeps metadata
    replaced_lit = created.withMetadata("s", {"comment": "outer"}).select(
        F.col("s").withField("b", F.lit(99)).alias("s_lit"),
    )
    assert replaced_lit.schema["s_lit"].metadata == {}
    assert replaced_lit.schema["s_lit"].dataType["a"].metadata == {"comment": "meta_a", "k": "1"}
    assert replaced_lit.schema["s_lit"].dataType["b"].metadata == {}

    # withField replacing with another metadata-bearing column drops stale old metadata and takes new
    with_outer = df.select(
        F.struct(F.col("a"), F.col("b")).alias("s", metadata={"comment": "outer"}),
        F.col("c"),
    )
    replaced_with_col = with_outer.select(F.col("s").withField("b", F.col("c")).alias("s2"))
    assert replaced_with_col.schema["s2"].metadata == {}
    assert replaced_with_col.schema["s2"].dataType["a"].metadata == {"comment": "meta_a", "k": "1"}
    assert replaced_with_col.schema["s2"].dataType["b"].metadata == {"comment": "fresh_c"}

    # dropFields: top-level metadata is stripped, untouched sibling keeps metadata
    dropped = with_outer.select(F.col("s").dropFields("b").alias("s3"))
    assert dropped.schema["s3"].metadata == {}
    assert dropped.schema["s3"].dataType.fieldNames() == ["a"]
    assert dropped.schema["s3"].dataType["a"].metadata == {"comment": "meta_a", "k": "1"}


def test_type_preserving_udaf_and_udwf_keep_nested_struct_child_metadata(spark):
    inner_schema = T.StructType(
        [
            T.StructField("x", T.IntegerType(), False, metadata={"comment": "nested_x"}),
        ]
    )
    schema = T.StructType(
        [
            T.StructField("id", T.IntegerType(), False),
            T.StructField("s", inner_schema, False, metadata={"comment": "outer_s"}),
        ]
    )
    df = spark.createDataFrame([(1, (10,)), (2, (20,))], schema)
    w = Window.orderBy("id")

    out_agg = df.select(
        F.first("s").alias("f"),
        F.last("s").alias("l"),
        F.min("s").alias("mn"),
        F.max("s").alias("mx"),
    )
    for col_name in ("f", "l", "mn", "mx"):
        assert out_agg.schema[col_name].metadata == {}
        assert out_agg.schema[col_name].dataType["x"].metadata == {"comment": "nested_x"}

    out_win = df.select(F.first_value("s").over(w).alias("fv"))
    assert out_win.schema["fv"].metadata == {}
    assert out_win.schema["fv"].dataType["x"].metadata == {"comment": "nested_x"}


# ---------------------------------------------------------------------------
# Tier 2a: Sail Variant logical-type metadata preserved
# ---------------------------------------------------------------------------


@pytest.mark.spark(version=">=4.0", reason="Uses Variant type")
@pytest.mark.skipif(pyspark_version() < (4, 0), reason="VariantType requires PySpark 4.0+")
def test_variant_logical_type_preserved_across_udfs_udafs_udwfs_and_hofs(spark):
    df = spark.sql(
        """
        WITH src AS (
          SELECT
            id,
            parse_json(j) AS v,
            to_variant_object(named_struct('k', id)) AS vo,
            CAST(id AS VARIANT) AS vc,
            j
          FROM VALUES (1, '{"a": 1}'), (2, '{"a": 2}') AS t(id, j)
        )
        SELECT
          coalesce(v, vo) AS c_v,
          array(v, vc) AS arr_v,
          array_compact(array(v, CAST(NULL AS VARIANT))) AS compact_v,
          shuffle(array(v, vo)) AS shuffle_v,
          reverse(array(v, vo)) AS reverse_v,
          transform(array(j), x -> parse_json(x)) AS hof_transform_v,
          aggregate(array(1, 2), parse_json('0'), (acc, x) -> parse_json(CAST(x AS STRING))) AS hof_agg_v,
          first_value(v) OVER (ORDER BY id) AS win_fv_v
        FROM src
        ORDER BY id
        """
    )

    assert df.schema["c_v"].dataType == T.VariantType()
    assert df.schema["arr_v"].dataType == T.ArrayType(T.VariantType(), containsNull=False)
    assert df.schema["compact_v"].dataType == T.ArrayType(T.VariantType(), containsNull=False)
    assert df.schema["shuffle_v"].dataType == T.ArrayType(T.VariantType(), containsNull=False)
    assert df.schema["reverse_v"].dataType == T.ArrayType(T.VariantType(), containsNull=False)
    assert df.schema["hof_transform_v"].dataType == T.ArrayType(T.VariantType(), containsNull=False)
    assert df.schema["hof_agg_v"].dataType == T.VariantType()
    assert df.schema["win_fv_v"].dataType == T.VariantType()

    # Aggregates over Variant (collect_list exercises coalesce_to_empty_array!)
    agg = spark.sql(
        """
        WITH src AS (
          SELECT id, parse_json(j) AS v
          FROM VALUES (1, '{"a": 1}'), (2, '{"a": 2}') AS t(id, j)
        )
        SELECT
          first(v) AS f_v,
          last(v) AS l_v,
          collect_list(v) AS cl_v
        FROM src
        """
    )
    assert agg.schema["f_v"].dataType == T.VariantType()
    assert agg.schema["l_v"].dataType == T.VariantType()
    assert isinstance(agg.schema["cl_v"].dataType, T.ArrayType)
    assert agg.schema["cl_v"].dataType.elementType == T.VariantType()

    # withField replacing a plain field with a Variant field preserves Variant metadata
    wf = spark.sql("""SELECT named_struct('x', 1, 'y', 'old') AS s, parse_json('{"k": 1}') AS v""").select(
        F.col("s").withField("y", F.col("v")).alias("s2")
    )
    assert wf.schema["s2"].dataType["y"].dataType == T.VariantType()

    # Check raw Arrow Variant inner marker (`"variant": "true"`) on Sail
    if not is_jvm_spark():
        arrow_table = df.toArrow()
        for col_name in ("c_v", "hof_agg_v", "win_fv_v"):
            assert _is_marked_variant_arrow_field(arrow_table.schema.field(col_name))
        for arr_col in ("arr_v", "compact_v", "shuffle_v", "reverse_v", "hof_transform_v"):
            elem_field = arrow_table.schema.field(arr_col).type.value_field
            assert _is_marked_variant_arrow_field(elem_field)
        agg_arrow = agg.toArrow()
        assert _is_marked_variant_arrow_field(agg_arrow.schema.field("f_v"))
        assert _is_marked_variant_arrow_field(agg_arrow.schema.field("cl_v").type.value_field)


# ---------------------------------------------------------------------------
# Tier 2b: Sail GeoArrow WKB logical-type metadata preserved & stripped by st_asbinary
# ---------------------------------------------------------------------------


@pytest.mark.spark(version=">=4.1", reason="Uses ST_GeomFromWKB / ST_GeogFromWKB / ST_AsBinary")
@pytest.mark.skipif(pyspark_version() < (4, 1), reason="GeometryType and GeographyType require PySpark 4.1+")
def test_geoarrow_logical_type_preserved_and_stripped_by_st_asbinary(spark):
    df = spark.createDataFrame(
        [(1, WKB_POINT_1_2), (2, WKB_POINT_3_4)],
        T.StructType(
            [
                T.StructField("id", T.IntegerType(), False),
                T.StructField("wkb", T.BinaryType(), False, metadata=COL_META),
            ]
        ),
    )
    geo = df.selectExpr(
        "id",
        "st_geomfromwkb(wkb) AS geom",
        "st_geogfromwkb(wkb) AS geog",
    )
    assert geo.schema["geom"].dataType == T.GeometryType(0)
    assert geo.schema["geom"].metadata == {}
    assert geo.schema["geog"].dataType == T.GeographyType(4326)
    assert geo.schema["geog"].metadata == {}

    # Preserve through coalesce, window first_value, array, array_compact, withField; strip via st_asbinary
    w = Window.orderBy("id")
    derived = geo.select(
        F.coalesce("geom", "geom").alias("c_geom"),
        F.coalesce("geog", "geog").alias("c_geog"),
        F.first_value("geom").over(w).alias("fv_geom"),
        F.array_compact(F.array("geom")).alias("ac_geom"),
        F.struct(F.lit(1).alias("k")).withField("g", F.col("geom")).alias("wf_geom"),
        F.expr("st_asbinary(geom)").alias("raw_geom"),
        F.expr("st_asbinary(geog)").alias("raw_geog"),
    )
    assert derived.schema["c_geom"].dataType == T.GeometryType(0)
    assert derived.schema["c_geog"].dataType == T.GeographyType(4326)
    assert derived.schema["fv_geom"].dataType == T.GeometryType(0)
    assert derived.schema["ac_geom"].dataType == T.ArrayType(T.GeometryType(0), containsNull=False)
    assert derived.schema["wf_geom"].dataType["g"].dataType == T.GeometryType(0)
    assert derived.schema["raw_geom"].dataType == T.BinaryType()
    assert derived.schema["raw_geog"].dataType == T.BinaryType()

    # Preserve through aggregates (first, last, collect_list)
    agg = geo.select(
        F.first("geom").alias("f_geom"),
        F.last("geog").alias("l_geog"),
        F.collect_list("geom").alias("cl_geom"),
    )
    assert agg.schema["f_geom"].dataType == T.GeometryType(0)
    assert agg.schema["l_geog"].dataType == T.GeographyType(4326)
    assert isinstance(agg.schema["cl_geom"].dataType, T.ArrayType)
    assert agg.schema["cl_geom"].dataType.elementType == T.GeometryType(0)

    # Verify row execution by converting geometry/geography columns via st_asbinary
    # (PySpark 4.3 Connect does not support casting binary GeoArrow directly via toArrow()).
    exec_rows = derived.selectExpr(
        "st_asbinary(c_geom) AS c_geom_b",
        "st_asbinary(c_geog) AS c_geog_b",
        "st_asbinary(fv_geom) AS fv_geom_b",
        "st_asbinary(ac_geom[0]) AS ac_geom_b",
        "st_asbinary(wf_geom.g) AS wf_geom_b",
        "raw_geom",
        "raw_geog",
    ).collect()
    expected_wkbs = sorted([WKB_POINT_1_2, WKB_POINT_3_4])
    assert sorted(r["c_geom_b"] for r in exec_rows) == expected_wkbs
    assert sorted(r["c_geog_b"] for r in exec_rows) == expected_wkbs
    assert [r["fv_geom_b"] for r in exec_rows] == [WKB_POINT_1_2, WKB_POINT_1_2]
    assert sorted(r["ac_geom_b"] for r in exec_rows) == expected_wkbs
    assert sorted(r["wf_geom_b"] for r in exec_rows) == expected_wkbs
    assert sorted(r["raw_geom"] for r in exec_rows) == expected_wkbs
    assert sorted(r["raw_geog"] for r in exec_rows) == expected_wkbs

    agg_rows = agg.selectExpr(
        "st_asbinary(f_geom) AS f_geom_b",
        "st_asbinary(l_geog) AS l_geog_b",
        "size(cl_geom) AS cl_len",
    ).collect()
    assert len(agg_rows) == 1
    assert agg_rows[0]["f_geom_b"] in {WKB_POINT_1_2, WKB_POINT_3_4}
    assert agg_rows[0]["l_geog_b"] in {WKB_POINT_1_2, WKB_POINT_3_4}
    assert agg_rows[0]["cl_len"] == 2


# ---------------------------------------------------------------------------
# Tier 2c: Qualified Spark interval metadata preserved vs widened to full range
# ---------------------------------------------------------------------------


def test_qualified_intervals_preserved_through_udfs_udafs_udwfs_and_hofs(spark):
    scalar = spark.sql(
        """
        WITH src AS (
          SELECT
            id,
            INTERVAL '2' YEAR AS ym,
            INTERVAL '1' MONTH AS ym_m,
            INTERVAL '1:30' HOUR TO MINUTE AS dt
          FROM VALUES (1), (2) AS t(id)
        )
        SELECT
          abs(ym) AS abs_ym,
          -ym AS neg_ym,
          abs(dt) AS abs_dt,
          -dt AS neg_dt,
          try_add(ym, ym) AS add_ym_same,
          try_add(ym, ym_m) AS add_ym_wide,
          try_subtract(ym, ym) AS sub_ym_same,
          coalesce(ym, ym) AS coal_ym,
          coalesce(array(ym), array(ym)) AS coal_arr_same,
          coalesce(array(ym), array(ym_m)) AS coal_arr_wide,
          concat(array(ym), array(ym)) AS concat_same,
          concat(array(ym), array(ym_m)) AS concat_wide,
          array_intersect(array(ym), array(ym)) AS inter_ym,
          array_compact(array(ym, CAST(NULL AS INTERVAL YEAR))) AS compact_ym,
          array_min(array(ym, INTERVAL '1' YEAR)) AS amin_ym,
          array_max(array(ym, INTERVAL '1' YEAR)) AS amax_ym,
          transform(array(ym), x -> abs(x)) AS hof_transform_ym,
          aggregate(array(ym), INTERVAL '0' YEAR, (acc, x) -> try_add(acc, x)) AS hof_agg_ym,
          first_value(dt) OVER (ORDER BY id) AS win_fv_dt,
          collect_list(ym) OVER (ORDER BY id) AS win_cl_ym
        FROM src
        """
    )

    expected_types = {
        "abs_ym": "interval year",
        "neg_ym": "interval year",
        "abs_dt": "interval hour to minute",
        "neg_dt": "interval hour to minute",
        "add_ym_same": "interval year",
        "add_ym_wide": "interval year to month",
        "sub_ym_same": "interval year",
        "coal_ym": "interval year",
        "coal_arr_same": "array<interval year>",
        "coal_arr_wide": "array<interval year to month>",
        "concat_same": "array<interval year>",
        "concat_wide": "array<interval year to month>",
        "inter_ym": "array<interval year>",
        "compact_ym": "array<interval year>",
        "amin_ym": "interval year",
        "amax_ym": "interval year",
        "win_fv_dt": "interval hour to minute",
        "win_cl_ym": "array<interval year>",
    }
    for col_name, expected in expected_types.items():
        assert scalar.schema[col_name].dataType.simpleString() == expected, col_name

    # Upstream DataFusion 56 `Expr::HigherOrderFunction::to_field` constructs the lambda
    # body field via `body.get_type()` instead of `body.to_field()`, dropping top-level
    # field metadata (such as Spark qualified interval qualifiers) in logical schemas
    # (nested DataType metadata such as Variant is unaffected). Verify HOF interval types
    # and values still execute accurately.
    assert isinstance(scalar.schema["hof_transform_ym"].dataType, T.ArrayType)
    assert isinstance(scalar.schema["hof_transform_ym"].dataType.elementType, T.YearMonthIntervalType)
    assert isinstance(scalar.schema["hof_agg_ym"].dataType, T.YearMonthIntervalType)
    assert scalar.schema["hof_transform_ym"].dataType.simpleString().startswith("array<interval ")
    assert scalar.schema["hof_agg_ym"].dataType.simpleString().startswith("interval ")
    if is_jvm_spark():
        assert scalar.schema["hof_transform_ym"].dataType.simpleString() == "array<interval year>"
        assert scalar.schema["hof_agg_ym"].dataType.simpleString() == "interval year"

    hof_vals = scalar.selectExpr(
        "size(hof_transform_ym) AS t_len",
        "hof_transform_ym[0] = INTERVAL '2' YEAR AS t_eq",
        "hof_agg_ym = INTERVAL '2' YEAR AS a_eq",
    ).collect()
    assert [(r["t_len"], r["t_eq"], r["a_eq"]) for r in hof_vals] == [(1, True, True), (1, True, True)]

    # Aggregates that preserve interval qualifier vs aggregates that widen to full range
    agg = spark.sql(
        """
        WITH src AS (
          SELECT
            id,
            INTERVAL '2' YEAR AS ym,
            INTERVAL '1:30' HOUR TO MINUTE AS dt
          FROM VALUES (1), (2) AS t(id)
        )
        SELECT
          min(ym) AS min_ym,
          max(ym) AS max_ym,
          first(ym) AS first_ym,
          last(dt) AS last_dt,
          mode(dt) AS mode_dt,
          max_by(dt, id) AS max_by_dt,
          min_by(dt, id) AS min_by_dt,
          collect_list(ym) AS cl_ym,
          collect_set(dt) AS cs_dt,
          approx_percentile(dt, 0.5) AS apct_dt,
          approx_percentile(dt, array(0.25, 0.75)) AS apct_arr_dt,
          avg(dt) AS avg_dt,
          try_avg(ym) AS try_avg_ym,
          percentile(dt, 0.5) AS pct_dt,
          percentile_disc(0.5) WITHIN GROUP (ORDER BY dt) AS pct_disc_dt
        FROM src
        """
    )

    expected_agg_types = {
        # Preserved qualifiers:
        "min_ym": "interval year",
        "max_ym": "interval year",
        "first_ym": "interval year",
        "last_dt": "interval hour to minute",
        "mode_dt": "interval hour to minute",
        "max_by_dt": "interval hour to minute",
        "min_by_dt": "interval hour to minute",
        "cl_ym": "array<interval year>",
        "cs_dt": "array<interval hour to minute>",
        "apct_dt": "interval hour to minute",
        "apct_arr_dt": "array<interval hour to minute>",
        # Widened to Spark full-range default intervals:
        "avg_dt": "interval day to second",
        "try_avg_ym": "interval year to month",
        "pct_dt": "interval day to second",
        "pct_disc_dt": "interval day to second",
    }
    for col_name, expected in expected_agg_types.items():
        assert agg.schema[col_name].dataType.simpleString() == expected, col_name

    # Sanity-check execution succeeds without Arrow schema mismatch (cast intervals to string
    # because PySpark 4.3 Connect raises NOT_IMPLEMENTED on collecting raw YearMonthIntervalType).
    scalar_exec = scalar.select(
        *(
            F.transform(F.col(c), lambda x: x.cast("string")).alias(c)
            if isinstance(scalar.schema[c].dataType, T.ArrayType)
            else F.col(c).cast("string").alias(c)
            for c in scalar.columns
        )
    ).collect()
    assert len(scalar_exec) == 2
    # Skip `mode_dt` during execution because `mode` does not support Duration(Microsecond) execution yet.
    agg_exec = agg.select(
        *(
            F.transform(F.col(c), lambda x: x.cast("string")).alias(c)
            if isinstance(agg.schema[c].dataType, T.ArrayType)
            else F.col(c).cast("string").alias(c)
            for c in agg.columns
            if c != "mode_dt"
        )
    ).collect()
    assert len(agg_exec) == 1
