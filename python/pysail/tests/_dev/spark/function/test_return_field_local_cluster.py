# SPDX-License-Identifier: Apache-2.0

"""Distributed execution (`local-cluster`) tests for metadata-bearing UDFs and non-nullable UDAFs.

Physical plans cross the `sail-execution` protobuf codec across shuffle stages. These tests
verify:
1. `ScalarUdfMetadataExprNode` preserves `ScalarFunctionExpr::return_field.metadata()` when
   metadata-bearing scalar UDFs (`st_geomfromwkb`, `st_geogfromwkb`, `parse_json`, qualified
   intervals, `coalesce`) are nested inside outer UDFs, aggregates, and window functions
   across `repartition` / `groupBy` / `WINDOW` shuffles.
2. Bound sketch parameters (`CountMinSketchConfig`, `HllSketchAgg.lg_config_k`) survive
   protobuf serialization to workers and produce exact non-null empty sketches on empty
   window frames.
"""

import pyarrow as pa
import pytest
from pyspark.sql import types as T  # noqa: N812

from pysail.testing.spark.session import spark_connect_server, spark_session_factory
from pysail.testing.spark.utils.common import pyspark_version

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster mode")

WKB_POINT_1_2 = bytes.fromhex("0101000000000000000000F03F0000000000000040")
WKB_POINT_3_4 = bytes.fromhex("010100000000000000000008400000000000001040")


@pytest.fixture(scope="module")
def local_cluster_spark():
    with (
        spark_connect_server(envs={"SAIL_MODE": "local-cluster"}) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        yield sessions.create()


@pytest.mark.skipif(pyspark_version() < (4, 1), reason="GeometryType and GeographyType require PySpark 4.1+")
def test_distributed_geoarrow_metadata_roundtrip_across_shuffle(local_cluster_spark):
    spark = local_cluster_spark
    df = spark.createDataFrame(
        [(1, 1, WKB_POINT_1_2), (1, 2, WKB_POINT_3_4), (2, 1, WKB_POINT_1_2)],
        "g int, o int, wkb binary",
    ).repartition(3)
    df.createOrReplaceTempView("dist_geo_src")
    try:
        grouped = spark.sql(
            """
            SELECT
              g,
              first(coalesce(st_geomfromwkb(wkb), st_geomfromwkb(wkb))) AS fg,
              collect_list(st_geogfromwkb(wkb)) AS cl_geog,
              st_asbinary(first(st_geomfromwkb(wkb))) AS raw_b
            FROM dist_geo_src
            GROUP BY g
            ORDER BY g
            """
        )
        assert grouped.schema["fg"].dataType == T.GeometryType(0)
        assert isinstance(grouped.schema["cl_geog"].dataType, T.ArrayType)
        assert grouped.schema["cl_geog"].dataType.elementType == T.GeographyType(4326)
        assert grouped.schema["raw_b"].dataType == T.BinaryType()

        grouped_rows = grouped.selectExpr(
            "g",
            "st_asbinary(fg) AS fg_b",
            "size(cl_geog) AS cl_geog_len",
            "raw_b",
        ).collect()
        assert len(grouped_rows) == 2
        assert [r["g"] for r in grouped_rows] == [1, 2]
        assert grouped_rows[0]["cl_geog_len"] == 2
        assert grouped_rows[1]["cl_geog_len"] == 1
        assert grouped_rows[1]["fg_b"] == WKB_POINT_1_2
        assert grouped_rows[1]["raw_b"] == WKB_POINT_1_2

        windowed = spark.sql(
            """
            SELECT
              g,
              o,
              first_value(st_geomfromwkb(wkb)) OVER (PARTITION BY g ORDER BY o) AS fv_g
            FROM dist_geo_src
            ORDER BY g, o
            """
        )
        assert windowed.schema["fv_g"].dataType == T.GeometryType(0)
        win_rows = windowed.selectExpr("g", "o", "st_asbinary(fv_g) AS fv_g_b").collect()
        assert len(win_rows) == 3
        assert [r["fv_g_b"] for r in win_rows] == [WKB_POINT_1_2, WKB_POINT_1_2, WKB_POINT_1_2]
    finally:
        spark.catalog.dropTempView("dist_geo_src")


@pytest.mark.skipif(pyspark_version() < (4, 0), reason="VariantType requires PySpark 4.0+")
def test_distributed_variant_metadata_roundtrip_across_shuffle(local_cluster_spark):
    spark = local_cluster_spark
    df = spark.createDataFrame(
        [(1, 1, '{"x": 1}'), (1, 2, '{"x": 2}'), (2, 1, '{"x": 3}')],
        "g int, o int, j string",
    ).repartition(3)
    df.createOrReplaceTempView("dist_variant_src")
    try:
        grouped = spark.sql(
            """
            SELECT
              g,
              first(coalesce(parse_json(j), CAST(o AS VARIANT))) AS fv,
              collect_list(parse_json(j)) AS cl_v
            FROM dist_variant_src
            GROUP BY g
            ORDER BY g
            """
        )
        assert grouped.schema["fv"].dataType == T.VariantType()
        assert isinstance(grouped.schema["cl_v"].dataType, T.ArrayType)
        assert grouped.schema["cl_v"].dataType.elementType == T.VariantType()

        arrow_tbl = grouped.toArrow()
        assert arrow_tbl.num_rows == 2
        fv_field = arrow_tbl.schema.field("fv")
        assert pa.types.is_struct(fv_field.type)
        assert fv_field.type.field("metadata").metadata.get(b"variant") == b"true"
        cl_elem = arrow_tbl.schema.field("cl_v").type.value_field
        assert pa.types.is_struct(cl_elem.type)
        assert cl_elem.type.field("metadata").metadata.get(b"variant") == b"true"

        windowed = spark.sql(
            """
            SELECT
              g,
              o,
              first_value(parse_json(j)) OVER (PARTITION BY g ORDER BY o) AS win_v
            FROM dist_variant_src
            ORDER BY g, o
            """
        )
        assert windowed.schema["win_v"].dataType == T.VariantType()
        assert len(windowed.collect()) == 3
    finally:
        spark.catalog.dropTempView("dist_variant_src")


def test_distributed_qualified_interval_metadata_roundtrip_across_shuffle(local_cluster_spark):
    spark = local_cluster_spark
    df = spark.createDataFrame(
        [(1, 1, "1"), (1, 2, "3"), (2, 1, "2")],
        "g int, o int, y string",
    ).repartition(3)
    df.createOrReplaceTempView("dist_interval_src")
    try:
        grouped = spark.sql(
            """
            SELECT
              g,
              min(CAST(y AS INTERVAL YEAR)) AS min_ym,
              max(abs(-CAST(y AS INTERVAL YEAR))) AS max_ym,
              collect_list(CAST(y AS INTERVAL YEAR)) AS cl_ym
            FROM dist_interval_src
            GROUP BY g
            ORDER BY g
            """
        )
        assert grouped.schema["min_ym"].dataType.simpleString() == "interval year"
        assert grouped.schema["max_ym"].dataType.simpleString() == "interval year"
        assert grouped.schema["cl_ym"].dataType.simpleString() == "array<interval year>"
        grouped_rows = grouped.selectExpr(
            "g",
            "CAST(min_ym AS STRING) AS min_ym",
            "CAST(max_ym AS STRING) AS max_ym",
            "transform(cl_ym, x -> CAST(x AS STRING)) AS cl_ym",
        ).collect()
        assert len(grouped_rows) == 2
        assert [r["g"] for r in grouped_rows] == [1, 2]
        assert len(grouped_rows[0]["cl_ym"]) == 2
        assert len(grouped_rows[1]["cl_ym"]) == 1

        windowed = spark.sql(
            """
            SELECT
              g,
              o,
              first_value(coalesce(INTERVAL '1:30' HOUR TO MINUTE, INTERVAL '2:00' HOUR TO MINUTE))
                OVER (PARTITION BY g ORDER BY o) AS win_dt
            FROM dist_interval_src
            ORDER BY g, o
            """
        )
        assert windowed.schema["win_dt"].dataType.simpleString() == "interval hour to minute"
        assert len(windowed.collect()) == 3
    finally:
        spark.catalog.dropTempView("dist_interval_src")


def test_distributed_non_nullable_sketch_empty_window_frames(local_cluster_spark):
    spark = local_cluster_spark
    df = spark.createDataFrame(
        [(1, 1, 10), (1, 2, 20), (2, 1, 30), (2, 2, 40)],
        "g int, o int, v int",
    ).repartition(3)
    df.createOrReplaceTempView("dist_sketch_src")
    try:
        res = spark.sql(
            """
            WITH empty_cms AS (
              SELECT count_min_sketch(v, 0.1d, 0.95d, 42) AS ref_cms
              FROM dist_sketch_src
              WHERE 1 = 0
            ),
            ref_hll AS (
              SELECT hll_sketch_agg(v, 14) AS ref_k14
              FROM VALUES (999) AS t(v)
            ),
            win AS (
              SELECT
                g,
                o,
                count_min_sketch(v, 0.1d, 0.95d, 42) OVER w AS cms,
                hll_sketch_agg(v, 14) OVER w AS hll14,
                theta_sketch_agg(v) OVER w AS th,
                bitmap_construct_agg(bitmap_bit_position(v)) OVER w AS bm
              FROM dist_sketch_src
              WINDOW w AS (PARTITION BY g ORDER BY o ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
            )
            SELECT
              g,
              o,
              hex(cms) = hex(ref_cms) AS cms_matches_empty,
              hll_sketch_estimate(hll14) AS hll_est,
              hll_sketch_estimate(hll_union(hll14, ref_k14, false)) AS hll_union_k14,
              theta_sketch_estimate(th) AS th_est,
              bitmap_count(bm) AS bm_cnt
            FROM win CROSS JOIN empty_cms CROSS JOIN ref_hll
            ORDER BY g, o
            """
        )
        rows = [tuple(r) for r in res.collect()]
        assert rows == [
            (1, 1, True, 0, 1, 0, 0),
            (1, 2, False, 1, 2, 1, 1),
            (2, 1, True, 0, 1, 0, 0),
            (2, 2, False, 1, 2, 1, 1),
        ]
    finally:
        spark.catalog.dropTempView("dist_sketch_src")
