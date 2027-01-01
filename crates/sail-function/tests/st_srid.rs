// SPDX-License-Identifier: Apache-2.0

//! Behavior tests for `st_srid` and `st_setsrid`. Expected values come from Spark 4.1.4
//! (with `spark.sql.geospatial.enabled=true`).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::Int32Type;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{DataFrame, Expr, SessionContext, col, lit};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::ScalarUDF;
use sail_common::geoarrow::extension::GeoArrowWkbType;
use sail_function::scalar::geo::st_asbinary::StAsBinary;
use sail_function::scalar::geo::st_geogfromwkb::StGeogFromWKB;
use sail_function::scalar::geo::st_geomfromwkb::StGeomFromWKB;
use sail_function::scalar::geo::st_setsrid::StSetSrid;
use sail_function::scalar::geo::st_srid::StSrid;

/// WKB of POINT(1 2).
const POINT: [u8; 21] = [
    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF0, 0x3F, 0, 0, 0, 0, 0, 0, 0, 0x40,
];

fn table(values: Vec<Option<Vec<u8>>>) -> Result<DataFrame> {
    let array: ArrayRef = Arc::new(BinaryArray::from_iter(values));
    let batch = RecordBatch::try_from_iter(vec![("w", array)])?;
    SessionContext::new().read_batch(batch)
}

fn point_table() -> Result<DataFrame> {
    table(vec![Some(POINT.to_vec()), None])
}

fn geom() -> Expr {
    Arc::new(ScalarUDF::from(StGeomFromWKB::new())).call(vec![col("w")])
}

fn geog() -> Expr {
    Arc::new(ScalarUDF::from(StGeogFromWKB::new())).call(vec![col("w")])
}

fn srid(e: Expr) -> Expr {
    Arc::new(ScalarUDF::from(StSrid::new())).call(vec![e])
}

fn set_srid(e: Expr, s: Expr) -> Expr {
    Arc::new(ScalarUDF::from(StSetSrid::new())).call(vec![e, s])
}

async fn srids(df: DataFrame, e: Expr) -> Result<Vec<Option<i32>>> {
    let batches = df.select(vec![e])?.collect().await?;
    let mut out = Vec::new();
    for batch in batches {
        let array = batch.column(0).as_primitive::<Int32Type>();
        out.extend(array.iter());
    }
    Ok(out)
}

fn text<T>(r: Result<T>) -> String {
    r.err().map(|e| e.to_string()).unwrap_or_default()
}

#[tokio::test]
async fn st_srid_reads_the_type() -> Result<()> {
    // Spark: geometry from WKB is SRID 0, geography from WKB is SRID 4326. NULL stays NULL.
    assert_eq!(
        srids(point_table()?, srid(geom())).await?,
        vec![Some(0), None]
    );
    assert_eq!(
        srids(point_table()?, srid(geog())).await?,
        vec![Some(4326), None]
    );
    Ok(())
}

#[tokio::test]
async fn st_setsrid_changes_the_srid() -> Result<()> {
    for target in [0_i32, 3857, 4326] {
        let out = srids(point_table()?, srid(set_srid(geom(), lit(target)))).await?;
        assert_eq!(out, vec![Some(target), None], "geometry {target}");
    }
    let out = srids(point_table()?, srid(set_srid(geog(), lit(4326_i32)))).await?;
    assert_eq!(out, vec![Some(4326), None]);
    // Spark accepts any integer type and a string for the SRID.
    for arg in [lit(4326_i64), lit(4326_i16), lit("4326")] {
        let out = srids(point_table()?, srid(set_srid(geom(), arg))).await?;
        assert_eq!(out, vec![Some(4326), None]);
    }
    Ok(())
}

#[tokio::test]
async fn st_setsrid_sets_the_type_metadata() -> Result<()> {
    let df = point_table()?.select(vec![
        set_srid(geom(), lit(3857_i32)).alias("g"),
        set_srid(geog(), lit(4326_i32)).alias("h"),
    ])?;
    let schema = df.schema().inner().clone();
    let g = schema
        .field_with_name("g")?
        .try_extension_type::<GeoArrowWkbType>()?;
    assert_eq!(
        g.metadata.crs.map(|c| c.authority_code()).as_deref(),
        Some("EPSG:3857")
    );
    assert!(g.metadata.edges.is_none(), "geometry has no edges");
    let h = schema
        .field_with_name("h")?
        .try_extension_type::<GeoArrowWkbType>()?;
    assert_eq!(
        h.metadata.crs.map(|c| c.authority_code()).as_deref(),
        Some("OGC:CRS84")
    );
    assert!(h.metadata.edges.is_some(), "geography keeps its edges");
    Ok(())
}

#[tokio::test]
async fn st_setsrid_keeps_the_bytes() -> Result<()> {
    // Spark: st_asbinary(st_setsrid(g, 4326)) is the original WKB.
    let as_binary = Arc::new(ScalarUDF::from(StAsBinary::new()));
    let df = point_table()?.select(vec![as_binary.call(vec![set_srid(geom(), lit(4326_i32))])])?;
    let batches = df.collect().await?;
    let array = batches[0].column(0).as_binary::<i32>();
    assert_eq!(array.value(0), POINT.as_slice());
    assert!(array.is_null(1));
    Ok(())
}

#[tokio::test]
async fn st_setsrid_rejects_unsupported_srids() -> Result<()> {
    // Spark: geometry supports 0, 3857 and 4326; geography supports only 4326.
    let cases: Vec<(Expr, i64)> = vec![
        (geom(), 4269),
        (geom(), -1),
        (geom(), 99_999_999),
        (geog(), 3857),
        (geog(), 0),
    ];
    for (value, bad) in cases {
        let result = srids(point_table()?, srid(set_srid(value, lit(bad)))).await;
        let message = text(result);
        assert!(
            message.contains("ST_INVALID_SRID_VALUE"),
            "{bad}: {message}"
        );
        assert!(message.contains(&format!("value: {bad}.")), "{message}");
    }
    Ok(())
}

#[tokio::test]
async fn null_srid_gives_null() -> Result<()> {
    // Spark: st_setsrid(g, CAST(NULL AS INT)) IS NULL is true.
    let out = srids(
        point_table()?,
        srid(set_srid(geom(), lit(ScalarValue::Int32(None)))),
    )
    .await?;
    assert_eq!(out, vec![None, None]);
    Ok(())
}

#[tokio::test]
async fn st_srid_rejects_non_spatial_input() -> Result<()> {
    // Spark: the first parameter must be GEOGRAPHY or GEOMETRY, not STRING or BINARY.
    let message = text(srids(point_table()?, srid(col("w"))).await);
    assert!(message.contains("UNEXPECTED_INPUT_TYPE"), "{message}");
    let message = text(srids(point_table()?, srid(lit("abc"))).await);
    assert!(message.contains("UNEXPECTED_INPUT_TYPE"), "{message}");
    let message = text(srids(point_table()?, srid(set_srid(col("w"), lit(4326_i32)))).await);
    assert!(message.contains("UNEXPECTED_INPUT_TYPE"), "{message}");
    Ok(())
}

#[tokio::test]
async fn st_setsrid_needs_a_constant_srid() -> Result<()> {
    // Sail stores the SRID in the type, so a per-row SRID (accepted by Spark) is not supported.
    let df = table(vec![Some(POINT.to_vec())])?;
    let result = srids(df, srid(set_srid(geom(), col("w")))).await;
    assert!(result.is_err());
    Ok(())
}
