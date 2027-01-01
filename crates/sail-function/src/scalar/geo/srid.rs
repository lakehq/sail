// SPDX-License-Identifier: Apache-2.0

//! Helpers for reading and writing the SRID of a geometry or geography field.
//!
//! A geometry or geography column is `Binary` (WKB) with the `geoarrow.wkb` extension type. The
//! SRID is not stored per value; it is part of the field's extension metadata (`crs`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use sail_common::geoarrow::extension::GeoArrowWkbType;

/// The kind of a spatial type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpatialKind {
    Geometry,
    Geography,
}

/// The error that Spark raises for an SRID that the spatial type does not support.
pub fn invalid_srid(srid: i64) -> datafusion_common::DataFusionError {
    datafusion_common::DataFusionError::Execution(format!(
        "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID (spatial reference identifier) \
         value: {srid}. SQLSTATE: 22023"
    ))
}

/// Whether the SRID is supported, following Spark 4.1's spatial reference system mappers.
/// Geometry supports 0, 3857 and 4326. Geography supports 4326.
pub fn validate_srid(kind: SpatialKind, srid: i64) -> Result<i32> {
    let valid = match kind {
        SpatialKind::Geometry => matches!(srid, 0 | 3857 | 4326),
        SpatialKind::Geography => srid == 4326,
    };
    if !valid {
        return Err(invalid_srid(srid));
    }
    i32::try_from(srid).map_err(|_| invalid_srid(srid))
}

/// The kind and the SRID of a geometry or geography field.
pub fn srid_of_field(function: &str, field: &Field) -> Result<(SpatialKind, i32)> {
    if field.extension_type_name() != Some(GeoArrowWkbType::NAME) {
        return plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first parameter of `{function}` \
             requires the (\"GEOGRAPHY\" or \"GEOMETRY\") type, however the argument has the \
             type \"{}\".",
            field.data_type()
        );
    }
    let geo = field
        .try_extension_type::<GeoArrowWkbType>()
        .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))?
        .metadata;
    let kind = if geo.edges.is_some() {
        SpatialKind::Geography
    } else {
        SpatialKind::Geometry
    };
    let srid = match geo.crs.map(|crs| crs.authority_code()).as_deref() {
        Some("OGC:CRS84") => 4326,
        Some("EPSG:3857") if kind == SpatialKind::Geometry => 3857,
        Some("SRID:0") if kind == SpatialKind::Geometry => 0,
        None => {
            return plan_err!(
                "`{function}` does not support geometry or geography values with mixed SRIDs"
            );
        }
        Some(crs) => {
            return plan_err!(
                "`{function}` does not support the coordinate reference system {crs}"
            );
        }
    };
    Ok((kind, srid))
}

/// The field of a geometry or geography column with the given SRID.
pub fn field_with_srid(name: &str, kind: SpatialKind, srid: i32, nullable: bool) -> Result<Field> {
    let crs = match srid {
        4326 => "OGC:CRS84",
        3857 => "EPSG:3857",
        0 => "SRID:0",
        other => return exec_err!("unsupported SRID {other}"),
    };
    let ext = match kind {
        SpatialKind::Geometry => serde_json::json!({ "crs": crs }),
        SpatialKind::Geography => serde_json::json!({ "crs": crs, "edges": "spherical" }),
    };
    let metadata = HashMap::from([
        (
            EXTENSION_TYPE_NAME_KEY.to_string(),
            GeoArrowWkbType::NAME.to_string(),
        ),
        (EXTENSION_TYPE_METADATA_KEY.to_string(), ext.to_string()),
    ]);
    Ok(Field::new(name, DataType::Binary, nullable).with_metadata(metadata))
}

/// Reads the constant SRID argument. Spark accepts any integer type or a string.
/// Returns `None` for a NULL literal.
pub fn constant_srid(function: &str, value: Option<&ScalarValue>) -> Result<Option<i64>> {
    let Some(value) = value else {
        return plan_err!("`{function}` requires the SRID argument to be a constant");
    };
    let srid = match value {
        ScalarValue::Int8(v) => v.map(i64::from),
        ScalarValue::Int16(v) => v.map(i64::from),
        ScalarValue::Int32(v) => v.map(i64::from),
        ScalarValue::Int64(v) => *v,
        ScalarValue::UInt8(v) => v.map(i64::from),
        ScalarValue::UInt16(v) => v.map(i64::from),
        ScalarValue::UInt32(v) => v.map(i64::from),
        ScalarValue::Null => None,
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => match v {
            Some(s) => Some(s.trim().parse::<i64>().map_err(|_| {
                datafusion_common::DataFusionError::Plan(format!(
                    "`{function}` cannot read the SRID {s:?} as an integer"
                ))
            })?),
            None => None,
        },
        other => {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The second parameter of `{function}` \
                 requires the \"INT\" type, however the argument has the type \"{}\".",
                other.data_type()
            );
        }
    };
    Ok(srid)
}

/// An `Arc` of the field, for `return_field_from_args`.
pub fn arc(field: Field) -> Arc<Field> {
    Arc::new(field)
}
