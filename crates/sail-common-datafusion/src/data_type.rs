// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema as adt;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType, Uuid,
};
use parquet_variant_compute::VariantType;
use sail_common::error::{CommonError, CommonResult};
use sail_common::geoarrow::extension::GeoArrowWkbType;
use sail_common::spec;
use sail_common::spec::{
    SAIL_LIST_FIELD_NAME, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
};
use serde_json::json;

use crate::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

/// Returns whether the data type is a dictionary or has a dictionary at any depth.
///
/// Arrays of such a type cannot always be combined into one array: each array
/// can have its own dictionary, and the dictionary of the combined array can
/// have more values than the type of the keys can refer to.
pub fn contains_dictionary(data_type: &adt::DataType) -> bool {
    use adt::DataType;
    match data_type {
        DataType::Dictionary(_, _) => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_dictionary(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_dictionary(field.data_type())),
        DataType::RunEndEncoded(_, values) => contains_dictionary(values.data_type()),
        _ => false,
    }
}

/// Returns the maximum batch size that can safely coalesce or sort batches of
/// `schema` without overflowing narrow dictionary keys or narrow run-end
/// index types, or `None` when coalescing must be skipped altogether.
pub fn coalesce_batch_size(schema: &adt::Schema, batch_size: usize) -> Option<usize> {
    if schema
        .fields()
        .iter()
        .any(|field| contains_dictionary(field.data_type()))
    {
        return None;
    }
    run_end_batch_size(schema, batch_size)
}

/// Returns the maximum batch size that can safely concatenate `RunEndEncoded`
/// columns of `schema` without overflowing narrow 16-bit or 32-bit run-end
/// indices, or `None` when a narrow `RunEndEncoded` column is nested inside a
/// multi-element container (`List`, `LargeList`, `ListView`, `LargeListView`,
/// `FixedSizeList(_, > 1)`, `Map`, or `Union`).
pub fn run_end_batch_size(schema: &adt::Schema, batch_size: usize) -> Option<usize> {
    let limit = schema.fields().iter().try_fold(usize::MAX, |acc, field| {
        Some(acc.min(field_run_end_limit(field.data_type(), false)?))
    })?;
    Some(batch_size.min(limit).max(1))
}

pub(crate) fn contains_narrow_run_end(data_type: &adt::DataType) -> bool {
    field_run_end_limit(data_type, false) != Some(usize::MAX)
}

fn field_run_end_limit(data_type: &adt::DataType, multi_element: bool) -> Option<usize> {
    use adt::DataType;
    match data_type {
        DataType::Dictionary(_, values) => field_run_end_limit(values, multi_element),
        DataType::RunEndEncoded(run_ends, values) => {
            let inner = field_run_end_limit(values.data_type(), multi_element)?;
            match run_ends.data_type() {
                DataType::Int16 if multi_element => None,
                DataType::Int16 => Some(inner.min(i16::MAX as usize)),
                DataType::Int32 if multi_element => None,
                DataType::Int32 => Some(inner.min(i32::MAX as usize)),
                _ => Some(inner),
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => field_run_end_limit(field.data_type(), true),
        DataType::FixedSizeList(field, size) => {
            field_run_end_limit(field.data_type(), multi_element || *size > 1)
        }
        DataType::Struct(fields) => fields.iter().try_fold(usize::MAX, |acc, field| {
            Some(acc.min(field_run_end_limit(field.data_type(), multi_element)?))
        }),
        DataType::Union(fields, _) => fields.iter().try_fold(usize::MAX, |acc, (_, field)| {
            Some(acc.min(field_run_end_limit(field.data_type(), true)?))
        }),
        _ => Some(usize::MAX),
    }
}

/// Returns the data type with the type of the values in place of each
/// dictionary, at any depth.
pub fn without_dictionaries(data_type: &adt::DataType) -> adt::DataType {
    map_dictionaries(data_type, &|_, values| values)
}

/// Returns the data type with each dictionary, at any depth, replaced by
/// the data type that the function returns for the type of its keys and
/// the converted type of its values.
pub fn map_dictionaries(
    data_type: &adt::DataType,
    f: &impl Fn(&adt::DataType, adt::DataType) -> adt::DataType,
) -> adt::DataType {
    use adt::DataType;
    let map = |field: &adt::FieldRef| -> adt::FieldRef {
        let data_type = map_dictionaries(field.data_type(), f);
        if &data_type == field.data_type() {
            Arc::clone(field)
        } else {
            Arc::new(field.as_ref().clone().with_data_type(data_type))
        }
    };
    match data_type {
        DataType::Dictionary(keys, values) => f(keys, map_dictionaries(values, f)),
        DataType::List(field) => DataType::List(map(field)),
        DataType::LargeList(field) => DataType::LargeList(map(field)),
        DataType::ListView(field) => DataType::ListView(map(field)),
        DataType::LargeListView(field) => DataType::LargeListView(map(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(map(field), *size),
        DataType::Map(field, sorted) => DataType::Map(map(field), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(map).collect()),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), map(values))
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(type_id, field)| (type_id, map(field)))
                .collect::<adt::UnionFields>(),
            *mode,
        ),
        other => other.clone(),
    }
}

/// Converts spec data types, fields, and schemas to Arrow without query state.
pub struct DataTypeResolver {
    pub session_timezone: Arc<str>,
    pub default_timestamp_ltz: bool,
    pub use_large_var_types: bool,
}

/// Map SRID to CRS string for Arrow metadata.
///
/// Returns `None` for SRID -1 (mixed) since there is no single CRS for the column.
/// Only SRIDs supported by Spark 4.1 are accepted.
///
/// References:
///
/// - `org.apache.spark.sql.types.GeometryType#crs`
/// - `org.apache.spark.sql.types.GeographyType#crs`
/// - `org.apache.spark.sql.catalyst.util.CartesianSpatialReferenceSystemMapper`
/// - `org.apache.spark.sql.catalyst.util.GeographicSpatialReferenceSystemMapper`
fn srid_to_crs(srid: i32) -> CommonResult<Option<String>> {
    match srid {
        4326 => Ok(Some("OGC:CRS84".to_string())),
        3857 => Ok(Some("EPSG:3857".to_string())),
        0 => Ok(Some("SRID:0".to_string())),
        -1 => Ok(None),
        _ => Err(CommonError::invalid(format!(
            "unsupported SRID: {srid}. Supported values: 0, 3857, 4326, or ANY (-1)"
        ))),
    }
}

/// Validate SRID for Geometry type against Spark 4.1's CartesianSpatialReferenceSystemMapper.
/// Valid SRIDs: 0 (unspecified), 3857 (Web Mercator), 4326 (WGS84), -1 (mixed).
fn validate_geometry_srid(srid: i32) -> CommonResult<()> {
    if !matches!(srid, 0 | 3857 | 4326 | -1) {
        return Err(CommonError::invalid(format!(
            "SRID {srid} is not valid for GEOMETRY. Valid values: 0, 3857, 4326, or ANY"
        )));
    }
    Ok(())
}

/// Validate SRID for Geography type against Spark 4.1's GeographicSpatialReferenceSystemMapper.
/// Valid SRIDs: 4326 (WGS84), -1 (mixed).
fn validate_geography_srid(srid: i32) -> CommonResult<()> {
    if !matches!(srid, 4326 | -1) {
        return Err(CommonError::invalid(format!(
            "SRID {srid} is not valid for GEOGRAPHY. Valid values: 4326 or ANY"
        )));
    }
    Ok(())
}

impl DataTypeResolver {
    fn arrow_binary_type(&self) -> adt::DataType {
        if self.use_large_var_types {
            adt::DataType::LargeBinary
        } else {
            adt::DataType::Binary
        }
    }

    fn arrow_string_type(&self) -> adt::DataType {
        if self.use_large_var_types {
            adt::DataType::LargeUtf8
        } else {
            adt::DataType::Utf8
        }
    }

    /// References:
    ///   org.apache.spark.sql.util.ArrowUtils#toArrowType
    ///   org.apache.spark.sql.connect.common.DataTypeProtoConverter
    pub fn resolve_data_type(&self, data_type: &spec::DataType) -> CommonResult<adt::DataType> {
        use spec::DataType;

        match data_type {
            DataType::Null => Ok(adt::DataType::Null),
            DataType::Boolean => Ok(adt::DataType::Boolean),
            DataType::Int8 => Ok(adt::DataType::Int8),
            DataType::Int16 => Ok(adt::DataType::Int16),
            DataType::Int32 => Ok(adt::DataType::Int32),
            DataType::Int64 => Ok(adt::DataType::Int64),
            DataType::UInt8 => Ok(adt::DataType::UInt8),
            DataType::UInt16 => Ok(adt::DataType::UInt16),
            DataType::UInt32 => Ok(adt::DataType::UInt32),
            DataType::UInt64 => Ok(adt::DataType::UInt64),
            DataType::Float16 => Ok(adt::DataType::Float16),
            DataType::Float32 => Ok(adt::DataType::Float32),
            DataType::Float64 => Ok(adt::DataType::Float64),
            DataType::Timestamp {
                time_unit,
                timestamp_type,
            } => Ok(adt::DataType::Timestamp(
                Self::resolve_time_unit(time_unit)?,
                self.resolve_timezone(timestamp_type)?,
            )),
            DataType::Date32 => Ok(adt::DataType::Date32),
            DataType::Date64 => Ok(adt::DataType::Date64),
            DataType::Time32 { time_unit } => {
                Ok(adt::DataType::Time32(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Time64 { time_unit } => {
                Ok(adt::DataType::Time64(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Duration { time_unit } => {
                Ok(adt::DataType::Duration(Self::resolve_time_unit(time_unit)?))
            }
            DataType::Interval {
                interval_unit,
                start_field: _,
                end_field: _,
            } => match interval_unit {
                spec::IntervalUnit::YearMonth => {
                    Ok(adt::DataType::Interval(adt::IntervalUnit::YearMonth))
                }
                // Spark's DayTimeInterval has microsecond precision.
                // Arrow's IntervalUnit::DayTime has millisecond precision.
                // Use Duration to preserve microsecond precision.
                spec::IntervalUnit::DayTime => {
                    Ok(adt::DataType::Duration(adt::TimeUnit::Microsecond))
                }
                spec::IntervalUnit::MonthDayNano => {
                    Ok(adt::DataType::Interval(adt::IntervalUnit::MonthDayNano))
                }
            },
            DataType::Uuid => Ok(adt::DataType::FixedSizeBinary(16)),
            DataType::Binary => Ok(adt::DataType::Binary),
            DataType::FixedSizeBinary { size } => Ok(adt::DataType::FixedSizeBinary(*size)),
            DataType::LargeBinary => Ok(adt::DataType::LargeBinary),
            DataType::BinaryView => Ok(adt::DataType::BinaryView),
            DataType::Utf8 => Ok(adt::DataType::Utf8),
            DataType::LargeUtf8 => Ok(adt::DataType::LargeUtf8),
            DataType::Utf8View => Ok(adt::DataType::Utf8View),
            DataType::List {
                data_type,
                nullable,
            } => {
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::List(Arc::new(self.resolve_field(&field)?)))
            }
            DataType::FixedSizeList {
                data_type,
                nullable,
                length,
            } => {
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::FixedSizeList(
                    Arc::new(self.resolve_field(&field)?),
                    *length,
                ))
            }
            DataType::LargeList {
                data_type,
                nullable,
            } => {
                let field = spec::Field {
                    name: SAIL_LIST_FIELD_NAME.to_string(),
                    data_type: data_type.as_ref().clone(),
                    nullable: *nullable,
                    metadata: vec![],
                };
                Ok(adt::DataType::LargeList(Arc::new(
                    self.resolve_field(&field)?,
                )))
            }
            DataType::Struct { fields } => Ok(adt::DataType::Struct(self.resolve_fields(fields)?)),
            DataType::Union {
                union_fields,
                union_mode,
            } => {
                let union_fields = union_fields
                    .iter()
                    .map(|(i, field)| Ok((*i, Arc::new(self.resolve_field(field)?))))
                    .collect::<CommonResult<_>>()?;
                Ok(adt::DataType::Union(
                    union_fields,
                    Self::resolve_union_mode(union_mode),
                ))
            }
            DataType::Dictionary {
                key_type,
                value_type,
            } => Ok(adt::DataType::Dictionary(
                Box::new(self.resolve_data_type(key_type)?),
                Box::new(self.resolve_data_type(value_type)?),
            )),
            DataType::Decimal128 { precision, scale } => {
                Ok(adt::DataType::Decimal128(*precision, *scale))
            }
            DataType::Decimal256 { precision, scale } => {
                Ok(adt::DataType::Decimal256(*precision, *scale))
            }
            DataType::Map {
                key_type,
                value_type,
                value_type_nullable,
                keys_sorted,
            } => {
                let fields = spec::Fields::from(vec![
                    spec::Field {
                        name: SAIL_MAP_KEY_FIELD_NAME.to_string(),
                        data_type: *key_type.clone(),
                        nullable: false,
                        metadata: vec![],
                    },
                    spec::Field {
                        name: SAIL_MAP_VALUE_FIELD_NAME.to_string(),
                        data_type: *value_type.clone(),
                        nullable: *value_type_nullable,
                        metadata: vec![],
                    },
                ]);
                Ok(adt::DataType::Map(
                    Arc::new(adt::Field::new(
                        SAIL_MAP_FIELD_NAME,
                        adt::DataType::Struct(self.resolve_fields(&fields)?),
                        false,
                    )),
                    *keys_sorted,
                ))
            }
            DataType::Geometry { srid: _ } => {
                // Geometry types are stored as Binary (WKB-encoded)
                // Extension type metadata is added at the Field level, not DataType level
                // See resolve_field() for metadata handling
                Ok(adt::DataType::Binary)
            }
            DataType::Geography {
                srid: _,
                algorithm: _,
            } => {
                // Geography types are stored as Binary (WKB-encoded)
                // Extension type metadata is added at the Field level, not DataType level
                // See resolve_field() for metadata handling
                Ok(adt::DataType::Binary)
            }
            DataType::ConfiguredUtf8 { utf8_type: _ } => {
                // FIXME: Currently `length` and `utf8_type` is lost in translation.
                //  This impacts accuracy if `spec::ConfiguredUtf8Type` is `VarChar` or `Char`.
                Ok(self.arrow_string_type())
            }
            DataType::ConfiguredBinary => Ok(self.arrow_binary_type()),
            DataType::Variant => {
                // Variant layout using Binary for PySpark compatibility.
                // parquet-variant uses BinaryView internally but we convert to Binary
                let fields = adt::Fields::from(vec![
                    adt::Field::new(VARIANT_VALUE_FIELD_NAME, adt::DataType::Binary, false),
                    variant_metadata_field(adt::DataType::Binary, false),
                ]);
                Ok(adt::DataType::Struct(fields))
            }
            DataType::UserDefined { .. } => Err(CommonError::unsupported(
                "user defined data type should only exist in a field",
            )),
        }
    }

    pub fn resolve_field(&self, field: &spec::Field) -> CommonResult<adt::Field> {
        let spec::Field {
            name,
            data_type,
            nullable,
            metadata,
        } = field;
        let mut metadata: HashMap<String, String> = metadata.iter().cloned().collect();
        if let spec::DataType::Interval {
            interval_unit,
            start_field,
            end_field,
        } = data_type
            && let Some(interval) =
                spec::SparkIntervalMetadata::try_new(*interval_unit, *start_field, *end_field)?
        {
            metadata.insert(
                spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                interval.to_json()?,
            );
        }
        let data_type = match data_type {
            spec::DataType::UserDefined {
                jvm_class,
                python_class,
                serialized_python_class,
                sql_type,
            } => {
                let udt = spec::SparkUdtMetadata {
                    jvm_class: jvm_class.clone(),
                    python_class: python_class.clone(),
                    serialized_python_class: serialized_python_class.clone(),
                };
                metadata.insert(
                    spec::SAIL_SPARK_UDT_METADATA_KEY.to_string(),
                    serde_json::to_string(&udt).map_err(|e| {
                        CommonError::internal(format!("failed to serialize UDT metadata: {e}"))
                    })?,
                );
                sql_type
            }
            spec::DataType::Geometry { srid } => {
                validate_geometry_srid(*srid)?;
                // Add geoarrow extension type metadata for WKB-encoded geometries.
                // ARROW:extension:* keys follow the Apache Arrow extension type standard
                // and are automatically filtered from Spark client responses.
                // Edges default to planar in GeoArrow, so we omit them for Geometry.
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    GeoArrowWkbType::NAME.to_string(),
                );
                let mut ext = json!({});
                if let Some(crs) = srid_to_crs(*srid)? {
                    ext["crs"] = serde_json::Value::String(crs);
                }
                metadata.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), ext.to_string());
                data_type
            }
            spec::DataType::Geography { srid, algorithm: _ } => {
                validate_geography_srid(*srid)?;
                // Add geoarrow extension type metadata for WKB-encoded geographies.
                // ARROW:extension:* keys follow the Apache Arrow extension type standard
                // and are automatically filtered from Spark client responses.
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    GeoArrowWkbType::NAME.to_string(),
                );
                let mut ext = json!({"edges": "spherical"});
                if let Some(crs) = srid_to_crs(*srid)? {
                    ext["crs"] = serde_json::Value::String(crs);
                }
                metadata.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), ext.to_string());
                data_type
            }
            spec::DataType::Uuid => {
                metadata.insert(EXTENSION_TYPE_NAME_KEY.to_string(), Uuid::NAME.to_string());
                metadata.remove(EXTENSION_TYPE_METADATA_KEY);
                data_type
            }
            spec::DataType::Variant => {
                metadata.insert(
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    VariantType::NAME.to_string(),
                );
                data_type
            }
            x => x,
        };
        Ok(
            adt::Field::new(name, self.resolve_data_type(data_type)?, *nullable)
                .with_metadata(metadata),
        )
    }

    pub fn resolve_fields(&self, fields: &spec::Fields) -> CommonResult<adt::Fields> {
        let fields = fields
            .into_iter()
            .map(|f| self.resolve_field(f))
            .collect::<CommonResult<Vec<_>>>()?;
        Ok(adt::Fields::from(fields))
    }

    pub fn resolve_schema(&self, schema: spec::Schema) -> CommonResult<adt::Schema> {
        let fields = self.resolve_fields(&schema.fields)?;
        Ok(adt::Schema::new(fields))
    }

    pub fn resolve_time_unit(time_unit: &spec::TimeUnit) -> CommonResult<adt::TimeUnit> {
        match time_unit {
            spec::TimeUnit::Second => Ok(adt::TimeUnit::Second),
            spec::TimeUnit::Millisecond => Ok(adt::TimeUnit::Millisecond),
            spec::TimeUnit::Microsecond => Ok(adt::TimeUnit::Microsecond),
            spec::TimeUnit::Nanosecond => Ok(adt::TimeUnit::Nanosecond),
        }
    }

    pub fn resolve_union_mode(union_mode: &spec::UnionMode) -> adt::UnionMode {
        match union_mode {
            spec::UnionMode::Sparse => adt::UnionMode::Sparse,
            spec::UnionMode::Dense => adt::UnionMode::Dense,
        }
    }

    pub fn resolve_timezone(
        &self,
        timestamp_type: &spec::TimestampType,
    ) -> CommonResult<Option<Arc<str>>> {
        match timestamp_type {
            spec::TimestampType::Configured => match self.default_timestamp_ltz {
                true => Ok(Some(Arc::clone(&self.session_timezone))),
                false => Ok(None),
            },
            spec::TimestampType::WithLocalTimeZone => Ok(Some(Arc::clone(&self.session_timezone))),
            spec::TimestampType::WithoutTimeZone => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ree(run_end: adt::DataType, value: adt::DataType) -> adt::DataType {
        adt::DataType::RunEndEncoded(
            Arc::new(adt::Field::new("run_ends", run_end, false)),
            Arc::new(adt::Field::new("values", value, true)),
        )
    }

    fn one_col_schema(dt: adt::DataType) -> adt::Schema {
        adt::Schema::new(vec![adt::Field::new("c", dt, true)])
    }

    #[test]
    fn test_coalesce_batch_size() {
        assert_eq!(
            coalesce_batch_size(&one_col_schema(adt::DataType::Int64), 50_000),
            Some(50_000)
        );
        let dict_utf8 = one_col_schema(adt::DataType::Dictionary(
            Box::new(adt::DataType::Int32),
            Box::new(adt::DataType::Utf8),
        ));
        assert_eq!(coalesce_batch_size(&dict_utf8, 8_192), None);
        assert_eq!(run_end_batch_size(&dict_utf8, 50_000), Some(50_000));

        let ree_i16 = ree(adt::DataType::Int16, adt::DataType::Int32);
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i16.clone()), 8_192),
            Some(8_192)
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i16.clone()), 50_000),
            Some(i16::MAX as usize)
        );
        let in_struct =
            adt::DataType::Struct(vec![adt::Field::new("inner", ree_i16.clone(), true)].into());
        assert_eq!(
            coalesce_batch_size(&one_col_schema(in_struct), 50_000),
            Some(i16::MAX as usize)
        );
        let in_fsl_1 = adt::DataType::FixedSizeList(
            Arc::new(adt::Field::new("item", ree_i16.clone(), true)),
            1,
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(in_fsl_1), 50_000),
            Some(i16::MAX as usize)
        );

        for container in [
            adt::DataType::List(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::LargeList(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::ListView(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::LargeListView(Arc::new(adt::Field::new("item", ree_i16.clone(), true))),
            adt::DataType::FixedSizeList(Arc::new(adt::Field::new("item", ree_i16, true)), 2),
        ] {
            assert_eq!(coalesce_batch_size(&one_col_schema(container), 8_192), None);
        }

        let ree_i32 = ree(adt::DataType::Int32, adt::DataType::Utf8);
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i32.clone()), 50_000),
            Some(50_000)
        );
        assert_eq!(
            coalesce_batch_size(&one_col_schema(ree_i32.clone()), usize::MAX),
            Some(i32::MAX as usize)
        );
        let list_ree_i32 = adt::DataType::List(Arc::new(adt::Field::new("item", ree_i32, true)));
        assert_eq!(
            coalesce_batch_size(&one_col_schema(list_ree_i32), 8_192),
            None
        );

        let list_ree_i64 = adt::DataType::List(Arc::new(adt::Field::new(
            "item",
            ree(adt::DataType::Int64, adt::DataType::Utf8),
            true,
        )));
        assert_eq!(
            coalesce_batch_size(&one_col_schema(list_ree_i64), 50_000),
            Some(50_000)
        );
    }

    #[test]
    fn test_map_dictionaries_all_containers_and_unions() -> Result<(), adt::ArrowError> {
        let dict_i8_utf8 =
            adt::DataType::Dictionary(Box::new(adt::DataType::Int8), Box::new(adt::DataType::Utf8));
        let stacked = adt::DataType::Dictionary(
            Box::new(adt::DataType::UInt8),
            Box::new(dict_i8_utf8.clone()),
        );
        assert_eq!(without_dictionaries(&stacked), adt::DataType::Utf8);

        let unchanged_child = Arc::new(adt::Field::new("plain", adt::DataType::Int64, false));
        let mut meta = HashMap::new();
        meta.insert("k".to_string(), "v".to_string());
        let dict_child =
            Arc::new(adt::Field::new("d", dict_i8_utf8.clone(), true).with_metadata(meta.clone()));
        let expected_plain_child =
            Arc::new(adt::Field::new("d", adt::DataType::Utf8, true).with_metadata(meta));

        for mode in [adt::UnionMode::Sparse, adt::UnionMode::Dense] {
            let union_dt = adt::DataType::Union(
                adt::UnionFields::try_new(
                    vec![2, 7],
                    vec![Arc::clone(&unchanged_child), Arc::clone(&dict_child)],
                )?,
                mode,
            );
            assert!(contains_dictionary(&union_dt));
            let stripped = without_dictionaries(&union_dt);
            assert!(!contains_dictionary(&stripped));
            let expected = adt::DataType::Union(
                adt::UnionFields::try_new(
                    vec![2, 7],
                    vec![
                        Arc::clone(&unchanged_child),
                        Arc::clone(&expected_plain_child),
                    ],
                )?,
                mode,
            );
            assert_eq!(stripped, expected);
            if let adt::DataType::Union(fields, _) = &stripped {
                let first = fields.iter().next().map(|(_, f)| f);
                assert!(first.is_some_and(|f| Arc::ptr_eq(f, &unchanged_child)));
            }
        }

        let map_entries = adt::Field::new(
            "entries",
            adt::DataType::Struct(
                vec![
                    adt::Field::new("key", dict_i8_utf8.clone(), false),
                    adt::Field::new("value", stacked, true),
                ]
                .into(),
            ),
            false,
        );
        let nested = adt::DataType::Struct(
            vec![
                Arc::clone(&unchanged_child),
                Arc::new(adt::Field::new(
                    "list",
                    adt::DataType::List(Arc::clone(&dict_child)),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "large_list",
                    adt::DataType::LargeList(Arc::clone(&dict_child)),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "fsl",
                    adt::DataType::FixedSizeList(Arc::clone(&dict_child), 3),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "lv",
                    adt::DataType::ListView(Arc::clone(&dict_child)),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "llv",
                    adt::DataType::LargeListView(Arc::clone(&dict_child)),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "map",
                    adt::DataType::Map(Arc::new(map_entries), true),
                    true,
                )),
                Arc::new(adt::Field::new(
                    "ree",
                    ree(adt::DataType::Int16, dict_i8_utf8),
                    true,
                )),
            ]
            .into(),
        );
        let stripped_nested = without_dictionaries(&nested);
        assert!(!contains_dictionary(&stripped_nested));
        if let adt::DataType::Struct(fields) = &stripped_nested {
            assert!(Arc::ptr_eq(&fields[0], &unchanged_child));
        }
        Ok(())
    }
}
