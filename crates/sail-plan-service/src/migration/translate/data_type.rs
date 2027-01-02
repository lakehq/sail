// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{
    DataType as ArrowDataType, Field as ArrowField, IntervalUnit as ArrowIntervalUnit,
    TimeUnit as ArrowTimeUnit,
};
use sail_common::spec;
use sail_common_datafusion::data_type::DataTypeResolver;
use sail_common_datafusion::utils::datetime::resolve_spark_timezone;
use sail_plan_backend::arrow::{data_type_to_arrow, field_to_arrow};
use sail_plan_core::graph::{
    DataType, DataTypeId, Field, IntervalUnit, Metadata, Origin, PlanContext, PlanGraph, Schema,
    TimeUnit, TimestampZone,
};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;
use crate::operation::CatalogLookupState;

/// Translates a standalone `spec::DataType` into an Arrow `DataType` using the unified IR type
/// translator under `plan_context`.
pub(crate) fn spec_data_type_to_arrow(
    data_type: &spec::DataType,
    plan_context: &PlanContext,
) -> PlanServiceResult<ArrowDataType> {
    let mut catalog_state = CatalogLookupState::new();
    let mut translator = SpecTranslator {
        graph: PlanGraph::from_empty(plan_context.clone(), true, Origin::none()),
        origins: OriginMap::new(),
        catalog_state: &mut catalog_state,
        next_lambda_id: 0,
    };
    let dt_id = translator.translate_data_type(data_type)?;
    Ok(data_type_to_arrow(
        translator.graph.symbols(),
        translator.graph.data_types(),
        dt_id,
    )?)
}

/// Translates a standalone `spec::Field` into an Arrow `Field` using the unified IR type
/// translator under `plan_context`, preserving field-level metadata such as `TIME(p)` precision.
pub(crate) fn spec_field_to_arrow(
    field: &spec::Field,
    plan_context: &PlanContext,
) -> PlanServiceResult<ArrowField> {
    let mut catalog_state = CatalogLookupState::new();
    let mut translator = SpecTranslator {
        graph: PlanGraph::from_empty(plan_context.clone(), true, Origin::none()),
        origins: OriginMap::new(),
        catalog_state: &mut catalog_state,
        next_lambda_id: 0,
    };
    let core_field = translator.translate_field(field)?;
    Ok(field_to_arrow(
        translator.graph.symbols(),
        translator.graph.data_types(),
        &core_field,
    )?)
}

pub(crate) fn data_type_resolver_for_context(
    plan_context: &PlanContext,
    use_large_var_types: bool,
) -> DataTypeResolver {
    let semantic = &plan_context.semantic;
    DataTypeResolver {
        session_timezone: Arc::from(resolve_spark_timezone(&semantic.session_timezone).as_ref()),
        default_timestamp_ltz: !semantic.default_timestamp_type_ntz,
        use_large_var_types,
    }
}

impl SpecTranslator<'_> {
    pub(crate) fn translate_schema(&mut self, schema: &spec::Schema) -> PlanServiceResult<Schema> {
        let fields = schema
            .fields
            .iter()
            .map(|f| self.translate_field(f))
            .collect::<PlanServiceResult<Vec<_>>>()?;
        Ok(Schema {
            fields,
            metadata: Metadata::empty(),
        })
    }

    pub(crate) fn translate_data_type(
        &mut self,
        data_type: &spec::DataType,
    ) -> PlanServiceResult<DataTypeId> {
        let arrow_dt = self.data_type_resolver().resolve_data_type(data_type)?;
        self.translate_arrow_data_type(&arrow_dt)
    }

    fn translate_field(&mut self, field: &spec::Field) -> PlanServiceResult<Field> {
        let arrow_field = self.data_type_resolver().resolve_field(field)?;
        self.translate_arrow_field(&arrow_field)
    }

    fn translate_arrow_field(&mut self, field: &ArrowField) -> PlanServiceResult<Field> {
        let name = self.intern(field.name())?;
        let data_type = self.translate_arrow_data_type(field.data_type())?;
        let pairs: Vec<(String, String)> = field
            .metadata()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let metadata = self.translate_metadata_pairs(&pairs)?;
        Ok(Field::new(name, data_type, field.is_nullable()).with_metadata(metadata))
    }

    fn translate_arrow_data_type(
        &mut self,
        data_type: &ArrowDataType,
    ) -> PlanServiceResult<DataTypeId> {
        let data_type = match data_type {
            ArrowDataType::Null => DataType::Null,
            ArrowDataType::Boolean => DataType::Boolean,
            ArrowDataType::Int8 => DataType::Int8,
            ArrowDataType::Int16 => DataType::Int16,
            ArrowDataType::Int32 => DataType::Int32,
            ArrowDataType::Int64 => DataType::Int64,
            ArrowDataType::UInt8 => DataType::UInt8,
            ArrowDataType::UInt16 => DataType::UInt16,
            ArrowDataType::UInt32 => DataType::UInt32,
            ArrowDataType::UInt64 => DataType::UInt64,
            ArrowDataType::Float16 => DataType::Float16,
            ArrowDataType::Float32 => DataType::Float32,
            ArrowDataType::Float64 => DataType::Float64,
            ArrowDataType::Decimal128(precision, scale) => DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            ArrowDataType::Decimal256(precision, scale) => DataType::Decimal256 {
                precision: *precision,
                scale: *scale,
            },
            ArrowDataType::Utf8 => DataType::Utf8,
            ArrowDataType::LargeUtf8 => DataType::LargeUtf8,
            ArrowDataType::Utf8View => DataType::Utf8View,
            ArrowDataType::Binary => DataType::Binary,
            ArrowDataType::LargeBinary => DataType::LargeBinary,
            ArrowDataType::BinaryView => DataType::BinaryView,
            ArrowDataType::FixedSizeBinary(size) => DataType::FixedSizeBinary { size: *size },
            ArrowDataType::Date32 => DataType::Date32,
            ArrowDataType::Date64 => DataType::Date64,
            ArrowDataType::Time32(unit) => DataType::Time32 {
                unit: arrow_time_unit_to_core(*unit),
            },
            ArrowDataType::Time64(unit) => DataType::Time64 {
                unit: arrow_time_unit_to_core(*unit),
            },
            ArrowDataType::Timestamp(unit, tz) => DataType::Timestamp {
                unit: arrow_time_unit_to_core(*unit),
                zone: match tz {
                    Some(z) => TimestampZone::Named(self.intern(z)?),
                    None => TimestampZone::None,
                },
            },
            ArrowDataType::Duration(unit) => DataType::Duration {
                unit: arrow_time_unit_to_core(*unit),
            },
            ArrowDataType::Interval(unit) => DataType::Interval {
                unit: match unit {
                    ArrowIntervalUnit::YearMonth => IntervalUnit::YearMonth,
                    ArrowIntervalUnit::DayTime => IntervalUnit::DayTime,
                    ArrowIntervalUnit::MonthDayNano => IntervalUnit::MonthDayNanosecond,
                },
            },
            ArrowDataType::List(item) => DataType::List {
                item: self.translate_arrow_field(item)?,
            },
            ArrowDataType::LargeList(item) => DataType::LargeList {
                item: self.translate_arrow_field(item)?,
            },
            ArrowDataType::FixedSizeList(item, length) => DataType::FixedSizeList {
                item: self.translate_arrow_field(item)?,
                length: *length,
            },
            ArrowDataType::Struct(fields) => {
                let converted_fields = fields
                    .iter()
                    .map(|field| self.translate_arrow_field(field))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                DataType::Struct {
                    fields: converted_fields,
                }
            }
            ArrowDataType::Map(entries, keys_sorted) => {
                let entry_name = self.intern(entries.name())?;
                let ArrowDataType::Struct(kv_fields) = entries.data_type() else {
                    return Err(PlanServiceError::InvalidInput(
                        "invalid Arrow Map entries field".to_string(),
                    ));
                };
                if kv_fields.len() != 2 {
                    return Err(PlanServiceError::InvalidInput(
                        "invalid Arrow Map key/value field count".to_string(),
                    ));
                }
                let key = self.translate_arrow_field(&kv_fields[0])?;
                let value = self.translate_arrow_field(&kv_fields[1])?;
                DataType::Map {
                    entry_name,
                    key,
                    value,
                    keys_sorted: *keys_sorted,
                }
            }
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "data type {other:?} is not yet supported"
                )));
            }
        };
        self.add_data_type(data_type)
    }
}

fn arrow_time_unit_to_core(unit: ArrowTimeUnit) -> TimeUnit {
    match unit {
        ArrowTimeUnit::Second => TimeUnit::Second,
        ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}
