// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
    new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes as adt;
use datafusion_common::ScalarValue;
use datafusion_common::scalar::ScalarStructBuilder;
use sail_common::spec::{
    self, Literal, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
};
use sail_common_datafusion::array::record_batch::cast_array_positionally_recursively;
use sail_common_datafusion::time_truncate::truncate_array_time_to_field;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) fn resolve_literal(
        &self,
        literal: Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<ScalarValue> {
        match literal {
            Literal::Null => Ok(ScalarValue::Null),
            Literal::Boolean { value } => Ok(ScalarValue::Boolean(value)),
            Literal::Int8 { value } => Ok(ScalarValue::Int8(value)),
            Literal::Int16 { value } => Ok(ScalarValue::Int16(value)),
            Literal::Int32 { value } => Ok(ScalarValue::Int32(value)),
            Literal::Int64 { value } => Ok(ScalarValue::Int64(value)),
            Literal::UInt8 { value } => Ok(ScalarValue::UInt8(value)),
            Literal::UInt16 { value } => Ok(ScalarValue::UInt16(value)),
            Literal::UInt32 { value } => Ok(ScalarValue::UInt32(value)),
            Literal::UInt64 { value } => Ok(ScalarValue::UInt64(value)),
            Literal::Float16 { value } => Ok(ScalarValue::Float16(value)),
            Literal::Float32 { value } => Ok(ScalarValue::Float32(value)),
            Literal::Float64 { value } => Ok(ScalarValue::Float64(value)),
            Literal::TimestampSecond {
                seconds,
                timestamp_type,
            } => {
                let timezone = self.resolve_timezone(&timestamp_type)?;
                Ok(ScalarValue::TimestampSecond(seconds, timezone))
            }
            Literal::TimestampMillisecond {
                milliseconds,
                timestamp_type,
            } => {
                let timezone = self.resolve_timezone(&timestamp_type)?;
                Ok(ScalarValue::TimestampMillisecond(milliseconds, timezone))
            }
            Literal::TimestampMicrosecond {
                microseconds,
                timestamp_type,
            } => {
                let timezone = self.resolve_timezone(&timestamp_type)?;
                Ok(ScalarValue::TimestampMicrosecond(microseconds, timezone))
            }
            Literal::TimestampNanosecond {
                nanoseconds,
                timestamp_type,
            } => {
                let timezone = self.resolve_timezone(&timestamp_type)?;
                Ok(ScalarValue::TimestampNanosecond(nanoseconds, timezone))
            }
            Literal::Date32 { days } => Ok(ScalarValue::Date32(days)),
            Literal::Date64 { milliseconds } => Ok(ScalarValue::Date64(milliseconds)),
            Literal::Time32Second { seconds } => Ok(ScalarValue::Time32Second(seconds)),
            Literal::Time32Millisecond { milliseconds } => {
                Ok(ScalarValue::Time32Millisecond(milliseconds))
            }
            Literal::Time64Microsecond { microseconds, .. } => {
                Ok(ScalarValue::Time64Microsecond(microseconds))
            }
            Literal::Time64Nanosecond { nanoseconds, .. } => {
                Ok(ScalarValue::Time64Nanosecond(nanoseconds))
            }
            Literal::DurationSecond { seconds } => Ok(ScalarValue::DurationSecond(seconds)),
            Literal::DurationMillisecond { milliseconds } => {
                Ok(ScalarValue::DurationMillisecond(milliseconds))
            }
            Literal::DurationMicrosecond { microseconds } => {
                Ok(ScalarValue::DurationMicrosecond(microseconds))
            }
            Literal::DurationNanosecond { nanoseconds } => {
                Ok(ScalarValue::DurationNanosecond(nanoseconds))
            }
            Literal::IntervalYearMonth { months, .. } => Ok(ScalarValue::IntervalYearMonth(months)),
            Literal::IntervalDayTimeMicrosecond { microseconds, .. } => {
                Ok(ScalarValue::DurationMicrosecond(microseconds))
            }
            Literal::IntervalDayTime { value } => {
                if let Some(value) = value {
                    Ok(ScalarValue::IntervalDayTime(Some(
                        adt::IntervalDayTime::new(value.days, value.milliseconds),
                    )))
                } else {
                    Ok(ScalarValue::IntervalDayTime(None))
                }
            }
            Literal::IntervalMonthDayNano { value } => {
                if let Some(value) = value {
                    Ok(ScalarValue::IntervalMonthDayNano(Some(
                        adt::IntervalMonthDayNanoType::make_value(
                            value.months,
                            value.days,
                            value.nanoseconds,
                        ),
                    )))
                } else {
                    Ok(ScalarValue::IntervalMonthDayNano(None))
                }
            }
            Literal::Binary { value } => Ok(ScalarValue::Binary(value)),
            Literal::FixedSizeBinary { size, value } => {
                if size < 0 {
                    return Err(PlanError::invalid(format!(
                        "FixedSizeBinary size cannot be negative: {size}"
                    )));
                }
                Ok(ScalarValue::FixedSizeBinary(size, value))
            }
            Literal::LargeBinary { value } => Ok(ScalarValue::LargeBinary(value)),
            Literal::BinaryView { value } => Ok(ScalarValue::BinaryView(value)),
            Literal::Utf8 { value } => Ok(ScalarValue::Utf8(value)),
            Literal::LargeUtf8 { value } => Ok(ScalarValue::LargeUtf8(value)),
            Literal::Utf8View { value } => Ok(ScalarValue::Utf8View(value)),
            Literal::List {
                data_type,
                nullable,
                values,
            } => {
                let item_field = Arc::new(self.resolve_field(
                    &spec::Field {
                        name: adt::Field::LIST_FIELD_DEFAULT_NAME.to_string(),
                        data_type,
                        nullable,
                        metadata: vec![],
                    },
                    state,
                )?);
                if let Some(values) = values {
                    let arr = self.resolve_literal_elements_array(values, &item_field, state)?;
                    let offsets = OffsetBuffer::from_lengths([arr.len()]);
                    Ok(ScalarValue::List(Arc::new(ListArray::try_new(
                        item_field, offsets, arr, None,
                    )?)))
                } else {
                    let list_type = adt::DataType::List(item_field);
                    Ok(ScalarValue::List(
                        new_null_array(&list_type, 1)
                            .as_list::<i32>()
                            .to_owned()
                            .into(),
                    ))
                }
            }
            Literal::FixedSizeList {
                length,
                data_type,
                nullable,
                values,
            } => {
                if length < 0 {
                    return Err(PlanError::invalid(format!(
                        "FixedSizeList length cannot be negative: {length}"
                    )));
                }
                let item_field = Arc::new(self.resolve_field(
                    &spec::Field {
                        name: adt::Field::LIST_FIELD_DEFAULT_NAME.to_string(),
                        data_type,
                        nullable,
                        metadata: vec![],
                    },
                    state,
                )?);
                if let Some(values) = values {
                    let arr = self.resolve_literal_elements_array(values, &item_field, state)?;
                    Ok(ScalarValue::FixedSizeList(Arc::new(
                        FixedSizeListArray::try_new_with_length(item_field, length, arr, None, 1)?,
                    )))
                } else {
                    let list_type = adt::DataType::FixedSizeList(item_field, length);
                    Ok(ScalarValue::FixedSizeList(
                        new_null_array(&list_type, 1)
                            .as_fixed_size_list()
                            .to_owned()
                            .into(),
                    ))
                }
            }
            Literal::LargeList {
                data_type,
                nullable,
                values,
            } => {
                let item_field = Arc::new(self.resolve_field(
                    &spec::Field {
                        name: adt::Field::LIST_FIELD_DEFAULT_NAME.to_string(),
                        data_type,
                        nullable,
                        metadata: vec![],
                    },
                    state,
                )?);
                if let Some(values) = values {
                    let arr = self.resolve_literal_elements_array(values, &item_field, state)?;
                    let offsets = OffsetBuffer::from_lengths([arr.len()]);
                    Ok(ScalarValue::LargeList(Arc::new(LargeListArray::try_new(
                        item_field, offsets, arr, None,
                    )?)))
                } else {
                    let list_type = adt::DataType::LargeList(item_field);
                    Ok(ScalarValue::LargeList(
                        new_null_array(&list_type, 1)
                            .as_list::<i64>()
                            .to_owned()
                            .into(),
                    ))
                }
            }
            Literal::Struct { data_type, values } => {
                let data_type = self.resolve_data_type(&data_type, state)?;
                let fields = match &data_type {
                    adt::DataType::Struct(fields) => fields.clone(),
                    _ => return Err(PlanError::invalid("expected struct type")),
                };

                if let Some(values) = values {
                    if values.len() != fields.len() {
                        return Err(PlanError::invalid(
                            "Struct values and fields must have the same length",
                        ));
                    }
                    let mut builder = ScalarStructBuilder::new();
                    for (literal, field) in values.into_iter().zip(&fields) {
                        let scalar = self.resolve_literal(literal, state)?;
                        let array = if scalar.is_null() {
                            new_null_array(field.data_type(), 1)
                        } else {
                            let arr = scalar.to_array_of_size(1)?;
                            let arr = cast_array_positionally_recursively(&arr, field.data_type())?;
                            truncate_array_time_to_field(&arr, field)?
                        };
                        builder = builder.with_array(Arc::clone(field), array);
                    }
                    Ok(builder.build()?)
                } else {
                    Ok(ScalarValue::Struct(
                        new_null_array(&adt::DataType::Struct(fields), 1)
                            .as_struct()
                            .to_owned()
                            .into(),
                    ))
                }
            }
            Literal::Union {
                union_fields,
                union_mode,
                value,
            } => {
                let (type_ids, fields): (Vec<_>, Vec<_>) = union_fields
                    .iter()
                    .map(|(index, field)| Ok((index, self.resolve_field(field, state)?)))
                    .collect::<PlanResult<Vec<_>>>()?
                    .into_iter()
                    .unzip();
                let union_fields = adt::UnionFields::try_new(type_ids, fields)?;
                let union_mode = match union_mode {
                    spec::UnionMode::Sparse => adt::UnionMode::Sparse,
                    spec::UnionMode::Dense => adt::UnionMode::Dense,
                };
                let value = if let Some((index, literal)) = value {
                    let scalar = self.resolve_literal(*literal, state)?;
                    Some((index, Box::new(scalar)))
                } else {
                    None
                };
                Ok(ScalarValue::Union(value, union_fields, union_mode))
            }
            Literal::Dictionary {
                key_type,
                value_type: _,
                value,
            } => {
                let key_type = self.resolve_data_type(&key_type, state)?;
                if let Some(value) = value {
                    let value = self.resolve_literal(*value, state)?;
                    Ok(ScalarValue::Dictionary(Box::new(key_type), Box::new(value)))
                } else {
                    Ok(ScalarValue::Dictionary(
                        Box::new(key_type),
                        Box::new(ScalarValue::Null),
                    ))
                }
            }
            Literal::Decimal128 {
                precision,
                scale,
                value,
            } => Ok(ScalarValue::Decimal128(value, precision, scale)),
            Literal::Decimal256 {
                precision,
                scale,
                value,
            } => Ok(ScalarValue::Decimal256(value, precision, scale)),
            Literal::Map {
                key_type,
                value_type,
                value_type_nullable,
                keys,
                values,
            } => {
                let fields = spec::Fields::from(vec![
                    spec::Field {
                        name: SAIL_MAP_KEY_FIELD_NAME.to_string(),
                        data_type: key_type,
                        nullable: false,
                        metadata: vec![],
                    },
                    spec::Field {
                        name: SAIL_MAP_VALUE_FIELD_NAME.to_string(),
                        data_type: value_type,
                        nullable: value_type_nullable,
                        metadata: vec![],
                    },
                ]);
                let key_value_fields = self.resolve_fields(&fields, state)?;
                let field = Arc::new(adt::Field::new(
                    SAIL_MAP_FIELD_NAME,
                    adt::DataType::Struct(key_value_fields.clone()),
                    false,
                ));
                if let (Some(keys), Some(values)) = (keys, values) {
                    if keys.len() != values.len() {
                        return Err(PlanError::invalid(
                            "Map keys and values must have the same length",
                        ));
                    }
                    let [key_field, value_field] = key_value_fields.as_ref() else {
                        return Err(PlanError::internal("expected 2 map entry fields"));
                    };
                    let keys = self.resolve_literal_elements_array(keys, key_field, state)?;
                    let values = self.resolve_literal_elements_array(values, value_field, state)?;
                    let keys_len = keys.len();
                    let struct_array =
                        StructArray::try_new(key_value_fields, vec![keys, values], None)?;
                    let offsets = OffsetBuffer::from_lengths([keys_len]);
                    let map_array = Arc::new(MapArray::try_new(
                        field,
                        offsets,
                        struct_array,
                        None,
                        false,
                    )?);
                    Ok(ScalarValue::Map(map_array))
                } else {
                    Ok(ScalarValue::Map(
                        new_null_array(&adt::DataType::Map(field, false), 1)
                            .as_map()
                            .to_owned()
                            .into(),
                    ))
                }
            }
        }
    }

    fn resolve_literal_elements_array(
        &self,
        literals: Vec<Literal>,
        target_field: &adt::Field,
        state: &mut PlanResolverState,
    ) -> PlanResult<ArrayRef> {
        let target_type = target_field.data_type();
        if literals.is_empty() {
            return Ok(new_empty_array(target_type));
        }
        let mut scalars = Vec::with_capacity(literals.len());
        let mut all_match_target = true;
        for literal in literals {
            let scalar = self.resolve_literal(literal, state)?;
            let scalar = if scalar.data_type().is_null() && !target_type.is_null() {
                match ScalarValue::try_from(target_type) {
                    Ok(typed_null) => typed_null,
                    Err(_) => scalar,
                }
            } else {
                scalar
            };
            if scalar.data_type() != *target_type {
                all_match_target = false;
            }
            scalars.push(scalar);
        }
        let array = if all_match_target {
            ScalarValue::iter_to_array(scalars)?
        } else {
            let arrays = scalars
                .into_iter()
                .map(|scalar| -> PlanResult<ArrayRef> {
                    if scalar.is_null() {
                        Ok(new_null_array(target_type, 1))
                    } else {
                        let arr = scalar.to_array_of_size(1)?;
                        Ok(cast_array_positionally_recursively(&arr, target_type)?)
                    }
                })
                .collect::<PlanResult<Vec<_>>>()?;
            let refs: Vec<&dyn datafusion::arrow::array::Array> =
                arrays.iter().map(AsRef::as_ref).collect();
            datafusion::arrow::compute::concat(&refs)?
        };
        Ok(truncate_array_time_to_field(&array, target_field)?)
    }
}
