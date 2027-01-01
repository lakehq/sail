// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field};
use datafusion_common::{Result, plan_err};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::lakesource::LakeSource;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::variant::is_variant_storage_field;

pub(in crate::services::command::write::replace) fn replace_matching_nested_type(
    target: &Field,
    source: &Field,
    by_name: bool,
    key: bool,
    cast_keys: bool,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> Result<DataType> {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        (true, true) => return Ok(source_type.clone()),
        (true, false) if !can_cast_to_variant(source, false) => {
            return plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast {source_type} to VARIANT for REPLACE USING or REPLACE ON"
            );
        }
        (true, false) => return Ok(target_type.clone()),
        (false, true) if target_type.is_nested() => {
            return plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast VARIANT to {target_type} for REPLACE USING or REPLACE ON"
            );
        }
        (false, true) => return Ok(target_type.clone()),
        (false, false) => {}
    }
    let child = |t: &Field, s: &Field| -> Result<Arc<Field>> {
        let data_type =
            replace_matching_nested_type(t, s, by_name, key, cast_keys, merge_schema, widening)?;
        let nullable = s.is_nullable() || t.is_nullable();
        let field = if is_variant_storage_field(t) != is_variant_storage_field(s) {
            t.clone().with_nullable(nullable).with_data_type(data_type)
        } else {
            s.clone()
                .with_name(t.name())
                .with_nullable(nullable)
                .with_data_type(data_type)
        };
        Ok(Arc::new(field))
    };
    match (target_type, source_type) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            if (!by_name || cast_keys) && right.len() < left.len() {
                return plan_err!(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON"
                );
            }
            if key && left.len() != right.len() {
                return plan_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position"
                );
            }
            let fields = right
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let t = if by_name {
                        left.iter()
                            .find(|t| spark_case_insensitive_name_eq(t.name(), s.name()))
                    } else {
                        left.get(i)
                    };
                    match t {
                        Some(t) => child(t, s),
                        None if merge_schema && !key => Ok(Arc::new(nullable_query_field(s))),
                        None => plan_err!(
                            "[DELTA_METADATA_MISMATCH] Unexpected nested field `{}` for REPLACE USING or REPLACE ON",
                            s.name()
                        ),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            if by_name
                && cast_keys
                && left.iter().any(|t| {
                    !right
                        .iter()
                        .any(|s| spark_case_insensitive_name_eq(t.name(), s.name()))
                })
            {
                return plan_err!(
                    "[DELTA_INSERT_COLUMN_ARITY_MISMATCH] Not enough nested fields for REPLACE USING or REPLACE ON"
                );
            }
            if key
                && by_name
                && left.iter().zip(&fields).zip(right).any(|((l, post), pre)| {
                    !spark_case_insensitive_name_eq(l.name(), post.name())
                        && (!same_delta_positional_type(l.data_type(), post.data_type())
                            || (!cast_keys
                                && !same_delta_positional_type(l.data_type(), pre.data_type())))
                })
            {
                return plan_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] Cannot compare struct fields by position"
                );
            }
            Ok(DataType::Struct(fields.into()))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::List(s)) => {
            Ok(DataType::List(child(t, s)?))
        }
        (DataType::List(t) | DataType::LargeList(t), DataType::LargeList(s)) => {
            Ok(DataType::LargeList(child(t, s)?))
        }
        (DataType::Map(t, _), DataType::Map(s, sorted)) => Ok(DataType::Map(child(t, s)?, *sorted)),
        _ if by_name && merge_schema => Ok(source_type.clone()),
        _ if widening
            .is_some_and(|delta| delta.supports_type_widening(target_type, source_type)) =>
        {
            Ok(source_type.clone())
        }
        _ => Ok(target_type.clone()),
    }
}

pub(in crate::services::command::write::replace) fn compatible_delta_write_type(
    target: &Field,
    source: &Field,
    merge_schema: bool,
    widening: Option<&dyn LakeSource>,
) -> bool {
    let (target_type, source_type) = (target.data_type(), source.data_type());
    match (
        is_variant_storage_field(target),
        is_variant_storage_field(source),
    ) {
        (true, true) => return true,
        (true, false) => return source_type.is_null(),
        (false, true) => return false,
        (false, false) => {}
    }
    match (target_type, source_type) {
        (_, DataType::Null) => true,
        (DataType::Int16 | DataType::Int32, DataType::Int8)
        | (DataType::Int32, DataType::Int16) => true,
        (DataType::Struct(left), DataType::Struct(right)) => right.iter().all(|r| {
            left.iter()
                .find(|l| spark_case_insensitive_name_eq(l.name(), r.name()))
                .map_or(merge_schema, |l| {
                    compatible_delta_write_type(l, r, merge_schema, widening)
                })
        }),
        (
            DataType::List(l) | DataType::LargeList(l),
            DataType::List(r) | DataType::LargeList(r),
        )
        | (DataType::Map(l, _), DataType::Map(r, _)) => {
            compatible_delta_write_type(l, r, merge_schema, widening)
        }
        _ => {
            target_type.equals_datatype(source_type)
                || same_delta_column_type(target_type, source_type)
                || widening
                    .is_some_and(|delta| delta.supports_type_widening(target_type, source_type))
        }
    }
}

pub(in crate::services::command::write::replace) fn can_cast_to_variant(
    field: &Field,
    in_list: bool,
) -> bool {
    if is_variant_storage_field(field) {
        return true;
    }
    match field.data_type() {
        DataType::Null => !in_list,
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(_, _)
        | DataType::Time32(_)
        | DataType::Time64(_) => true,
        DataType::List(elem)
        | DataType::LargeList(elem)
        | DataType::FixedSizeList(elem, _)
        | DataType::ListView(elem)
        | DataType::LargeListView(elem) => can_cast_to_variant(elem, true),
        DataType::Dictionary(_, value) => {
            can_cast_to_variant(&Field::new("", value.as_ref().clone(), true), in_list)
        }
        _ => false,
    }
}

pub(in crate::services::command::write::replace) fn requires_nested_struct_cast(
    source: &DataType,
    target: &DataType,
) -> bool {
    match (source, target) {
        (DataType::Struct(src), DataType::Struct(dst)) => {
            src.len() != dst.len()
                || src.iter().zip(dst.iter()).any(|(s, d)| {
                    s.name() != d.name()
                        || requires_nested_struct_cast(s.data_type(), d.data_type())
                })
        }
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) if sn == tn => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => {
            requires_nested_struct_cast(s.data_type(), t.data_type())
        }
        _ => false,
    }
}

pub(in crate::services::command::write::replace) fn nested_struct_fields_subset(
    source: &DataType,
    target: &DataType,
) -> bool {
    match (source, target) {
        (DataType::Struct(src), DataType::Struct(dst)) => src.iter().all(|s| {
            dst.iter()
                .find(|d| d.name() == s.name())
                .is_some_and(|d| nested_struct_fields_subset(s.data_type(), d.data_type()))
        }),
        (DataType::List(s), DataType::List(t))
        | (DataType::LargeList(s), DataType::LargeList(t))
        | (DataType::ListView(s), DataType::ListView(t))
        | (DataType::LargeListView(s), DataType::LargeListView(t)) => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::FixedSizeList(s, sn), DataType::FixedSizeList(t, tn)) if sn == tn => {
            nested_struct_fields_subset(s.data_type(), t.data_type())
        }
        (DataType::Map(s, _), DataType::Map(t, _)) => match (s.data_type(), t.data_type()) {
            (DataType::Struct(sf), DataType::Struct(tf)) if sf.len() == 2 && tf.len() == 2 => {
                nested_struct_fields_subset(sf[0].data_type(), tf[0].data_type())
                    && nested_struct_fields_subset(sf[1].data_type(), tf[1].data_type())
            }
            _ => false,
        },
        _ => true,
    }
}

fn same_delta_positional_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    same_delta_positional_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_positional_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}

pub(crate) fn same_delta_column_type(expected: &DataType, actual: &DataType) -> bool {
    match (expected, actual) {
        (DataType::Struct(left), DataType::Struct(right)) => {
            left.len() == right.len()
                && left.iter().zip(right).all(|(left, right)| {
                    left.name() == right.name()
                        && same_delta_column_type(left.data_type(), right.data_type())
                })
        }
        (
            DataType::List(left) | DataType::LargeList(left),
            DataType::List(right) | DataType::LargeList(right),
        )
        | (DataType::Map(left, _), DataType::Map(right, _)) => {
            same_delta_column_type(left.data_type(), right.data_type())
        }
        (
            DataType::Timestamp(left_unit, left_zone),
            DataType::Timestamp(right_unit, right_zone),
        ) => left_unit == right_unit && left_zone.is_some() == right_zone.is_some(),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        _ => expected == actual,
    }
}
