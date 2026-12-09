// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::Result;
use datafusion_common::DataFusionError;
use indexmap::IndexMap;
use parquet_variant_compute::VariantType;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::schema::arrow_conversions::unshredded_variant_arrow_type;
use crate::schema::{delta_col_eq, delta_col_key};

/// Shared type conversion utilities for Delta Lake operations.
#[derive(Debug)]
pub struct DeltaTypeConverter;

impl DeltaTypeConverter {
    pub fn promote_field_types(table_field: &Field, input_field: &Field) -> Result<Field> {
        let table_type = table_field.data_type();
        let input_type = input_field.data_type();

        if let DataType::Dictionary(_, table_value) = table_type {
            let unwrapped_table = table_field.clone().with_data_type((**table_value).clone());
            return Self::promote_field_types(&unwrapped_table, input_field);
        }
        if let DataType::Dictionary(_, input_value) = input_type {
            let unwrapped_input = input_field.clone().with_data_type((**input_value).clone());
            return Self::promote_field_types(table_field, &unwrapped_input);
        }
        if let DataType::RunEndEncoded(_, table_values) = table_type {
            let mut unwrapped_table = table_field
                .clone()
                .with_data_type(table_values.data_type().clone());
            if !unwrapped_table
                .metadata()
                .contains_key("ARROW:extension:name")
                && let Some(ext) = table_values.metadata().get("ARROW:extension:name")
            {
                let mut meta = unwrapped_table.metadata().clone();
                meta.insert("ARROW:extension:name".to_string(), ext.clone());
                unwrapped_table = unwrapped_table.with_metadata(meta);
            }
            return Self::promote_field_types(&unwrapped_table, input_field);
        }
        if let DataType::RunEndEncoded(_, input_values) = input_type {
            let mut unwrapped_input = input_field
                .clone()
                .with_data_type(input_values.data_type().clone());
            if !unwrapped_input
                .metadata()
                .contains_key("ARROW:extension:name")
                && let Some(ext) = input_values.metadata().get("ARROW:extension:name")
            {
                let mut meta = unwrapped_input.metadata().clone();
                meta.insert("ARROW:extension:name".to_string(), ext.clone());
                unwrapped_input = unwrapped_input.with_metadata(meta);
            }
            return Self::promote_field_types(table_field, &unwrapped_input);
        }

        match (
            is_variant_storage_field(table_field),
            is_variant_storage_field(input_field),
        ) {
            (true, true) => return Ok(table_field.clone()),
            (true, false) if matches!(input_type, DataType::Null) => {
                return Ok(table_field.clone());
            }
            (false, true) if matches!(table_type, DataType::Null) => {
                return Ok(table_field
                    .clone()
                    .with_data_type(unshredded_variant_arrow_type())
                    .with_extension_type(VariantType));
            }
            (true, false) | (false, true) => {
                return Err(DataFusionError::Plan(format!(
                    "[DELTA_MERGE_INCOMPATIBLE_DATATYPE] Failed to merge incompatible data types {:?} and {:?} for field '{}'",
                    table_type,
                    input_type,
                    table_field.name()
                )));
            }
            (false, false) => {}
        }

        if table_type == input_type {
            return Ok(table_field.clone());
        }

        let merged_type = match (table_type, input_type) {
            (DataType::Null, _) => Some(nullable_query_field(input_field).data_type().clone()),
            (_, DataType::Null) => Some(table_type.clone()),
            (DataType::Struct(table_fields), DataType::Struct(input_fields)) => {
                let mut merged_fields: IndexMap<String, Field> = table_fields
                    .iter()
                    .map(|f| (delta_col_key(f.name()), f.as_ref().clone()))
                    .collect();
                for inf in input_fields {
                    let key = delta_col_key(inf.name());
                    if let Some(existing) = merged_fields.get(&key).cloned() {
                        let merged_child = Self::promote_field_types(&existing, inf.as_ref())?;
                        merged_fields.insert(key, merged_child);
                    } else {
                        merged_fields.insert(key, nullable_query_field(inf.as_ref()));
                    }
                }
                let merged_children: Vec<Field> = merged_fields.into_values().collect();
                Some(DataType::Struct(merged_children.into()))
            }
            (DataType::Map(table_kv, t_sorted), DataType::Map(input_kv, i_sorted)) => {
                let t_kv_dt = table_kv.data_type();
                let i_kv_dt = input_kv.data_type();
                let (t_key, t_val) = match t_kv_dt {
                    DataType::Struct(children) => match children.as_ref() {
                        [key, val] => (key, val),
                        _ => {
                            return Err(DataFusionError::Plan(format!(
                                "Unexpected map child layout for field '{}': {:?}",
                                table_field.name(),
                                t_kv_dt
                            )));
                        }
                    },
                    _ => {
                        return Err(DataFusionError::Plan(format!(
                            "Unexpected map child layout for field '{}': {:?}",
                            table_field.name(),
                            t_kv_dt
                        )));
                    }
                };
                let (i_key, i_val) = match i_kv_dt {
                    DataType::Struct(children) => match children.as_ref() {
                        [key, val] => (key, val),
                        _ => {
                            return Err(DataFusionError::Plan(format!(
                                "Unexpected map child layout for input field '{}': {:?}",
                                table_field.name(),
                                i_kv_dt
                            )));
                        }
                    },
                    _ => {
                        return Err(DataFusionError::Plan(format!(
                            "Unexpected map child layout for input field '{}': {:?}",
                            table_field.name(),
                            i_kv_dt
                        )));
                    }
                };
                let merged_key = Self::promote_field_types(t_key, i_key)?;
                let merged_val = Self::promote_field_types(t_val, i_val)?;
                let kv_struct = DataType::Struct(vec![merged_key, merged_val].into());
                let kv_field = table_kv.as_ref().clone().with_data_type(kv_struct);
                let _ = i_sorted;
                Some(DataType::Map(Arc::new(kv_field), *t_sorted))
            }
            (
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => Some(input_type.clone()),
            (
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            ) => Some(input_type.clone()),
            (table_dt, input_dt) => {
                if let (Some(table_elem), Some(input_elem)) =
                    (arrow_list_element(table_dt), arrow_list_element(input_dt))
                {
                    let merged_elem = Arc::new(Self::promote_field_types(
                        table_elem.as_ref(),
                        input_elem.as_ref(),
                    )?);
                    let merged = match (table_dt, input_dt) {
                        (DataType::LargeList(_), DataType::LargeList(_)) => {
                            DataType::LargeList(merged_elem)
                        }
                        (DataType::ListView(_), DataType::ListView(_)) => {
                            DataType::ListView(merged_elem)
                        }
                        (DataType::LargeListView(_), DataType::LargeListView(_)) => {
                            DataType::LargeListView(merged_elem)
                        }
                        (DataType::FixedSizeList(_, t_len), DataType::FixedSizeList(_, i_len))
                            if t_len == i_len =>
                        {
                            DataType::FixedSizeList(merged_elem, *t_len)
                        }
                        _ => DataType::List(merged_elem),
                    };
                    Some(merged)
                } else if let (
                    Some((table_precision, table_scale)),
                    Some((input_precision, input_scale)),
                ) = (
                    decimal_precision_scale(table_dt),
                    decimal_precision_scale(input_dt),
                ) {
                    if decimal_widening_supported(
                        input_precision,
                        input_scale,
                        table_precision,
                        table_scale,
                    ) {
                        Some(table_type.clone())
                    } else if decimal_widening_supported(
                        table_precision,
                        table_scale,
                        input_precision,
                        input_scale,
                    ) {
                        Some(input_type.clone())
                    } else {
                        return Err(DataFusionError::Plan(format!(
                            "Cannot merge field {} from {} to {}. Decimal precision/scale mismatch.",
                            table_field.name(),
                            input_type,
                            table_type
                        )));
                    }
                } else if is_safe_primitive_cast(input_dt, table_dt) {
                    Some(table_type.clone())
                } else if is_safe_primitive_cast(table_dt, input_dt) {
                    Some(input_type.clone())
                } else {
                    None
                }
            }
        };

        if let Some(new_type) = merged_type {
            // Schema merging changes types, not existing constraints or field metadata.
            Ok(table_field.clone().with_data_type(new_type))
        } else {
            Err(DataFusionError::Plan(format!(
                "Schema evolution failed: incompatible types for field '{}'. Cannot merge from {:?} to {:?}. Consider using overwriteSchema=true if you want to replace the schema entirely.",
                table_field.name(),
                table_type,
                input_type
            )))
        }
    }

    pub fn validate_field_cast_safety(
        from_field: &Field,
        to_field: &Field,
        field_name: &str,
    ) -> Result<()> {
        if let DataType::Dictionary(_, source_value) = from_field.data_type() {
            let unwrapped = from_field.clone().with_data_type((**source_value).clone());
            return Self::validate_field_cast_safety(&unwrapped, to_field, field_name);
        }
        if let DataType::Dictionary(_, target_value) = to_field.data_type() {
            let unwrapped = to_field.clone().with_data_type((**target_value).clone());
            return Self::validate_field_cast_safety(from_field, &unwrapped, field_name);
        }
        if let DataType::RunEndEncoded(_, source_values) = from_field.data_type() {
            let mut unwrapped = from_field
                .clone()
                .with_data_type(source_values.data_type().clone());
            if !unwrapped.metadata().contains_key("ARROW:extension:name")
                && let Some(ext) = source_values.metadata().get("ARROW:extension:name")
            {
                let mut meta = unwrapped.metadata().clone();
                meta.insert("ARROW:extension:name".to_string(), ext.clone());
                unwrapped = unwrapped.with_metadata(meta);
            }
            return Self::validate_field_cast_safety(&unwrapped, to_field, field_name);
        }
        if let DataType::RunEndEncoded(_, target_values) = to_field.data_type() {
            let mut unwrapped = to_field
                .clone()
                .with_data_type(target_values.data_type().clone());
            if !unwrapped.metadata().contains_key("ARROW:extension:name")
                && let Some(ext) = target_values.metadata().get("ARROW:extension:name")
            {
                let mut meta = unwrapped.metadata().clone();
                meta.insert("ARROW:extension:name".to_string(), ext.clone());
                unwrapped = unwrapped.with_metadata(meta);
            }
            return Self::validate_field_cast_safety(from_field, &unwrapped, field_name);
        }

        match (
            is_variant_storage_field(from_field),
            is_variant_storage_field(to_field),
        ) {
            (true, true) => return Ok(()),
            (false, true) if matches!(from_field.data_type(), DataType::Null) => return Ok(()),
            (true, false) | (false, true) => {
                return Err(DataFusionError::Plan(format!(
                    "[DELTA_MERGE_INCOMPATIBLE_DATATYPE] Unsafe cast for field '{field_name}': cannot cast between Variant and non-Variant ({} -> {})",
                    from_field.data_type(),
                    to_field.data_type()
                )));
            }
            (false, false) => {}
        }

        let from_type = from_field.data_type();
        let to_type = to_field.data_type();
        if from_type == to_type {
            return Ok(());
        }
        if matches!(from_type, DataType::Null) {
            return Ok(());
        }

        match (from_type, to_type) {
            (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
                for source_child in source_fields {
                    let Some(target_child) = target_fields
                        .iter()
                        .find(|field| delta_col_eq(field.name(), source_child.name()))
                    else {
                        return Err(DataFusionError::Plan(format!(
                            "Unsafe cast for field '{field_name}': source field '{}' is not present in target struct",
                            source_child.name()
                        )));
                    };
                    Self::validate_field_cast_safety(
                        source_child.as_ref(),
                        target_child.as_ref(),
                        &format!("{field_name}.{}", target_child.name()),
                    )?;
                }
                return Ok(());
            }
            (DataType::Map(source_kv, _), DataType::Map(target_kv, _)) => {
                let (DataType::Struct(source_entries), DataType::Struct(target_entries)) =
                    (source_kv.data_type(), target_kv.data_type())
                else {
                    return Err(DataFusionError::Plan(format!(
                        "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                    )));
                };
                let ([source_key, source_val], [target_key, target_val]) =
                    (source_entries.as_ref(), target_entries.as_ref())
                else {
                    return Err(DataFusionError::Plan(format!(
                        "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                    )));
                };
                Self::validate_field_cast_safety(
                    source_key.as_ref(),
                    target_key.as_ref(),
                    &format!("{field_name}{{}}.key"),
                )?;
                return Self::validate_field_cast_safety(
                    source_val.as_ref(),
                    target_val.as_ref(),
                    &format!("{field_name}{{}}.value"),
                );
            }
            _ => {}
        }

        if let (Some(from_elem), Some(to_elem)) =
            (arrow_list_element(from_type), arrow_list_element(to_type))
        {
            if let DataType::FixedSizeList(_, to_len) = to_type
                && !matches!(from_type, DataType::FixedSizeList(_, from_len) if from_len == to_len)
            {
                return Err(DataFusionError::Plan(format!(
                    "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                )));
            }
            return Self::validate_field_cast_safety(
                from_elem.as_ref(),
                to_elem.as_ref(),
                &format!("{field_name}[]"),
            );
        }

        Self::validate_cast_safety(from_type, to_type, field_name)
    }

    pub fn validate_cast_safety(
        from_type: &DataType,
        to_type: &DataType,
        field_name: &str,
    ) -> Result<()> {
        if from_type == to_type {
            return Ok(());
        }
        if matches!(from_type, DataType::Null) {
            return Ok(());
        }

        match (from_type, to_type) {
            (DataType::Dictionary(_, source_value), DataType::Dictionary(_, target_value)) => {
                return Self::validate_cast_safety(source_value, target_value, field_name);
            }
            (DataType::Dictionary(_, source_value), _) => {
                return Self::validate_cast_safety(source_value, to_type, field_name);
            }
            (_, DataType::Dictionary(_, target_value)) => {
                return Self::validate_cast_safety(from_type, target_value, field_name);
            }
            (DataType::RunEndEncoded(_, source_val), _) => {
                return Self::validate_cast_safety(source_val.data_type(), to_type, field_name);
            }
            (_, DataType::RunEndEncoded(_, target_val)) => {
                return Self::validate_cast_safety(from_type, target_val.data_type(), field_name);
            }
            (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
                for source_field in source_fields {
                    let Some(target_field) = target_fields
                        .iter()
                        .find(|field| delta_col_eq(field.name(), source_field.name()))
                    else {
                        return Err(DataFusionError::Plan(format!(
                            "Unsafe cast for field '{field_name}': source field '{}' is not present in target struct",
                            source_field.name()
                        )));
                    };
                    Self::validate_field_cast_safety(
                        source_field.as_ref(),
                        target_field.as_ref(),
                        &format!("{field_name}.{}", target_field.name()),
                    )?;
                }
                return Ok(());
            }
            (DataType::Map(source_kv, _), DataType::Map(target_kv, _)) => {
                let (DataType::Struct(source_entries), DataType::Struct(target_entries)) =
                    (source_kv.data_type(), target_kv.data_type())
                else {
                    return Err(DataFusionError::Plan(format!(
                        "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                    )));
                };
                let ([source_key, source_val], [target_key, target_val]) =
                    (source_entries.as_ref(), target_entries.as_ref())
                else {
                    return Err(DataFusionError::Plan(format!(
                        "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                    )));
                };
                Self::validate_field_cast_safety(
                    source_key.as_ref(),
                    target_key.as_ref(),
                    &format!("{field_name}{{}}.key"),
                )?;
                return Self::validate_field_cast_safety(
                    source_val.as_ref(),
                    target_val.as_ref(),
                    &format!("{field_name}{{}}.value"),
                );
            }
            _ => {}
        }

        if let (Some(from_elem), Some(to_elem)) =
            (arrow_list_element(from_type), arrow_list_element(to_type))
        {
            if let DataType::FixedSizeList(_, to_len) = to_type
                && !matches!(from_type, DataType::FixedSizeList(_, from_len) if from_len == to_len)
            {
                return Err(DataFusionError::Plan(format!(
                    "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
                )));
            }
            return Self::validate_field_cast_safety(
                from_elem.as_ref(),
                to_elem.as_ref(),
                &format!("{field_name}[]"),
            );
        }

        if let (Some((from_precision, from_scale)), Some((to_precision, to_scale))) = (
            decimal_precision_scale(from_type),
            decimal_precision_scale(to_type),
        ) {
            if !decimal_widening_supported(from_precision, from_scale, to_precision, to_scale) {
                return Err(DataFusionError::Plan(format!(
                    "Potential precision loss in decimal cast for field '{field_name}': from Decimal({from_precision},{from_scale}) to Decimal({to_precision},{to_scale})"
                )));
            }
            return Ok(());
        }

        let is_allowed_primitive_cast = match (from_type, to_type) {
            // Direct writes without schema evolution may adapt TIMESTAMP <-> TIMESTAMP_NTZ
            // using the session timezone in `DeltaWriterExec`.
            (DataType::Timestamp(_, _), DataType::Timestamp(_, _)) => true,
            _ => is_safe_primitive_cast(from_type, to_type),
        };

        if !can_cast_types(from_type, to_type) || !is_allowed_primitive_cast {
            return Err(DataFusionError::Plan(format!(
                "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
            )));
        }

        Ok(())
    }
}

fn is_safe_primitive_cast(from_type: &DataType, to_type: &DataType) -> bool {
    if from_type == to_type {
        return true;
    }

    match (from_type, to_type) {
        (DataType::Null, _) => true,
        // Signed integer widening.
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64) => true,
        // Lossless unsigned integer widening to wider unsigned or strictly wider signed integers.
        (
            DataType::UInt8,
            DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64,
        )
        | (
            DataType::UInt16,
            DataType::UInt32 | DataType::UInt64 | DataType::Int32 | DataType::Int64,
        )
        | (DataType::UInt32, DataType::UInt64 | DataType::Int64) => true,
        // Exact integer-to-float and float widening.
        (
            DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16,
            DataType::Float32 | DataType::Float64,
        )
        | (DataType::Int32 | DataType::UInt32, DataType::Float64)
        | (DataType::Float16, DataType::Float32 | DataType::Float64)
        | (DataType::Float32, DataType::Float64) => true,
        // String representation variants.
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
        ) => true,
        // Binary representation variants (variable-length targets only).
        (
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
        ) => true,
        // Date representation variants and Delta Date -> TimestampNTZ widening.
        (DataType::Date32 | DataType::Date64, DataType::Date32 | DataType::Date64)
        | (DataType::Date32 | DataType::Date64, DataType::Timestamp(_, None)) => true,
        // Same-kind timestamp timezone and unit adaptations (TIMESTAMP <-> TIMESTAMP
        // or TIMESTAMP_NTZ <-> TIMESTAMP_NTZ). Cross-kind TIMESTAMP <-> TIMESTAMP_NTZ
        // is incompatible for schema evolution and is allowed only in
        // `validate_cast_safety` for direct write adaptation.
        (DataType::Timestamp(_, from_tz), DataType::Timestamp(_, to_tz)) => {
            from_tz.is_some() == to_tz.is_some()
        }
        // Exact integer-to-decimal widening.
        (from_dt, to_dt) => {
            let Some((to_precision, to_scale)) = decimal_precision_scale(to_dt) else {
                return false;
            };
            let max_digits = match from_dt {
                DataType::Int8 | DataType::UInt8 => Some(3i16),
                DataType::Int16 | DataType::UInt16 => Some(5i16),
                DataType::Int32 | DataType::UInt32 => Some(10i16),
                DataType::Int64 => Some(19i16),
                DataType::UInt64 => Some(20i16),
                _ => None,
            };
            max_digits.is_some_and(|digits| {
                to_scale >= 0 && i16::from(to_precision) - i16::from(to_scale) >= digits
            })
        }
    }
}

fn arrow_list_element(dt: &DataType) -> Option<&FieldRef> {
    match dt {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => Some(field),
        _ => None,
    }
}

fn decimal_precision_scale(dt: &DataType) -> Option<(u8, i8)> {
    match dt {
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale)
        | DataType::Decimal256(precision, scale) => Some((*precision, *scale)),
        _ => None,
    }
}

fn decimal_widening_supported(
    from_precision: u8,
    from_scale: i8,
    to_precision: u8,
    to_scale: i8,
) -> bool {
    let precision_diff = i16::from(to_precision) - i16::from(from_precision);
    let scale_diff = i16::from(to_scale) - i16::from(from_scale);
    precision_diff >= scale_diff && scale_diff >= 0
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;

    use super::*;

    #[test]
    fn test_promote_field_types() {
        let table_field = Field::new("test", DataType::Int32, false)
            .with_metadata([("comment".to_string(), "keep".to_string())]);
        let input_field = Field::new("test", DataType::Int32, true);

        let result = DeltaTypeConverter::promote_field_types(&table_field, &input_field)
            .unwrap_or(Field::new("test", DataType::Null, true));

        assert_eq!(result, table_field);
    }

    #[test]
    fn test_string_type_promotion() {
        let table_field = Field::new("test", DataType::Utf8, false);
        let input_field = Field::new("test", DataType::LargeUtf8, true);

        let result = DeltaTypeConverter::promote_field_types(&table_field, &input_field)
            .unwrap_or(Field::new("test", DataType::Null, true));

        assert!(!result.is_nullable());
        assert_eq!(result.data_type(), &DataType::LargeUtf8);
    }

    #[test]
    fn test_decimal_type_promotion() {
        let table_field = Field::new("test", DataType::Decimal128(12, 2), false);
        let input_field = Field::new("test", DataType::Decimal128(10, 2), true);

        let result = DeltaTypeConverter::promote_field_types(&table_field, &input_field)
            .unwrap_or(Field::new("test", DataType::Null, true));

        assert!(!result.is_nullable());
        assert_eq!(result.data_type(), &DataType::Decimal128(12, 2));
    }

    #[test]
    fn test_nested_promotion_preserves_field_properties() -> Result<()> {
        let table_leaf = Field::new("value", DataType::Int32, false)
            .with_metadata([("comment".to_string(), "keep".to_string())]);
        let input_leaf = Field::new("value", DataType::Int64, true)
            .with_metadata([("comment".to_string(), "replace".to_string())]);
        let promoted_leaf = table_leaf.clone().with_data_type(DataType::Int64);
        let wrap = |leaf: Field| {
            let key = Field::new("key", DataType::Utf8, false);
            [
                DataType::Struct(vec![leaf.clone()].into()),
                DataType::List(Arc::new(leaf.clone())),
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(vec![key, leaf].into()),
                        false,
                    )),
                    false,
                ),
            ]
        };
        for ((table_type, input_type), expected_type) in wrap(table_leaf)
            .into_iter()
            .zip(wrap(input_leaf))
            .zip(wrap(promoted_leaf))
        {
            let table_field = Field::new("nested", table_type, false)
                .with_metadata([("comment".to_string(), "outer".to_string())]);
            let input_field = Field::new("nested", input_type, true);
            let result = DeltaTypeConverter::promote_field_types(&table_field, &input_field)?;
            assert_eq!(result, table_field.with_data_type(expected_type));
        }
        Ok(())
    }

    #[test]
    fn test_narrow_arrow_decimal_table_source_promotion_and_cast_safety() -> Result<()> {
        // Delta always decodes persisted table decimals to Decimal128, so cases with
        // Decimal32/Decimal64 as the existing table/target type are verified here directly.
        let widened_64 = DeltaTypeConverter::promote_field_types(
            &Field::new("amount", DataType::Decimal32(9, 2), false),
            &Field::new("amount", DataType::Decimal64(15, 2), true),
        )?;
        assert_eq!(widened_64.data_type(), &DataType::Decimal64(15, 2));

        let widened_256 = DeltaTypeConverter::promote_field_types(
            &Field::new("amount", DataType::Decimal64(15, 2), false),
            &Field::new("amount", DataType::Decimal256(20, 4), true),
        )?;
        assert_eq!(widened_256.data_type(), &DataType::Decimal256(20, 4));

        let mismatch = DeltaTypeConverter::promote_field_types(
            &Field::new("amount", DataType::Decimal32(9, 2), false),
            &Field::new("amount", DataType::Decimal64(10, 5), true),
        );
        assert!(mismatch.is_err(), "expected mismatch error: {mismatch:?}");

        for (from, to) in [
            (DataType::Decimal128(10, 2), DataType::Decimal32(9, 2)),
            (DataType::Decimal32(9, 3), DataType::Decimal64(12, 2)),
            // Integer digits narrow from 7 to 5 even though precision and scale both increase.
            (DataType::Decimal32(9, 2), DataType::Decimal64(10, 5)),
        ] {
            let err = DeltaTypeConverter::validate_cast_safety(&from, &to, "amount");
            assert!(
                matches!(&err, Err(e) if e.to_string().contains("Potential precision loss")),
                "expected precision loss error for {from} -> {to}: {err:?}"
            );
        }
        for (from, to) in [
            (DataType::Decimal32(9, 2), DataType::Decimal64(15, 4)),
            (DataType::Decimal64(15, 2), DataType::Decimal256(20, 4)),
        ] {
            DeltaTypeConverter::validate_cast_safety(&from, &to, "amount")?;
        }

        // FixedSizeList length mismatch falls back to Delta's canonical List on merge,
        // while direct cast safety to FixedSizeList rejects mismatched lengths and
        // variable-length source lists.
        let elem_i32 = Arc::new(Field::new("element", DataType::Int32, true));
        let elem_i64 = Arc::new(Field::new("element", DataType::Int64, true));
        let merged_fixed = DeltaTypeConverter::promote_field_types(
            &Field::new(
                "xs",
                DataType::FixedSizeList(Arc::clone(&elem_i32), 2),
                true,
            ),
            &Field::new(
                "xs",
                DataType::FixedSizeList(Arc::clone(&elem_i64), 3),
                true,
            ),
        )?;
        assert_eq!(
            merged_fixed.data_type(),
            &DataType::List(Arc::clone(&elem_i64))
        );
        assert!(
            DeltaTypeConverter::validate_cast_safety(
                &DataType::FixedSizeList(Arc::clone(&elem_i32), 2),
                &DataType::FixedSizeList(Arc::clone(&elem_i64), 3),
                "xs",
            )
            .is_err()
        );
        for from in [
            DataType::List(Arc::clone(&elem_i32)),
            DataType::LargeList(Arc::clone(&elem_i32)),
            DataType::ListView(Arc::clone(&elem_i32)),
            DataType::LargeListView(Arc::clone(&elem_i32)),
        ] {
            assert!(
                DeltaTypeConverter::validate_cast_safety(
                    &from,
                    &DataType::FixedSizeList(Arc::clone(&elem_i32), 2),
                    "xs",
                )
                .is_err(),
                "expected variable-length list -> FixedSizeList rejection for {from}"
            );
        }
        DeltaTypeConverter::validate_cast_safety(
            &DataType::FixedSizeList(Arc::clone(&elem_i32), 2),
            &DataType::FixedSizeList(Arc::clone(&elem_i64), 2),
            "xs",
        )?;
        Ok(())
    }
}
