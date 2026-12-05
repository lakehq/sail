// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::CastExpr;
use datafusion_common::DataFusionError;
use sail_common_datafusion::variant::is_variant_storage_field;

use crate::schema::converter::{CaseInsensitiveFieldIndex, validate_no_duplicate_fields_in_struct};

/// Shared type conversion utilities for Delta Lake operations.
#[derive(Debug)]
pub struct DeltaTypeConverter;

impl DeltaTypeConverter {
    pub fn can_promote_types(from_type: &DataType, to_type: &DataType) -> bool {
        if from_type == to_type {
            return true;
        }

        if let (Some((from_precision, from_scale)), Some((to_precision, to_scale))) = (
            decimal_precision_scale(from_type),
            decimal_precision_scale(to_type),
        ) {
            return decimal_widening_supported(from_precision, from_scale, to_precision, to_scale);
        }

        match (from_type, to_type) {
            (
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => true,
            (
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            ) => true,
            (from_dt, to_dt) => can_cast_types(from_dt, to_dt) || can_cast_types(to_dt, from_dt),
        }
    }

    pub fn promote_field_types(table_field: &Field, input_field: &Field) -> Result<Field> {
        let table_type = table_field.data_type();
        let input_type = input_field.data_type();

        let table_is_variant = is_variant_storage_field(table_field);
        let input_is_variant = is_variant_storage_field(input_field);
        if table_is_variant || input_is_variant {
            if table_is_variant && (input_is_variant || matches!(input_type, DataType::Null)) {
                return Ok(table_field.clone());
            }
            return Err(DataFusionError::Plan(format!(
                "Schema evolution failed: incompatible types for field '{}'. Cannot merge from {:?} to {:?}. Consider using overwriteSchema=true if you want to replace the schema entirely.",
                table_field.name(),
                table_type,
                input_type
            )));
        }

        if table_type == input_type {
            return Ok(table_field.clone());
        }

        let merged_type = match (table_type, input_type) {
            (DataType::Struct(table_fields), DataType::Struct(input_fields)) => {
                let parent_path = [table_field.name().clone()];
                let table_index = CaseInsensitiveFieldIndex::try_new(
                    table_fields,
                    &parent_path,
                    "the table schema",
                )?;
                validate_no_duplicate_fields_in_struct(
                    input_fields,
                    &parent_path,
                    "the data to save",
                )?;
                let mut merged_children: Vec<Field> =
                    table_fields.iter().map(|f| f.as_ref().clone()).collect();
                for inf in input_fields {
                    if let Some(idx) = table_index.find(table_fields, inf.name())? {
                        let existing = merged_children.get_mut(idx).ok_or_else(|| {
                            DataFusionError::Internal(format!(
                                "Field index {idx} out of bounds while merging struct '{}'",
                                table_field.name()
                            ))
                        })?;
                        *existing = Self::promote_field_types(existing, inf.as_ref())?;
                    } else {
                        merged_children.push(inf.as_ref().clone());
                    }
                }
                Some(DataType::Struct(merged_children.into()))
            }
            (DataType::List(table_elem), DataType::List(input_elem)) => {
                let merged_elem =
                    Self::promote_field_types(table_elem.as_ref(), input_elem.as_ref())?;
                Some(DataType::List(Arc::new(merged_elem)))
            }
            (DataType::LargeList(table_elem), DataType::LargeList(input_elem)) => {
                let merged_elem =
                    Self::promote_field_types(table_elem.as_ref(), input_elem.as_ref())?;
                Some(DataType::LargeList(Arc::new(merged_elem)))
            }
            (DataType::ListView(table_elem), DataType::ListView(input_elem)) => {
                let merged_elem =
                    Self::promote_field_types(table_elem.as_ref(), input_elem.as_ref())?;
                Some(DataType::ListView(Arc::new(merged_elem)))
            }
            (DataType::LargeListView(table_elem), DataType::LargeListView(input_elem)) => {
                let merged_elem =
                    Self::promote_field_types(table_elem.as_ref(), input_elem.as_ref())?;
                Some(DataType::LargeListView(Arc::new(merged_elem)))
            }
            (
                DataType::FixedSizeList(table_elem, t_len),
                DataType::FixedSizeList(input_elem, i_len),
            ) => {
                if t_len != i_len {
                    return Err(DataFusionError::Plan(format!(
                        "Schema evolution failed: incompatible sizes for fixed-size list field '{}': {t_len} vs {i_len}",
                        table_field.name()
                    )));
                }
                let merged_elem =
                    Self::promote_field_types(table_elem.as_ref(), input_elem.as_ref())?;
                Some(DataType::FixedSizeList(Arc::new(merged_elem), *t_len))
            }
            (DataType::Map(table_kv, t_sorted), DataType::Map(input_kv, i_sorted)) => {
                let t_kv_dt = table_kv.data_type();
                let i_kv_dt = input_kv.data_type();
                let (t_key, t_val) = match t_kv_dt {
                    DataType::Struct(children) if children.len() == 2 => {
                        (&children[0], &children[1])
                    }
                    _ => {
                        return Err(DataFusionError::Plan(format!(
                            "Unexpected map child layout for field '{}': {:?}",
                            table_field.name(),
                            t_kv_dt
                        )));
                    }
                };
                let (i_key, i_val) = match i_kv_dt {
                    DataType::Struct(children) if children.len() == 2 => {
                        (&children[0], &children[1])
                    }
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
                if let (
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
                } else if can_cast_types(table_dt, input_dt) {
                    Some(input_type.clone())
                } else if can_cast_types(input_dt, table_dt) {
                    Some(table_type.clone())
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

    pub fn create_cast_expr(
        expr: Arc<dyn PhysicalExpr>,
        target_type: &DataType,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(CastExpr::new(expr, target_type.clone(), None)))
    }

    pub fn validate_cast_safety(
        from_type: &DataType,
        to_type: &DataType,
        field_name: &str,
    ) -> Result<()> {
        if !can_cast_types(from_type, to_type) {
            return Err(DataFusionError::Plan(format!(
                "Unsafe cast for field '{field_name}': cannot cast from '{from_type}' to '{to_type}'"
            )));
        }

        if let (Some((from_precision, from_scale)), Some((to_precision, to_scale))) = (
            decimal_precision_scale(from_type),
            decimal_precision_scale(to_type),
        ) && (from_precision > to_precision || from_scale > to_scale)
        {
            return Err(DataFusionError::Plan(format!(
                "Potential precision loss in decimal cast for field '{field_name}': from Decimal({from_precision},{from_scale}) to Decimal({to_precision},{to_scale})"
            )));
        }

        Ok(())
    }

    pub fn get_wider_type(type1: &DataType, type2: &DataType) -> Option<DataType> {
        if type1 == type2 {
            return Some(type1.clone());
        }

        match (type1, type2) {
            // Integer promotions
            (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
            | (DataType::Int16, DataType::Int32 | DataType::Int64)
            | (DataType::Int32, DataType::Int64) => Some(type2.clone()),
            (DataType::Int16 | DataType::Int32 | DataType::Int64, DataType::Int8)
            | (DataType::Int32 | DataType::Int64, DataType::Int16)
            | (DataType::Int64, DataType::Int32) => Some(type1.clone()),

            // Float promotions
            (DataType::Float32, DataType::Float64) | (DataType::Float64, DataType::Float32) => {
                Some(DataType::Float64)
            }

            // String promotions
            (DataType::Utf8, DataType::LargeUtf8) | (DataType::LargeUtf8, DataType::Utf8) => {
                Some(DataType::LargeUtf8)
            }

            // Binary promotions
            (DataType::Binary, DataType::LargeBinary)
            | (DataType::LargeBinary, DataType::Binary) => Some(DataType::LargeBinary),

            _ => None,
        }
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
    fn test_can_promote_types() {
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Int32,
            &DataType::Int32
        ));
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Utf8,
            &DataType::LargeUtf8
        ));
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Decimal128(10, 2),
            &DataType::Decimal128(12, 2)
        ));
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Int32,
            &DataType::Int64
        ));
    }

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
    fn test_get_wider_type() {
        assert_eq!(
            DeltaTypeConverter::get_wider_type(&DataType::Int32, &DataType::Int64),
            Some(DataType::Int64)
        );
        assert_eq!(
            DeltaTypeConverter::get_wider_type(&DataType::Float32, &DataType::Float64),
            Some(DataType::Float64)
        );
        assert_eq!(
            DeltaTypeConverter::get_wider_type(&DataType::Utf8, &DataType::Int32),
            None
        );
    }

    #[test]
    fn test_narrow_arrow_decimal_table_source_promotion_and_cast_safety() -> Result<()> {
        // Delta always decodes persisted table decimals to Decimal128, so cases with
        // Decimal32/Decimal64 as the existing table/target type are verified here directly.
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Decimal32(9, 2),
            &DataType::Decimal64(15, 2)
        ));
        assert!(DeltaTypeConverter::can_promote_types(
            &DataType::Decimal64(15, 2),
            &DataType::Decimal256(20, 4)
        ));
        assert!(!DeltaTypeConverter::can_promote_types(
            &DataType::Decimal128(10, 2),
            &DataType::Decimal32(9, 2)
        ));
        assert!(!DeltaTypeConverter::can_promote_types(
            &DataType::Decimal64(15, 2),
            &DataType::Decimal32(9, 2)
        ));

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
        Ok(())
    }
}
