// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{DFSchema, Result, plan_err};
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_function::scalar::r#struct::struct_rename::StructRename;

use crate::resolver::data_type::is_orderable_field;

/// Give corresponding fields the same names before comparison coercion. Private,
/// unique names let native casts widen duplicate fields independently by position.
pub(super) fn align_comparison_inputs(
    inputs: Vec<(Expr, &DFSchema)>,
    case_sensitive: bool,
) -> Result<Vec<(Expr, bool)>> {
    let fields = inputs
        .iter()
        .map(|(expr, schema)| expr.to_field(*schema).map(|(_, field)| field))
        .collect::<Result<Vec<_>>>()?;
    let Some(reference) = fields
        .iter()
        .find(|field| has_struct_fields(field.data_type()))
    else {
        return Ok(inputs.into_iter().map(|(expr, _)| (expr, false)).collect());
    };
    let require_names = !fields.iter().all(|field| {
        field.data_type().is_null()
            || same_comparison_type(field.data_type(), reference.data_type())
    });
    inputs
        .into_iter()
        .zip(&fields)
        .map(|((expr, _), field)| {
            if !is_orderable_field(field) {
                return plan_err!("comparison requires an orderable field, got {field}");
            }
            let source = field.data_type();
            let target = aligned_type(
                source,
                reference.data_type(),
                FieldAlignment {
                    require_names,
                    rename_duplicates: true,
                },
                case_sensitive,
            )?;
            if *source == target {
                Ok((expr, false))
            } else {
                Ok((
                    ScalarUDF::from(StructRename::new(target)).call(vec![expr]),
                    true,
                ))
            }
        })
        .collect()
}

fn array_element(ty: &DataType) -> Option<&FieldRef> {
    match ty {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Some(f),
        _ => None,
    }
}

fn has_struct_fields(ty: &DataType) -> bool {
    matches!(ty, DataType::Struct(_))
        || array_element(ty).is_some_and(|element| has_struct_fields(element.data_type()))
}

/// Offset widths and fixed-size storage are invisible in Spark SQL. A change of
/// storage alone must not trigger the field name checks used for type widening.
fn same_comparison_type(left: &DataType, right: &DataType) -> bool {
    if let (Some(l), Some(r)) = (array_element(left), array_element(right)) {
        return same_comparison_type(l.data_type(), r.data_type());
    }
    match (left, right) {
        (DataType::Struct(l), DataType::Struct(r)) => {
            l.len() == r.len()
                && l.iter()
                    .zip(r)
                    .all(|(l, r)| same_comparison_type(l.data_type(), r.data_type()))
        }
        _ => {
            left == right
                || (left.is_string() && right.is_string())
                || (left.is_binary() && right.is_binary())
        }
    }
}

/// Preserve the first input's public field names for set operations and value
/// expressions. Arrow casts match struct fields by exact name.
pub(super) fn align_value_fields(
    source: &DataType,
    reference: &DataType,
    case_sensitive: bool,
) -> Result<DataType> {
    if source == reference || !has_struct_fields(source) {
        return Ok(source.clone());
    }
    aligned_type(
        source,
        reference,
        FieldAlignment {
            require_names: true,
            rename_duplicates: false,
        },
        case_sensitive,
    )
}

/// A positional set operation can combine structs with different names when
/// their field types already match. Widening requires matching field names.
pub(in crate::resolver) fn align_set_operation_fields(
    source: &DataType,
    reference: &DataType,
    case_sensitive: bool,
) -> Result<DataType> {
    if source == reference || !has_struct_fields(source) {
        return Ok(source.clone());
    }
    aligned_type(
        source,
        reference,
        FieldAlignment {
            require_names: !same_comparison_type(source, reference),
            rename_duplicates: false,
        },
        case_sensitive,
    )
}

#[derive(Clone, Copy)]
struct FieldAlignment {
    require_names: bool,
    rename_duplicates: bool,
}

fn aligned_type(
    source: &DataType,
    reference: &DataType,
    alignment: FieldAlignment,
    case_sensitive: bool,
) -> Result<DataType> {
    let child = |source: &FieldRef, reference: &FieldRef| -> Result<FieldRef> {
        Ok(Arc::new(source.as_ref().clone().with_data_type(
            aligned_type(
                source.data_type(),
                reference.data_type(),
                alignment,
                case_sensitive,
            )?,
        )))
    };
    Ok(match (source, reference) {
        (DataType::Struct(fields), DataType::Struct(other)) => {
            if fields.len() != other.len() {
                return plan_err!("cannot compare structs with different field counts");
            }
            let mut names = HashSet::new();
            let duplicates = alignment.rename_duplicates
                && other.iter().any(|field| !names.insert(field.name()));
            DataType::Struct(
                fields
                    .iter()
                    .zip(other)
                    .enumerate()
                    .map(|(i, (field, reference))| {
                        if alignment.require_names
                            && !struct_field_names_equal(
                                field.name(),
                                reference.name(),
                                case_sensitive,
                            )
                        {
                            return plan_err!(
                                "cannot coerce struct fields {} and {} at the same position",
                                field.name(),
                                reference.name()
                            );
                        }
                        let name = if duplicates {
                            format!("__sail_comparison_{i}")
                        } else {
                            reference.name().clone()
                        };
                        Ok(child(field, reference)?.as_ref().clone().with_name(name))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .into(),
            )
        }
        (DataType::List(field), reference) if let Some(other) = array_element(reference) => {
            DataType::List(child(field, other)?)
        }
        (DataType::LargeList(field), reference) if let Some(other) = array_element(reference) => {
            DataType::LargeList(child(field, other)?)
        }
        (DataType::ListView(field), reference) if let Some(other) = array_element(reference) => {
            DataType::ListView(child(field, other)?)
        }
        (DataType::LargeListView(field), reference)
            if let Some(other) = array_element(reference) =>
        {
            DataType::LargeListView(child(field, other)?)
        }
        (DataType::FixedSizeList(field, size), reference)
            if let Some(other) = array_element(reference) =>
        {
            DataType::FixedSizeList(child(field, other)?, *size)
        }
        _ => source.clone(),
    })
}

pub(super) fn struct_field_names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    left == right || (!case_sensitive && spark_case_insensitive_name_eq(left, right))
}
