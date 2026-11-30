// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{DFSchema, Result, plan_err};
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::data_type::equals_structurally_ignore_nullability;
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
    let reference = fields.iter().find(|field| !field.data_type().is_null());
    let Some(reference) = reference.filter(|field| field.data_type().is_nested()) else {
        return Ok(inputs.into_iter().map(|(expr, _)| (expr, false)).collect());
    };
    let require_names = !fields.iter().all(|field| {
        field.data_type().is_null()
            || equals_structurally_ignore_nullability(field.data_type(), reference.data_type())
    });
    inputs
        .into_iter()
        .zip(&fields)
        .map(|((expr, _), field)| {
            if !is_orderable_field(field) {
                return plan_err!("comparison requires an orderable field, got {field}");
            }
            let source = field.data_type();
            let target =
                aligned_type(source, reference.data_type(), require_names, case_sensitive)?;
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

fn aligned_type(
    source: &DataType,
    reference: &DataType,
    require_names: bool,
    case_sensitive: bool,
) -> Result<DataType> {
    let child = |source: &FieldRef, reference: &FieldRef| -> Result<FieldRef> {
        Ok(Arc::new(source.as_ref().clone().with_data_type(
            aligned_type(
                source.data_type(),
                reference.data_type(),
                require_names,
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
            let duplicates = other.iter().any(|field| !names.insert(field.name()));
            DataType::Struct(
                fields
                    .iter()
                    .zip(other)
                    .enumerate()
                    .map(|(i, (field, reference))| {
                        if require_names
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
        (DataType::List(field), DataType::List(other)) => DataType::List(child(field, other)?),
        (DataType::LargeList(field), DataType::LargeList(other)) => {
            DataType::LargeList(child(field, other)?)
        }
        (DataType::FixedSizeList(field, n), DataType::FixedSizeList(other, _)) => {
            DataType::FixedSizeList(child(field, other)?, *n)
        }
        _ => source.clone(),
    })
}

pub(super) fn struct_field_names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    left == right || (!case_sensitive && spark_case_insensitive_name_eq(left, right))
}
