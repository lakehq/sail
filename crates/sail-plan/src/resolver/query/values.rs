// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{DFSchema, DFSchemaRef, ScalarValue};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::logical_plan::Values;
use datafusion_expr::{
    Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection, cast,
};
use sail_common::spec;
use sail_common_datafusion::metadata::{coerce_nested_type, coerced_type_field};
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;
use sail_function::scalar::datetime::lower_cast::contains_temporal_or_interval_type;
use sail_logical_optimizer::type_coercion::cast_nested_value;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::{NamedExpr, spark_interval_metadata_for_expression};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_values(
        &self,
        values: Vec<Vec<spec::Expr>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = Arc::new(DFSchema::empty());
        let values: Vec<Vec<Expr>> = async {
            let mut results: Vec<Vec<NamedExpr>> = Vec::with_capacity(values.len());
            for value in values {
                let value = self
                    .resolve_named_expressions(value, &schema, state)
                    .await?;
                results.push(value);
            }
            Self::resolve_values_interval_metadata(&mut results, &schema)?;
            let mut results = results
                .into_iter()
                .map(|row| row.into_iter().map(|value| value.expr).collect())
                .collect::<Vec<Vec<Expr>>>();
            let _nan_column_indices = Self::resolve_values_nan_types(&mut results, &schema)?;
            self.resolve_values_map_types(&mut results, &schema)?;
            self.resolve_values_temporal_types(&mut results, &schema)?;
            Ok::<_, PlanError>(results)
        }
        .await?;
        let plan = match LogicalPlanBuilder::values(values)?.build()? {
            // Spark casts the values of an inline table to the type of their column
            // (`EvaluateUnresolvedInlineTable`). Nested values are cast even if they have the
            // column type already, since constant folding can make their nested fields
            // non-nullable later (e.g. `array(named_struct('a', 1))`), but every value must have
            // exactly the column type.
            LogicalPlan::Values(Values { schema, values }) => {
                let values = values
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .zip(schema.fields())
                            .map(|(value, field)| cast_nested_value(value, field.data_type()))
                            .collect()
                    })
                    .collect();
                LogicalPlan::Values(Values { schema, values })
            }
            plan => plan,
        };
        let expr = plan
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(i, col)| {
                Expr::Column(col).alias(state.register_field_name(format!("col{}", i + 1)))
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }

    fn resolve_values_interval_metadata(
        values: &mut [Vec<NamedExpr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let Some(column_count) = values.first().map(Vec::len) else {
            return Ok(());
        };
        if values.iter().any(|row| row.len() != column_count) {
            return Ok(());
        }

        for column_index in 0..column_count {
            let mut common_interval = None::<spec::SparkIntervalMetadata>;
            for row in values.iter() {
                let value = &row[column_index];
                let metadata = value
                    .metadata
                    .iter()
                    .find(|(key, _)| key == spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .map(|(_, value)| spec::SparkIntervalMetadata::from_json(value))
                    .transpose()?
                    .or(spark_interval_metadata_for_expression(&value.expr, schema)?);
                let Some(metadata) = metadata else {
                    continue;
                };
                common_interval = Some(match common_interval {
                    None => metadata,
                    Some(current) => current.wider(metadata).ok_or_else(|| {
                        PlanError::invalid("incompatible interval types in VALUES column")
                    })?,
                });
            }

            let Some(common_interval) = common_interval else {
                continue;
            };
            let serialized = common_interval.to_json()?;
            for row in values.iter_mut() {
                let value = &mut row[column_index];
                let mut metadata: HashMap<String, String> =
                    value.expr.metadata(schema)?.to_hashmap();
                metadata.extend(value.metadata.iter().cloned());
                metadata.insert(
                    spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    serialized.clone(),
                );
                let metadata = Some(FieldMetadata::from(metadata));
                let expression = std::mem::take(&mut value.expr);
                value.expr = match expression {
                    Expr::Literal(value, _) => Expr::Literal(value, metadata),
                    expression => expression.alias_with_metadata(
                        format!("__sail_values_interval_{column_index}"),
                        metadata,
                    ),
                };
            }
        }
        Ok(())
    }

    fn resolve_values_nan_types(
        values: &mut Vec<Vec<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<HashSet<usize>> {
        let mut nan_positions = HashSet::new();
        for value in values.iter() {
            value.iter().enumerate().for_each(|(idx, expr)| {
                if let Expr::Cast(cast) = expr
                    && let Expr::Literal(sv, _) = cast.expr.as_ref()
                    && let Some(true) = sv
                        .try_as_str()
                        .flatten()
                        .map(|s| s.to_uppercase() == "NAN" && cast.field.data_type().is_numeric())
                {
                    nan_positions.insert(idx);
                }
            });
        }

        for idx in nan_positions.clone() {
            let override_types = values
                .iter()
                .map(|result| {
                    Ok(match result[idx].get_type(&schema)? {
                        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8,
                        DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                            DataType::Float64
                        }
                        _ => DataType::Float32,
                    })
                })
                .collect::<Result<Vec<_>, PlanError>>()?;

            let target_type = override_types
                .iter()
                .try_fold(false, |has_float64, t| match t {
                    DataType::Utf8 | DataType::LargeUtf8 => Err(PlanError::invalid(format!(
                        "Found incompatible types in column number {idx:?}"
                    ))),
                    DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                        Ok(true)
                    }
                    _ => Ok(has_float64),
                })
                .map(|has_float64| {
                    if has_float64 {
                        DataType::Float64
                    } else {
                        DataType::Float32
                    }
                })?;

            for value in &mut *values {
                value[idx] = cast(value[idx].clone(), target_type.clone());
            }
        }

        Ok(nan_positions)
    }

    fn resolve_values_map_types(
        &self,
        values: &mut [Vec<Expr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let Some(first_row) = values.first() else {
            return Ok(());
        };
        if values.len() < 2 {
            return Ok(());
        }
        let num_cols = first_row.len();
        for col_idx in 0..num_cols {
            let mut col_fields: Vec<Arc<Field>> = Vec::with_capacity(values.len());
            let mut has_map = false;
            let mut all_same_type = true;
            let mut all_same_meta = true;
            for row in values.iter() {
                let Some(expr) = row.get(col_idx) else {
                    continue;
                };
                let (_, field) = expr.to_field(schema)?;
                if let Some(first_field) = col_fields.first() {
                    if first_field.data_type() != field.data_type() {
                        all_same_type = false;
                    }
                    if first_field.metadata() != field.metadata() {
                        all_same_meta = false;
                    }
                }
                has_map |= matches!(field.data_type(), DataType::Map(..));
                col_fields.push(field);
            }
            if !has_map || (all_same_type && all_same_meta) {
                continue;
            }
            let contributing_fields: Vec<&Field> = col_fields
                .iter()
                .map(AsRef::as_ref)
                .filter(|field| {
                    !field.data_type().is_null() && !is_empty_null_key_map(field.data_type())
                })
                .collect();
            let Some((first_field, rest_fields)) = contributing_fields.split_first() else {
                continue;
            };
            let Some(common_dt) = rest_fields
                .iter()
                .try_fold(first_field.data_type().clone(), |acc, next| {
                    set_operation_coercion(&acc, next.data_type(), self.config.ansi_mode)
                })
            else {
                continue;
            };
            let contributing_types: Vec<&DataType> = contributing_fields
                .iter()
                .map(|field| field.data_type())
                .collect();
            let common_dt = coerce_nested_type(common_dt, &contributing_types)?;
            let unified_field =
                coerced_type_field(&Field::new("cast", common_dt, true), &contributing_fields)?;
            apply_values_column_coercion(values, col_idx, &col_fields, &unified_field);
        }
        Ok(())
    }

    fn resolve_values_temporal_types(
        &self,
        values: &mut [Vec<Expr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let Some(first_row) = values.first() else {
            return Ok(());
        };
        if values.len() < 2 {
            return Ok(());
        }
        let num_cols = first_row.len();
        for col_idx in 0..num_cols {
            let mut col_fields: Vec<Arc<Field>> = Vec::with_capacity(values.len());
            let mut has_temporal = false;
            let mut all_same_type = true;
            let mut all_same_meta = true;
            for row in values.iter() {
                let Some(expr) = row.get(col_idx) else {
                    continue;
                };
                let (_, field) = expr.to_field(schema)?;
                if let Some(first_field) = col_fields.first() {
                    if first_field.data_type() != field.data_type() {
                        all_same_type = false;
                    }
                    if first_field.metadata() != field.metadata() {
                        all_same_meta = false;
                    }
                }
                has_temporal |= contains_temporal_or_interval_type(field.data_type());
                col_fields.push(field);
            }
            if !has_temporal || (all_same_type && all_same_meta) {
                continue;
            }
            let Some(first_dt) = col_fields.first().map(|field| field.data_type().clone()) else {
                continue;
            };
            let common = if all_same_type {
                Some(first_dt)
            } else {
                col_fields.iter().skip(1).try_fold(first_dt, |acc, next| {
                    set_operation_coercion(&acc, next.data_type(), self.config.ansi_mode)
                })
            };
            let Some(common_dt) = common else {
                continue;
            };
            let source_types = col_fields
                .iter()
                .map(|field| field.data_type())
                .collect::<Vec<_>>();
            let common_dt = coerce_nested_type(common_dt, &source_types)?;
            let source_fields = col_fields.iter().map(AsRef::as_ref).collect::<Vec<_>>();
            let unified_field =
                coerced_type_field(&Field::new("cast", common_dt, true), &source_fields)?;
            apply_values_column_coercion(values, col_idx, &col_fields, &unified_field);
        }
        Ok(())
    }
}

fn is_empty_null_key_map(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Map(entries, _)
            if matches!(
                entries.data_type(),
                DataType::Struct(fields)
                    if matches!(
                        (fields.first(), fields.get(1)),
                        (Some(key), Some(value))
                            if key.data_type().is_null()
                                && value.data_type().is_null()
                                && !value.is_nullable()
                    )
            )
    )
}

fn apply_values_column_coercion(
    values: &mut [Vec<Expr>],
    col_idx: usize,
    col_fields: &[Arc<Field>],
    unified_field: &Field,
) {
    let target_dt = unified_field.data_type();
    let target_meta = unified_field.metadata();
    let meta_opt = (!target_meta.is_empty()).then(|| FieldMetadata::from(target_meta.clone()));
    for (row, src_field) in values.iter_mut().zip(col_fields.iter()) {
        let Some(cell) = row.get_mut(col_idx) else {
            continue;
        };
        if src_field.data_type() == target_dt && src_field.metadata() == target_meta {
            continue;
        }
        let prev = std::mem::take(cell);
        *cell = match prev {
            Expr::Literal(ScalarValue::Null, _) => {
                Expr::Literal(ScalarValue::Null, meta_opt.clone())
            }
            Expr::Literal(sv, _) if src_field.data_type() == target_dt => {
                Expr::Literal(sv, meta_opt.clone())
            }
            other => {
                if target_meta.is_empty() && src_field.metadata().is_empty() {
                    cast(other, target_dt.clone())
                } else {
                    let cast_field = Arc::new(
                        Field::new("cast", target_dt.clone(), src_field.is_nullable())
                            .with_metadata(target_meta.clone()),
                    );
                    Expr::Cast(Cast::new_from_field(Box::new(other), cast_field))
                }
            }
        };
    }
}
