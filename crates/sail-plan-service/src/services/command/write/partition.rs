// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, ScalarValue};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, PartitionTransform, TableColumnStatus,
};
use sail_data_source::listing::partition_write::format_partition_scalar_value;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_physical_cast;
use sail_plan_core::graph::{
    ExpressionId, ExpressionKind, PartitionItem, PartitionTransform as GraphPartitionTransform,
    PlanGraph, SymbolId, UnaryOperator, Value,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::{sym_str, sym_vec};

pub(crate) fn convert_partition_transform(
    graph: &PlanGraph,
    transform: &GraphPartitionTransform,
) -> PlanServiceResult<CatalogPartitionField> {
    let join_col = |syms: &[SymbolId]| -> PlanServiceResult<String> {
        let parts = sym_vec(graph, syms)?;
        if parts.is_empty() {
            return Err(PlanServiceError::InvalidInput(
                "empty partition column name".to_string(),
            ));
        }
        Ok(parts.join("."))
    };
    match transform {
        GraphPartitionTransform::Identity(cols) => Ok(CatalogPartitionField {
            column: join_col(cols.parts())?,
            transform: None,
        }),
        GraphPartitionTransform::Year(cols) => Ok(CatalogPartitionField {
            column: join_col(cols.parts())?,
            transform: Some(PartitionTransform::Year),
        }),
        GraphPartitionTransform::Month(cols) => Ok(CatalogPartitionField {
            column: join_col(cols.parts())?,
            transform: Some(PartitionTransform::Month),
        }),
        GraphPartitionTransform::Day(cols) => Ok(CatalogPartitionField {
            column: join_col(cols.parts())?,
            transform: Some(PartitionTransform::Day),
        }),
        GraphPartitionTransform::Hour(cols) => Ok(CatalogPartitionField {
            column: join_col(cols.parts())?,
            transform: Some(PartitionTransform::Hour),
        }),
        GraphPartitionTransform::Bucket {
            num_buckets,
            column,
        } => Ok(CatalogPartitionField {
            column: join_col(column.parts())?,
            transform: Some(PartitionTransform::Bucket(*num_buckets)),
        }),
        GraphPartitionTransform::Truncate { width, column } => Ok(CatalogPartitionField {
            column: join_col(column.parts())?,
            transform: Some(PartitionTransform::Truncate(*width)),
        }),
        GraphPartitionTransform::Unsupported { name } => {
            let fn_name = sym_str(graph, *name)?;
            Err(PlanServiceError::Unsupported(format!(
                "unsupported partition transform: {fn_name}"
            )))
        }
    }
}

pub(crate) fn decode_partition_items(
    graph: &PlanGraph,
    partition: &[PartitionItem],
) -> PlanServiceResult<Vec<(String, Option<ExpressionId>)>> {
    partition
        .iter()
        .map(|item| Ok((sym_str(graph, item.column)?, item.value)))
        .collect()
}

pub(crate) fn extract_literal_string(graph: &PlanGraph, expr_id: ExpressionId) -> Option<String> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let vid = tv.value?;
    match graph.values().get(vid)? {
        Value::Utf8(sym) => graph.symbols().get(*sym).map(ToString::to_string),
        Value::Int64(n) => Some(n.to_string()),
        Value::Int32(n) => Some(n.to_string()),
        Value::Boolean(b) => Some(b.to_string()),
        _ => None,
    }
}

pub(crate) fn validate_insert_partition_literals(
    graph: &PlanGraph,
    items: &[PartitionItem],
) -> PlanServiceResult<()> {
    for item in items {
        let Some(expr_id) = item.value else {
            continue;
        };
        let col = sym_str(graph, item.column)?;
        let Some(expr) = graph.expression(expr_id) else {
            return Err(PlanServiceError::InvalidInput(format!(
                "static partition {col} requires a literal"
            )));
        };
        let is_lit = match &expr.kind {
            ExpressionKind::Literal(_) | ExpressionKind::UnresolvedTemporal { .. } => true,
            ExpressionKind::Unary {
                operator: UnaryOperator::Negate,
                expression,
            } => graph
                .expression(*expression)
                .is_some_and(|child| matches!(child.kind, ExpressionKind::Literal(_))),
            ExpressionKind::FunctionCall(fc) => {
                fc.arguments.len() == 1
                    && graph
                        .expression(fc.arguments[0].expression)
                        .is_some_and(|child| matches!(child.kind, ExpressionKind::Literal(_)))
                    && fc
                        .function
                        .as_pending()
                        .and_then(|syntax| match syntax.name.as_slice() {
                            [sym] => graph.symbols().get(*sym),
                            _ => None,
                        })
                        .is_some_and(|name| matches!(name, "+" | "-"))
            }
            _ => false,
        };
        if !is_lit {
            return Err(PlanServiceError::InvalidInput(format!(
                "static partition {col} requires a literal"
            )));
        }
    }
    Ok(())
}

/// Evaluates already-analyzed static `Insert.partition` expressions directly in the authoritative
/// `PlanGraph` via the shared planning-time constant evaluator, with zero temporary graphs.
pub(crate) fn evaluate_analyzed_insert_partitions(
    op: &PlanningOperation,
    graph: &PlanGraph,
    items: &[PartitionItem],
) -> PlanServiceResult<Vec<(String, Option<ScalarValue>)>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let col = sym_str(graph, item.column)?;
        let val = match item.value {
            Some(expr_id) => {
                let scalar = match crate::services::function::evaluate_constant_expression(
                    graph,
                    expr_id,
                    op.kernels.as_ref(),
                    &op.registry,
                ) {
                    crate::services::function::ConstantEvalOutcome::Value(s) => s,
                    crate::services::function::ConstantEvalOutcome::NotFoldable => {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "static partition {col} requires a literal"
                        )));
                    }
                    crate::services::function::ConstantEvalOutcome::Error(e) => {
                        return Err(PlanServiceError::InvalidInput(e.to_string()));
                    }
                };
                Some(scalar)
            }
            None => None,
        };
        out.push((col, val));
    }
    Ok(out)
}

pub(crate) struct ResolvedInsertPartitions {
    pub static_values: Vec<(usize, String, ScalarValue)>,
}

pub(crate) fn resolve_insert_partition_clause(
    context: &SessionContext,
    config: &ServicePlanConfig,
    partition: &[(String, Option<ScalarValue>)],
    format: &str,
    target_columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    is_listing: bool,
) -> datafusion_common::Result<ResolvedInsertPartitions> {
    if partition.is_empty() {
        return Ok(ResolvedInsertPartitions {
            static_values: Vec::new(),
        });
    }
    let supports_partition_writes =
        crate::services::command::write::lake_write_capabilities(context, format).partition_writes;
    if !supports_partition_writes && !is_listing {
        return Err(DataFusionError::Plan(format!(
            "PARTITION for writes is not supported for format '{format}'"
        )));
    }
    let names_equal = |left: &str, right: &str| {
        if config.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut seen = std::collections::HashSet::new();
    let mut static_values = Vec::new();
    for (ident, value_opt) in partition {
        let Some(part_idx) = partition_by
            .iter()
            .position(|p| names_equal(&p.column, ident.as_str()))
        else {
            return Err(DataFusionError::Plan(format!(
                "PARTITION clause cannot contain the non-partition column: {ident}"
            )));
        };
        if !seen.insert(part_idx) {
            return Err(DataFusionError::Plan(format!(
                "duplicate partition column: {ident}"
            )));
        }
        if let Some(raw_scalar) = value_opt {
            let canonical_name = &partition_by[part_idx].column;
            let Some((col_idx, target)) = target_columns
                .iter()
                .enumerate()
                .find(|(_, c)| names_equal(&c.name, canonical_name))
            else {
                return Err(DataFusionError::Plan(format!(
                    "partition column missing from table schema: {canonical_name}"
                )));
            };
            let target_field = target.field();
            let scalar = coerce_static_partition_scalar(
                context,
                config,
                raw_scalar.clone(),
                &target_field,
                is_listing,
            )?;
            static_values.push((col_idx, target.name.clone(), scalar));
        }
    }
    Ok(ResolvedInsertPartitions { static_values })
}

fn coerce_static_partition_scalar(
    _context: &SessionContext,
    config: &ServicePlanConfig,
    raw_scalar: ScalarValue,
    target_field: &arrow_schema::Field,
    is_listing: bool,
) -> datafusion_common::Result<ScalarValue> {
    if raw_scalar.is_null() {
        return ScalarValue::try_from(target_field.data_type());
    }
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let one_row = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let utf8_field = arrow_schema::Field::new("p", arrow_schema::DataType::Utf8, true);
    let phys_str = build_physical_cast(
        Arc::new(Literal::new(raw_scalar)),
        &utf8_field,
        false,
        true,
        &config.session_timezone,
        &empty_schema,
    )
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let str_scalar = match phys_str.evaluate(&one_row)? {
        datafusion_expr::ColumnarValue::Scalar(s) => s,
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0)?
        }
        _ => ScalarValue::Utf8(None),
    };
    if str_scalar.is_null() {
        return ScalarValue::try_from(target_field.data_type());
    }
    if is_listing && str_scalar.try_as_str() == Some(Some("")) {
        return Err(DataFusionError::Plan(format!(
            "static partition column {} cannot have an empty string value",
            target_field.name()
        )));
    }
    if matches!(
        target_field.data_type(),
        arrow_schema::DataType::Utf8
            | arrow_schema::DataType::LargeUtf8
            | arrow_schema::DataType::Utf8View
    ) {
        if target_field.data_type() == &str_scalar.data_type() {
            return Ok(str_scalar);
        }
        let s = str_scalar.try_as_str().flatten().map(str::to_string);
        return Ok(match target_field.data_type() {
            arrow_schema::DataType::LargeUtf8 => ScalarValue::LargeUtf8(s),
            arrow_schema::DataType::Utf8View => ScalarValue::Utf8View(s),
            _ => ScalarValue::Utf8(s),
        });
    }
    let text = str_scalar
        .try_as_str()
        .flatten()
        .unwrap_or_default()
        .to_string();
    let ansi = config.store_assignment_policy != crate::config::StoreAssignmentPolicy::Legacy;
    if matches!(
        target_field.data_type(),
        arrow_schema::DataType::Boolean
            | arrow_schema::DataType::Float32
            | arrow_schema::DataType::Float64
    ) && text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
    {
        return sail_data_source::listing::cast_catalog_partition_value(
            text,
            target_field.data_type(),
            ansi,
            &config.session_timezone,
        );
    }
    let phys_target = build_physical_cast(
        Arc::new(Literal::new(ScalarValue::Utf8(Some(text)))),
        target_field,
        false,
        ansi,
        &config.session_timezone,
        &empty_schema,
    )
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    match phys_target.evaluate(&one_row)? {
        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0)
        }
        _ => ScalarValue::try_from(target_field.data_type()),
    }
}

pub(crate) fn resolve_truncate_partition_scalar(
    op: &PlanningOperation,
    graph: &PlanGraph,
    value_expr: ExpressionId,
    field: &arrow_schema::Field,
    is_listing: bool,
) -> PlanServiceResult<ScalarValue> {
    let config = op.config.clone();
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let one_row = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(PlanBackendError::from)?;
    let raw_scalar = match crate::services::function::evaluate_constant_expression(
        graph,
        value_expr,
        op.kernels.as_ref(),
        &op.registry,
    ) {
        crate::services::function::ConstantEvalOutcome::Value(s) => s,
        crate::services::function::ConstantEvalOutcome::NotFoldable => {
            return Err(PlanServiceError::InvalidInput(
                "truncate partition value must be a foldable constant".to_string(),
            ));
        }
        crate::services::function::ConstantEvalOutcome::Error(e) => {
            return Err(PlanServiceError::InvalidInput(e.to_string()));
        }
    };
    if is_listing && raw_scalar.try_as_str() == Some(Some("")) {
        return Err(PlanServiceError::InvalidInput(format!(
            "static partition column {} cannot have an empty string value",
            field.name()
        )));
    }
    let legacy = config.store_assignment_policy == crate::config::StoreAssignmentPolicy::Legacy;
    let use_catalog_cast = |ty: &arrow_schema::DataType| {
        matches!(
            ty,
            arrow_schema::DataType::Boolean
                | arrow_schema::DataType::Float32
                | arrow_schema::DataType::Float64
                | arrow_schema::DataType::Date32
                | arrow_schema::DataType::Time32(_)
                | arrow_schema::DataType::Time64(_)
                | arrow_schema::DataType::Timestamp(_, _)
        ) || ty.is_signed_integer()
            || ty.is_decimal()
    };
    let coerced = match (field.data_type(), raw_scalar) {
        (ty, ScalarValue::Utf8(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (ty, ScalarValue::Utf8View(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (ty, ScalarValue::LargeUtf8(Some(text)))
            if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
                && use_catalog_cast(ty) =>
        {
            sail_data_source::listing::cast_catalog_partition_value(
                text,
                ty,
                !legacy,
                &config.session_timezone,
            )
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (
            arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::YearMonth)
            | arrow_schema::DataType::Duration(arrow_schema::TimeUnit::Microsecond),
            ScalarValue::Utf8(Some(text))
            | ScalarValue::Utf8View(Some(text))
            | ScalarValue::LargeUtf8(Some(text)),
        ) if text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME => {
            sail_data_source::listing::cast_interval_partition_value(&text, field)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        }
        (_, other) => other,
    };
    if coerced.is_null() {
        return ScalarValue::try_from(field.data_type())
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()));
    }
    if coerced.data_type() == *field.data_type() {
        return Ok(coerced);
    }
    let lit_expr: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(coerced));
    let casted = build_physical_cast(
        lit_expr,
        field,
        false,
        true,
        &config.session_timezone,
        empty_schema.as_ref(),
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let eval_cast = casted
        .evaluate(&one_row)
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    match eval_cast {
        datafusion_expr::ColumnarValue::Scalar(s) => Ok(s),
        datafusion_expr::ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string())),
    }
}

pub(crate) fn resolve_file_truncate_partition(
    op: &PlanningOperation,
    graph: &PlanGraph,
    table_name: &str,
    columns: &[TableColumnStatus],
    partition_by: &[CatalogPartitionField],
    properties: &[(String, String)],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<Vec<(String, Option<String>)>> {
    let config = op.config.clone();
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
        )));
    }
    let matches_col = |left: &str, right: &str| {
        left == right || (!config.case_sensitive && spark_case_insensitive_name_eq(left, right))
    };
    let partition_time_zone = properties
        .iter()
        .rev()
        .find_map(|(k, v)| {
            k.eq_ignore_ascii_case("option.timeZone")
                .then_some(v.as_str())
        })
        .unwrap_or(&config.session_timezone);
    let mut seen = std::collections::HashSet::new();
    let mut resolved = Vec::with_capacity(partition.len());
    for (name, value) in partition {
        let req_name = name.as_str();
        let mut part_matches = partition_by
            .iter()
            .filter(|f| matches_col(&f.column, req_name));
        let Some(part_field) = part_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "`{req_name}` is not a valid partition column in table `{table_name}`."
            )));
        };
        if part_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{req_name}`"
            )));
        }
        if !seen.insert(part_field.column.as_str()) {
            return Err(PlanServiceError::InvalidInput(format!(
                "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                part_field.column
            )));
        }
        let Some(value_expr) = value else {
            return Err(PlanServiceError::InvalidInput(format!(
                "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                part_field.column
            )));
        };
        let mut col_matches = columns
            .iter()
            .filter(|c| matches_col(&c.name, &part_field.column));
        let Some(col_status) = col_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{}` missing from table schema",
                part_field.column
            )));
        };
        if col_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{}`",
                part_field.column
            )));
        }
        let field = col_status.field();
        let scalar = resolve_truncate_partition_scalar(op, graph, *value_expr, &field, true)?;
        let hive_val = if scalar.is_null() {
            None
        } else {
            Some(
                format_partition_scalar_value(
                    &field,
                    &scalar,
                    Some(partition_time_zone),
                    config.ansi_mode,
                )
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
            )
        };
        resolved.push((part_field.column.clone(), hive_val));
    }
    Ok(resolved)
}
