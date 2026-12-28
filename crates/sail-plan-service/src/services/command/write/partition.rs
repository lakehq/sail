// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Literal;
use datafusion_common::{DataFusionError, ScalarValue};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, PartitionTransform, TableColumnStatus,
};
use sail_data_source::listing::partition_write::format_partition_scalar_value;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_physical_cast;
use sail_plan_core::graph::{
    CastExpression, CastNaming, DataTypeId, Expression, ExpressionFragment, ExpressionId,
    ExpressionKind, Origin, PartitionItem, PartitionTransform as GraphPartitionTransform,
    PlanGraph, SymbolId, SymbolTable, TemporalLiteralKind, TimestampZone, TypedValue,
    UnaryOperator, Value,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::{sym_str, sym_vec};

fn remap_imported_field(
    field: &sail_plan_core::graph::Field,
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> sail_plan_core::graph::Field {
    sail_plan_core::graph::Field {
        name: sym_map[field.name.0 as usize],
        data_type: type_map[field.data_type.0 as usize],
        nullable: field.nullable,
        metadata: sail_plan_core::graph::Metadata {
            entries: field
                .metadata
                .entries
                .iter()
                .map(|e| sail_plan_core::graph::MetadataEntry {
                    key: sym_map[e.key.0 as usize],
                    value: sym_map[e.value.0 as usize],
                })
                .collect(),
        },
    }
}

fn remap_imported_data_type(
    dt: &sail_plan_core::graph::DataType,
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> sail_plan_core::graph::DataType {
    match dt {
        sail_plan_core::graph::DataType::Timestamp { unit, zone } => {
            sail_plan_core::graph::DataType::Timestamp {
                unit: *unit,
                zone: match zone {
                    TimestampZone::None => TimestampZone::None,
                    TimestampZone::Local => TimestampZone::Local,
                    TimestampZone::Named(sym) => TimestampZone::Named(sym_map[sym.0 as usize]),
                },
            }
        }
        sail_plan_core::graph::DataType::List { item } => sail_plan_core::graph::DataType::List {
            item: remap_imported_field(item, sym_map, type_map),
        },
        sail_plan_core::graph::DataType::LargeList { item } => {
            sail_plan_core::graph::DataType::LargeList {
                item: remap_imported_field(item, sym_map, type_map),
            }
        }
        sail_plan_core::graph::DataType::FixedSizeList { item, length } => {
            sail_plan_core::graph::DataType::FixedSizeList {
                item: remap_imported_field(item, sym_map, type_map),
                length: *length,
            }
        }
        sail_plan_core::graph::DataType::Struct { fields } => {
            sail_plan_core::graph::DataType::Struct {
                fields: fields
                    .iter()
                    .map(|f| remap_imported_field(f, sym_map, type_map))
                    .collect(),
            }
        }
        sail_plan_core::graph::DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => sail_plan_core::graph::DataType::Map {
            entry_name: sym_map[entry_name.0 as usize],
            key: remap_imported_field(key, sym_map, type_map),
            value: remap_imported_field(value, sym_map, type_map),
            keys_sorted: *keys_sorted,
        },
        sail_plan_core::graph::DataType::Union { fields, mode } => {
            sail_plan_core::graph::DataType::Union {
                fields: fields
                    .iter()
                    .map(|uf| sail_plan_core::graph::UnionField {
                        tag: uf.tag,
                        field: remap_imported_field(&uf.field, sym_map, type_map),
                    })
                    .collect(),
                mode: *mode,
            }
        }
        sail_plan_core::graph::DataType::Dictionary { key, value } => {
            sail_plan_core::graph::DataType::Dictionary {
                key: type_map[key.0 as usize],
                value: type_map[value.0 as usize],
            }
        }
        other => other.clone(),
    }
}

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

pub(crate) struct ResolvedInsertPartitions {
    pub static_values: Vec<(usize, String, ScalarValue)>,
}

pub(crate) async fn resolve_insert_partition_clause(
    op: &mut PlanningOperation,
    partition: &[(String, Option<ExpressionFragment>)],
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
    if !format.eq_ignore_ascii_case("delta") && !is_listing {
        return Err(DataFusionError::Plan(format!(
            "PARTITION for writes is not supported for format '{format}'"
        )));
    }
    let config = op.config.clone();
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
        if let Some(value_frag) = value_opt {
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
            let scalar =
                eval_static_partition_scalar_fragment(op, value_frag, &target_field, is_listing)
                    .await?;
            static_values.push((col_idx, target.name.clone(), scalar));
        }
    }
    Ok(ResolvedInsertPartitions { static_values })
}

fn has_explicit_timezone_suffix(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.ends_with('Z') || trimmed.ends_with('z') {
        return true;
    }
    if trimmed.contains("UTC") || trimmed.contains("GMT") {
        return true;
    }
    // Check for trailing +/-HH or +/-HH:MM or +/-HH:MM:SS after the time component.
    if let Some(time_sep) = trimmed.find(['T', 't', ' ']) {
        let time_part = &trimmed[time_sep + 1..];
        if time_part.contains('+') || time_part.contains('-') {
            return true;
        }
    }
    false
}

pub(crate) async fn eval_static_partition_scalar_fragment(
    op: &mut PlanningOperation,
    fragment: &ExpressionFragment,
    target_field: &arrow_schema::Field,
    is_listing: bool,
) -> datafusion_common::Result<ScalarValue> {
    let session_ctx = op.context.clone();
    let config = op.config.clone();
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let roots = graph
        .import_expression_fragment(fragment, &[], None)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let Some(&root_id) = roots.first() else {
        return Err(DataFusionError::Plan(format!(
            "static partition {} requires a literal",
            target_field.name()
        )));
    };
    let root_expr = graph
        .expression(root_id)
        .ok_or_else(|| DataFusionError::Plan("missing static partition expression".to_string()))?
        .clone();
    let adjusted_root = match &root_expr.kind {
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            let effective_kind = match kind {
                TemporalLiteralKind::TimestampDefault
                    if graph
                        .symbols()
                        .get(*value)
                        .is_some_and(has_explicit_timezone_suffix) =>
                {
                    TemporalLiteralKind::TimestampLtz
                }
                other => *other,
            };
            if effective_kind != *kind {
                let value_sym = *value;
                let mut updated = root_expr;
                updated.kind = ExpressionKind::UnresolvedTemporal {
                    kind: effective_kind,
                    value: value_sym,
                };
                graph
                    .add_expression(updated)
                    .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?
            } else {
                root_id
            }
        }
        ExpressionKind::Literal(_) => root_id,
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            expression,
        } if graph
            .expression(*expression)
            .is_some_and(|child| matches!(child.kind, ExpressionKind::Literal(_))) =>
        {
            root_id
        }
        ExpressionKind::FunctionCall(fc)
            if fc.arguments.len() == 1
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
                    .is_some_and(|name| matches!(name, "+" | "-")) =>
        {
            root_id
        }
        _ => {
            return Err(DataFusionError::Plan(format!(
                "static partition {} requires a literal",
                target_field.name()
            )));
        }
    };

    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut strict_op = op.child_with_pinned_resources();
    strict_op.config.ansi_mode = true;

    let utf8_ty = graph
        .add_data_type(sail_plan_core::graph::DataType::Utf8)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let cast_to_utf8 = graph
        .add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: adjusted_root,
                target_type: utf8_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let utf8_frag = graph
        .extract_expression_fragment(&[cast_to_utf8], None, Vec::new())
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let (df_str_expr, _) = crate::services::command::write::analyze_row_level_expr_fragment(
        &mut strict_op,
        &utf8_frag,
        None,
        &empty_schema,
        None,
        None,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let str_scalar =
        sail_common_datafusion::literal::LiteralEvaluator::new().evaluate(&df_str_expr)?;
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
    if matches!(
        target_field.data_type(),
        arrow_schema::DataType::Boolean
            | arrow_schema::DataType::Float32
            | arrow_schema::DataType::Float64
    ) && text != sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME
    {
        let ansi = config.store_assignment_policy != crate::config::StoreAssignmentPolicy::Legacy;
        return sail_data_source::listing::cast_catalog_partition_value(
            text,
            target_field.data_type(),
            ansi,
            &config.session_timezone,
        );
    }

    let mut target_graph = PlanGraph::from_empty(strict_op.plan_context(), false, Origin::none());
    let target_ty = crate::services::command::write::partition::import_arrow_data_type(
        &mut target_graph,
        target_field.data_type(),
    )
    .map_err(|e| {
        DataFusionError::Plan(format!(
            "unsupported static partition column type: {} ({e})",
            target_field.data_type()
        ))
    })?;
    let lit_utf8_ty = target_graph
        .add_data_type(sail_plan_core::graph::DataType::Utf8)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let text_sym = target_graph
        .intern_symbol(&text)
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let text_val = target_graph
        .add_value(Value::Utf8(text_sym))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let lit_expr = target_graph
        .add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: lit_utf8_ty,
                value: Some(text_val),
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let cast_to_target = target_graph
        .add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: lit_expr,
                target_type: target_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        ))
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let target_frag = target_graph
        .extract_expression_fragment(&[cast_to_target], None, Vec::new())
        .map_err(|e| DataFusionError::Plan(format!("{e:?}")))?;
    let (df_target_expr, _) = crate::services::command::write::analyze_row_level_expr_fragment(
        &mut strict_op,
        &target_frag,
        None,
        &empty_schema,
        None,
        None,
    )
    .await
    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let df_schema = datafusion_common::DFSchema::empty();
    let phys_expr = session_ctx
        .state()
        .create_physical_expr(df_target_expr, &df_schema)?;
    let one_row = RecordBatch::try_new_with_options(
        empty_schema,
        vec![],
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let cv = phys_expr.evaluate(&one_row)?;
    match cv {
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

/// Imports an Arrow `DataType` into `graph` without constructing synthetic intermediate plans.
pub(crate) fn import_arrow_data_type(
    graph: &mut PlanGraph,
    data_type: &arrow_schema::DataType,
) -> PlanServiceResult<sail_plan_core::graph::DataTypeId> {
    let mut tmp_symbols = SymbolTable::new();
    let mut tmp_types = Vec::new();
    let target_id = sail_plan_backend::arrow::data_type_from_arrow(
        &mut tmp_symbols,
        &mut tmp_types,
        data_type,
    )?;
    let mut imported_types = Vec::with_capacity(tmp_types.len());
    let mut sym_map = Vec::with_capacity(tmp_symbols.len());
    for i in 0..tmp_symbols.len() {
        let s = tmp_symbols
            .get(sail_plan_core::graph::SymbolId(i as u32))
            .unwrap_or("");
        sym_map.push(graph.intern_symbol(s).map_err(PlanBackendError::from)?);
    }
    for dt in &tmp_types {
        let mapped = remap_imported_data_type(dt, &sym_map, &imported_types);
        imported_types.push(
            graph
                .add_data_type(mapped)
                .map_err(PlanBackendError::from)?,
        );
    }
    imported_types
        .get(target_id.0 as usize)
        .copied()
        .ok_or_else(|| PlanServiceError::InvalidInput("invalid imported data type".to_string()))
}
