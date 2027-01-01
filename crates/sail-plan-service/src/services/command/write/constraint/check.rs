// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use arrow_schema::{Field, Schema};
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{DFSchema, Result as DataFusionResult, ScalarValue};
use datafusion_expr::expr::LambdaVariable;
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, lit, when};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, DeltaConstraintViolation, SinkMode,
};
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_plan_backend::arrow::data_type_to_arrow;
use sail_plan_backend::registry::{BoundFunctionImplementation, parse_leased_udf_id};
use sail_plan_core::graph::{
    ColumnReference, Deferred, ExpressionId, ExpressionKind, FunctionKind, PlanGraph,
};
use sail_python_udf::udf::pyspark_udf::PySparkUDF;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::target::infer_lake_path_metadata_with_ctx;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_expression_volatile, lake_write_capabilities,
};

pub(crate) struct DeltaConstraintEnforcementContext<'a> {
    pub context: &'a SessionContext,
    pub config: &'a ServicePlanConfig,
    pub state: &'a SessionState,
    pub format: &'a str,
    pub path: &'a str,
    pub sink_mode: &'a SinkMode,
    pub table_props: &'a [(String, String)],
    pub lakehouse_table: Option<LakehouseExecutionContext>,
}

pub(crate) fn are_delta_constraint_names_equal(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

/// Builds a direct DataFusion `raise_error(<message>)` expression without constructing a
/// temporary `PlanGraph`.
pub(crate) fn build_raise_error_expr(message: &str) -> Expr {
    ScalarUDF::from(RaiseError::new()).call(vec![lit(message)])
}

pub(crate) fn validate_check_expression(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    constraint_name: &str,
    table_columns: &[String],
    lambda_parameters: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    let name_matches = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.eq_ignore_ascii_case(b)
        }
    };
    let Some(expr) = graph.expression(expr_id) else {
        return Ok(());
    };
    match &expr.kind {
        ExpressionKind::Between(_) => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use BETWEEN"
        ))),
        ExpressionKind::Like(like) if like.is_similar_to => {
            Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use SIMILAR TO"
            )))
        }
        ExpressionKind::Window(_)
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. } => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use windows or subqueries"
        ))),
        ExpressionKind::FunctionCall(call) => {
            if let Deferred::Pending(syntax) = &call.function {
                if let [single] = syntax.name.as_slice() {
                    let raw = graph.symbols().get(*single).unwrap_or("");
                    let lower = raw.to_ascii_lowercase();
                    if context.udf(&lower).is_ok() || context.udf(raw).is_ok() {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use a user-defined function"
                        )));
                    }
                    if context.udaf(&lower).is_ok() || context.udaf(raw).is_ok() {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use an aggregate"
                        )));
                    }
                    validate_delta_check_builtin_name(raw, constraint_name)?;
                } else {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use qualified function"
                    )));
                }
            }
            for arg in &call.arguments {
                validate_check_expression(
                    context,
                    graph,
                    arg.expression,
                    constraint_name,
                    table_columns,
                    lambda_parameters,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            if u.qualifier.is_empty()
                && let Some(raw) = graph.symbols().get(u.name)
            {
                let in_lambda = lambda_parameters.iter().any(|p| name_matches(p, raw));
                let in_table = table_columns.iter().any(|c| name_matches(c, raw));
                if !in_lambda && !in_table {
                    let lower = raw.to_ascii_lowercase();
                    if matches!(
                        lower.as_str(),
                        "current_user"
                            | "session_user"
                            | "user"
                            | "current_catalog"
                            | "current_database"
                            | "current_schema"
                            | "current_timezone"
                            | "localtimestamp"
                    ) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}"
                        )));
                    }
                    if !table_columns.is_empty() {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{constraint_name}` references unknown column `{raw}`"
                        )));
                    }
                }
            }
            Ok(())
        }
        ExpressionKind::Lambda(lambda) => {
            let mut next_params = lambda_parameters.to_vec();
            for p in &lambda.parameters {
                if let Some(&last_sym) = p.name.last()
                    && let Some(name) = graph.symbols().get(last_sym)
                {
                    next_params.push(name.to_string());
                }
            }
            validate_check_expression(
                context,
                graph,
                lambda.body,
                constraint_name,
                table_columns,
                &next_params,
                case_sensitive,
            )
        }
        _ => {
            let mut children = Vec::new();
            expr.push_children(&mut children);
            for child in children {
                validate_check_expression(
                    context,
                    graph,
                    child,
                    constraint_name,
                    table_columns,
                    lambda_parameters,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
    }
}

pub(crate) fn validate_analyzed_delta_check_expression(
    op: &PlanningOperation,
    graph: &PlanGraph,
    name: &str,
    source: &str,
    expr_id: ExpressionId,
) -> PlanServiceResult<()> {
    let Some(root) = graph.expression(expr_id) else {
        return Ok(());
    };
    if let Deferred::Ready(field) = &root.field {
        let data_type = data_type_to_arrow(graph.symbols(), graph.data_types(), field.data_type)?;
        if data_type != DataType::Boolean {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_NON_BOOLEAN_CHECK_CONSTRAINT] Delta CHECK constraint `{name}` expression `{source}` must evaluate to BOOLEAN, got {data_type}"
            )));
        }
    }
    if is_expression_volatile(graph, expr_id) {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
        )));
    }
    let mut stack = vec![expr_id];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::FunctionCall(call) => {
                if let Deferred::Ready(func_id) = &call.function
                    && let Some(def) = graph.resources().function(*func_id)
                {
                    match def.kind {
                        FunctionKind::Aggregate => {
                            return Err(PlanServiceError::InvalidInput(format!(
                                "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use an aggregate"
                            )));
                        }
                        FunctionKind::Window => {
                            return Err(PlanServiceError::InvalidInput(format!(
                                "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
                            )));
                        }
                        FunctionKind::InlineUdf => {
                            return Err(PlanServiceError::InvalidInput(format!(
                                "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a user-defined function"
                            )));
                        }
                        FunctionKind::Scalar | FunctionKind::Generator => {}
                    }
                    if let Some(prim_name) = graph.symbols().get(def.primitive.name)
                        && let Some(leased_id) = parse_leased_udf_id(prim_name)
                        && let Some(BoundFunctionImplementation::Scalar(udf)) =
                            op.registry.bound_function(leased_id)
                        && udf.inner().is::<PySparkUDF>()
                    {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a user-defined function"
                        )));
                    }
                    if !def.options.deterministic {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
                        )));
                    }
                }
            }
            ExpressionKind::Window(_)
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::ScalarSubquery { .. } => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
                )));
            }
            ExpressionKind::ExtractValue {
                child, extraction, ..
            } => {
                if let Some(child_expr) = graph.expression(*child)
                    && let Deferred::Ready(field) = &child_expr.field
                    && let Some(ext_expr) = graph.expression(*extraction)
                    && let Deferred::Ready(ext_field) = &ext_expr.field
                {
                    let dt =
                        data_type_to_arrow(graph.symbols(), graph.data_types(), field.data_type)?;
                    let ext_dt = data_type_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        ext_field.data_type,
                    )?;
                    if matches!(
                        dt,
                        DataType::List(ref item)
                            | DataType::LargeList(ref item)
                            | DataType::FixedSizeList(ref item, _)
                            if matches!(item.data_type(), DataType::Struct(_))
                    ) && matches!(
                        ext_dt,
                        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                    ) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
                        )));
                    }
                }
            }
            _ => {}
        }
        expr.push_children(&mut stack);
    }
    Ok(())
}

pub(crate) fn validate_resolved_delta_check_expression(
    name: &str,
    source: &str,
    expr: &Expr,
    schema: &Arc<Schema>,
) -> PlanServiceResult<()> {
    let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
    let data_type = expr.get_type(&df_schema)?;
    if data_type != DataType::Boolean {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_BOOLEAN_CHECK_CONSTRAINT] Delta CHECK constraint `{name}` expression `{source}` must evaluate to BOOLEAN, got {data_type}"
        )));
    }
    if expr.exists(|node| {
        Ok(matches!(node, Expr::ScalarFunction(call) if call.func.inner().is::<PySparkUDF>()))
    })? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UDF_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a user-defined function"
        )));
    }
    if expr.is_volatile() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
        )));
    }
    if expr.exists(|node| Ok(matches!(node, Expr::AggregateFunction(_))))? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use an aggregate"
        )));
    }
    if expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarFunction(call) if call.func.inner().is::<ArrayStructField>()
        ) || matches!(
            node,
            Expr::WindowFunction(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
                | Expr::ScalarSubquery(_)
        ))
    })? {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use windows, subqueries or array-of-struct field projection"
        )));
    }
    Ok(())
}

pub(crate) fn rewrite_expr_for_string_partition_normalization(
    expr: Expr,
    schema: &Schema,
    partition_columns: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<Expr> {
    if partition_columns.is_empty() {
        return Ok(expr);
    }
    let transformed = expr.transform_up(|node| {
        let Expr::Column(ref column) = node else {
            return Ok(Transformed::no(node));
        };
        let Ok(index) = schema.index_of(&column.name) else {
            return Ok(Transformed::no(node));
        };
        let field = schema.field(index);
        let empty_lit = match field.data_type() {
            DataType::Utf8 => lit(ScalarValue::Utf8(Some(String::new()))),
            DataType::LargeUtf8 => lit(ScalarValue::LargeUtf8(Some(String::new()))),
            DataType::Utf8View => lit(ScalarValue::Utf8View(Some(String::new()))),
            _ => return Ok(Transformed::no(node)),
        };
        let is_partition = partition_columns.iter().any(|part| {
            if case_sensitive {
                part == field.name()
            } else {
                part.eq_ignore_ascii_case(field.name())
            }
        });
        if !is_partition {
            return Ok(Transformed::no(node));
        }
        let null_lit = lit(ScalarValue::try_from(field.data_type())?);
        let normalized = when(node.clone().eq(empty_lit), null_lit).otherwise(node)?;
        Ok(Transformed::yes(normalized))
    })?;
    Ok(transformed.data)
}

pub(crate) fn apply_delta_check_constraints_physical(
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    constraints: &[DeltaCheckConstraintExpr],
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    if constraints.is_empty() {
        return Ok(input);
    }
    let df_schema = DFSchema::try_from(input.schema().as_ref().clone())?;
    const CONSTRAINT_VALID: i8 = 1;
    let mut validation = lit(CONSTRAINT_VALID);
    for constraint in constraints.iter().rev() {
        let message = match &constraint.violation {
            DeltaConstraintViolation::Check => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {} ({}) violated.",
                constraint.name, constraint.expression
            ),
            DeltaConstraintViolation::NotNull { column } => format!(
                "[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: {column}"
            ),
            DeltaConstraintViolation::ReplaceWhere => format!(
                "[DELTA_REPLACE_WHERE_MISMATCH] Written data does not conform to partial table overwrite condition or constraint '{}'.",
                constraint.expression
            ),
            DeltaConstraintViolation::Invariant { column } => format!(
                "[DELTA_VIOLATE_CONSTRAINT_WITH_VALUES] CHECK constraint {column} ({}) violated.",
                constraint.expression
            ),
        };
        let raise_expr = build_raise_error_expr(&message);
        let check_expr = constraint
            .expr
            .clone()
            .transform_up(|node| match node {
                Expr::HigherOrderFunction(mut hof) => {
                    if let Some(first_arg) = hof.args.first()
                        && let Ok((_, arg_field)) = first_arg.to_field(&df_schema)
                        && let DataType::List(elem)
                        | DataType::LargeList(elem)
                        | DataType::FixedSizeList(elem, _)
                        | DataType::ListView(elem)
                        | DataType::LargeListView(elem) = arg_field.data_type()
                    {
                        for arg in hof.args.iter_mut().skip(1) {
                            if let Expr::Lambda(lambda) = arg {
                                let params = lambda.params.clone();
                                if let Some(first_param) = params.first() {
                                    let expected_field = Arc::new(
                                        elem.as_ref().clone().with_name(first_param.clone()),
                                    );
                                    let body = lambda
                                        .body
                                        .as_ref()
                                        .clone()
                                        .transform_up(|inner| match inner {
                                            Expr::LambdaVariable(var)
                                                if var.name == *first_param =>
                                            {
                                                Ok(Transformed::yes(Expr::LambdaVariable(
                                                    LambdaVariable::new(
                                                        var.name,
                                                        Some(Arc::clone(&expected_field)),
                                                    ),
                                                )))
                                            }
                                            other => Ok(Transformed::no(other)),
                                        })?
                                        .data;
                                    *lambda.body = body;
                                }
                            }
                        }
                    }
                    Ok(Transformed::yes(Expr::HigherOrderFunction(hof)))
                }
                other => Ok(Transformed::no(other)),
            })?
            .data;
        validation = when(Expr::IsTrue(Box::new(check_expr)), validation).otherwise(raise_expr)?;
    }
    let predicate_expr = validation.eq(lit(CONSTRAINT_VALID));
    let phys_predicate = state.create_physical_expr(predicate_expr, &df_schema)?;
    Ok(Arc::new(FilterExec::try_new(phys_predicate, input)?))
}

pub(crate) async fn enforce_delta_write_constraints(
    ctx: DeltaConstraintEnforcementContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let caps = lake_write_capabilities(ctx.context, ctx.format);
    if !caps.check_constraints && !caps.generated_columns {
        return Ok(input);
    }
    let overwrite_schema =
        matches!(ctx.sink_mode, SinkMode::Overwrite) && pre_analyzed.overwrite_schema;
    if pre_analyzed.check_constraints.is_empty() {
        return Ok(input);
    }
    let live_meta = if overwrite_schema {
        None
    } else {
        infer_lake_path_metadata_with_ctx(
            ctx.context,
            ctx.state,
            ctx.config,
            ctx.format,
            ctx.path,
            ctx.lakehouse_table,
            ctx.table_props,
        )
        .await
    };
    let schema_fields: Vec<Field> = live_meta
        .map(|(live_cols, _, _)| live_cols.into_iter().map(|c| c.field()).collect())
        .unwrap_or_default();
    let orig_schema = input.schema();
    let names_equal = |left: &str, right: &str| {
        if ctx.config.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut padded_fields: Vec<Arc<Field>> = orig_schema.fields().to_vec();
    let mut padded_exprs: Vec<ProjectionExpr> = orig_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
        .collect();
    let mut added_padding = false;
    for target_field in &schema_fields {
        if !orig_schema
            .fields()
            .iter()
            .any(|f| names_equal(f.name(), target_field.name()))
        {
            added_padding = true;
            let null_val = ScalarValue::try_from(target_field.data_type())?;
            padded_exprs.push(ProjectionExpr::new(
                Arc::new(Literal::new(null_val)),
                target_field.name().clone(),
            ));
            padded_fields.push(Arc::new(target_field.clone().with_nullable(true)));
        }
    }
    let check_input = if added_padding {
        let padded_schema = Arc::new(Schema::new(padded_fields));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(padded_exprs, input)?);
        let _ = padded_schema;
        proj
    } else {
        input
    };
    let filtered = apply_delta_check_constraints_physical(
        ctx.state,
        check_input,
        &pre_analyzed.check_constraints,
    )?;
    if added_padding {
        let restore_exprs: Vec<ProjectionExpr> = orig_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
            .collect();
        Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            restore_exprs,
            filtered,
            orig_schema.as_ref(),
        )?))
    } else {
        Ok(filtered)
    }
}

fn validate_delta_check_builtin_name(name: &str, constraint_name: &str) -> PlanServiceResult<()> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "input_file_block_length"
        | "input_file_block_start"
        | "input_file_name"
        | "monotonically_increasing_id"
        | "rand"
        | "randn"
        | "random"
        | "random_poisson"
        | "randstr"
        | "shuffle"
        | "spark_partition_id"
        | "uuid" => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}()"
        ))),
        "sum"
        | "try_sum"
        | "count"
        | "count_if"
        | "avg"
        | "mean"
        | "try_avg"
        | "min"
        | "max"
        | "min_by"
        | "max_by"
        | "first"
        | "first_value"
        | "last"
        | "last_value"
        | "any_value"
        | "collect_list"
        | "collect_set"
        | "array_agg"
        | "stddev"
        | "std"
        | "stddev_samp"
        | "stddev_pop"
        | "variance"
        | "var_samp"
        | "var_pop"
        | "covar_samp"
        | "covar_pop"
        | "corr"
        | "approx_count_distinct"
        | "percentile"
        | "percentile_approx"
        | "approx_percentile"
        | "median"
        | "mode"
        | "skewness"
        | "kurtosis"
        | "product"
        | "bit_and"
        | "bit_or"
        | "bit_xor"
        | "bool_and"
        | "every"
        | "bool_or"
        | "some"
        | "grouping"
        | "grouping_id"
        | "string_agg"
        | "listagg"
        | "hll_sketch_agg"
        | "hll_union_agg"
        | "theta_sketch_agg"
        | "theta_union_agg"
        | "count_min_sketch"
        | "histogram_numeric" => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_AGGREGATE_IN_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use an aggregate ({lower})"
        ))),
        "!" | "%" | "&" | "*" | "+" | "-" | "/" | "<" | "<=" | "<=>" | "=" | "==" | ">" | ">="
        | "^" | "abs" | "acos" | "acosh" | "add_months" | "aggregate" | "and" | "array"
        | "array_append" | "array_compact" | "array_contains" | "array_distinct"
        | "array_except" | "array_insert" | "array_intersect" | "array_join" | "array_max"
        | "array_min" | "array_position" | "array_prepend" | "array_remove" | "array_repeat"
        | "array_size" | "array_sort" | "array_union" | "arrays_overlap" | "arrays_zip"
        | "ascii" | "asin" | "asinh" | "assert_true" | "atan" | "atan2" | "atanh" | "base64"
        | "bin" | "bit_count" | "bit_length" | "bround" | "cardinality" | "cast" | "cbrt"
        | "ceil" | "ceiling" | "char" | "char_length" | "character_length" | "charindex"
        | "chr" | "coalesce" | "concat" | "concat_ws" | "contains" | "conv" | "cos" | "cosh"
        | "cot" | "crc32" | "current_date" | "current_timestamp" | "date_add" | "date_format"
        | "date_part" | "date_sub" | "date_trunc" | "datediff" | "day" | "dayofmonth"
        | "dayofweek" | "dayofyear" | "decode" | "degrees" | "div" | "e" | "element_at" | "elt"
        | "encode" | "endswith" | "exists" | "exp" | "expm1" | "extract" | "factorial"
        | "filter" | "find_in_set" | "flatten" | "floor" | "forall" | "format_number"
        | "format_string" | "from_csv" | "from_json" | "from_unixtime" | "from_utc_timestamp"
        | "get_json_object" | "greatest" | "hash" | "hex" | "hour" | "hypot" | "if" | "iff"
        | "ifnull" | "ilike" | "in" | "initcap" | "instr" | "isnan" | "isnotnull" | "isnull"
        | "json_tuple" | "last_day" | "lcase" | "least" | "left" | "length" | "levenshtein"
        | "like" | "ln" | "locate" | "log" | "log10" | "log1p" | "log2" | "lower" | "lpad"
        | "ltrim" | "make_date" | "make_interval" | "make_timestamp" | "map" | "map_concat"
        | "map_entries" | "map_filter" | "map_from_arrays" | "map_from_entries" | "map_keys"
        | "map_values" | "map_zip_with" | "md5" | "minute" | "mod" | "month" | "months_between"
        | "named_struct" | "nanvl" | "negative" | "next_day" | "not" | "now" | "nullif" | "nvl"
        | "nvl2" | "octet_length" | "or" | "overlay" | "parse_url" | "pi" | "pmod" | "position"
        | "positive" | "pow" | "power" | "printf" | "quarter" | "radians" | "raise_error"
        | "reduce" | "regexp_extract" | "regexp_like" | "regexp_replace" | "repeat" | "replace"
        | "reverse" | "right" | "rint" | "rlike" | "round" | "rpad" | "rtrim" | "schema_of_csv"
        | "schema_of_json" | "second" | "sentences" | "sequence" | "sha" | "sha1" | "sha2"
        | "shiftleft" | "shiftright" | "shiftrightunsigned" | "sign" | "signum" | "sin"
        | "sinh" | "size" | "slice" | "sort_array" | "soundex" | "space" | "split" | "sqrt"
        | "startswith" | "str_to_map" | "substr" | "substring" | "substring_index" | "tan"
        | "tanh" | "timestampadd" | "timestampdiff" | "to_csv" | "to_date" | "to_json"
        | "to_number" | "to_timestamp" | "to_unix_timestamp" | "to_utc_timestamp" | "transform"
        | "transform_keys" | "transform_values" | "translate" | "trim" | "trunc" | "try_add"
        | "try_divide" | "try_multiply" | "try_subtract" | "try_to_binary" | "try_to_number"
        | "typeof" | "ucase" | "unbase64" | "unhex" | "unix_timestamp" | "upper"
        | "variant_get" | "weekday" | "weekofyear" | "when" | "window" | "xpath"
        | "xpath_boolean" | "xpath_double" | "xpath_float" | "xpath_int" | "xpath_long"
        | "xpath_number" | "xpath_short" | "xpath_string" | "xxhash64" | "year" | "zip_with"
        | "|" | "~" | "!=" | "<<" | ">>" | ">>>" | "bigint" | "binary" | "boolean" | "curdate"
        | "date" | "date_diff" | "dateadd" | "datepart" | "decimal" | "double" | "float"
        | "int" | "len" | "make_timestamp_ltz" | "make_timestamp_ntz" | "regexp" | "smallint"
        | "st_asbinary" | "st_geogfromwkb" | "st_geomfromwkb" | "st_setsrid" | "st_srid"
        | "string" | "strpos" | "struct" | "time" | "timestamp" | "tinyint"
        | "to_timestamp_ltz" | "to_timestamp_ntz" | "try_to_date" | "try_to_timestamp"
        | "try_variant_get" => Ok(()),
        _ => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{constraint_name}` cannot use {lower}()"
        ))),
    }
}
