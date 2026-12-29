// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::LambdaVariable;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{LakehouseExecutionContext, TableColumnStatus};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, DeltaConstraintViolation, SinkMode,
};
use sail_common_datafusion::lakesource::{
    LakeCheckConstraint, LakeSource, LakeWriteRequirementsRequest, WriteOutputKind,
};
use sail_plan_analyzer::analysis::ExternalDynamicExpression;
use sail_plan_backend::arrow::{data_type_to_arrow, relation_schema_to_arrow};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_backend::registry::{BoundFunctionImplementation, parse_leased_udf_id};
use sail_plan_core::graph::{
    ColumnReference, CommandId, Deferred, DynamicExpressionRole, DynamicExpressionStatus,
    ExpressionId, ExpressionKind, ExpressionScope, ExpressionUseContext, FunctionKind, PlanGraph,
    RelationSchema, SymbolTable,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::target::infer_lake_path_metadata_with_ctx;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_expression_volatile, lake_write_capabilities,
};

pub(crate) fn are_delta_constraint_names_equal(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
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

pub(crate) fn validate_check_graph_expr(
    context: &SessionContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    constraint_name: &str,
    table_columns: &[String],
    lambda_params: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<()> {
    use datafusion::execution::FunctionRegistry;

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
                validate_check_graph_expr(
                    context,
                    graph,
                    arg.expression,
                    constraint_name,
                    table_columns,
                    lambda_params,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            if u.qualifier.is_empty()
                && let Some(raw) = graph.symbols().get(u.name)
            {
                let in_lambda = lambda_params.iter().any(|p| name_matches(p, raw));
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
            let mut next_params = lambda_params.to_vec();
            for p in &lambda.parameters {
                if let Some(&last_sym) = p.name.last()
                    && let Some(name) = graph.symbols().get(last_sym)
                {
                    next_params.push(name.to_string());
                }
            }
            validate_check_graph_expr(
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
                validate_check_graph_expr(
                    context,
                    graph,
                    child,
                    constraint_name,
                    table_columns,
                    lambda_params,
                    case_sensitive,
                )?;
            }
            Ok(())
        }
    }
}

pub(crate) fn validate_resolved_delta_check_graph_expr(
    op: &PlanningOperation,
    graph: &PlanGraph,
    name: &str,
    source: &str,
    expr_id: ExpressionId,
) -> PlanServiceResult<()> {
    use sail_python_udf::udf::pyspark_udf::PySparkUDF;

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
            ExpressionKind::ExtractValue { child, .. } => {
                if let Some(child_expr) = graph.expression(*child)
                    && let Deferred::Ready(field) = &child_expr.field
                {
                    let dt =
                        data_type_to_arrow(graph.symbols(), graph.data_types(), field.data_type)?;
                    if matches!(
                        dt,
                        DataType::List(ref item)
                            | DataType::LargeList(ref item)
                            | DataType::FixedSizeList(ref item, _)
                            if matches!(item.data_type(), DataType::Struct(_))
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
    expr: &datafusion_expr::Expr,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<()> {
    use datafusion_common::tree_node::TreeNode;
    use datafusion_expr::{Expr, ExprSchemable};
    use sail_python_udf::udf::pyspark_udf::PySparkUDF;

    let df_schema = datafusion_common::DFSchema::try_from(schema.as_ref().clone())?;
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
            Expr::ScalarFunction(call)
                if call
                    .func
                    .inner()
                    .is::<sail_function::scalar::r#struct::array_struct_field::ArrayStructField>()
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

fn rewrite_expr_for_string_partition_normalization(
    expr: datafusion_expr::Expr,
    schema: &arrow_schema::Schema,
    partition_columns: &[String],
    case_sensitive: bool,
) -> PlanServiceResult<datafusion_expr::Expr> {
    use datafusion_common::ScalarValue;
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::{Expr, lit, when};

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

pub(crate) fn build_check_constraint_dynamic_expressions(
    op: &mut PlanningOperation,
    target_schema: &Arc<arrow_schema::Schema>,
    constraints: &[LakeCheckConstraint],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<Vec<ExternalDynamicExpression>> {
    let col_names: Vec<String> = target_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let mut out = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(
                &constraint.expression,
                op.plan_context(),
                &mut op.catalog_state,
            )
            .map_err(|e| {
                let msg = e.to_string();
                if msg.to_ascii_lowercase().contains("subquery")
                    || msg.to_ascii_lowercase().contains("subqueries")
                {
                    PlanServiceError::InvalidInput(format!(
                        "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{}` cannot use windows or subqueries",
                        constraint.name
                    ))
                } else {
                    PlanServiceError::InvalidInput(format!(
                        "failed to analyze Delta CHECK constraint `{}` expression `{}`: {msg}",
                        constraint.name, constraint.expression
                    ))
                }
            })?;
        let preview = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
        if let Some(&root_expr) = fragment.roots.first() {
            validate_check_graph_expr(
                &op.context,
                &preview,
                root_expr,
                &constraint.name,
                &col_names,
                &[],
                op.config.case_sensitive,
            )?;
        }
        let violation_tag = match &constraint.violation {
            DeltaConstraintViolation::Check => "check".to_string(),
            DeltaConstraintViolation::NotNull { column } => format!("notnull:{column}"),
            DeltaConstraintViolation::ReplaceWhere => "replacewhere".to_string(),
            DeltaConstraintViolation::Invariant { column } => format!("invariant:{column}"),
        };
        let label = symbols
            .intern(&format!(
                "{}\0{}\0{}",
                constraint.name, violation_tag, constraint.expression
            ))
            .map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::CheckConstraint,
            label: Some(label),
            scope: ExpressionScope::schema(schema_binding_index, None),
            context: ExpressionUseContext::predicate(),
        });
    }
    Ok(out)
}

/// Collects portable `ExternalDynamicExpression`s for all provider-declared check constraints,
/// generated columns, and SQL column defaults on `target_schema`, `live_properties`, and
/// `write_options` so they are analyzed directly in the authoritative `PlanGraph` schedule.
pub(crate) async fn collect_table_dynamic_expressions_with_options(
    op: &mut PlanningOperation,
    lake_source: &dyn LakeSource,
    target_schema: &Arc<arrow_schema::Schema>,
    live_properties: &[(String, String)],
    write_options: &[(String, String)],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<(
    Vec<ExternalDynamicExpression>,
    sail_plan_core::graph::CommandPhysicalRequirements,
)> {
    let caps = lake_source.write_capabilities();
    let req = lake_source
        .write_requirements(
            &op.context.state(),
            LakeWriteRequirementsRequest {
                table_properties: live_properties.to_vec(),
                write_options: write_options.to_vec(),
                schema: Arc::clone(target_schema),
                kind: WriteOutputKind::Insert,
                is_replace: false,
            },
        )
        .await?;
    let physical_reqs =
        crate::services::command::write::physical_requirements_from_lake(&req, symbols)?;
    let mut out = Vec::new();

    if caps.check_constraints {
        out.extend(build_check_constraint_dynamic_expressions(
            op,
            target_schema,
            &req.check_constraints,
            schema_binding_index,
            symbols,
        )?);
    }

    if caps.generated_columns {
        for (col_name, gen_sql) in req.generated_columns {
            let frontend = op.require_sql_frontend_arc()?;
            let fragment = frontend
                .translate_sql_expr(&gen_sql, op.plan_context(), &mut op.catalog_state)
                .map_err(|e| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to analyze generation expression `{gen_sql}`: {e}"
                    ))
                })?;
            let label = symbols.intern(&col_name).map_err(PlanBackendError::from)?;
            out.push(ExternalDynamicExpression {
                fragment,
                root_index: 0,
                role: DynamicExpressionRole::GeneratedColumn,
                label: Some(label),
                scope: ExpressionScope::schema(schema_binding_index, None),
                context: ExpressionUseContext::scalar(),
            });
        }
    }

    for (col_name, default_sql) in req.default_columns {
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(&default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze DEFAULT expression `{default_sql}`: {e}"
                ))
            })?;
        let label = symbols.intern(&col_name).map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::ColumnDefault,
            label: Some(label),
            scope: ExpressionScope::empty(),
            context: ExpressionUseContext::scalar(),
        });
    }

    Ok((out, physical_reqs))
}

/// Collects portable `ExternalDynamicExpression`s for all provider-declared check constraints,
/// generated columns, and SQL column defaults on `target_schema` + `live_properties` so they are
/// analyzed directly in the authoritative `PlanGraph` schedule without temporary graphs.
pub(crate) async fn collect_table_dynamic_expressions(
    op: &mut PlanningOperation,
    lake_source: &dyn LakeSource,
    target_schema: &Arc<arrow_schema::Schema>,
    live_properties: &[(String, String)],
    schema_binding_index: u32,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<(
    Vec<ExternalDynamicExpression>,
    sail_plan_core::graph::CommandPhysicalRequirements,
)> {
    collect_table_dynamic_expressions_with_options(
        op,
        lake_source,
        target_schema,
        live_properties,
        &[],
        schema_binding_index,
        symbols,
    )
    .await
}

/// Collects `TableColumnStatus::default` SQL expressions not already covered by `ColumnFeatures`
/// metadata into `DynamicExpressionRole::ColumnDefault` items for authoritative scheduling.
pub(crate) fn collect_column_status_default_expressions(
    op: &mut PlanningOperation,
    columns: &[TableColumnStatus],
    existing: &[ExternalDynamicExpression],
    symbols: &mut SymbolTable,
) -> PlanServiceResult<Vec<ExternalDynamicExpression>> {
    let mut out = Vec::new();
    for col in columns {
        let Some(default_sql) = col.default.as_deref() else {
            continue;
        };
        if ColumnFeatures::from_metadata_map(&col.metadata)
            .current_default_value()
            .ok()
            .flatten()
            .is_some()
        {
            continue;
        }
        let already = existing.iter().any(|item| {
            matches!(item.role, DynamicExpressionRole::ColumnDefault)
                && item
                    .label
                    .and_then(|s| symbols.get(s))
                    .is_some_and(|n| n == col.name)
        });
        if already {
            continue;
        }
        let frontend = op.require_sql_frontend_arc()?;
        let fragment = frontend
            .translate_sql_expr(default_sql, op.plan_context(), &mut op.catalog_state)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze DEFAULT expression `{default_sql}`: {e}"
                ))
            })?;
        let label = symbols.intern(&col.name).map_err(PlanBackendError::from)?;
        out.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::ColumnDefault,
            label: Some(label),
            scope: ExpressionScope::empty(),
            context: ExpressionUseContext::scalar(),
        });
    }
    Ok(out)
}

pub(crate) type AnalyzedDynamicTableExprs = (
    Vec<(String, datafusion_expr::Expr)>,
    Vec<DeltaCheckConstraintExpr>,
    std::collections::HashMap<String, datafusion_expr::Expr>,
);

/// Builds DataFusion expressions for already-analyzed `CheckConstraint`, `GeneratedColumn`, and
/// `ColumnDefault` entries stored in `command.dynamic_expressions` on the authoritative
/// `PlanGraph`.
pub(crate) fn build_analyzed_dynamic_table_exprs(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    schema_binding_index: u32,
    partition_columns: &[String],
) -> PlanServiceResult<AnalyzedDynamicTableExprs> {
    build_analyzed_dynamic_table_exprs_with_input(
        op,
        graph,
        command_id,
        schema_binding_index,
        partition_columns,
        None,
    )
}

pub(crate) fn build_analyzed_dynamic_table_exprs_with_input(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    schema_binding_index: u32,
    partition_columns: &[String],
    input_nullability_schema: Option<&arrow_schema::Schema>,
) -> PlanServiceResult<AnalyzedDynamicTableExprs> {
    let Some(command) = graph.command(command_id) else {
        return Ok((Vec::new(), Vec::new(), std::collections::HashMap::new()));
    };
    let binding = graph.command_schema_binding(command_id, schema_binding_index);
    let binding_arrow = match binding {
        Some(b) => Some(Arc::new(relation_schema_to_arrow(
            graph.symbols(),
            graph.data_types(),
            &b.schema,
        )?)),
        None => None,
    };
    let check_arrow = match (&binding_arrow, input_nullability_schema) {
        (Some(base), Some(in_schema)) => {
            let fields: Vec<Arc<arrow_schema::Field>> = base
                .fields()
                .iter()
                .enumerate()
                .map(|(idx, f)| {
                    let matched_in = in_schema
                        .fields()
                        .iter()
                        .find(|inf| {
                            if op.config.case_sensitive {
                                inf.name() == f.name()
                            } else {
                                spark_case_insensitive_name_eq(inf.name(), f.name())
                            }
                        })
                        .or_else(|| in_schema.fields().get(idx));
                    if let Some(inf) = matched_in
                        && inf.data_type() == f.data_type()
                        && !inf.is_nullable()
                        && f.is_nullable()
                    {
                        Arc::new(f.as_ref().clone().with_nullable(false))
                    } else {
                        Arc::clone(f)
                    }
                })
                .collect();
            Some(Arc::new(arrow_schema::Schema::new(fields)))
        }
        (base, _) => base.clone(),
    };
    let empty_rel = RelationSchema::new(Vec::new());
    let empty_arrow = Arc::new(arrow_schema::Schema::empty());

    let mut generated_exprs = Vec::new();
    let mut check_exprs = Vec::new();
    let mut default_exprs = std::collections::HashMap::new();

    for dyn_expr in &command.dynamic_expressions {
        if matches!(dyn_expr.status, DynamicExpressionStatus::Failed) {
            continue;
        }
        let label = dyn_expr
            .label
            .and_then(|s| graph.symbols().get(s))
            .unwrap_or("");
        match dyn_expr.role {
            DynamicExpressionRole::GeneratedColumn => {
                let (Some(b), Some(arrow_s)) = (binding, binding_arrow.as_ref()) else {
                    continue;
                };
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    arrow_s,
                    Some(&b.schema),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to build analyzed generation expression for column `{label}`"
                    ))
                })?;
                generated_exprs.push((label.to_string(), expr));
            }
            DynamicExpressionRole::CheckConstraint => {
                let (Some(b), Some(arrow_s)) = (binding, check_arrow.as_ref()) else {
                    continue;
                };
                let mut parts = label.splitn(3, '\0');
                let name = parts.next().unwrap_or("");
                let violation_tag = parts.next().unwrap_or("check");
                let source = parts.next().unwrap_or("");
                let violation = if let Some(col) = violation_tag.strip_prefix("notnull:") {
                    DeltaConstraintViolation::NotNull {
                        column: col.to_string(),
                    }
                } else if let Some(col) = violation_tag.strip_prefix("invariant:") {
                    DeltaConstraintViolation::Invariant {
                        column: col.to_string(),
                    }
                } else if violation_tag == "replacewhere" {
                    DeltaConstraintViolation::ReplaceWhere
                } else {
                    DeltaConstraintViolation::Check
                };
                if is_expression_volatile(graph, dyn_expr.expression) {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
                    )));
                }
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    arrow_s,
                    Some(&b.schema),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: failed to build expression"
                    ))
                })?;
                if expr.is_volatile() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
                    )));
                }
                validate_resolved_delta_check_expression(name, source, &expr, arrow_s)?;
                let expr = rewrite_expr_for_string_partition_normalization(
                    expr,
                    arrow_s.as_ref(),
                    partition_columns,
                    op.config.case_sensitive,
                )?;
                check_exprs.push(DeltaCheckConstraintExpr {
                    name: name.to_string(),
                    expression: source.to_string(),
                    expr,
                    violation,
                });
            }
            DynamicExpressionRole::ColumnDefault => {
                let expr = build_datafusion_expression_for_schema(
                    graph,
                    dyn_expr.expression,
                    &empty_arrow,
                    Some(&empty_rel),
                    op.kernels.as_ref(),
                    &op.registry,
                )?
                .ok_or_else(|| {
                    PlanServiceError::InvalidInput(format!(
                        "failed to build analyzed DEFAULT expression for column `{label}`"
                    ))
                })?;
                default_exprs.insert(label.to_string(), expr);
            }
            DynamicExpressionRole::OptionPredicate
            | DynamicExpressionRole::SchemaEvolutionProposal
            | DynamicExpressionRole::Standalone => {}
        }
    }
    Ok((generated_exprs, check_exprs, default_exprs))
}

/// Builds a direct DataFusion `raise_error(<message>)` expression without constructing a
/// temporary `PlanGraph`.
pub(crate) fn build_raise_error_expr(message: &str) -> datafusion_expr::Expr {
    datafusion_expr::ScalarUDF::from(sail_function::scalar::misc::raise_error::RaiseError::new())
        .call(vec![datafusion_expr::lit(message)])
}

pub(crate) fn apply_delta_check_constraints_physical(
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    constraints: &[DeltaCheckConstraintExpr],
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_expr::{Expr, ExprSchemable, lit, when};

    if constraints.is_empty() {
        return Ok(input);
    }
    let df_schema = datafusion_common::DFSchema::try_from(input.schema().as_ref().clone())?;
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

#[expect(
    clippy::too_many_arguments,
    reason = "constraint enforcement binds catalog, storage, and execution contexts"
)]
pub(crate) async fn enforce_delta_write_constraints(
    context: &SessionContext,
    config: &ServicePlanConfig,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: &str,
    path: &str,
    sink_mode: &SinkMode,
    table_props: &[(String, String)],
    _options: &[(String, String)],
    lakehouse_table: Option<LakehouseExecutionContext>,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = context;
    let caps = lake_write_capabilities(session_ctx, format);
    if !caps.check_constraints && !caps.generated_columns {
        return Ok(input);
    }
    let overwrite_schema =
        matches!(sink_mode, SinkMode::Overwrite) && pre_analyzed.overwrite_schema;
    if pre_analyzed.check_constraints.is_empty() {
        return Ok(input);
    }
    let live_meta = if overwrite_schema {
        None
    } else {
        infer_lake_path_metadata_with_ctx(
            session_ctx,
            state,
            config,
            format,
            path,
            lakehouse_table,
            table_props,
        )
        .await
    };
    let schema_fields: Vec<arrow_schema::Field> = live_meta
        .map(|(live_cols, _, _)| live_cols.into_iter().map(|c| c.field()).collect())
        .unwrap_or_default();
    let orig_schema = input.schema();
    let names_equal = |left: &str, right: &str| {
        if config.case_sensitive {
            left == right
        } else {
            spark_case_insensitive_name_eq(left, right)
        }
    };
    let mut padded_fields: Vec<Arc<arrow_schema::Field>> = orig_schema.fields().to_vec();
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
        let padded_schema = Arc::new(arrow_schema::Schema::new(padded_fields));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(padded_exprs, input)?);
        let _ = padded_schema;
        proj
    } else {
        input
    };
    let filtered = apply_delta_check_constraints_physical(
        state,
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::prelude::SessionContext;
    use sail_plan_backend::registry::FunctionKernels;
    use sail_plan_core::graph::{
        ColumnReference, Expression, ExpressionKind, Origin, PlanContext, PlanGraph,
        UnresolvedColumn,
    };
    use sail_plan_function::registry::FunctionPrimitiveRegistry;

    use crate::config::ServicePlanConfig;
    use crate::operation::PlanningOperation;
    use crate::services::command::write::{MergeScopeKind, analyze_scoped_merge_expr_batch};

    #[tokio::test]
    async fn batched_merge_disambiguation_preserves_source_scope_in_single_schedule()
    -> Result<(), Box<dyn std::error::Error>> {
        let context = SessionContext::new();
        let config = ServicePlanConfig::default();
        let kernels: Arc<dyn FunctionKernels> =
            Arc::new(FunctionPrimitiveRegistry::with_builtins());
        let mut parent_op = PlanningOperation::new(&context, &config, kernels);

        let target_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int32, true),
        ]));
        let source_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int32, true),
            arrow_schema::Field::new("src_only", arrow_schema::DataType::Int32, true),
        ]));

        // 1. Spark Connect MERGE (`source_plan_id = Some(42)`) batch mixing TargetAndSource
        //    and Source items that share the exact same unqualified column node `v` (present
        //    in both target and source). Disambiguating TargetAndSource must clone before
        //    mutating so the Source item resolves cleanly in MergeScopeKind::Source.
        {
            let mut g = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
            let v_sym = g.intern_symbol("v").map_err(|e| format!("{e:?}"))?;
            let shared_v = g
                .add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: v_sym,
                        plan_id: None,
                        is_metadata_column: false,
                        resolved_index: None,
                    })),
                    Origin::none(),
                ))
                .map_err(|e| format!("{e:?}"))?;
            let src_only_sym = g.intern_symbol("src_only").map_err(|e| format!("{e:?}"))?;
            let src_only_col = g
                .add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: src_only_sym,
                        plan_id: None,
                        is_metadata_column: false,
                        resolved_index: None,
                    })),
                    Origin::none(),
                ))
                .map_err(|e| format!("{e:?}"))?;
            let frag = g
                .extract_expression_fragment(&[shared_v, shared_v, src_only_col], None, Vec::new())
                .map_err(|e| format!("{e:?}"))?;

            let source_aliases = vec![
                ("id".to_string(), "__src_id".to_string()),
                ("v".to_string(), "__src_v".to_string()),
                ("src_only".to_string(), "__src_src_only".to_string()),
            ];
            let resolved = analyze_scoped_merge_expr_batch(
                &mut parent_op,
                &frag,
                &[
                    MergeScopeKind::TargetAndSource,
                    MergeScopeKind::Source,
                    MergeScopeKind::Source,
                ],
                None,
                &target_schema,
                &source_schema,
                &source_aliases,
                Some("t"),
                Some("s"),
                Some(42),
            )
            .await?;
            assert_eq!(resolved.len(), 3);
            assert_eq!(
                resolved[0]
                    .as_ref()
                    .ok_or("expected resolved[0]")?
                    .to_string(),
                "v",
                "TargetAndSource unqualified v should resolve to target column v"
            );
            assert_eq!(
                resolved[1]
                    .as_ref()
                    .ok_or("expected resolved[1]")?
                    .to_string(),
                "__src_v",
                "Source-scoped v must resolve to source column and not be mutated to target"
            );
            assert_eq!(
                resolved[2]
                    .as_ref()
                    .ok_or("expected resolved[2]")?
                    .to_string(),
                "__src_src_only"
            );
        }

        // 2. Scaling from 2 to 10 assignments resolves all expressions cleanly in a single
        //    batched call with exact output arity.
        for width in [2usize, 10usize] {
            let mut src_fields = vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int32,
                false,
            )];
            let mut g = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
            let mut roots = Vec::with_capacity(width);
            let mut scopes = Vec::with_capacity(width);
            for i in 0..width {
                let col_name = format!("c_{i}");
                src_fields.push(arrow_schema::Field::new(
                    &col_name,
                    arrow_schema::DataType::Int32,
                    true,
                ));
                let sym = g.intern_symbol(&col_name).map_err(|e| format!("{e:?}"))?;
                let col_expr = g
                    .add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier: Vec::new(),
                            name: sym,
                            plan_id: None,
                            is_metadata_column: false,
                            resolved_index: None,
                        })),
                        Origin::none(),
                    ))
                    .map_err(|e| format!("{e:?}"))?;
                roots.push(col_expr);
                scopes.push(if i % 2 == 0 {
                    MergeScopeKind::TargetAndSource
                } else {
                    MergeScopeKind::Source
                });
            }
            let wide_source = Arc::new(arrow_schema::Schema::new(src_fields));
            let wide_aliases: Vec<(String, String)> = wide_source
                .fields()
                .iter()
                .map(|f| (f.name().clone(), format!("__src_{}", f.name())))
                .collect();
            let frag = g
                .extract_expression_fragment(&roots, None, Vec::new())
                .map_err(|e| format!("{e:?}"))?;
            let resolved = analyze_scoped_merge_expr_batch(
                &mut parent_op,
                &frag,
                &scopes,
                None,
                &target_schema,
                &wide_source,
                &wide_aliases,
                Some("t"),
                Some("s"),
                None,
            )
            .await?;
            assert_eq!(resolved.len(), width);
        }

        Ok(())
    }
}
