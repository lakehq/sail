// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::prelude::SessionContext;
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_expr::lit;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{CatalogPartitionField, LakehouseExecutionContext};
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, DeltaConstraintViolation, SinkMode,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CallArgument, ColumnReference, Deferred, Expression, ExpressionFragment, ExpressionId,
    ExpressionKind, Origin, PlanGraph, Value,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{CatalogLookupState, PlanningOperation};
use crate::services::command::write::insert::find_option_ci;
use crate::services::command::write::target::infer_lake_path_metadata_with_ctx;
use crate::services::command::write::{
    analyze_row_level_expr_batch, analyze_row_level_expr_fragment,
};

pub(crate) fn table_property_bool(
    options: &[sail_common_datafusion::datasource::OptionLayer],
    key: &str,
) -> Option<bool> {
    let mut value: Option<&str> = None;
    for layer in options {
        if let sail_common_datafusion::datasource::OptionLayer::TablePropertyList { items }
        | sail_common_datafusion::datasource::OptionLayer::OptionList { items } = layer
        {
            for (k, v) in items {
                if k.eq_ignore_ascii_case(key) {
                    value = Some(v.as_str());
                }
            }
        }
    }
    value.and_then(|v| {
        if v.eq_ignore_ascii_case("true") {
            Some(true)
        } else if v.eq_ignore_ascii_case("false") {
            Some(false)
        } else {
            None
        }
    })
}

const DELTA_CHECK_CONSTRAINT_PREFIX: &str = "delta.constraints.";
const DELTA_INVARIANTS_METADATA_KEY: &str = "delta.invariants";
const SPARK_METADATA_JSON_KEY: &str = "spark.metadata";

#[derive(Clone, Debug)]
pub(crate) struct DeltaCheckConstraint {
    pub name: String,
    pub expression: String,
    pub violation: DeltaConstraintViolation,
}

pub(crate) fn delta_constraint_names_equal(left: &str, right: &str) -> bool {
    left.to_lowercase() == right.to_lowercase()
}

pub(crate) fn strip_delta_check_constraint_prefix(key: &str) -> Option<&str> {
    let key = if key.len() > 7
        && key
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("option."))
    {
        &key[7..]
    } else {
        key
    };
    if key.len() <= DELTA_CHECK_CONSTRAINT_PREFIX.len() {
        return None;
    }
    let prefix = key.get(..DELTA_CHECK_CONSTRAINT_PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(DELTA_CHECK_CONSTRAINT_PREFIX) {
        return None;
    }
    let name = key.get(DELTA_CHECK_CONSTRAINT_PREFIX.len()..)?;
    (!name.is_empty()).then_some(name)
}

pub(crate) fn delta_check_constraints_from_properties(
    properties: &[(String, String)],
) -> Vec<DeltaCheckConstraint> {
    let mut constraints = Vec::new();
    for (key, value) in properties {
        let Some(name) = strip_delta_check_constraint_prefix(key) else {
            continue;
        };
        if let Some(existing) = constraints
            .iter_mut()
            .find(|c: &&mut DeltaCheckConstraint| delta_constraint_names_equal(&c.name, name))
        {
            existing.name = name.to_string();
            existing.expression = value.clone();
            existing.violation = DeltaConstraintViolation::Check;
        } else {
            constraints.push(DeltaCheckConstraint {
                name: name.to_string(),
                expression: value.clone(),
                violation: DeltaConstraintViolation::Check,
            });
        }
    }
    constraints.sort_by_key(|c| c.name.to_lowercase());
    constraints
}

pub(crate) fn delta_constraints_from_schema_and_properties<'a>(
    fields: impl IntoIterator<Item = &'a arrow_schema::Field>,
    properties: &[(String, String)],
) -> PlanServiceResult<Vec<DeltaCheckConstraint>> {
    let mut constraints = Vec::new();
    for field in fields {
        collect_field_delta_constraints(field, &[], &mut constraints)?;
    }
    constraints.extend(delta_check_constraints_from_properties(properties));
    constraints.sort_by_key(|c| {
        let tier = match c.violation {
            DeltaConstraintViolation::NotNull { .. } => 0u8,
            DeltaConstraintViolation::Invariant { .. } => 1u8,
            DeltaConstraintViolation::Check => 2u8,
            DeltaConstraintViolation::ReplaceWhere => 3u8,
        };
        (tier, c.name.to_lowercase())
    });
    Ok(constraints)
}

fn quote_delta_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn collect_field_delta_constraints(
    field: &arrow_schema::Field,
    ancestors: &[&str],
    out: &mut Vec<DeltaCheckConstraint>,
) -> PlanServiceResult<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push(field.name().as_str());
    let display_path = path.join(".");
    let quoted_sql_path = path
        .iter()
        .map(|segment| quote_delta_identifier(segment))
        .collect::<Vec<_>>()
        .join(".");

    if !field.is_nullable() {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} not null"),
            expression: format!("{quoted_sql_path} IS NOT NULL"),
            violation: DeltaConstraintViolation::NotNull {
                column: display_path.clone(),
            },
        });
    }
    if let Some(inv_sql) = delta_invariant_expression(field, &display_path)? {
        out.push(DeltaCheckConstraint {
            name: format!("{display_path} invariant"),
            expression: inv_sql,
            violation: DeltaConstraintViolation::Invariant {
                column: display_path.clone(),
            },
        });
    }
    if !sail_common_datafusion::variant::is_variant_storage_field(field)
        && let DataType::Struct(children) = field.data_type()
    {
        for child in children {
            collect_field_delta_constraints(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

fn extract_raw_delta_invariant_metadata(
    field: &arrow_schema::Field,
    display_path: &str,
) -> PlanServiceResult<Option<String>> {
    if let Some(raw) = field.metadata().get(DELTA_INVARIANTS_METADATA_KEY) {
        return Ok(Some(raw.clone()));
    }
    let Some(spark_json) = field.metadata().get(SPARK_METADATA_JSON_KEY) else {
        return Ok(None);
    };
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(spark_json)
    else {
        return Ok(None);
    };
    let Some(value) = map.get(DELTA_INVARIANTS_METADATA_KEY) else {
        return Ok(None);
    };
    match value {
        serde_json::Value::String(raw) => Ok(Some(raw.clone())),
        other => Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {other}"
        ))),
    }
}

fn delta_invariant_expression(
    field: &arrow_schema::Field,
    display_path: &str,
) -> PlanServiceResult<Option<String>> {
    let Some(raw) = extract_raw_delta_invariant_metadata(field, display_path)? else {
        return Ok(None);
    };
    let unrecognized = || {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {raw}"
        ))
    };
    let parsed: serde_json::Value = serde_json::from_str(&raw).map_err(|_| unrecognized())?;
    let serde_json::Value::Object(outer) = parsed else {
        return Err(unrecognized());
    };
    if outer.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::Object(inner)) = outer.get("expression") else {
        return Err(unrecognized());
    };
    if inner.len() != 1 {
        return Err(unrecognized());
    }
    let Some(serde_json::Value::String(sql)) = inner.get("expression") else {
        return Err(unrecognized());
    };
    if sql.trim().is_empty() {
        return Err(unrecognized());
    }
    Ok(Some(sql.clone()))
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

pub(crate) fn validate_resolved_delta_check_df_expr(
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

pub(crate) async fn resolve_delta_check_expression_from_fragment(
    op: &mut PlanningOperation,
    name: &str,
    source: &str,
    fragment: &ExpressionFragment,
    catalog_override: Option<CatalogLookupState>,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    let preview_graph = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
    let table_column_names: Vec<String> =
        schema.fields().iter().map(|f| f.name().clone()).collect();
    if let Some(&root_expr) = fragment.roots.first() {
        validate_check_graph_expr(
            &op.context,
            &preview_graph,
            root_expr,
            name,
            &table_column_names,
            &[],
            op.config.case_sensitive,
        )?;
    }
    let prev_simplify = op.config.enable_predicate_simplification;
    op.config.enable_predicate_simplification = false;
    let res =
        analyze_row_level_expr_fragment(op, fragment, catalog_override, schema, None, None).await;
    op.config.enable_predicate_simplification = prev_simplify;
    let (expr, is_volatile) = res.map_err(|err| {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: {err}"
        ))
    })?;
    if is_volatile {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
        )));
    }
    validate_resolved_delta_check_df_expr(name, source, &expr, schema)?;
    Ok(expr)
}

pub(crate) async fn resolve_delta_check_constraints(
    op: &mut PlanningOperation,
    constraints: Vec<DeltaCheckConstraint>,
    schema: &Arc<arrow_schema::Schema>,
    partition_columns: &[String],
) -> PlanServiceResult<Vec<DeltaCheckConstraintExpr>> {
    let mut out = Vec::with_capacity(constraints.len());
    for constraint in constraints {
        let mut child_catalog = op.catalog_state.clone();
        let fragment = op
            .require_sql_frontend()?
            .translate_sql_expr(
                &constraint.expression,
                op.plan_context(),
                &mut child_catalog,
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
        let expr = resolve_delta_check_expression_from_fragment(
            op,
            &constraint.name,
            &constraint.expression,
            &fragment,
            Some(child_catalog),
            schema,
        )
        .await?;
        let expr = rewrite_expr_for_string_partition_normalization(
            expr,
            schema.as_ref(),
            partition_columns,
            op.config.case_sensitive,
        )?;
        out.push(DeltaCheckConstraintExpr {
            name: constraint.name,
            expression: constraint.expression,
            expr,
            violation: constraint.violation,
        });
    }
    Ok(out)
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

pub(crate) async fn resolve_delta_generated_column_exprs(
    op: &mut PlanningOperation,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<Vec<(String, datafusion_expr::Expr)>> {
    let mut names = Vec::new();
    let mut fragments = Vec::new();
    let mut child_catalog = op.catalog_state.clone();
    for field in schema.fields() {
        let Some(gen_sql) =
            sail_common_datafusion::column_features::ColumnFeatures::from_field(field)
                .generation_expression()
        else {
            continue;
        };
        let fragment = op
            .require_sql_frontend()?
            .translate_sql_expr(&gen_sql, op.plan_context(), &mut child_catalog)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze generation expression `{gen_sql}`: {e}"
                ))
            })?;
        names.push(field.name().clone());
        fragments.push(fragment);
    }
    if fragments.is_empty() {
        return Ok(Vec::new());
    }
    let frag_refs: Vec<&ExpressionFragment> = fragments.iter().collect();
    let resolved =
        analyze_row_level_expr_batch(op, &frag_refs, Some(child_catalog), schema, None, None)
            .await?;
    Ok(names
        .into_iter()
        .zip(resolved.into_iter().map(|(e, _)| e))
        .collect())
}

pub(crate) async fn resolve_merge_default_column_exprs(
    op: &mut PlanningOperation,
    schema: &Arc<arrow_schema::Schema>,
) -> PlanServiceResult<Vec<(String, datafusion_expr::Expr)>> {
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut out = Vec::new();
    let mut sql_names = Vec::new();
    let mut sql_fragments = Vec::new();
    let mut child_catalog = op.catalog_state.clone();
    for field in schema.fields() {
        let features = ColumnFeatures::from_field(field);
        if let Some(default_value) = features.current_default_value()? {
            out.push((field.name().clone(), lit(default_value)));
            continue;
        }
        let Some(default_sql) = features.current_default() else {
            continue;
        };
        let fragment = op
            .require_sql_frontend()?
            .translate_sql_expr(&default_sql, op.plan_context(), &mut child_catalog)
            .map_err(|e| {
                PlanServiceError::InvalidInput(format!(
                    "failed to analyze DEFAULT expression `{default_sql}`: {e}"
                ))
            })?;
        sql_names.push(field.name().clone());
        sql_fragments.push(fragment);
    }
    if !sql_fragments.is_empty() {
        let frag_refs: Vec<&ExpressionFragment> = sql_fragments.iter().collect();
        let resolved = analyze_row_level_expr_batch(
            op,
            &frag_refs,
            Some(child_catalog),
            &empty_schema,
            None,
            None,
        )
        .await?;
        for (name, (expr, _)) in sql_names.into_iter().zip(resolved) {
            out.push((name, expr));
        }
    }
    Ok(out)
}

/// Builds a portable `ExpressionFragment` representing `raise_error(<message>)` (internal system
/// call) without touching Sail spec.
pub(crate) fn build_raise_error_fragment(
    plan_context: sail_plan_core::graph::PlanContext,
    message: &str,
) -> PlanServiceResult<ExpressionFragment> {
    let mut graph = PlanGraph::from_empty(plan_context, false, Origin::none());
    let utf8_ty = graph
        .add_data_type(sail_plan_core::graph::DataType::Utf8)
        .map_err(PlanBackendError::from)?;
    let msg_sym = graph
        .intern_symbol(message)
        .map_err(PlanBackendError::from)?;
    let msg_val = graph
        .add_value(Value::Utf8(msg_sym))
        .map_err(PlanBackendError::from)?;
    let msg_expr = graph
        .add_expression(Expression::new(
            ExpressionKind::Literal(sail_plan_core::graph::TypedValue {
                data_type: utf8_ty,
                value: Some(msg_val),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    let fn_sym = graph
        .intern_symbol("raise_error")
        .map_err(PlanBackendError::from)?;
    let call_expr = graph
        .build_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: msg_expr,
            }],
            false,
            false,
            Some(true),
            None,
            None,
            Vec::new(),
            Origin::none(),
        )
        .map_err(PlanBackendError::from)?;
    Ok(graph
        .extract_expression_fragment(&[call_expr], None, Vec::new())
        .map_err(PlanBackendError::from)?)
}

pub(crate) async fn apply_delta_check_constraints_physical(
    op: &mut PlanningOperation,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    constraints: &[DeltaCheckConstraintExpr],
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    use datafusion_expr::{Expr, lit, when};

    if constraints.is_empty() {
        return Ok(input);
    }
    const CONSTRAINT_VALID: i8 = 1;
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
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
        let raise_frag = build_raise_error_fragment(op.plan_context(), &message)
            .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))?;
        let (raise_expr, _) =
            analyze_row_level_expr_fragment(op, &raise_frag, None, &empty_schema, None, None)
                .await
                .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))?;
        validation = when(Expr::IsTrue(Box::new(constraint.expr.clone())), validation)
            .otherwise(raise_expr)?;
    }
    let predicate_expr = validation.eq(lit(CONSTRAINT_VALID));
    let df_schema = datafusion_common::DFSchema::try_from(input.schema().as_ref().clone())?;
    let phys_predicate = state.create_physical_expr(predicate_expr, &df_schema)?;
    Ok(Arc::new(
        datafusion::physical_plan::filter::FilterExec::try_new(phys_predicate, input)?,
    ))
}

#[expect(clippy::too_many_arguments)]
pub(crate) async fn enforce_delta_write_constraints(
    op: &mut PlanningOperation,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    format: &str,
    path: &str,
    sink_mode: &SinkMode,
    table_props: &[(String, String)],
    options: &[(String, String)],
    partition_by: &[CatalogPartitionField],
    lakehouse_table: Option<LakehouseExecutionContext>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let session_ctx = &op.context;
    let config = &op.config;
    if !format.eq_ignore_ascii_case("delta") {
        return Ok(input);
    }
    let overwrite_schema = matches!(sink_mode, SinkMode::Overwrite)
        && find_option_ci(options, &["overwriteSchema", "overwrite_schema"])
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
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
    let (schema_fields, effective_props, effective_parts): (
        Vec<arrow_schema::Field>,
        Vec<(String, String)>,
        Vec<String>,
    ) = if let Some((live_cols, live_parts, live_props)) = live_meta {
        let mut props = live_props;
        // Include any newly supplied CHECK constraint options.
        for (k, v) in options {
            if strip_delta_check_constraint_prefix(k).is_some() {
                props.push((k.clone(), v.clone()));
            }
        }
        let parts = if live_parts.is_empty() {
            partition_by.iter().map(|p| p.column.clone()).collect()
        } else {
            live_parts.into_iter().map(|p| p.column).collect()
        };
        (
            live_cols.into_iter().map(|c| c.field()).collect(),
            props,
            parts,
        )
    } else {
        let mut props = table_props.to_vec();
        props.extend(options.iter().cloned());
        (
            Vec::new(),
            props,
            partition_by.iter().map(|p| p.column.clone()).collect(),
        )
    };
    let raw_constraints =
        delta_constraints_from_schema_and_properties(schema_fields.iter(), &effective_props)
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    if raw_constraints.is_empty() {
        return Ok(input);
    }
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
    let (check_input, check_schema) = if added_padding {
        let padded_schema = Arc::new(arrow_schema::Schema::new(padded_fields));
        let proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(padded_exprs, input)?);
        (proj, padded_schema)
    } else {
        (input, Arc::clone(&orig_schema))
    };
    let resolved_constraints =
        resolve_delta_check_constraints(op, raw_constraints, &check_schema, &effective_parts)
            .await
            .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    let filtered =
        apply_delta_check_constraints_physical(op, state, check_input, &resolved_constraints)
            .await?;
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
    use sail_plan_backend::registry::FunctionKernels;
    use sail_plan_core::graph::{PlanContext, UnresolvedColumn};
    use sail_plan_function::registry::FunctionPrimitiveRegistry;

    use super::*;
    use crate::config::ServicePlanConfig;
    use crate::services::command::write::{MergeScopeKind, analyze_scoped_merge_expr_batch};

    #[tokio::test]
    async fn batched_merge_disambiguation_preserves_source_scope_and_scales_in_one_schedule()
    -> Result<(), Box<dyn std::error::Error>> {
        let context = datafusion::prelude::SessionContext::new();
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
