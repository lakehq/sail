// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    Column as LogicalColumn, DataFusionError, Result, ScalarValue, ToDFSchema,
};
use datafusion::functions::core::expr_fn::nullif;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::functions::expr_fn::isnan;
use datafusion::functions::string::starts_with::StartsWithFunc;
use datafusion::logical_expr::expr::{Between, BinaryExpr, Cast, InList, Like, ScalarFunction};
use datafusion::logical_expr::utils::{conjunction, disjunction, split_conjunction};
use datafusion::logical_expr::{Expr, ExprSchemable, Operator, ScalarUDF, lit, when};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use sail_function::scalar::variant::variant_get::{VariantGet, spark_type_to_arrow};

use crate::conversion::scalar::{CANONICAL_F32_NAN_BITS, CANONICAL_F64_NAN_BITS};
use crate::datasource::pruning::canonicalize_physical_predicate_floats;
use crate::datasource::{predicate_uses_struct_value, simplify_expr};
use crate::logical::table_source::DeltaTableSource;
use crate::physical_plan::{
    DeltaLogReplayExec, DeltaMetadataStatsExec, DeltaReplayCache, DeltaVariantStatBound,
};
use crate::schema::{logical_to_physical_arrow_paths, make_physical_arrow_schema};
use crate::spec::fields::{
    FIELD_NAME_PARTITION_VALUES_PARSED, FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES,
    STATS_FIELD_MIN_VALUES, STATS_FIELD_NULL_COUNT, STATS_FIELD_NUM_RECORDS,
};
use crate::spec::{ColumnMappingMode, StructType, all_columns_stats_schema};
use crate::table::DeltaSnapshot;
use crate::writer::stats::normalize_spark_variant_path;

pub(crate) fn predicate_requires_stats(expr: &Expr, partition_columns: &[String]) -> bool {
    let partition_columns: HashSet<&str> = partition_columns.iter().map(String::as_str).collect();
    expr.column_refs()
        .iter()
        .any(|col| !partition_columns.contains(col.name.as_str()))
}

pub(crate) fn build_metadata_filter(
    session: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    snapshot: &DeltaSnapshot,
    logical_schema: &ArrowSchema,
    predicate: Expr,
) -> Result<Arc<dyn ExecutionPlan>> {
    // DML metadata carries partition values by logical name. A user partition
    // named stats_parsed must survive Add decoding. Keep exact partition filters
    // and let the data scan evaluate the remaining predicate.
    let partitions = snapshot.metadata().partition_columns();
    let predicate = if partitions
        .iter()
        .any(|name| name == FIELD_NAME_STATS_PARSED)
        && predicate_requires_stats(&predicate, partitions)
    {
        conjunction(
            split_conjunction(&predicate)
                .into_iter()
                .filter(|expr| !predicate_requires_stats(expr, partitions))
                .cloned(),
        )
        .unwrap_or_else(literal_true)
    } else {
        predicate
    };
    build_filter(session, input, snapshot, logical_schema, predicate, None)
}

pub(crate) fn build_scan_metadata_filter(
    session: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    source: &DeltaTableSource,
    logical_schema: &ArrowSchema,
    predicate: Expr,
) -> Result<Arc<dyn ExecutionPlan>> {
    // A checkpoint scan may already exclude rows based on this query's predicate.
    // Only share complete, unfiltered replay results from the read path.
    let snapshot = source.snapshot();
    let reuse = source.reuse_replay_batches
        && snapshot.load_config().catalog_managed_commits.is_none()
        && input
            .downcast_ref::<DeltaLogReplayExec>()
            .is_some_and(|replay| replay.checkpoint_files().is_empty());
    let reuse = reuse.then_some(source);
    build_filter(session, input, snapshot, logical_schema, predicate, reuse)
}

fn build_filter(
    session: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    snapshot: &DeltaSnapshot,
    logical_schema: &ArrowSchema,
    predicate: Expr,
    reuse: Option<&DeltaTableSource>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let partition_columns = snapshot.metadata().partition_columns().clone();
    let predicate = if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        predicate
    } else {
        // File statistics of column-mapped tables use physical struct field names, so a
        // conjunct using a whole struct value cannot be evaluated against them. Dropping a
        // top-level conjunct only keeps more files, and the rows are filtered after the scan.
        let df_schema = logical_schema.clone().to_dfschema()?;
        conjunction(
            split_conjunction(&predicate)
                .into_iter()
                .filter(|conjunct| !predicate_uses_struct_value(conjunct, &df_schema))
                .cloned(),
        )
        .unwrap_or_else(|| lit(true))
    };
    let needs_stats = predicate_requires_stats(&predicate, &partition_columns);
    let stats_paths = logical_to_physical_arrow_paths(
        snapshot.schema(),
        snapshot.effective_column_mapping_mode(),
    );
    let (input, predicate) = if needs_stats {
        let stats_schema = build_metadata_stats_schema(snapshot, &predicate)?;
        let predicate = rewrite_predicate_for_metadata(
            predicate,
            &partition_columns,
            &stats_paths,
            &stats_schema,
        );
        if predicate
            .column_refs()
            .iter()
            .any(|column| column.name == FIELD_NAME_STATS_PARSED)
        {
            let stats = DeltaMetadataStatsExec::new(input, stats_schema);
            let input = if let Some(source) = reuse
                && let Some(cache) = session.config().get_extension::<DeltaReplayCache>()
                && crate::snapshot::cache::can_cache_replay(&session, source.snapshot())
            {
                cache.plan(source, stats)?
            } else {
                Arc::new(stats) as Arc<dyn ExecutionPlan>
            };
            (input, predicate)
        } else {
            (input, predicate)
        }
    } else {
        (input, predicate)
    };
    let predicate = type_partition_columns(predicate, &partition_columns, logical_schema)?;
    let df_schema = input.schema().to_dfschema()?;
    let predicate = canonicalize_float_comparisons(predicate, &df_schema)?;
    let physical_expr = simplify_expr(session, &df_schema, predicate)?;
    let physical_expr = canonicalize_physical_predicate_floats(physical_expr)?;
    Ok(Arc::new(FilterExec::try_new(physical_expr, input)?))
}

fn wrap_canonical_float_expr(expr: Expr, leaf_type: &ArrowDataType) -> Option<Expr> {
    let (nan_lit, zero_lit) = match leaf_type {
        ArrowDataType::Float32 => (lit(f32::from_bits(CANONICAL_F32_NAN_BITS)), lit(0.0_f32)),
        ArrowDataType::Float64 => (lit(f64::from_bits(CANONICAL_F64_NAN_BITS)), lit(0.0_f64)),
        _ => return Some(expr),
    };
    when(isnan(expr.clone()), nan_lit)
        .otherwise(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(expr),
            Operator::Plus,
            Box::new(zero_lit),
        )))
        .ok()
}

fn canonicalize_float_operand(
    expr: Expr,
    df_schema: &datafusion::common::DFSchema,
) -> Result<Expr> {
    let Ok(data_type) = expr.get_type(df_schema) else {
        return Ok(expr);
    };
    if matches!(data_type, ArrowDataType::Float32 | ArrowDataType::Float64) {
        Ok(wrap_canonical_float_expr(expr.clone(), &data_type).unwrap_or(expr))
    } else {
        Ok(expr)
    }
}

/// Canonicalizes floating-point operands (`-0.0 -> +0.0`, `NaN -> canonical NaN`) only inside
/// comparison, `IN`, and `BETWEEN` expressions so sign-sensitive casts/functions such as
/// `CAST(p AS STRING)` still observe the original `-0.0` value.
pub(crate) fn canonicalize_float_comparisons(
    predicate: Expr,
    df_schema: &datafusion::common::DFSchema,
) -> Result<Expr> {
    predicate
        .transform_up(|expr| match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right })
                if matches!(
                    op,
                    Operator::Eq
                        | Operator::NotEq
                        | Operator::Lt
                        | Operator::LtEq
                        | Operator::Gt
                        | Operator::GtEq
                        | Operator::IsDistinctFrom
                        | Operator::IsNotDistinctFrom
                ) =>
            {
                let left = Box::new(canonicalize_float_operand(*left, df_schema)?);
                let right = Box::new(canonicalize_float_operand(*right, df_schema)?);
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    left, op, right,
                ))))
            }
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                let expr = Box::new(canonicalize_float_operand(*expr, df_schema)?);
                let list = list
                    .into_iter()
                    .map(|item| canonicalize_float_operand(item, df_schema))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Transformed::yes(Expr::InList(InList::new(
                    expr, list, negated,
                ))))
            }
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let expr = Box::new(canonicalize_float_operand(*expr, df_schema)?);
                let low = Box::new(canonicalize_float_operand(*low, df_schema)?);
                let high = Box::new(canonicalize_float_operand(*high, df_schema)?);
                Ok(Transformed::yes(Expr::Between(Between::new(
                    expr, negated, low, high,
                ))))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
}

fn type_partition_columns(
    predicate: Expr,
    partition_columns: &[String],
    logical_schema: &ArrowSchema,
) -> Result<Expr> {
    // Replay carries raw strings for Add decoding; only predicate inputs use logical types.
    predicate
        .transform_up(|expr| {
            let Expr::Column(column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            if !partition_columns.contains(&column.name) {
                return Ok(Transformed::no(expr));
            }
            let data_type = logical_schema
                .field_with_name(&column.name)?
                .data_type()
                .clone();
            let value = nullif(expr, lit(""));
            let cast_expr = Expr::Cast(Cast::new(Box::new(value), data_type));
            Ok(Transformed::yes(cast_expr))
        })
        .map(|transformed| transformed.data)
}

pub(crate) fn build_metadata_stats_schema(
    snapshot: &DeltaSnapshot,
    predicate: &Expr,
) -> Result<SchemaRef> {
    let partition_columns = snapshot.metadata().partition_columns();
    let mode = snapshot.effective_column_mapping_mode();
    let referenced_columns = predicate
        .column_refs()
        .iter()
        .filter_map(|column| {
            if snapshot.schema().field_with_name(&column.name).is_ok() {
                Some(column.name.clone())
            } else {
                let root = column.name.split('.').next()?;
                snapshot
                    .schema()
                    .field_with_name(root)
                    .is_ok()
                    .then(|| root.to_string())
            }
        })
        .collect::<HashSet<_>>();
    let non_partition_fields = snapshot
        .schema()
        .fields()
        .iter()
        .filter(|field| !partition_columns.contains(field.name()))
        .filter(|field| referenced_columns.contains(field.name()))
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    let logical_non_partition = ArrowSchema::new(non_partition_fields);
    let physical_arrow = make_physical_arrow_schema(&logical_non_partition, mode);
    let physical_kernel = StructType::try_from(&physical_arrow)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let stats_schema = all_columns_stats_schema(&physical_kernel, ColumnMappingMode::None)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(Arc::new(
        ArrowSchema::try_from(&stats_schema).map_err(|e| DataFusionError::External(Box::new(e)))?,
    ))
}

fn rewrite_predicate_for_metadata(
    expr: Expr,
    partition_columns: &[String],
    stats_paths: &HashMap<Vec<String>, Vec<String>>,
    stats_schema: &ArrowSchema,
) -> Expr {
    let partition_columns = partition_columns.iter().cloned().collect::<HashSet<_>>();
    MetadataPredicateRewriter {
        partition_columns,
        stats_paths,
        stats_schema,
    }
    .rewrite(expr)
}

struct MetadataPredicateRewriter<'a> {
    partition_columns: HashSet<String>,
    stats_paths: &'a HashMap<Vec<String>, Vec<String>>,
    stats_schema: &'a ArrowSchema,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LikePrefix {
    Exact(String),
    Prefix(String),
    AnyNonNull,
}

/// Parse a SQL `LIKE` pattern into a sound literal prefix for range pruning.
pub(crate) fn parse_like_prefix(pattern: &str, escape: char) -> LikePrefix {
    let mut prefix = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    let mut saw_wildcard = false;
    while let Some(c) = chars.next() {
        if c == escape {
            if let Some(escaped) = chars.next() {
                prefix.push(escaped);
            } else {
                prefix.push(c);
            }
        } else if c == '%' || c == '_' {
            saw_wildcard = true;
            break;
        } else {
            prefix.push(c);
        }
    }
    if !saw_wildcard {
        LikePrefix::Exact(prefix)
    } else if prefix.is_empty() {
        LikePrefix::AnyNonNull
    } else {
        LikePrefix::Prefix(prefix)
    }
}

/// Compute the smallest UTF-8 string strictly greater than every string starting with `prefix`.
/// Returns `None` if every character in `prefix` is `char::MAX` (`'\u{10FFFF}'`).
pub(crate) fn next_utf8_prefix(prefix: &str) -> Option<String> {
    let (byte_idx, c) = prefix
        .char_indices()
        .rev()
        .find(|&(_, ch)| ch != char::MAX)?;
    let next_code = if (c as u32) == 0xD7FF {
        0xE000
    } else {
        (c as u32) + 1
    };
    let next_ch = char::from_u32(next_code)?;
    let mut out = String::with_capacity(byte_idx + next_ch.len_utf8());
    out.push_str(&prefix[..byte_idx]);
    out.push(next_ch);
    Some(out)
}

fn string_literal_value(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)
        | Expr::Literal(ScalarValue::Utf8View(Some(s)), _) => Some(s.as_str()),
        _ => None,
    }
}

fn prefix_range_expr(target: Expr, prefix: &str) -> Expr {
    let lower = binary(target.clone(), Operator::GtEq, lit(prefix.to_string()));
    if let Some(upper_bound) = next_utf8_prefix(prefix) {
        and(lower, binary(target, Operator::Lt, lit(upper_bound)))
    } else {
        lower
    }
}

/// Rewrite a positive `LIKE` or `starts_with` expression into a sound range/equality/non-null
/// necessary condition that can be safely evaluated against truncated Delta string min/max bounds.
pub(crate) fn rewrite_like_or_startswith_to_range(expr: &Expr) -> Option<Expr> {
    match expr {
        Expr::Like(Like {
            negated: false,
            expr: target,
            pattern,
            escape_char,
            case_insensitive,
        }) => {
            let pattern_str = string_literal_value(pattern)?;
            if *case_insensitive {
                if pattern_str.is_empty() {
                    return Some(binary(
                        target.as_ref().clone(),
                        Operator::Eq,
                        lit(String::new()),
                    ));
                }
                if pattern_str.chars().all(|c| c == '%') {
                    return Some(target.as_ref().clone().is_not_null());
                }
                return None;
            }
            let escape = escape_char.unwrap_or('\\');
            match parse_like_prefix(pattern_str, escape) {
                LikePrefix::Exact(exact) => {
                    Some(binary(target.as_ref().clone(), Operator::Eq, lit(exact)))
                }
                LikePrefix::Prefix(prefix) => {
                    Some(prefix_range_expr(target.as_ref().clone(), &prefix))
                }
                LikePrefix::AnyNonNull => Some(target.as_ref().clone().is_not_null()),
            }
        }
        Expr::ScalarFunction(func) if func.func.inner().is::<StartsWithFunc>() => {
            let [target, prefix_expr] = func.args.as_slice() else {
                return None;
            };
            let prefix = string_literal_value(prefix_expr)?;
            if prefix.is_empty() {
                Some(target.clone().is_not_null())
            } else {
                Some(prefix_range_expr(target.clone(), prefix))
            }
        }
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VariantExtractTemplate {
    pub column_path: Vec<String>,
    pub normalized_path: String,
    pub target_type: ArrowDataType,
}

pub(crate) fn is_supported_variant_pruning_type(dt: &ArrowDataType) -> bool {
    match dt {
        ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Utf8View
        | ArrowDataType::Date32
        | ArrowDataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None) => {
            true
        }
        ArrowDataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, Some(tz)) => {
            tz.as_ref().eq_ignore_ascii_case("UTC")
        }
        _ => false,
    }
}

pub(crate) fn extract_variant_template(expr: &Expr) -> Option<VariantExtractTemplate> {
    let Expr::ScalarFunction(func) = expr else {
        return None;
    };
    if !func.func.inner().is::<VariantGet>() {
        return None;
    }
    let [base, path_expr, type_expr] = func.args.as_slice() else {
        return None;
    };
    let column_path = extract_column_path(base)?;
    let raw_path = string_literal_value(path_expr)?;
    let normalized_path = normalize_spark_variant_path(raw_path)?;
    let raw_type = string_literal_value(type_expr)?;
    let target_type = spark_type_to_arrow(raw_type).ok()?;
    if !is_supported_variant_pruning_type(&target_type) {
        return None;
    }
    Some(VariantExtractTemplate {
        column_path,
        normalized_path,
        target_type,
    })
}

#[derive(Clone)]
enum TemplateTarget {
    Column(Vec<String>),
    Variant(VariantExtractTemplate),
}

#[derive(Clone)]
struct ExprTemplate {
    target: TemplateTarget,
    cast_type: Option<ArrowDataType>,
}

impl MetadataPredicateRewriter<'_> {
    fn rewrite(&self, expr: Expr) -> Expr {
        if expr
            .column_refs()
            .iter()
            .all(|column| self.partition_columns.contains(&column.name))
        {
            return expr;
        }
        if let Some(range) = rewrite_like_or_startswith_to_range(&expr) {
            return self.rewrite(range);
        }
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => Expr::BinaryExpr(BinaryExpr::new(
                    Box::map(left, |expr| self.rewrite(expr)),
                    op,
                    Box::map(right, |expr| self.rewrite(expr)),
                )),
                Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq => self
                    .rewrite_comparison(*left, op, *right)
                    .unwrap_or_else(literal_true),
                _ => literal_true(),
            },
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => self
                .rewrite_between(*expr, negated, *low, *high)
                .unwrap_or_else(literal_true),
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => self
                .rewrite_in_list(*expr, list, negated)
                .unwrap_or_else(literal_true),
            Expr::IsNull(expr) => self
                .rewrite_null_check(*expr, false)
                .unwrap_or_else(literal_true),
            Expr::IsNotNull(expr) => self
                .rewrite_null_check(*expr, true)
                .unwrap_or_else(literal_true),
            Expr::Not(expr) => match *expr {
                Expr::IsNull(expr) => self
                    .rewrite_null_check(*expr, true)
                    .unwrap_or_else(literal_true),
                Expr::IsNotNull(expr) => self
                    .rewrite_null_check(*expr, false)
                    .unwrap_or_else(literal_true),
                // Any other NOT is not safe to negate over rewritten stats bounds –
                // fall back to keeping all files (literal_true = no pruning).
                _ => literal_true(),
            },
            Expr::Alias(alias) => self.rewrite(*alias.expr),
            Expr::Literal(..) => expr,
            _ => literal_true(),
        }
    }

    fn rewrite_comparison(&self, left: Expr, op: Operator, right: Expr) -> Option<Expr> {
        if left.column_refs().is_empty() && right.column_refs().is_empty() {
            return Some(binary(left, op, right));
        }

        if let Some(template) = Self::extract_template(&left) {
            if !right.column_refs().is_empty() {
                return None;
            }
            return self.rewrite_template_comparison(template, op, right);
        }

        if let Some(template) = Self::extract_template(&right) {
            if !left.column_refs().is_empty() {
                return None;
            }
            return self.rewrite_template_comparison(template, reverse_comparison(op)?, left);
        }

        None
    }

    fn rewrite_between(&self, expr: Expr, negated: bool, low: Expr, high: Expr) -> Option<Expr> {
        if !low.column_refs().is_empty() || !high.column_refs().is_empty() {
            return None;
        }
        let template = Self::extract_template(&expr)?;
        if self.is_partition_column(&template) {
            return Some(Expr::Between(Between::new(
                Box::new(expr),
                negated,
                Box::new(low),
                Box::new(high),
            )));
        }
        if template.cast_type.is_some() {
            return None;
        }

        let min_expr = template.apply(self.stats_bound_expr(&template.target, true)?);
        let max_expr = template.apply(self.stats_bound_expr(&template.target, false)?);
        let missing = any_null([min_expr.clone(), max_expr.clone()]);
        let actual = if negated {
            disjunction(vec![
                binary(min_expr, Operator::Lt, low),
                binary(max_expr, Operator::Gt, high),
            ])
            .unwrap_or_else(literal_true)
        } else {
            conjunction(vec![
                binary(max_expr, Operator::GtEq, low),
                binary(min_expr, Operator::LtEq, high),
            ])
            .unwrap_or_else(literal_true)
        };
        Some(or(missing, actual))
    }

    fn rewrite_in_list(&self, expr: Expr, list: Vec<Expr>, negated: bool) -> Option<Expr> {
        let template = Self::extract_template(&expr)?;
        if list.iter().any(|expr| !expr.column_refs().is_empty()) {
            return None;
        }
        if self.is_partition_column(&template) {
            return Some(Expr::InList(InList::new(Box::new(expr), list, negated)));
        }
        if template.cast_type.is_some() {
            return None;
        }
        let mut rewritten = Vec::with_capacity(list.len());
        for value in list {
            let op = if negated {
                Operator::NotEq
            } else {
                Operator::Eq
            };
            rewritten.push(self.rewrite_template_comparison(template.clone(), op, value)?);
        }
        if negated {
            Some(conjunction(rewritten).unwrap_or_else(literal_true))
        } else {
            Some(disjunction(rewritten).unwrap_or_else(literal_true))
        }
    }

    fn rewrite_null_check(&self, expr: Expr, is_not_null: bool) -> Option<Expr> {
        let template = Self::extract_template(&expr)?;
        if self.is_partition_column(&template) {
            return Some(if is_not_null {
                Expr::IsNotNull(Box::new(expr))
            } else {
                Expr::IsNull(Box::new(expr))
            });
        }
        if template.cast_type.is_some() {
            return None;
        }
        if matches!(template.target, TemplateTarget::Variant(_)) && !is_not_null {
            // A nested field inside a non-null Variant may still be missing or null,
            // so Variant column nullCount == 0 cannot prune IS NULL.
            return None;
        }

        let null_count = template.apply(self.stats_null_count_expr(template.column_path())?);
        if is_not_null {
            let num_records = self.stats_num_records_expr();
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    num_records.clone().is_null(),
                    binary(null_count, Operator::Lt, num_records),
                ])
                .unwrap_or_else(literal_true),
            )
        } else {
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    binary(null_count, Operator::Gt, literal_i64(0)),
                ])
                .unwrap_or_else(literal_true),
            )
        }
    }

    fn rewrite_template_comparison(
        &self,
        template: ExprTemplate,
        op: Operator,
        value: Expr,
    ) -> Option<Expr> {
        if self.is_partition_column(&template) {
            return Some(binary(
                template.apply(column_expr(template.root_name())),
                op,
                value,
            ));
        }
        // File bounds can only be pushed through a proven order-preserving cast. Keep the file
        // when cast monotonicity is unknown rather than risking false pruning.
        // TODO: Allow identity casts (e.g. `CAST(col AS Utf8)` when `col` is already `Utf8` in
        // `stats_schema`, as emitted by `sail-plan`'s `startswith` string coercion) so Replay
        // metadata pruning and checkpoint Parquet pushdown do not skip `startswith(col, 'prefix')`.
        if template.cast_type.is_some() {
            return None;
        }

        let min_expr = template.apply(self.stats_bound_expr(&template.target, true)?);
        let max_expr = template.apply(self.stats_bound_expr(&template.target, false)?);
        Some(match op {
            Operator::Eq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                and(
                    binary(min_expr, Operator::LtEq, value.clone()),
                    binary(max_expr, Operator::GtEq, value),
                ),
            ),
            Operator::NotEq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                disjunction(vec![
                    binary(min_expr, Operator::Lt, value.clone()),
                    binary(max_expr, Operator::Gt, value),
                ])
                .unwrap_or_else(literal_true),
            ),
            Operator::Lt => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::Lt, value),
            ),
            Operator::LtEq => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::LtEq, value),
            ),
            Operator::Gt => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::Gt, value),
            ),
            Operator::GtEq => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::GtEq, value),
            ),
            _ => return None,
        })
    }

    fn is_partition_column(&self, template: &ExprTemplate) -> bool {
        matches!(&template.target, TemplateTarget::Column(path) if path.len() == 1 && self.partition_columns.contains(&path[0]))
    }

    fn stats_num_records_expr(&self) -> Expr {
        get_field(
            column_expr(FIELD_NAME_STATS_PARSED),
            STATS_FIELD_NUM_RECORDS,
        )
    }

    fn stats_null_count_expr(&self, logical_path: &[String]) -> Option<Expr> {
        self.stats_nested_expr(STATS_FIELD_NULL_COUNT, logical_path)
    }

    fn stats_bound_expr(&self, target: &TemplateTarget, is_min: bool) -> Option<Expr> {
        let root = if is_min {
            STATS_FIELD_MIN_VALUES
        } else {
            STATS_FIELD_MAX_VALUES
        };
        match target {
            TemplateTarget::Column(logical_path) => self.stats_nested_expr(root, logical_path),
            TemplateTarget::Variant(variant) => {
                let z85_col = self.stats_nested_expr(root, &variant.column_path)?;
                Some(Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::from(DeltaVariantStatBound::default())),
                    vec![
                        z85_col,
                        lit(variant.normalized_path.clone()),
                        lit(variant.target_type.to_string()),
                    ],
                )))
            }
        }
    }

    fn stats_nested_expr(&self, root: &str, logical_path: &[String]) -> Option<Expr> {
        let mut current_type = self.stats_schema.field_with_name(root).ok()?.data_type();
        let mut expr = get_field(column_expr(FIELD_NAME_STATS_PARSED), root);
        let path = self
            .stats_paths
            .get(logical_path)
            .cloned()
            .unwrap_or_else(|| logical_path.to_vec());
        for segment in path {
            let ArrowDataType::Struct(fields) = current_type else {
                return None;
            };
            current_type = fields.find(&segment)?.1.data_type();
            expr = get_field(expr, &segment);
        }
        (!matches!(current_type, ArrowDataType::Struct(_))).then_some(expr)
    }

    fn extract_template(expr: &Expr) -> Option<ExprTemplate> {
        match expr {
            Expr::Cast(Cast { expr, field }) => Some(ExprTemplate {
                target: extract_template_target(expr)?,
                cast_type: Some(field.data_type().clone()),
            }),
            _ => Some(ExprTemplate {
                target: extract_template_target(expr)?,
                cast_type: None,
            }),
        }
    }
}

fn extract_template_target(expr: &Expr) -> Option<TemplateTarget> {
    if let Some(variant) = extract_variant_template(expr) {
        return Some(TemplateTarget::Variant(variant));
    }
    extract_column_path(expr).map(TemplateTarget::Column)
}

impl ExprTemplate {
    fn column_path(&self) -> &[String] {
        match &self.target {
            TemplateTarget::Column(path) => path.as_slice(),
            TemplateTarget::Variant(variant) => variant.column_path.as_slice(),
        }
    }

    fn root_name(&self) -> &str {
        self.column_path()[0].as_str()
    }

    fn apply(&self, expr: Expr) -> Expr {
        if let Some(data_type) = &self.cast_type {
            Expr::Cast(Cast::new(Box::new(expr), data_type.clone()))
        } else {
            expr
        }
    }
}

pub(crate) fn extract_column_path(expr: &Expr) -> Option<Vec<String>> {
    match expr {
        Expr::Column(column) => Some(vec![column.name.clone()]),
        Expr::ScalarFunction(function) if function.func.inner().is::<GetFieldFunc>() => {
            let [base, field] = function.args.as_slice() else {
                return None;
            };
            let field = match field {
                Expr::Literal(ScalarValue::Utf8(Some(field)), _)
                | Expr::Literal(ScalarValue::LargeUtf8(Some(field)), _)
                | Expr::Literal(ScalarValue::Utf8View(Some(field)), _) => field,
                _ => return None,
            };
            let mut path = extract_column_path(base)?;
            path.push(field.clone());
            Some(path)
        }
        _ => None,
    }
}

fn reverse_comparison(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Eq => Operator::Eq,
        Operator::NotEq => Operator::NotEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        _ => return None,
    })
}

fn column_expr(name: &str) -> Expr {
    Expr::Column(LogicalColumn::new_unqualified(name))
}

fn get_field(struct_expr: Expr, field_name: &str) -> Expr {
    Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        datafusion::functions::core::get_field(),
        vec![
            struct_expr,
            Expr::Literal(ScalarValue::Utf8(Some(field_name.to_string())), None),
        ],
    ))
}

/// Inputs needed to rewrite a logical scan predicate into a Parquet checkpoint/sidecar
/// pushdown predicate once the checkpoint Parquet schema has been inferred.
#[derive(Debug, Clone)]
pub struct CheckpointPruningSpec {
    pub predicate: Expr,
    pub partition_columns: Vec<String>,
    pub stats_paths: HashMap<Vec<String>, Vec<String>>,
    pub logical_schema: SchemaRef,
    pub column_mapping_mode: ColumnMappingMode,
}

impl CheckpointPruningSpec {
    pub(crate) fn from_snapshot(
        snapshot: &DeltaSnapshot,
        logical_schema: SchemaRef,
        predicate: Expr,
    ) -> Self {
        let mode = snapshot.effective_column_mapping_mode();
        Self {
            predicate,
            partition_columns: snapshot.metadata().partition_columns().clone(),
            stats_paths: logical_to_physical_arrow_paths(snapshot.schema(), mode),
            logical_schema,
            column_mapping_mode: mode,
        }
    }
}

/// Rewrite a logical scan predicate into a conservative Parquet pushdown predicate against
/// a checkpoint / V2 sidecar `replay_schema` (`add` / `remove`).
///
/// - When `has_tail_commits` is true, preserves `remove` rows via
///   `remove IS NOT NULL OR (add IS NOT NULL AND <pruning_pred>)`.
/// - When `has_tail_commits` is false, filters directly to `add IS NOT NULL AND <pruning_pred>`.
/// - Returns `Ok(None)` when no conjunct can be safely pushed down to Parquet.
pub(crate) fn build_checkpoint_parquet_predicate(
    session: &dyn Session,
    spec: &CheckpointPruningSpec,
    table_schema: &ArrowSchema,
    legacy_int96_stats_paths: &[Vec<String>],
    has_tail_commits: bool,
) -> Result<Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>>> {
    let Ok(add_field) = table_schema.field_with_name("add") else {
        return Ok(None);
    };
    let ArrowDataType::Struct(add_fields) = add_field.data_type() else {
        return Ok(None);
    };
    let partition_values_parsed_fields = add_fields
        .find(FIELD_NAME_PARTITION_VALUES_PARSED)
        .and_then(|(_, f)| match f.data_type() {
            ArrowDataType::Struct(fields) => Some(fields),
            _ => None,
        });
    let stats_parsed_fields =
        add_fields
            .find(FIELD_NAME_STATS_PARSED)
            .and_then(|(_, f)| match f.data_type() {
                ArrowDataType::Struct(fields) => Some(fields),
                _ => None,
            });
    if partition_values_parsed_fields.is_none() && stats_parsed_fields.is_none() {
        return Ok(None);
    }

    let predicate = if spec.column_mapping_mode == ColumnMappingMode::None {
        spec.predicate.clone()
    } else {
        let df_schema = spec.logical_schema.as_ref().clone().to_dfschema()?;
        conjunction(
            split_conjunction(&spec.predicate)
                .into_iter()
                .filter(|conjunct| !predicate_uses_struct_value(conjunct, &df_schema))
                .cloned(),
        )
        .unwrap_or_else(literal_true)
    };

    let legacy_paths: HashSet<&[String]> =
        legacy_int96_stats_paths.iter().map(Vec::as_slice).collect();
    let rewriter = CheckpointParquetPredicateRewriter {
        partition_columns: spec.partition_columns.iter().cloned().collect(),
        stats_paths: &spec.stats_paths,
        logical_schema: &spec.logical_schema,
        partition_values_parsed_fields,
        stats_parsed_fields,
        legacy_int96_paths: legacy_paths,
    };
    let rewritten = rewriter.rewrite(predicate);
    if !expr_references_column(&rewritten, "add") {
        return Ok(None);
    }

    let add_filter = and(column_expr("add").is_not_null(), rewritten);
    let final_expr = if has_tail_commits && table_schema.field_with_name("remove").is_ok() {
        or(column_expr("remove").is_not_null(), add_filter)
    } else {
        add_filter
    };

    let df_schema = table_schema.clone().to_dfschema()?;
    match simplify_expr(session, &df_schema, final_expr) {
        Ok(physical) => Ok(Some(physical)),
        Err(err) => {
            log::debug!("Skipping checkpoint Parquet predicate pushdown: {err}");
            Ok(None)
        }
    }
}

fn expr_references_column(expr: &Expr, name: &str) -> bool {
    expr.column_refs().iter().any(|c| c.name == name)
}

fn is_safe_parquet_pushdown_type(dt: &ArrowDataType) -> bool {
    matches!(
        dt,
        ArrowDataType::Boolean
            | ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64
            | ArrowDataType::Date32
            | ArrowDataType::Date64
            | ArrowDataType::Decimal32(_, _)
            | ArrowDataType::Decimal64(_, _)
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Utf8
            | ArrowDataType::LargeUtf8
            | ArrowDataType::Utf8View
    )
}

fn types_compatible_for_parquet_pushdown(
    parquet_dt: &ArrowDataType,
    logical_dt: &ArrowDataType,
) -> bool {
    if parquet_dt == logical_dt {
        return is_safe_parquet_pushdown_type(parquet_dt);
    }
    matches!(
        (parquet_dt, logical_dt),
        (
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View,
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View
        )
    )
}

struct CheckpointParquetPredicateRewriter<'a> {
    partition_columns: HashSet<String>,
    stats_paths: &'a HashMap<Vec<String>, Vec<String>>,
    logical_schema: &'a ArrowSchema,
    partition_values_parsed_fields: Option<&'a datafusion::arrow::datatypes::Fields>,
    stats_parsed_fields: Option<&'a datafusion::arrow::datatypes::Fields>,
    legacy_int96_paths: HashSet<&'a [String]>,
}

impl CheckpointParquetPredicateRewriter<'_> {
    fn rewrite(&self, expr: Expr) -> Expr {
        if let Some(range) = rewrite_like_or_startswith_to_range(&expr) {
            return self.rewrite(range);
        }
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And => {
                    let l = self.rewrite(*left);
                    let r = self.rewrite(*right);
                    match (is_literal_true(&l), is_literal_true(&r)) {
                        (true, true) => literal_true(),
                        (true, false) => r,
                        (false, true) => l,
                        (false, false) => and(l, r),
                    }
                }
                Operator::Or => {
                    let l = self.rewrite(*left);
                    let r = self.rewrite(*right);
                    if is_literal_true(&l) || is_literal_true(&r) {
                        literal_true()
                    } else {
                        or(l, r)
                    }
                }
                Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq => self
                    .rewrite_comparison(*left, op, *right)
                    .unwrap_or_else(literal_true),
                _ => literal_true(),
            },
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => self
                .rewrite_between(*expr, negated, *low, *high)
                .unwrap_or_else(literal_true),
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => self
                .rewrite_in_list(*expr, list, negated)
                .unwrap_or_else(literal_true),
            Expr::IsNull(expr) => self
                .rewrite_null_check(*expr, false)
                .unwrap_or_else(literal_true),
            Expr::IsNotNull(expr) => self
                .rewrite_null_check(*expr, true)
                .unwrap_or_else(literal_true),
            Expr::Not(expr) => match *expr {
                Expr::IsNull(expr) => self
                    .rewrite_null_check(*expr, true)
                    .unwrap_or_else(literal_true),
                Expr::IsNotNull(expr) => self
                    .rewrite_null_check(*expr, false)
                    .unwrap_or_else(literal_true),
                _ => literal_true(),
            },
            Expr::Alias(alias) => self.rewrite(*alias.expr),
            Expr::Literal(..) => expr,
            _ => literal_true(),
        }
    }

    fn is_partition_column(&self, template: &ExprTemplate) -> bool {
        matches!(&template.target, TemplateTarget::Column(path) if path.len() == 1 && self.partition_columns.contains(&path[0]))
    }

    fn logical_leaf_type(&self, logical_path: &[String]) -> Option<&ArrowDataType> {
        let (first, rest) = logical_path.split_first()?;
        let mut dt = self.logical_schema.field_with_name(first).ok()?.data_type();
        for seg in rest {
            let ArrowDataType::Struct(fields) = dt else {
                return None;
            };
            dt = fields.find(seg)?.1.data_type();
        }
        Some(dt)
    }

    fn partition_parsed_expr(&self, logical_name: &str) -> Option<Expr> {
        let pv_fields = self.partition_values_parsed_fields?;
        let logical_dt = self
            .logical_schema
            .field_with_name(logical_name)
            .ok()?
            .data_type();
        let path = [logical_name.to_string()];
        let physical_name = self
            .stats_paths
            .get(path.as_slice())
            .and_then(|p| p.first())
            .map(String::as_str)
            .unwrap_or(logical_name);
        let (_, field) = pv_fields.find(physical_name)?;
        if !types_compatible_for_parquet_pushdown(field.data_type(), logical_dt) {
            return None;
        }
        let expr = get_field(
            get_field(column_expr("add"), FIELD_NAME_PARTITION_VALUES_PARSED),
            physical_name,
        );
        Some(expr)
    }

    fn partition_predicate(
        &self,
        logical_name: &str,
        predicate: impl FnOnce(Expr) -> Expr,
    ) -> Option<Expr> {
        let expr = self.partition_parsed_expr(logical_name)?;
        // A null leaf can also mean the optional parsed struct is absent. Keep
        // the Add for the authoritative raw partition-map filter after replay.
        Some(or(expr.clone().is_null(), predicate(expr)))
    }

    fn stats_num_records_expr(&self) -> Option<Expr> {
        let sp_fields = self.stats_parsed_fields?;
        sp_fields.find(STATS_FIELD_NUM_RECORDS)?;
        Some(get_field(
            get_field(column_expr("add"), FIELD_NAME_STATS_PARSED),
            STATS_FIELD_NUM_RECORDS,
        ))
    }

    fn stats_nested_expr(
        &self,
        root: &str,
        logical_path: &[String],
        require_matching_type: bool,
    ) -> Option<Expr> {
        let sp_fields = self.stats_parsed_fields?;
        let (_, root_field) = sp_fields.find(root)?;
        let physical_path = self
            .stats_paths
            .get(logical_path)
            .cloned()
            .unwrap_or_else(|| logical_path.to_vec());
        if root == STATS_FIELD_MIN_VALUES || root == STATS_FIELD_MAX_VALUES {
            let mut full_path = Vec::with_capacity(3 + physical_path.len());
            full_path.push("add".to_string());
            full_path.push(FIELD_NAME_STATS_PARSED.to_string());
            full_path.push(root.to_string());
            full_path.extend(physical_path.iter().cloned());
            if self.legacy_int96_paths.contains(full_path.as_slice()) {
                return None;
            }
        }
        let mut current_type = root_field.data_type();
        let mut expr = get_field(get_field(column_expr("add"), FIELD_NAME_STATS_PARSED), root);
        for segment in &physical_path {
            let ArrowDataType::Struct(fields) = current_type else {
                return None;
            };
            current_type = fields.find(segment)?.1.data_type();
            expr = get_field(expr, segment);
        }
        if matches!(current_type, ArrowDataType::Struct(_)) {
            return None;
        }
        if require_matching_type {
            let logical_dt = self.logical_leaf_type(logical_path)?;
            if !types_compatible_for_parquet_pushdown(current_type, logical_dt) {
                return None;
            }
        }
        Some(expr)
    }

    fn rewrite_comparison(&self, left: Expr, op: Operator, right: Expr) -> Option<Expr> {
        if left.column_refs().is_empty() && right.column_refs().is_empty() {
            return None;
        }
        if let Some(template) = MetadataPredicateRewriter::extract_template(&left) {
            if !right.column_refs().is_empty() || template.cast_type.is_some() {
                return None;
            }
            return self.rewrite_template_comparison(template, op, right);
        }
        if let Some(template) = MetadataPredicateRewriter::extract_template(&right) {
            if !left.column_refs().is_empty() || template.cast_type.is_some() {
                return None;
            }
            return self.rewrite_template_comparison(template, reverse_comparison(op)?, left);
        }
        None
    }

    fn rewrite_between(&self, expr: Expr, negated: bool, low: Expr, high: Expr) -> Option<Expr> {
        if !low.column_refs().is_empty() || !high.column_refs().is_empty() {
            return None;
        }
        let template = MetadataPredicateRewriter::extract_template(&expr)?;
        if template.cast_type.is_some() {
            return None;
        }
        if self.is_partition_column(&template) {
            return self.partition_predicate(template.root_name(), |pv| {
                Expr::Between(Between::new(
                    Box::new(pv),
                    negated,
                    Box::new(low),
                    Box::new(high),
                ))
            });
        }
        let TemplateTarget::Column(logical_path) = &template.target else {
            return None;
        };
        let min_expr = self.stats_nested_expr(STATS_FIELD_MIN_VALUES, logical_path, true)?;
        let max_expr = self.stats_nested_expr(STATS_FIELD_MAX_VALUES, logical_path, true)?;
        let missing = any_null([min_expr.clone(), max_expr.clone()]);
        let actual = if negated {
            disjunction(vec![
                binary(min_expr, Operator::Lt, low),
                binary(max_expr, Operator::Gt, high),
            ])
            .unwrap_or_else(literal_true)
        } else {
            conjunction(vec![
                binary(max_expr, Operator::GtEq, low),
                binary(min_expr, Operator::LtEq, high),
            ])
            .unwrap_or_else(literal_true)
        };
        Some(or(missing, actual))
    }

    fn rewrite_in_list(&self, expr: Expr, list: Vec<Expr>, negated: bool) -> Option<Expr> {
        if list.iter().any(|e| !e.column_refs().is_empty()) {
            return None;
        }
        let template = MetadataPredicateRewriter::extract_template(&expr)?;
        if template.cast_type.is_some() {
            return None;
        }
        if self.is_partition_column(&template) {
            return self.partition_predicate(template.root_name(), |pv| {
                Expr::InList(InList::new(Box::new(pv), list, negated))
            });
        }
        let mut rewritten = Vec::with_capacity(list.len());
        for value in list {
            let op = if negated {
                Operator::NotEq
            } else {
                Operator::Eq
            };
            rewritten.push(self.rewrite_template_comparison(template.clone(), op, value)?);
        }
        if negated {
            Some(conjunction(rewritten).unwrap_or_else(literal_true))
        } else {
            Some(disjunction(rewritten).unwrap_or_else(literal_true))
        }
    }

    fn rewrite_null_check(&self, expr: Expr, is_not_null: bool) -> Option<Expr> {
        let template = MetadataPredicateRewriter::extract_template(&expr)?;
        if template.cast_type.is_some() {
            return None;
        }
        if self.is_partition_column(&template) {
            if is_not_null {
                return None;
            }
            return Some(self.partition_parsed_expr(template.root_name())?.is_null());
        }
        let TemplateTarget::Column(logical_path) = &template.target else {
            return None;
        };
        let null_count = self.stats_nested_expr(STATS_FIELD_NULL_COUNT, logical_path, false)?;
        if is_not_null {
            let num_records = self.stats_num_records_expr()?;
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    num_records.clone().is_null(),
                    binary(null_count, Operator::Lt, num_records),
                ])
                .unwrap_or_else(literal_true),
            )
        } else {
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    binary(null_count, Operator::Gt, literal_i64(0)),
                ])
                .unwrap_or_else(literal_true),
            )
        }
    }

    fn rewrite_template_comparison(
        &self,
        template: ExprTemplate,
        op: Operator,
        value: Expr,
    ) -> Option<Expr> {
        if self.is_partition_column(&template) {
            return self.partition_predicate(template.root_name(), |pv| binary(pv, op, value));
        }
        let TemplateTarget::Column(logical_path) = &template.target else {
            return None;
        };
        let min_expr = self.stats_nested_expr(STATS_FIELD_MIN_VALUES, logical_path, true)?;
        let max_expr = self.stats_nested_expr(STATS_FIELD_MAX_VALUES, logical_path, true)?;
        Some(match op {
            Operator::Eq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                and(
                    binary(min_expr, Operator::LtEq, value.clone()),
                    binary(max_expr, Operator::GtEq, value),
                ),
            ),
            Operator::NotEq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                disjunction(vec![
                    binary(min_expr, Operator::Lt, value.clone()),
                    binary(max_expr, Operator::Gt, value),
                ])
                .unwrap_or_else(literal_true),
            ),
            Operator::Lt => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::Lt, value),
            ),
            Operator::LtEq => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::LtEq, value),
            ),
            Operator::Gt => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::Gt, value),
            ),
            Operator::GtEq => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::GtEq, value),
            ),
            _ => return None,
        })
    }
}

fn is_literal_true(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
}

fn literal_true() -> Expr {
    Expr::Literal(ScalarValue::Boolean(Some(true)), None)
}

fn literal_i64(value: i64) -> Expr {
    Expr::Literal(ScalarValue::Int64(Some(value)), None)
}

fn binary(left: Expr, op: Operator, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
}

fn and(left: Expr, right: Expr) -> Expr {
    binary(left, Operator::And, right)
}

fn or(left: Expr, right: Expr) -> Expr {
    binary(left, Operator::Or, right)
}

fn any_null(exprs: impl IntoIterator<Item = Expr>) -> Expr {
    let checks = exprs
        .into_iter()
        .map(|expr| expr.is_null())
        .collect::<Vec<_>>();
    disjunction(checks).unwrap_or_else(literal_true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ToDFSchema;
    use datafusion::logical_expr::Expr;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn metadata_batch() -> Result<(SchemaRef, ArrowSchema, RecordBatch)> {
        let stats = StructArray::from(vec![
            (
                Arc::new(Field::new(
                    STATS_FIELD_NUM_RECORDS,
                    ArrowDataType::Int64,
                    true,
                )),
                Arc::new(Int64Array::from(vec![Some(3), Some(1), Some(1)])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_MIN_VALUES,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int32, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int32, true)),
                    Arc::new(Int32Array::from(vec![Some(1), Some(4), None])) as Arc<_>,
                )])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_MAX_VALUES,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int32, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int32, true)),
                    Arc::new(Int32Array::from(vec![Some(3), Some(4), None])) as Arc<_>,
                )])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_NULL_COUNT,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int64, true)),
                    Arc::new(Int64Array::from(vec![Some(0), Some(0), Some(1)])) as Arc<_>,
                )])) as Arc<_>,
            ),
        ]);
        let stats_schema = ArrowSchema::new(stats.fields().clone());
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("p", ArrowDataType::Utf8, true),
            Field::new(FIELD_NAME_STATS_PARSED, stats.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
                Arc::new(stats),
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        Ok((schema, stats_schema, batch))
    }

    #[test]
    fn rewrites_partition_predicates_to_metadata_columns() {
        let expr = binary(
            Expr::Column(LogicalColumn::new_unqualified("p")),
            Operator::Eq,
            Expr::Literal(ScalarValue::Utf8(Some("b".to_string())), None),
        );
        let rewritten = rewrite_predicate_for_metadata(
            expr.clone(),
            &["p".to_string()],
            &HashMap::new(),
            &ArrowSchema::empty(),
        );
        assert_eq!(rewritten, expr);
    }

    #[test]
    fn replay_partition_comparisons_use_logical_types_and_nulls() -> Result<()> {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "p",
                Arc::new(StringArray::from(vec![
                    Some("10"),
                    Some("2"),
                    Some(""),
                    None,
                ])) as Arc<_>,
            ),
            (
                "q",
                Arc::new(StringArray::from(vec!["2", "10", "2", "2"])) as Arc<_>,
            ),
        ])?;
        let ctx = SessionContext::new();
        let partition_columns = vec!["p".to_string(), "q".to_string()];
        for (data_type, expected) in [
            (
                ArrowDataType::Int32,
                vec![Some(true), Some(false), None, None],
            ),
            (
                ArrowDataType::Decimal128(10, 2),
                vec![Some(true), Some(false), None, None],
            ),
            (
                ArrowDataType::Utf8,
                vec![Some(false), Some(true), None, None],
            ),
        ] {
            let logical_schema = ArrowSchema::new(vec![
                Field::new("p", data_type.clone(), true),
                Field::new("q", data_type, true),
            ]);
            let predicate = Expr::Column(LogicalColumn::new_unqualified("p"))
                .gt(Expr::Column(LogicalColumn::new_unqualified("q")));
            let predicate = type_partition_columns(predicate, &partition_columns, &logical_schema)?;
            let physical = simplify_expr(&ctx.state(), &batch.schema().to_dfschema()?, predicate)?;
            let actual = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
            assert_eq!(
                actual.as_ref(),
                &datafusion::arrow::array::BooleanArray::from(expected)
            );
        }
        Ok(())
    }

    #[test]
    fn mixed_metadata_predicates_preserve_exact_partition_subexpressions() {
        let p = Expr::Column(LogicalColumn::new_unqualified("p"));
        let q = Expr::Column(LogicalColumn::new_unqualified("q"));
        let value = Expr::Column(LogicalColumn::new_unqualified("value"));
        let exact = p.gt(q);
        // A data-column comparison has no usable bounds; its OR must retain every file.
        let unsupported = value.clone().gt(value);
        for op in [Operator::And, Operator::Or] {
            let actual = rewrite_predicate_for_metadata(
                binary(exact.clone(), op, unsupported.clone()),
                &["p".to_string(), "q".to_string()],
                &HashMap::new(),
                &ArrowSchema::empty(),
            );
            assert_eq!(actual, binary(exact.clone(), op, literal_true()));
        }
    }

    #[test]
    fn rewritten_stats_predicate_filters_against_bounds() -> Result<()> {
        let (schema, stats_schema, batch) = metadata_batch()?;
        let expr = binary(
            Expr::Column(LogicalColumn::new_unqualified("value")),
            Operator::Gt,
            literal_i64(3),
        );
        let rewritten = rewrite_predicate_for_metadata(
            expr,
            &["p".to_string()],
            &HashMap::new(),
            &stats_schema,
        );
        let ctx = SessionContext::new();
        let physical = simplify_expr(&ctx.state(), &schema.to_dfschema()?, rewritten)?;
        let values = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("expected boolean predicate output".to_string())
            })?;

        assert!(!values.value(0));
        assert!(values.value(1));
        assert!(values.value(2));
        Ok(())
    }

    #[test]
    fn like_prefix_and_next_utf8_prefix_edge_cases() {
        assert_eq!(
            parse_like_prefix("abc%", '\\'),
            LikePrefix::Prefix("abc".to_string())
        );
        assert_eq!(
            parse_like_prefix("abc_def", '\\'),
            LikePrefix::Prefix("abc".to_string())
        );
        assert_eq!(
            parse_like_prefix("abc", '\\'),
            LikePrefix::Exact("abc".to_string())
        );
        assert_eq!(
            parse_like_prefix("a\\%b%", '\\'),
            LikePrefix::Prefix("a%b".to_string())
        );
        assert_eq!(parse_like_prefix("%abc", '\\'), LikePrefix::AnyNonNull);

        assert_eq!(next_utf8_prefix("abc").as_deref(), Some("abd"));
        assert_eq!(
            next_utf8_prefix(&format!("a{}", char::MAX)).as_deref(),
            Some("b")
        );
        assert_eq!(next_utf8_prefix(&char::MAX.to_string()), None);
        // Surrogate boundary: U+D7FF -> U+E000.
        assert_eq!(next_utf8_prefix("\u{D7FF}").as_deref(), Some("\u{E000}"));
    }

    #[test]
    fn checkpoint_parquet_predicate_handles_tail_commits_and_legacy_int96() -> Result<()> {
        let ctx = SessionContext::new();
        let logical_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("p", ArrowDataType::Utf8, true),
            Field::new("id", ArrowDataType::Int32, true),
            Field::new("name", ArrowDataType::Utf8, true),
        ]));
        let add_type = ArrowDataType::Struct(
            vec![
                Arc::new(Field::new(
                    FIELD_NAME_PARTITION_VALUES_PARSED,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("p", ArrowDataType::Utf8, true))].into(),
                    ),
                    true,
                )),
                Arc::new(Field::new(
                    FIELD_NAME_STATS_PARSED,
                    ArrowDataType::Struct(
                        vec![
                            Arc::new(Field::new(
                                STATS_FIELD_MIN_VALUES,
                                ArrowDataType::Struct(
                                    vec![
                                        Arc::new(Field::new("id", ArrowDataType::Int32, true)),
                                        Arc::new(Field::new("name", ArrowDataType::Utf8, true)),
                                    ]
                                    .into(),
                                ),
                                true,
                            )),
                            Arc::new(Field::new(
                                STATS_FIELD_MAX_VALUES,
                                ArrowDataType::Struct(
                                    vec![
                                        Arc::new(Field::new("id", ArrowDataType::Int32, true)),
                                        Arc::new(Field::new("name", ArrowDataType::Utf8, true)),
                                    ]
                                    .into(),
                                ),
                                true,
                            )),
                        ]
                        .into(),
                    ),
                    true,
                )),
            ]
            .into(),
        );
        let checkpoint_schema = ArrowSchema::new(vec![
            Field::new("add", add_type, true),
            Field::new(
                "remove",
                ArrowDataType::Struct(
                    vec![Arc::new(Field::new("path", ArrowDataType::Utf8, true))].into(),
                ),
                true,
            ),
        ]);
        let spec = CheckpointPruningSpec {
            predicate: and(
                binary(column_expr("p"), Operator::Eq, lit("a")),
                Expr::Like(Like::new(
                    false,
                    Box::new(column_expr("name")),
                    Box::new(lit("foo%")),
                    None,
                    false,
                )),
            ),
            partition_columns: vec!["p".to_string()],
            stats_paths: HashMap::new(),
            logical_schema,
            column_mapping_mode: ColumnMappingMode::None,
        };
        let with_tail =
            build_checkpoint_parquet_predicate(&ctx.state(), &spec, &checkpoint_schema, &[], true)?
                .ok_or_else(|| {
                    DataFusionError::Internal("expected pushdown predicate with tail".to_string())
                })?;
        let with_tail_str = with_tail.to_string();
        assert!(with_tail_str.contains("remove"), "{with_tail_str}");
        assert!(with_tail_str.contains("add"), "{with_tail_str}");

        let no_tail = build_checkpoint_parquet_predicate(
            &ctx.state(),
            &spec,
            &checkpoint_schema,
            &[],
            false,
        )?
        .ok_or_else(|| {
            DataFusionError::Internal("expected pushdown predicate without tail".to_string())
        })?;
        let no_tail_str = no_tail.to_string();
        assert!(!no_tail_str.contains("remove"), "{no_tail_str}");
        assert!(no_tail_str.contains("add"), "{no_tail_str}");
        Ok(())
    }
}
