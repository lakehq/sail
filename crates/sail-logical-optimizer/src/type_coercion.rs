// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/c18e5d974c49382ba892fa9f89ce71d3aa0ab8ae/datafusion/optimizer/src/analyzer/type_coercion.rs

//!
//! Spark-compatible type coercion for Sail's logical analyzer.
//!
//! Spark implements type coercion as Catalyst analyzer rules in the `Resolution` batch.
//! `Analyzer.scala` is `AnsiTypeCoercion.typeCoercionRules` when ANSI mode is enabled, otherwise
//! `TypeCoercion.typeCoercionRules`, and inserts into `Batch("Resolution", fixedPoint, ...)`.
//!
//! Spark reference points:
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala:411`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/Analyzer.scala:502`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercion.scala:47`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/AnsiTypeCoercion.scala:76`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercionBase.scala:56`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/TypeCoercion.scala:364`
//! - `opt/spark/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/analysis/resolver/CoercesExpressionTypes.scala:65`
//!
//! This rule starts from DataFusion's analyzer coercion and keeps DataFusion behavior where it is
//! already more permissive than Spark. Sail-specific changes should only add cases Spark accepts
//! but DataFusion rejects, or resolve conflicts in favor of Spark semantics, except for the
//! intentional divergences below.
//!
//! # Intentional divergences from Spark
//!
//! Sail diverges from Spark only when correctness is preserved: to fix Spark's bugs or incorrect
//! errors, to replace undesirable Spark inconsistencies with more consistent behavior within Sail,
//! or as a deliberate design choice. Each divergence below states which.
//!
//! - Explicit casts: `CAST(expr AS type)` supports some casts that Spark rejects.
//! - `IN` lists of constants that a cast between TIMESTAMP_NTZ and TIMESTAMP is compared with match
//!   like an `OR` of `=` comparisons, which replaces an inconsistency within Spark. Spark converts
//!   only one-value lists to `=` and unwraps the cast for them, but compares longer lists with the
//!   cast value, so the two forms can disagree for wall-clock times in DST gaps and overlaps.
//! - A TIMESTAMP cast to TIMESTAMP_NTZ and compared with a TIMESTAMP_NTZ constant that is a
//!   wall-clock time repeated in a DST overlap is compared per row, which fixes a Spark bug.
//!   Spark's `UnwrapCastInBinaryComparison` compares the TIMESTAMP with the earlier instant only,
//!   which drops the rows of the later one.

use std::borrow::Cow;
use std::sync::{Arc, LazyLock};

use arrow::compute::can_cast_types;
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, Schema, TimeUnit};
use arrow::temporal_conversions::SECONDS_IN_DAY;
use datafusion::optimizer::AnalyzerRule;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, ScalarValue, Spans, TableReference,
    exec_err, internal_datafusion_err, internal_err, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::expr::{
    self, AggregateFunctionParams, Alias, Between, BinaryExpr, Case, Exists, HigherOrderFunction,
    InList, InSubquery, Like, ScalarFunction, SetComparison, Sort, TryCast, WindowFunction,
};
use datafusion_expr::expr_rewriter::{NamePreserver, coerce_plan_expr_for_schema};
use datafusion_expr::logical_plan::{Extension, Subquery, Values};
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::type_coercion::functions::{
    UDFCoercionExt, fields_with_udf, value_fields_with_higher_order_udf_and_lambdas,
};
use datafusion_expr::type_coercion::{is_datetime, is_interval, is_signed_numeric, is_timestamp};
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    ArrayFunctionArgument, ArrayFunctionSignature, AsOfJoin, AsOfMatch, Cast, Expr, ExprSchemable,
    Join, Limit, LogicalPlan, MaterializedCte, MaterializedCteId, MaterializedCtePlan,
    MaterializedCteScan, Operator, Projection, ScalarUDF, TypeSignature, Union, ValueOrLambda,
    WindowFrame, WindowFrameBound, WindowFrameUnits, WriteOp, and, is_false, is_not_false,
    is_not_true, is_not_unknown, is_true, is_unknown, lit, not,
};
use itertools::Itertools as _;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::OPTIMIZER_CORRELATION_KEY_PREFIX;
use sail_common_datafusion::array::relabel::normalize_field_timestamps_to_utc;
use sail_common_datafusion::data_type::{
    is_recursively_unencoded, is_simple_flat_dictionary, normalize_coercion_encoding,
    unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, TYPE_METADATA_KEYS, cast_expr_to_field,
    cast_with_type_metadata, coerce_nested_type, coerced_type_field, field_has_type_metadata,
    field_with_type_metadata, fields_have_same_logical_type, overlay_type_metadata,
    sync_top_level_type_metadata,
};
use sail_common_datafusion::session::time_zone::{SparkSessionTimeZone, session_ansi_mode};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    BinaryTypeCoercer, comparison_coercion, like_coercion, regex_coercion, type_union_coercion,
};
use sail_function::scalar::conversion::spark_cast::{
    SparkCast, contains_temporal_or_interval_type, needs_spark_cast, spark_cast_preimage,
};
use sail_logical_plan::row_level::RowLevelWriteNode;

use crate::simplify_expressions::{is_single_tick_interval, plan_expr_schema};

/// Performs type coercion by determining the schema
/// and performing the expression rewrites.
#[derive(Default, Debug)]
pub struct TypeCoercion {
    pin_timezone: bool,
}

impl TypeCoercion {
    pub fn new() -> Self {
        Self {
            pin_timezone: false,
        }
    }

    pub fn with_pin_timezone(pin_timezone: bool) -> Self {
        Self { pin_timezone }
    }
}

/// Coerce output schema based upon optimizer config.
fn coerce_output(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    if !config.optimizer.expand_views_at_output {
        return Ok(plan);
    }

    let outer_refs = plan.expressions();
    if outer_refs.is_empty() {
        return Ok(plan);
    }

    if let Some(dfschema) = transform_schema_to_nonview(plan.schema()) {
        coerce_plan_expr_for_schema(plan, &dfschema?)
    } else {
        Ok(plan)
    }
}

impl AnalyzerRule for TypeCoercion {
    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        // Record bare row-count parameter types before coercion makes them indistinguishable
        // from explicit casts. A type inferred elsewhere takes precedence over the default.
        let parameter_fields = plan.get_parameter_fields()?;
        let plan = plan
            .transform_up_with_subqueries(|plan| {
                if !matches!(plan, LogicalPlan::Limit(_)) {
                    return Ok(Transformed::no(plan));
                }
                plan.map_expressions(|expr| match expr {
                    Expr::Placeholder(mut placeholder) if placeholder.field.is_none() => {
                        placeholder.field =
                            parameter_fields.get(&placeholder.id).cloned().flatten();
                        Ok(Transformed::yes(Expr::Placeholder(placeholder)))
                    }
                    expr => Ok(Transformed::no(expr)),
                })
            })?
            .data;

        // recurse (single-pass coercion + SparkCast lowering)
        let transformed_plan = coerce_plan_and_subqueries(plan, config)?;

        // finish
        let coerced = coerce_output(transformed_plan, config)?;
        crate::temporal_range_window::RewriteTemporalRangeWindows::rewrite_plan(
            coerced,
            config,
            self.pin_timezone,
        )
    }

    fn name(&self) -> &str {
        "type_coercion"
    }
}

type TzPairCache = Option<(Arc<str>, SparkTimeZone)>;

fn resolve_tz_pair<'a>(
    cache: &'a mut TzPairCache,
    config: &ConfigOptions,
) -> Result<&'a (Arc<str>, SparkTimeZone)> {
    if cache.is_none() {
        let (tz_str, spark_tz, _) = SparkSessionTimeZone::resolve(config)?;
        *cache = Some((Arc::from(tz_str), spark_tz));
    }
    cache
        .as_ref()
        .ok_or_else(|| internal_datafusion_err!("timezone cache missing"))
}

fn unwrap_same_unit_ltz_literal(expr: &Expr) -> Option<&Expr> {
    match expr {
        Expr::Literal(_, _) => Some(expr),
        Expr::Cast(cast) if matches!(cast.field.data_type(), DataType::Timestamp(_, Some(_))) => {
            match cast.expr.as_ref() {
                lit_expr @ Expr::Literal(
                    ScalarValue::TimestampSecond(_, Some(_))
                    | ScalarValue::TimestampMillisecond(_, Some(_))
                    | ScalarValue::TimestampMicrosecond(_, Some(_))
                    | ScalarValue::TimestampNanosecond(_, Some(_)),
                    _,
                ) => Some(lit_expr),
                _ => None,
            }
        }
        _ => None,
    }
}

fn try_rewrite_preimage_eq(
    left: &Expr,
    right: &Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
    tz_cache: &mut TzPairCache,
) -> Result<Option<Expr>> {
    let try_pair =
        |cast_side: &Expr, lit_side: &Expr, tz_cache: &mut TzPairCache| -> Result<Option<Expr>> {
            let Expr::ScalarFunction(ScalarFunction { func, args }) = cast_side else {
                return Ok(None);
            };
            let Some(spark_cast) = func.inner().downcast_ref::<SparkCast>() else {
                return Ok(None);
            };
            let [inner] = args.as_slice() else {
                return Ok(None);
            };
            if spark_cast.uses_query_start() || inner.is_volatile() {
                return Ok(None);
            }
            let Some(lit_expr) = unwrap_same_unit_ltz_literal(lit_side) else {
                return Ok(None);
            };
            let Ok(inner_dt) = inner.get_type(schema) else {
                return Ok(None);
            };
            let target_dt = spark_cast.target_field().data_type();
            let spark_tz = match spark_cast.timezone() {
                Some(tz_str) => SparkTimeZone::parse(tz_str).ok(),
                None => Some(resolve_tz_pair(tz_cache, config)?.1),
            };
            let preimage = spark_cast_preimage(
                inner,
                &inner_dt,
                target_dt,
                lit_expr,
                spark_tz,
                spark_cast.is_try(),
            )?;
            let PreimageResult::Range { expr, interval } = preimage else {
                return Ok(None);
            };
            let (lo, hi) = interval.into_bounds();
            if is_single_tick_interval(&lo, &hi) {
                Ok(Some(expr.eq(lit(lo))))
            } else if matches!(inner, Expr::Column(_)) {
                Ok(Some(and(expr.clone().gt_eq(lit(lo)), expr.lt(lit(hi)))))
            } else {
                Ok(None)
            }
        };

    if let Some(rewritten) = try_pair(left, right, tz_cache)? {
        return Ok(Some(rewritten));
    }
    try_pair(right, left, tz_cache)
}

fn lower_cast_node(
    inner: Box<Expr>,
    field: FieldRef,
    is_try: bool,
    schema: &DFSchema,
    config: &ConfigOptions,
    tz_cache: &mut TzPairCache,
    ansi_mode: bool,
) -> Result<Transformed<Expr>> {
    let rebuild = |inner: Box<Expr>, field: FieldRef| {
        if is_try {
            Expr::TryCast(TryCast::new_from_field(inner, field))
        } else {
            Expr::Cast(Cast::new_from_field(inner, field))
        }
    };
    let Ok((_, src_field)) = inner.to_field(schema) else {
        return Ok(Transformed::no(rebuild(inner, field)));
    };
    if !needs_spark_cast(&src_field, &field, is_try) {
        return Ok(Transformed::no(rebuild(inner, field)));
    }
    let tz = Arc::clone(&resolve_tz_pair(tz_cache, config)?.0);
    let target_field = Arc::new(field_with_type_metadata(
        "spark_cast",
        &field,
        is_try || field.is_nullable(),
    ));
    let udf = SparkCast::for_cast(
        &src_field,
        target_field,
        Some(inner.as_ref()),
        Some(tz),
        ansi_mode,
        is_try,
    );
    Ok(Transformed::yes(ScalarUDF::from(udf).call(vec![*inner])))
}

fn lower_casts_in_expr(
    expr: Expr,
    schema: &DFSchema,
    config: &ConfigOptions,
    tz_cache: &mut TzPairCache,
    ansi_mode: bool,
) -> Result<Transformed<Expr>> {
    if !expr.exists(|e| Ok(matches!(e, Expr::Cast(_) | Expr::TryCast(_))))? {
        return Ok(Transformed::no(expr));
    }
    expr.transform_up(|node| match node {
        Expr::Cast(Cast { expr: inner, field }) => {
            lower_cast_node(inner, field, false, schema, config, tz_cache, ansi_mode)
        }
        Expr::TryCast(TryCast { expr: inner, field }) => {
            lower_cast_node(inner, field, true, schema, config, tz_cache, ansi_mode)
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            if let Some(rewritten) =
                try_rewrite_preimage_eq(&left, &right, schema, config, tz_cache)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr::new(
                left,
                Operator::Eq,
                right,
            ))))
        }
        other => Ok(Transformed::no(other)),
    })
}

pub(crate) const DEFERRED_SPARK_CAST_FIELD_NAME: &str = "__sail_deferred_spark_cast";

fn is_deferred_corr_cast(expr: &Expr) -> bool {
    match expr {
        Expr::Cast(Cast { expr: inner, field }) => {
            field.name() == DEFERRED_SPARK_CAST_FIELD_NAME
                || matches!(
                    inner.as_ref(),
                    Expr::Column(c) if c.name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX)
                )
        }
        _ => false,
    }
}

/// Lowers post-decorrelation deferred correlation-key casts
/// (`Expr::Cast(__sail_correlation_key_k, target_type)` and native-fallback tagged casts)
/// synthesized by `NormalizePredicateSubqueryKeys` / `NormalizeScalarSubqueryKeys` right before
/// `ExtractEquijoinPredicate`, while keeping identity `Expr::Cast` pushdown shields intact.
pub(crate) fn lower_post_decorrelation_casts(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<Transformed<LogicalPlan>> {
    let mut tz_cache: TzPairCache = None;
    let ansi_mode = session_ansi_mode(config);
    plan.transform_up(|node| {
        if matches!(node, LogicalPlan::Subquery(_)) || node.contains_outer_reference() {
            return Ok(Transformed::no(node));
        }
        let mut has_candidate = false;
        node.apply_expressions(|expr| {
            if expr.exists(|e| Ok(is_deferred_corr_cast(e)))? {
                has_candidate = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        if !has_candidate {
            return Ok(Transformed::no(node));
        }
        let schema = plan_expr_schema(&node)?;
        let names = NamePreserver::new(&node);
        let mut rewrite = |expr: Expr| {
            let saved = names.save(&expr);
            expr.transform_up(|e| match e {
                Expr::Cast(Cast { expr: inner, field })
                    if field.name() == DEFERRED_SPARK_CAST_FIELD_NAME
                        || matches!(
                            inner.as_ref(),
                            Expr::Column(c) if c.name.starts_with(OPTIMIZER_CORRELATION_KEY_PREFIX)
                        ) =>
                {
                    lower_cast_node(
                        inner,
                        field,
                        false,
                        &schema,
                        config,
                        &mut tz_cache,
                        ansi_mode,
                    )
                }
                other => Ok(Transformed::no(other)),
            })
            .map(|res| res.update_data(|e| saved.restore(e)))
        };
        let transformed = node.map_expressions(|expr| {
            if matches!(expr, Expr::GroupingSet(_)) {
                expr.map_children(&mut rewrite)
            } else {
                rewrite(expr)
            }
        })?;
        if transformed.transformed {
            transformed.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(transformed)
        }
    })
}

/// Coerce each node of `plan` and of its subqueries, from the leaves up.
fn coerce_plan_and_subqueries(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    static EMPTY_SCHEMA: LazyLock<DFSchema> = LazyLock::new(DFSchema::empty);
    let ansi_mode = session_ansi_mode(config);

    plan.transform_down_up_with_subqueries(
        |plan| match plan {
            // Coercion can change the types of the body, for example the type
            // of a `NULL` column of a `UNION`. Coerce the body first, and give
            // its new schema to the scans before the continuation is coerced.
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) => {
                let body = coerce_plan_and_subqueries(Arc::unwrap_or_clone(cte.cte), config)?;
                let continuation = with_materialized_cte_scan_schema(
                    Arc::unwrap_or_clone(cte.continuation),
                    cte.id,
                    body.schema(),
                )?;
                let continuation = coerce_plan_and_subqueries(continuation, config)?;
                Ok(Transformed::new(
                    LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(MaterializedCte {
                        cte: Arc::new(body),
                        continuation: Arc::new(continuation),
                        ..cte
                    })),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            }
            _ => Ok(Transformed::no(plan)),
        },
        |plan| analyze_internal(&EMPTY_SCHEMA, plan, Some(config), ansi_mode),
    )
    .map(|t| t.data)
}

// TODO: Use `MaterializedCteScan::with_body_schema` after DataFusion 57.
// Give the fields of `body_schema` to each scan of the materialized CTE `id`
// in `continuation`, also in subquery expressions. A scan keeps its
// qualifiers.
fn with_materialized_cte_scan_schema(
    continuation: LogicalPlan,
    id: MaterializedCteId,
    body_schema: &DFSchemaRef,
) -> Result<LogicalPlan> {
    continuation
        .transform_down_with_subqueries(|node| match node {
            // A nested occurrence of the same CTE owns the scans below it.
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(ref nested))
                if nested.id == id =>
            {
                Ok(Transformed::new(node, false, TreeNodeRecursion::Jump))
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                if scan.id == id && scan.schema.inner() != body_schema.inner() =>
            {
                let qualifiers = scan.schema.iter().map(|(q, _)| q.cloned()).collect();
                let schema = DFSchema::from_field_specific_qualified_schema(
                    qualifiers,
                    body_schema.inner(),
                )?
                .with_functional_dependencies(body_schema.functional_dependencies().clone())?;
                Ok(Transformed::yes(LogicalPlan::MaterializedCte(
                    MaterializedCtePlan::Scan(MaterializedCteScan {
                        schema: Arc::new(schema),
                        ..scan
                    }),
                )))
            }
            _ => Ok(Transformed::no(node)),
        })
        .map(|t| t.data)
}

fn plan_expression_schema(plan: &LogicalPlan, external_schema: &DFSchema) -> Result<DFSchema> {
    let mut schema = merge_schema(&plan.inputs());

    if let LogicalPlan::TableScan(ts) = plan {
        let source_schema =
            DFSchema::try_from_qualified_schema(ts.table_name.clone(), &ts.source.schema())?;
        schema.merge(&source_schema);
    }

    if let Some(merge_schema) = merge_into_schema(plan)? {
        schema = merge_schema;
    }

    schema.merge(external_schema);
    Ok(schema)
}

fn coerce_bool_filter_expr(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    let (expr, field) = unpack_encoded_expr(expr, schema)?;
    if field.data_type() == &DataType::Boolean {
        Ok(expr)
    } else {
        expr.cast_to(&DataType::Boolean, schema)
    }
}

/// use the external schema to handle the correlated subqueries case
///
/// Assumes that children have already been optimized
fn analyze_internal(
    external_schema: &DFSchema,
    plan: LogicalPlan,
    config: Option<&ConfigOptions>,
    ansi_mode: bool,
) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Extension(ref ext) = plan
        && let Some(rlw) = ext.node.as_any().downcast_ref::<RowLevelWriteNode>()
    {
        let mut tz_cache: TzPairCache = None;
        let res = rlw.map_commit_predicates(|pred, pred_schema| {
            let mut rewriter =
                TypeCoercionRewriter::new(pred_schema).with_optional_config(config, ansi_mode);
            let pred = if pred.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))? {
                pred.resolve_lambda_variables(pred_schema)?.data
            } else {
                pred
            };
            let coerced = pred.rewrite(&mut rewriter)?.data;
            let bool_pred = coerce_bool_filter_expr(coerced, pred_schema)?;
            if let Some(cfg) = config {
                lower_casts_in_expr(bool_pred, pred_schema, cfg, &mut tz_cache, ansi_mode).data()
            } else {
                Ok(bool_pred)
            }
        })?;
        return if res.transformed {
            Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                node: Arc::new(res.data),
            })))
        } else {
            Ok(Transformed::no(plan))
        };
    }

    let schema = plan_expression_schema(&plan, external_schema)?;

    // Coerce filter predicates to boolean (handles `WHERE NULL` and encoded booleans)
    let plan = if let LogicalPlan::Filter(mut filter) = plan {
        filter.predicate = coerce_bool_filter_expr(filter.predicate, &schema)?;
        LogicalPlan::Filter(filter)
    } else {
        plan
    };

    let mut expr_rewrite =
        TypeCoercionRewriter::new(&schema).with_optional_config(config, ansi_mode);

    let name_preserver = NamePreserver::new(&plan);
    let mut coerce_expr = |expr: Expr| {
        let original_name = name_preserver.save(&expr);

        // A lambda variable carries the field recorded when the plan was built, which
        // need not be the one its function derives from the arguments. Resolve them
        // before coercing, so lambda bodies are coerced against the types they receive.
        let expr = if expr.exists(|e| Ok(matches!(e, Expr::HigherOrderFunction(_))))? {
            expr.resolve_lambda_variables(&schema)?.data
        } else {
            expr
        };

        expr.rewrite(&mut expr_rewrite)
            .map(|transformed| transformed.update_data(|e| original_name.restore(e)))
    };

    // apply coercion rewrite all expressions in the plan individually
    plan.map_expressions(|expr| {
        // Preserve the names of grouping set members, not of the grouping set itself.
        // An aliased grouping set is no longer recognized as a grouping set.
        if let Expr::GroupingSet(_) = &expr {
            expr.map_children(&mut coerce_expr)
        } else {
            coerce_expr(expr)
        }
    })?
    // some plans need extra coercion after their expressions are coerced
    .map_data(|plan| expr_rewrite.coerce_plan(plan))?
    // recompute the schema after the expressions have been rewritten as the types may have changed
    .map_data(|plan| plan.recompute_schema())
}

/// Unpacks any `Dictionary` or `RunEndEncoded` encoding on `expr` (including nested encodings)
/// via `normalize_coercion_encoding(dt, false)` at coercion boundaries.
fn unpack_encoded_expr(expr: Expr, schema: &DFSchema) -> Result<(Expr, FieldRef)> {
    let (_, field) = expr.to_field(schema)?;
    let src_dt = field.data_type();
    if is_recursively_unencoded(src_dt) {
        return Ok((expr, field));
    }
    let unpacked_dt = normalize_coercion_encoding(src_dt, false);
    if &unpacked_dt == src_dt {
        return Ok((expr, field));
    }
    if let Expr::Literal(value, metadata) = expr {
        if matches!(
            src_dt,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        ) && unwrap_dictionary_and_ree(src_dt) == &unpacked_dt
        {
            let new_expr = Expr::Literal(unwrap_encoded_scalar(value), metadata);
            let (_, new_field) = new_expr.to_field(schema)?;
            return Ok((new_expr, new_field));
        }
        let target_field = field.as_ref().clone().with_data_type(unpacked_dt);
        let casted = cast_expr_to_field(
            Expr::Literal(value, metadata),
            field.as_ref(),
            &target_field,
        );
        let (_, new_field) = casted.to_field(schema)?;
        return Ok((casted, new_field));
    }
    let target_field = field.as_ref().clone().with_data_type(unpacked_dt);
    let casted = cast_expr_to_field(expr, field.as_ref(), &target_field);
    let (_, new_field) = casted.to_field(schema)?;
    Ok((casted, new_field))
}

/// Rewrite expressions to apply type coercion (and single-pass `SparkCast` lowering when
/// `config` is attached).
pub struct TypeCoercionRewriter<'a> {
    pub(crate) schema: &'a DFSchema,
    config: Option<&'a ConfigOptions>,
    ansi_mode: bool,
    tz_cache: TzPairCache,
    nested_cast_src_types: Vec<Option<DataType>>,
}

impl<'a> TypeCoercionRewriter<'a> {
    /// Create a new [`TypeCoercionRewriter`] with a provided schema
    /// representing both the inputs and output of the [`LogicalPlan`] node.
    pub fn new(schema: &'a DFSchema) -> Self {
        Self {
            schema,
            config: None,
            ansi_mode: true,
            tz_cache: None,
            nested_cast_src_types: Vec::new(),
        }
    }

    pub(crate) fn with_optional_config(
        mut self,
        config: Option<&'a ConfigOptions>,
        ansi_mode: bool,
    ) -> Self {
        self.config = config;
        self.ansi_mode = ansi_mode;
        self
    }

    fn lower_implicit_casts(&mut self, expr: Expr, schema: &DFSchema) -> Result<Expr> {
        let Some(config) = self.config else {
            return Ok(expr);
        };
        lower_casts_in_expr(expr, schema, config, &mut self.tz_cache, self.ansi_mode).data()
    }

    fn widen_nested_cast_field(&mut self, inner: &Expr, mut field: FieldRef) -> (FieldRef, bool) {
        let mut field_widened = false;
        if field.data_type().is_nested()
            && let Some(Some(before_src)) = self.nested_cast_src_types.pop()
            && let Ok(after_src) = inner.get_type(self.schema)
            && after_src != before_src
        {
            let widened =
                widen_newly_nullable_nested_type(field.data_type(), &before_src, &after_src);
            if &widened != field.data_type() {
                field = Arc::new(field.as_ref().clone().with_data_type(widened));
                field_widened = true;
            }
        }
        (field, field_widened)
    }

    /// Coerce the [`LogicalPlan`].
    ///
    /// Refer to [`TypeCoercionRewriter::coerce_join`] and [`TypeCoercionRewriter::coerce_union`]
    /// for type-coercion approach.
    pub fn coerce_plan(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Join(join) => self.coerce_join(join),
            LogicalPlan::AsOfJoin(join) => self.coerce_asof_join(join),
            LogicalPlan::Union(union) => self.coerce_union(union),
            LogicalPlan::Values(values) => self.coerce_values(values),
            LogicalPlan::Limit(limit) => self.coerce_limit(limit),
            LogicalPlan::Dml(dml) => self.coerce_dml(dml),
            _ => Ok(plan),
        }
    }

    fn coerce_values(&mut self, mut values: Values) -> Result<LogicalPlan> {
        if values.values.is_empty() {
            return Ok(LogicalPlan::Values(values));
        }
        let num_cols = values.schema.fields().len();
        let mut new_qualified_fields = Vec::with_capacity(num_cols);
        let mut schema_changed = false;

        for (col_idx, (qualifier, orig_field)) in values.schema.iter().enumerate() {
            let mut col_nullable = orig_field.is_nullable();
            let mut cell_fields = Vec::with_capacity(values.values.len());
            let mut cell_types = Vec::with_capacity(values.values.len());
            for row in &values.values {
                let cell = row.get(col_idx).ok_or_else(|| {
                    internal_datafusion_err!(
                        "Values row has {} columns, expected at least {}",
                        row.len(),
                        col_idx + 1
                    )
                })?;
                let (_, cell_field) = cell.to_field(self.schema)?;
                col_nullable |= cell_field.is_nullable();
                cell_types.push(normalize_coercion_encoding(cell_field.data_type(), false));
                cell_fields.push(cell_field);
            }

            let normalized_orig = normalize_field_timestamps_to_utc(orig_field);
            let normalized_orig_dt =
                normalize_coercion_encoding(normalized_orig.data_type(), false);
            let all_match_orig = cell_fields
                .iter()
                .all(|f| f.data_type() == &normalized_orig_dt)
                && normalized_orig.data_type() == &normalized_orig_dt;
            let unified_field = if all_match_orig {
                let target = Field::new(orig_field.name(), normalized_orig_dt, col_nullable);
                let src_refs: Vec<&Field> = cell_fields.iter().map(AsRef::as_ref).collect();
                let coerced = coerced_type_field(&target, &src_refs)?;
                overlay_type_metadata(orig_field, &coerced)
            } else {
                let first_dt = cell_types
                    .first()
                    .cloned()
                    .unwrap_or_else(|| normalized_orig_dt.clone());
                let mut base_dt = cell_types
                    .iter()
                    .skip(1)
                    .try_fold(first_dt, |acc, dt| type_union_coercion(&acc, dt))
                    .unwrap_or_else(|| normalized_orig_dt.clone());
                if base_dt.is_null() && !normalized_orig_dt.is_null() {
                    base_dt = normalized_orig_dt.clone();
                }
                let cell_refs = cell_types.iter().collect::<Vec<_>>();
                let unified_dt = coerce_nested_type(base_dt, &cell_refs)?;
                let target = Field::new(orig_field.name(), unified_dt, col_nullable);
                let src_refs: Vec<&Field> = cell_fields.iter().map(AsRef::as_ref).collect();
                let coerced = coerced_type_field(&target, &src_refs)?;
                let unified_field = overlay_type_metadata(orig_field, &coerced);
                let schema = self.schema;

                for row in &mut values.values {
                    if let Some(cell) = row.get_mut(col_idx) {
                        let (_, cell_field) = cell.to_field(schema)?;
                        if !fields_have_same_logical_type(cell_field.as_ref(), &unified_field) {
                            let prev = std::mem::replace(cell, lit(false));
                            let casted =
                                cast_expr_to_field(prev, cell_field.as_ref(), &unified_field);
                            let lowered = self.lower_implicit_casts(casted, schema)?;
                            let (_, casted_field) = lowered.to_field(schema)?;
                            col_nullable |= casted_field.is_nullable();
                            *cell = lowered;
                        }
                    }
                }
                unified_field.with_nullable(col_nullable)
            };

            if &unified_field != orig_field.as_ref() {
                schema_changed = true;
            }
            new_qualified_fields.push((qualifier.cloned(), Arc::new(unified_field)));
        }

        if schema_changed {
            values.schema = Arc::new(DFSchema::new_with_metadata(
                new_qualified_fields,
                values.schema.metadata().clone(),
            )?);
        }
        Ok(LogicalPlan::Values(values))
    }

    #[expect(clippy::disallowed_types)]
    fn coerce_dml(&mut self, mut dml: datafusion_expr::DmlStatement) -> Result<LogicalPlan> {
        let WriteOp::MergeInto(merge_op) = &dml.op else {
            return Ok(LogicalPlan::Dml(dml));
        };

        let target_schema =
            DFSchema::try_from_qualified_schema(dml.table_name.clone(), &dml.target.schema())?;
        let schema = self.schema;
        let mut merge_op = (**merge_op).clone();
        merge_op.on = self.coerce_predicate(merge_op.on, "MERGE ON condition")?;
        for clause in &mut merge_op.clauses {
            clause.predicate = clause
                .predicate
                .take()
                .map(|expr| self.coerce_predicate(expr, "MERGE WHEN condition"))
                .transpose()?;

            match &mut clause.action {
                datafusion_expr::dml::MergeIntoAction::Update(assignments) => {
                    for (column, value) in assignments {
                        let field = target_schema.field_with_unqualified_name(column)?;
                        let (_, src_field) = value.to_field(schema)?;
                        let casted = cast_expr_to_field(value.clone(), src_field.as_ref(), field);
                        *value = self.lower_implicit_casts(casted, schema)?;
                    }
                }
                datafusion_expr::dml::MergeIntoAction::Insert { columns, values } => {
                    if columns.is_empty() {
                        for (value, field) in values.iter_mut().zip(target_schema.fields()) {
                            let (_, src_field) = value.to_field(schema)?;
                            let casted =
                                cast_expr_to_field(value.clone(), src_field.as_ref(), field);
                            *value = self.lower_implicit_casts(casted, schema)?;
                        }
                    } else {
                        for (column, value) in columns.iter().zip(values) {
                            let field = target_schema.field_with_unqualified_name(column)?;
                            let (_, src_field) = value.to_field(schema)?;
                            let casted =
                                cast_expr_to_field(value.clone(), src_field.as_ref(), field);
                            *value = self.lower_implicit_casts(casted, schema)?;
                        }
                    }
                }
                datafusion_expr::dml::MergeIntoAction::Delete => {}
            }
        }
        dml.op = WriteOp::MergeInto(Box::new(merge_op));
        Ok(LogicalPlan::Dml(dml))
    }

    /// Coerce join equality expressions and join filter
    ///
    /// Joins must be treated specially as their equality expressions are stored
    /// as a parallel list of left and right expressions, rather than a single
    /// equality expression
    ///
    /// For example, on_exprs like `t1.a = t2.b AND t1.x = t2.y` will be stored
    /// as a list of `(t1.a, t2.b), (t1.x, t2.y)`
    pub fn coerce_join(&mut self, mut join: Join) -> Result<LogicalPlan> {
        join.on = join
            .on
            .into_iter()
            .map(|(lhs, rhs)| {
                // coerce the arguments as though they were a single binary equality
                // expression
                let left_schema = join.left.schema();
                let right_schema = join.right.schema();
                let (lhs, rhs) =
                    self.coerce_binary_op(lhs, left_schema, Operator::Eq, rhs, right_schema)?;
                Ok((lhs, rhs))
            })
            .collect::<Result<Vec<_>>>()?;

        // Join filter must be boolean
        join.filter = join
            .filter
            .map(|expr| self.coerce_predicate(expr, "Join condition"))
            .transpose()?;

        Ok(LogicalPlan::Join(join))
    }

    // Coerce ASOF equality and ordered match expressions across input schemas.
    pub fn coerce_asof_join(&mut self, mut join: AsOfJoin) -> Result<LogicalPlan> {
        join.on = join
            .on
            .into_iter()
            .map(|(left, right)| {
                self.coerce_binary_op(
                    left,
                    join.left.schema(),
                    Operator::Eq,
                    right,
                    join.right.schema(),
                )
            })
            .collect::<Result<_>>()?;
        let (left, right) = self.coerce_binary_op(
            join.match_condition.left,
            join.left.schema(),
            join.match_condition.op,
            join.match_condition.right,
            join.right.schema(),
        )?;
        join.match_condition = Box::new(AsOfMatch {
            left,
            op: join.match_condition.op,
            right,
        });
        Ok(LogicalPlan::AsOfJoin(join))
    }

    /// Coerce the union’s inputs to a common schema compatible with all inputs.
    /// This occurs after wildcard expansion and the coercion of the input expressions.
    pub fn coerce_union(&mut self, union_plan: Union) -> Result<LogicalPlan> {
        let mut union_schema = Arc::new(coerce_union_schema_with_names(
            &union_plan.inputs,
            &union_plan.schema,
        )?);
        let new_inputs = union_plan
            .inputs
            .into_iter()
            .map(|p| {
                let plan = coerce_union_branch_for_schema(Arc::unwrap_or_clone(p), &union_schema)?;
                match plan {
                    LogicalPlan::Projection(Projection { expr, input, .. }) => {
                        let lowered_exprs = expr
                            .into_iter()
                            .map(|e| self.lower_implicit_casts(e, input.schema()))
                            .collect::<Result<Vec<_>>>()?;
                        Ok(Arc::new(project_with_column_index(
                            lowered_exprs,
                            input,
                            Arc::clone(&union_schema),
                        )?))
                    }
                    other_plan => Ok(Arc::new(other_plan)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        // Widen union schema column nullability if non-ANSI SparkCast widened any branch column.
        let mut widened = false;
        let mut updated_fields = Vec::with_capacity(union_schema.fields().len());
        for (col_idx, (qualifier, field)) in union_schema.iter().enumerate() {
            let mut col_nullable = field.is_nullable();
            if !col_nullable {
                for branch in &new_inputs {
                    if let Some(bf) = branch.schema().fields().get(col_idx)
                        && bf.is_nullable()
                    {
                        col_nullable = true;
                        break;
                    }
                }
            }
            if col_nullable != field.is_nullable() {
                widened = true;
                updated_fields.push((
                    qualifier.cloned(),
                    Arc::new(field.as_ref().clone().with_nullable(col_nullable)),
                ));
            } else {
                updated_fields.push((qualifier.cloned(), Arc::clone(field)));
            }
        }
        if widened {
            union_schema = Arc::new(DFSchema::new_with_metadata(
                updated_fields,
                union_schema.metadata().clone(),
            )?);
        }
        Ok(LogicalPlan::Union(Union {
            inputs: new_inputs,
            schema: union_schema,
        }))
    }

    /// Coerce the fetch and skip expression to Int64 type.
    fn coerce_limit(&mut self, limit: Limit) -> Result<LogicalPlan> {
        let mut coerce_limit_expr =
            |expr: Expr, schema: &DFSchema, expr_name: &str| -> Result<Expr> {
                let (expr, field) = unpack_encoded_expr(expr, schema)?;
                let dt = field.data_type();
                if dt.is_integer() || dt.is_null() {
                    let casted = expr.cast_to(&DataType::Int64, schema)?;
                    self.lower_implicit_casts(casted, schema)
                } else {
                    plan_err!("Expected {expr_name} to be an integer or null, but got {dt}")
                }
            };

        let empty_schema = DFSchema::empty();
        let new_fetch = limit
            .fetch
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "LIMIT"))
            .transpose()?;
        let new_skip = limit
            .skip
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "OFFSET"))
            .transpose()?;
        Ok(LogicalPlan::Limit(Limit {
            input: limit.input,
            fetch: new_fetch.map(Box::new),
            skip: new_skip.map(Box::new),
        }))
    }

    fn coerce_predicate(&mut self, expr: Expr, description: &str) -> Result<Expr> {
        let schema = self.schema;
        let (expr, field) = unpack_encoded_expr(expr, schema)?;
        match field.data_type() {
            DataType::Boolean => self.lower_implicit_casts(expr, schema),
            DataType::Null => {
                let casted = expr.cast_to(&DataType::Boolean, schema)?;
                self.lower_implicit_casts(casted, schema)
            }
            other => {
                plan_err!("{description} must be boolean type, but got {other:?}")
            }
        }
    }

    fn coerce_binary_op(
        &mut self,
        left: Expr,
        left_schema: &DFSchema,
        op: Operator,
        right: Expr,
        right_schema: &DFSchema,
    ) -> Result<(Expr, Expr)> {
        let (left, left_field) = unpack_encoded_expr(left, left_schema)?;
        let (right, right_field) = unpack_encoded_expr(right, right_schema)?;
        let left_data_type = left_field.data_type();
        let right_data_type = right_field.data_type();
        let (left_type, right_type) =
            BinaryTypeCoercer::new(left_data_type, &op, right_data_type).get_input_types()?;

        // handle special cases for
        // * Date +/- int => Date
        // * Date + time => Timestamp
        // Lower implicit casts inside the operand *before* `coerce_date_time_math_op`
        // wraps it in raw-Arrow tick casts (`Time -> Int64 -> Duration`).
        let left_expr = if !can_cast_types(left_data_type, &left_type) {
            let left = self.lower_implicit_casts(left, left_schema)?;
            Self::coerce_date_time_math_op(left, &op, left_data_type, &left_type, &right_type)?
        } else {
            let left = Self::cast_operand(
                left,
                &op,
                left_field.as_ref(),
                &right_field,
                &left_type,
                left_schema,
            )?;
            self.lower_implicit_casts(left, left_schema)?
        };

        let right_expr = if !can_cast_types(right_data_type, &right_type) {
            let right = self.lower_implicit_casts(right, right_schema)?;
            Self::coerce_date_time_math_op(right, &op, right_data_type, &right_type, &left_type)?
        } else {
            let right = Self::cast_operand(
                right,
                &op,
                right_field.as_ref(),
                &left_field,
                &right_type,
                right_schema,
            )?;
            self.lower_implicit_casts(right, right_schema)?
        };

        Ok((left_expr, right_expr))
    }

    /// Casts an operand of `op` to `target_type`. Spark subtracts timestamps (including
    /// `Timestamp - Date` and `Timestamp - String`) on the microsecond wall-clock grid in the
    /// session time zone (`SubtractTimestamps`), so `Date`/`String` paired with `TIMESTAMP_LTZ`
    /// casts through `TIMESTAMP_LTZ` before converting to `TIMESTAMP_NTZ`.
    fn cast_operand(
        expr: Expr,
        op: &Operator,
        source_field: &Field,
        other_field: &FieldRef,
        target_type: &DataType,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let data_type = source_field.data_type();
        let other_data_type = other_field.data_type();
        if *op == Operator::Minus
            && *target_type == DataType::Timestamp(TimeUnit::Microsecond, None)
            && matches!(
                unwrap_dictionary_and_ree(other_data_type),
                DataType::Timestamp(_, Some(_))
            )
            && (matches!(
                unwrap_dictionary_and_ree(data_type),
                DataType::Date32 | DataType::Date64
            ) || unwrap_dictionary_and_ree(data_type).is_string())
        {
            let ltz = Expr::Cast(Cast::new(
                Box::new(expr),
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            ));
            return Ok(Expr::Cast(Cast::new(Box::new(ltz), target_type.clone())));
        }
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
        ) {
            return cast_nested_comparison_value(
                expr,
                source_field,
                target_type,
                std::slice::from_ref(other_field),
                schema,
            );
        }
        cast_expr_to_type_preserving_metadata(expr, source_field, target_type, schema)
    }

    fn coerce_date_time_math_op(
        expr: Expr,
        op: &Operator,
        left_current_type: &DataType,
        left_target_type: &DataType,
        right_target_type: &DataType,
    ) -> Result<Expr, DataFusionError> {
        use DataType::*;

        fn cast(expr: Expr, target_type: DataType) -> Expr {
            Expr::Cast(Cast::new(Box::new(expr), target_type))
        }

        fn time_to_nanos(expr: Expr, expr_type: &DataType) -> Result<Expr, DataFusionError> {
            let expr = match expr_type {
                Time32(TimeUnit::Second) => {
                    cast(cast(expr, Int32), Int64) * lit(ScalarValue::Int64(Some(1_000_000_000)))
                }
                Time32(TimeUnit::Millisecond) => {
                    cast(cast(expr, Int32), Int64) * lit(ScalarValue::Int64(Some(1_000_000)))
                }
                Time64(TimeUnit::Microsecond) => {
                    cast(expr, Int64) * lit(ScalarValue::Int64(Some(1_000)))
                }
                Time64(TimeUnit::Nanosecond) => cast(expr, Int64),
                t => return internal_err!("Unexpected time data type {t}"),
            };

            Ok(expr)
        }

        let e = match (
            &op,
            &left_current_type,
            &left_target_type,
            &right_target_type,
        ) {
            // int +/- date => date
            (
                Operator::Plus | Operator::Minus,
                Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32 | UInt64,
                Interval(IntervalUnit::MonthDayNano),
                Date32 | Date64,
            ) => {
                // cast to i64 first
                let expr = match *left_current_type {
                    Int64 => expr,
                    _ => cast(expr, Int64),
                };
                // next, multiply by 86400 to get seconds
                let expr = expr * lit(ScalarValue::from(SECONDS_IN_DAY));
                // cast to duration
                let expr = cast(expr, Duration(TimeUnit::Second));
                // finally cast to interval
                cast(expr, Interval(IntervalUnit::MonthDayNano))
            }
            // These might seem to be a bit convoluted, however for arrow to do date + time arithmetic
            // date must be cast to Timestamp(Nanosecond) and time cast to Duration(Nanosecond)
            // (they must be the same timeunit).
            //
            // For Time32/64 we first need to cast to an Int64, convert that to nanoseconds based
            // on the time unit, then cast that to duration.
            //
            // Time + date -> timestamp or
            (
                Operator::Plus | Operator::Minus,
                Time32(_) | Time64(_),
                Duration(TimeUnit::Nanosecond),
                Timestamp(TimeUnit::Nanosecond, None),
            ) => {
                // cast to int64, convert to nanoseconds
                let expr = time_to_nanos(expr, left_current_type)?;
                // cast to duration
                cast(expr, Duration(TimeUnit::Nanosecond))
            }
            // Similar to above, for arrow to do time - time we need to convert to an interval.
            // To do that we first need to cast to an Int64, convert that to nanoseconds based
            // on the time unit, then cast that to duration, then finally cast to an interval.
            //
            // Time - time -> timestamp
            (
                Operator::Plus | Operator::Minus,
                Time32(_) | Time64(_),
                Interval(IntervalUnit::MonthDayNano),
                Interval(IntervalUnit::MonthDayNano),
            ) => {
                // cast to int64, convert to nanoseconds
                let expr = time_to_nanos(expr, left_current_type)?;
                // cast to duration
                let expr = cast(expr, Duration(TimeUnit::Nanosecond));
                // finally cast to interval
                cast(expr, Interval(IntervalUnit::MonthDayNano))
            }
            _ => {
                return plan_err!(
                    "Cannot automatically convert {left_current_type} to {left_target_type}"
                );
            }
        };

        Ok(e)
    }

    /// Coerce the value and pattern expressions of a string pattern matching
    /// expression (`LIKE`, `ILIKE` or `SIMILAR TO`) to a common type using
    /// the provided coercion rules. `LIKE` can preserve a dictionary-encoded
    /// value expression, while regex array kernels require both operands to
    /// have the same physical string type.
    fn coerce_like_operands(
        &mut self,
        expr: Expr,
        pattern: Expr,
        coercion: fn(&DataType, &DataType) -> Option<DataType>,
        op_name: &str,
        preserve_utf8_dictionary: bool,
    ) -> Result<(Box<Expr>, Box<Expr>)> {
        let schema = self.schema;
        let left_type = expr.get_type(schema)?;
        let right_type = pattern.get_type(schema)?;
        let coerced_type = coercion(&left_type, &right_type).ok_or_else(|| {
            plan_datafusion_err!(
                "There isn't a common type to coerce {left_type} and {right_type} in {op_name} expression"
            )
        })?;
        let expr = match left_type {
            DataType::Dictionary(_, inner)
                if preserve_utf8_dictionary && *inner == DataType::Utf8 =>
            {
                Box::new(expr)
            }
            _ => {
                let casted = expr.cast_to(&coerced_type, schema)?;
                Box::new(self.lower_implicit_casts(casted, schema)?)
            }
        };
        let pattern_casted = pattern.cast_to(&coerced_type, schema)?;
        let pattern = Box::new(self.lower_implicit_casts(pattern_casted, schema)?);
        Ok((expr, pattern))
    }
}

impl TreeNodeRewriter for TypeCoercionRewriter<'_> {
    type Node = Expr;

    fn f_down(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        match &expr {
            Expr::Cast(Cast { expr: inner, field })
            | Expr::TryCast(TryCast { expr: inner, field })
                if field.data_type().is_nested() =>
            {
                self.nested_cast_src_types
                    .push(inner.get_type(self.schema).ok());
            }
            _ => {}
        }
        Ok(Transformed::no(expr))
    }

    fn f_up(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        let schema = self.schema;
        match expr {
            Expr::Unnest(_) => not_impl_err!(
                "Unnest should be rewritten to LogicalPlan::Unnest before type coercion"
            ),
            Expr::ScalarSubquery(Subquery {
                subquery,
                outer_ref_columns,
                spans,
            }) => {
                let new_plan = analyze_internal(
                    schema,
                    Arc::unwrap_or_clone(subquery),
                    self.config,
                    self.ansi_mode,
                )?
                .data;
                let outer_ref_columns = refresh_outer_refs(outer_ref_columns, schema);
                Ok(Transformed::yes(Expr::ScalarSubquery(Subquery {
                    subquery: Arc::new(new_plan),
                    outer_ref_columns,
                    spans,
                })))
            }
            Expr::Exists(Exists { subquery, negated }) => {
                let new_plan = analyze_internal(
                    schema,
                    Arc::unwrap_or_clone(subquery.subquery),
                    self.config,
                    self.ansi_mode,
                )?
                .data;
                let outer_ref_columns = refresh_outer_refs(subquery.outer_ref_columns, schema);
                Ok(Transformed::yes(Expr::Exists(Exists {
                    subquery: Subquery {
                        subquery: Arc::new(new_plan),
                        outer_ref_columns,
                        spans: subquery.spans,
                    },
                    negated,
                })))
            }
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) => {
                let new_plan = analyze_internal(
                    schema,
                    Arc::unwrap_or_clone(subquery.subquery),
                    self.config,
                    self.ansi_mode,
                )?
                .data;
                let outer_ref_columns = refresh_outer_refs(subquery.outer_ref_columns, schema);
                let new_subquery = Subquery {
                    subquery: Arc::new(new_plan),
                    outer_ref_columns,
                    spans: subquery.spans,
                };
                let is_tuple = in_subquery_tuple_values(&expr, &new_subquery.subquery)?.is_some();
                match *expr {
                    // Multi-column `(a, b) IN (SELECT x, y ...)`: the tuple is
                    // planned as a `struct` call whose arguments are compared
                    // pairwise with the subquery columns, so coerce each pair.
                    Expr::ScalarFunction(func) if is_tuple => {
                        let (expr, subquery) =
                            self.coerce_multi_column_in_subquery(func, new_subquery)?;
                        Ok(Transformed::yes(Expr::InSubquery(InSubquery::new(
                            Box::new(expr),
                            subquery,
                            negated,
                        ))))
                    }
                    expr => {
                        let (expr, expr_field) = unpack_encoded_expr(expr, schema)?;
                        let subquery_field = new_subquery
                            .subquery
                            .schema()
                            .fields()
                            .first()
                            .cloned()
                            .ok_or_else(|| {
                                plan_datafusion_err!(
                                    "subquery must return at least one column in InSubquery"
                                )
                            })?;
                        let expr_type = expr_field.data_type();
                        let subquery_type =
                            normalize_coercion_encoding(subquery_field.data_type(), false);
                        let common_type = comparison_coercion(expr_type, &subquery_type).ok_or(
                            plan_datafusion_err!(
                                "expr type {expr_type} can't cast to {subquery_type} in InSubquery"
                            ),
                        )?;
                        let expr = cast_nested_comparison_value(
                            expr,
                            expr_field.as_ref(),
                            &common_type,
                            std::slice::from_ref(&subquery_field),
                            schema,
                        )?;
                        let expr = self.lower_implicit_casts(expr, schema)?;
                        let subquery =
                            self.cast_subquery_columns(new_subquery, &[(common_type, expr_field)])?;
                        Ok(Transformed::yes(Expr::InSubquery(InSubquery::new(
                            Box::new(expr),
                            subquery,
                            negated,
                        ))))
                    }
                }
            }
            Expr::SetComparison(SetComparison {
                expr,
                subquery,
                op,
                quantifier,
            }) => {
                let new_plan = analyze_internal(
                    schema,
                    Arc::unwrap_or_clone(subquery.subquery),
                    self.config,
                    self.ansi_mode,
                )?
                .data;
                let (expr, expr_field) = unpack_encoded_expr(*expr, schema)?;
                let subquery_field =
                    new_plan.schema().fields().first().cloned().ok_or_else(|| {
                        plan_datafusion_err!(
                            "subquery must return at least one column in SetComparison"
                        )
                    })?;
                let expr_type = expr_field.data_type();
                let subquery_type = normalize_coercion_encoding(subquery_field.data_type(), false);
                if (expr_type.is_numeric() && subquery_type.is_string())
                    || (subquery_type.is_numeric() && expr_type.is_string())
                {
                    return plan_err!(
                        "expr type {expr_type} can't cast to {subquery_type} in SetComparison"
                    );
                }
                let common_type =
                    comparison_coercion(expr_type, &subquery_type).ok_or(plan_datafusion_err!(
                        "expr type {expr_type} can't cast to {subquery_type} in SetComparison"
                    ))?;
                let outer_ref_columns = refresh_outer_refs(subquery.outer_ref_columns, schema);
                let new_subquery = Subquery {
                    subquery: Arc::new(new_plan),
                    outer_ref_columns,
                    spans: subquery.spans,
                };
                let expr = cast_nested_comparison_value(
                    expr,
                    expr_field.as_ref(),
                    &common_type,
                    std::slice::from_ref(&subquery_field),
                    schema,
                )?;
                let expr = self.lower_implicit_casts(expr, schema)?;
                let subquery =
                    self.cast_subquery_columns(new_subquery, &[(common_type, expr_field)])?;
                Ok(Transformed::yes(Expr::SetComparison(SetComparison::new(
                    Box::new(expr),
                    subquery,
                    op,
                    quantifier,
                ))))
            }
            Expr::Not(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(not(
                    self.lower_implicit_casts(arg, schema)?
                )))
            }
            Expr::IsTrue(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_true(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::IsNotTrue(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_not_true(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::IsFalse(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_false(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::IsNotFalse(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_not_false(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::IsUnknown(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_unknown(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::IsNotUnknown(expr) => {
                let arg = get_casted_expr_for_bool_op(*expr, schema)?;
                Ok(Transformed::yes(is_not_unknown(
                    self.lower_implicit_casts(arg, schema)?,
                )))
            }
            Expr::Negative(expr) => {
                let (expr, field) = unpack_encoded_expr(*expr, schema)?;
                let data_type = field.data_type();
                if data_type.is_null()
                    || is_signed_numeric(data_type)
                    || is_interval(data_type)
                    || is_timestamp(data_type)
                {
                    let expr = self.lower_implicit_casts(expr, schema)?;
                    Ok(Transformed::yes(Expr::Negative(Box::new(expr))))
                } else {
                    plan_err!("Negation only supports numeric, interval and timestamp types")
                }
            }
            Expr::Like(Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            }) => {
                let op_name = if case_insensitive { "ILIKE" } else { "LIKE" };
                let (expr, pattern) =
                    self.coerce_like_operands(*expr, *pattern, like_coercion, op_name, true)?;
                Ok(Transformed::yes(Expr::Like(Like::new(
                    negated,
                    expr,
                    pattern,
                    escape_char,
                    case_insensitive,
                ))))
            }
            Expr::SimilarTo(Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            }) => {
                // `SIMILAR TO` is planned as a regex operator, so its operands
                // must be coerced to a common string type using the same
                // coercion rules as the physical regex operators. Otherwise
                // mismatched operand types panic during execution.
                let (expr, pattern) = self.coerce_like_operands(
                    *expr,
                    *pattern,
                    regex_coercion,
                    "SIMILAR TO",
                    false,
                )?;
                Ok(Transformed::yes(Expr::SimilarTo(Like::new(
                    negated,
                    expr,
                    pattern,
                    escape_char,
                    case_insensitive,
                ))))
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (left, right) = self.coerce_binary_op(*left, schema, op, *right, schema)?;
                if op == Operator::Eq
                    && let Some(cfg) = self.config
                    && let Some(rewritten) =
                        try_rewrite_preimage_eq(&left, &right, schema, cfg, &mut self.tz_cache)?
                {
                    return Ok(Transformed::yes(rewritten));
                }
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    op,
                    Box::new(right),
                ))))
            }
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let (expr, expr_field) = unpack_encoded_expr(*expr, schema)?;
                let (low, low_field) = unpack_encoded_expr(*low, schema)?;
                let (high, high_field) = unpack_encoded_expr(*high, schema)?;
                let expr_type = expr_field.data_type();
                let low_type = low_field.data_type();
                let low_coerced_type = comparison_coercion(expr_type, low_type).ok_or_else(|| {
                    internal_datafusion_err!(
                        "Failed to coerce types {expr_type} and {low_type} in BETWEEN expression"
                    )
                })?;
                let high_type = high_field.data_type();
                let coercion_type = comparison_coercion(&low_coerced_type, high_type).ok_or_else(
                    || {
                        internal_datafusion_err!(
                            "Failed to coerce types {expr_type}, {low_type} and {high_type} in BETWEEN expression"
                        )
                    },
                )?;
                let peer_fields = [
                    Arc::clone(&expr_field),
                    Arc::clone(&low_field),
                    Arc::clone(&high_field),
                ];
                let expr = cast_nested_comparison_value(
                    expr,
                    expr_field.as_ref(),
                    &coercion_type,
                    &peer_fields,
                    schema,
                )?;
                let low = cast_nested_comparison_value(
                    low,
                    low_field.as_ref(),
                    &coercion_type,
                    &peer_fields,
                    schema,
                )?;
                let high = cast_nested_comparison_value(
                    high,
                    high_field.as_ref(),
                    &coercion_type,
                    &peer_fields,
                    schema,
                )?;
                let expr = self.lower_implicit_casts(expr, schema)?;
                let low = self.lower_implicit_casts(low, schema)?;
                let high = self.lower_implicit_casts(high, schema)?;
                Ok(Transformed::yes(Expr::Between(Between::new(
                    Box::new(expr),
                    negated,
                    Box::new(low),
                    Box::new(high),
                ))))
            }
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                let (expr, expr_field) = unpack_encoded_expr(*expr, schema)?;
                let mut unpacked_list = Vec::with_capacity(list.len());
                let mut list_fields = Vec::with_capacity(list.len());
                for list_expr in list {
                    let (e, f) = unpack_encoded_expr(list_expr, schema)?;
                    unpacked_list.push(e);
                    list_fields.push(f);
                }
                let expr_data_type = expr_field.data_type();
                let result_type = list_fields.iter().try_fold(
                    expr_data_type.clone(),
                    |coerced_type, list_field| {
                        comparison_coercion(&coerced_type, list_field.data_type())
                    },
                );
                match result_type {
                    None => {
                        let is_date = |dt: &DataType| {
                            matches!(
                                unwrap_dictionary_and_ree(dt),
                                DataType::Date32 | DataType::Date64
                            )
                        };
                        let has_date_vs_time = (is_date(expr_data_type)
                            && list_fields.iter().any(|f| is_time_data_type(f.data_type())))
                            || (is_time_data_type(expr_data_type)
                                && list_fields.iter().any(|f| is_date(f.data_type())));
                        if has_date_vs_time {
                            plan_err!(
                                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] Can not find compatible types to compare {expr_data_type} with [{}]",
                                list_fields.iter().map(|f| f.data_type()).join(", ")
                            )
                        } else {
                            plan_err!(
                                "Can not find compatible types to compare {expr_data_type} with [{}]",
                                list_fields.iter().map(|f| f.data_type()).join(", ")
                            )
                        }
                    }
                    Some(coerced_type) => {
                        let peer_fields: Vec<FieldRef> = if is_time_data_type(&coerced_type) {
                            std::iter::once(Arc::clone(&expr_field))
                                .chain(list_fields.iter().cloned())
                                .filter(|f| is_time_data_type(f.data_type()))
                                .collect()
                        } else {
                            Vec::new()
                        };
                        let cast_expr = cast_nested_comparison_value(
                            expr,
                            expr_field.as_ref(),
                            &coerced_type,
                            &peer_fields,
                            schema,
                        )?;
                        let cast_expr = self.lower_implicit_casts(cast_expr, schema)?;
                        let cast_list_expr = unpacked_list
                            .into_iter()
                            .zip(&list_fields)
                            .map(|(list_expr, list_field)| {
                                let casted = cast_nested_comparison_value(
                                    list_expr,
                                    list_field.as_ref(),
                                    &coerced_type,
                                    &peer_fields,
                                    schema,
                                )?;
                                self.lower_implicit_casts(casted, schema)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        Ok(Transformed::yes(Expr::InList(InList::new(
                            Box::new(cast_expr),
                            cast_list_expr,
                            negated,
                        ))))
                    }
                }
            }
            Expr::Case(case) => {
                let mut branch_fields = Vec::with_capacity(
                    case.when_then_expr.len() + usize::from(case.else_expr.is_some()),
                );
                for (_, then_expr) in &case.when_then_expr {
                    branch_fields.push(then_expr.to_field(schema)?.1);
                }
                if let Some(else_expr) = &case.else_expr {
                    branch_fields.push(else_expr.to_field(schema)?.1);
                }
                let case = coerce_case_expression(case, schema)?;
                let expr = propagate_case_field_metadata(Expr::Case(case), &branch_fields, schema)?;
                let expr = self.lower_implicit_casts(expr, schema)?;
                Ok(Transformed::yes(expr))
            }
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                if func.inner().is::<SparkCast>() {
                    return Ok(Transformed::no(Expr::ScalarFunction(
                        ScalarFunction::new_udf(func, args),
                    )));
                }
                let args = unpack_scalar_function_args(func.name(), args, schema)?;
                let new_expr =
                    coerce_scalar_function_arguments_for_signature(args, schema, func.as_ref())?;
                let new_expr = new_expr
                    .into_iter()
                    .map(|arg| self.lower_implicit_casts(arg, schema))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Transformed::yes(Expr::ScalarFunction(
                    ScalarFunction::new_udf(func, new_expr),
                )))
            }
            Expr::AggregateFunction(expr::AggregateFunction {
                func,
                params:
                    AggregateFunctionParams {
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    },
            }) => {
                let preserve_flat_dict = func.name() == "first_value";
                let args = unpack_agg_or_window_args(args, preserve_flat_dict, schema)?;
                let new_expr = coerce_arguments_for_signature(args, schema, func.as_ref())?
                    .into_iter()
                    .map(|arg| self.lower_implicit_casts(arg, schema))
                    .collect::<Result<Vec<_>>>()?;

                let filter = filter
                    .map(|filter| {
                        let b = coerce_bool_filter_expr(*filter, schema)?;
                        self.lower_implicit_casts(b, schema)
                    })
                    .transpose()?
                    .map(Box::new);

                Ok(Transformed::yes(Expr::AggregateFunction(
                    expr::AggregateFunction::new_udf(
                        func,
                        new_expr,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    ),
                )))
            }
            Expr::WindowFunction(window_fun) => {
                let WindowFunction {
                    fun,
                    params:
                        expr::WindowFunctionParams {
                            args,
                            partition_by,
                            order_by,
                            window_frame,
                            filter,
                            null_treatment,
                            distinct,
                        },
                } = *window_fun;
                let window_frame = coerce_window_frame(window_frame, schema, &order_by)?;

                let preserve_flat_dict = match &fun {
                    expr::WindowFunctionDefinition::AggregateUDF(udf) => {
                        udf.name() == "first_value"
                    }
                    expr::WindowFunctionDefinition::WindowUDF(udf) => udf.name() == "first_value",
                };
                let args = unpack_agg_or_window_args(args, preserve_flat_dict, schema)?;
                let args = match &fun {
                    expr::WindowFunctionDefinition::AggregateUDF(udf) => {
                        coerce_arguments_for_signature(args, schema, udf.as_ref())?
                    }
                    expr::WindowFunctionDefinition::WindowUDF(udf) => {
                        coerce_arguments_for_signature(args, schema, udf.as_ref())?
                    }
                }
                .into_iter()
                .map(|arg| self.lower_implicit_casts(arg, schema))
                .collect::<Result<Vec<_>>>()?;

                let filter = filter
                    .map(|filter| {
                        let b = coerce_bool_filter_expr(*filter, schema)?;
                        self.lower_implicit_casts(b, schema)
                    })
                    .transpose()?
                    .map(Box::new);

                let new_expr = Expr::from(WindowFunction {
                    fun,
                    params: expr::WindowFunctionParams {
                        args,
                        partition_by,
                        order_by,
                        window_frame,
                        filter,
                        null_treatment,
                        distinct,
                    },
                });
                Ok(Transformed::yes(new_expr))
            }
            Expr::HigherOrderFunction(HigherOrderFunction { func, args }) => {
                let args = args
                    .into_iter()
                    .map(|arg| match arg {
                        Expr::Lambda(_) => Ok(arg),
                        value => {
                            let (unpacked, _) = unpack_encoded_expr(value, schema)?;
                            self.lower_implicit_casts(unpacked, schema)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;

                let current_fields = args
                    .iter()
                    .map(|arg| match arg {
                        Expr::Lambda(lambda) => {
                            Ok(ValueOrLambda::Lambda(lambda.body.to_field(schema)?.1))
                        }
                        _ => Ok(ValueOrLambda::Value(arg.to_field(schema)?.1)),
                    })
                    .collect::<Result<Vec<_>>>()?;

                let new_fields =
                    value_fields_with_higher_order_udf_and_lambdas(&current_fields, func.as_ref())?;

                let new_args = std::iter::zip(args, new_fields)
                    .map(|(arg, new_field)| match (&arg, new_field) {
                        (Expr::Lambda(_lambda), ValueOrLambda::Lambda(_)) => Ok(arg),
                        (Expr::Lambda(_lambda), ValueOrLambda::Value(_)) => internal_err!("value_fields_with_higher_order_udf returned a value for a lambda argument"),
                        (_, ValueOrLambda::Value(new_field)) => {
                            let (_, src_field) = arg.to_field(schema)?;
                            let casted = cast_expr_to_field(arg, src_field.as_ref(), new_field.as_ref());
                            self.lower_implicit_casts(casted, schema)
                        }
                        (_, ValueOrLambda::Lambda(_)) => internal_err!("value_fields_with_higher_order_udf returned a lambda for a value argument"),
                    })
                    .collect::<Result<_>>()?;

                Ok(Transformed::yes(Expr::HigherOrderFunction(
                    HigherOrderFunction::new(func, new_args),
                )))
            }
            Expr::Cast(Cast { expr: inner, field }) => {
                let (field, field_widened) = self.widen_nested_cast_field(&inner, field);
                if field.name() == "cast"
                    && let Expr::Cast(inner_cast) = inner.as_ref()
                    && inner_cast.field == field
                {
                    return Ok(Transformed::yes(*inner));
                }
                if let Some(cfg) = self.config {
                    let res = lower_cast_node(
                        inner,
                        field,
                        false,
                        schema,
                        cfg,
                        &mut self.tz_cache,
                        self.ansi_mode,
                    )?;
                    return Ok(Transformed::new_transformed(
                        res.data,
                        res.transformed || field_widened,
                    ));
                }
                let cast_expr = Expr::Cast(Cast::new_from_field(inner, field));
                Ok(Transformed::new_transformed(cast_expr, field_widened))
            }
            Expr::TryCast(TryCast { expr: inner, field }) => {
                let (field, field_widened) = self.widen_nested_cast_field(&inner, field);
                if let Some(cfg) = self.config {
                    let res = lower_cast_node(
                        inner,
                        field,
                        true,
                        schema,
                        cfg,
                        &mut self.tz_cache,
                        self.ansi_mode,
                    )?;
                    return Ok(Transformed::new_transformed(
                        res.data,
                        res.transformed || field_widened,
                    ));
                }
                let try_cast_expr = Expr::TryCast(TryCast::new_from_field(inner, field));
                Ok(Transformed::new_transformed(try_cast_expr, field_widened))
            }
            Expr::OuterReferenceColumn(field, col) => {
                if let Ok((_, ext_field)) = schema.qualified_field_from_column(&col)
                    && ext_field.as_ref() != field.as_ref()
                {
                    return Ok(Transformed::yes(Expr::OuterReferenceColumn(
                        Arc::clone(ext_field),
                        col,
                    )));
                }
                Ok(Transformed::no(Expr::OuterReferenceColumn(field, col)))
            }
            // TODO: remove the next line after `Expr::Wildcard` is removed
            #[expect(deprecated)]
            Expr::Alias(_)
            | Expr::Column(_)
            | Expr::ScalarVariable(_, _)
            | Expr::Literal(_, _)
            | Expr::IsNotNull(_)
            | Expr::IsNull(_)
            | Expr::Wildcard { .. }
            | Expr::GroupingSet(_)
            | Expr::Placeholder(_)
            | Expr::Lambda(_)
            | Expr::LambdaVariable(_) => Ok(Transformed::no(expr)),
        }
    }
}

fn widen_newly_nullable_field(target: &FieldRef, before: &FieldRef, after: &FieldRef) -> FieldRef {
    let newly_nullable = !before.is_nullable() && after.is_nullable();
    let new_nullable = target.is_nullable() || newly_nullable;
    let new_dt =
        widen_newly_nullable_nested_type(target.data_type(), before.data_type(), after.data_type());
    if new_nullable == target.is_nullable() && &new_dt == target.data_type() {
        Arc::clone(target)
    } else {
        Arc::new(
            target
                .as_ref()
                .clone()
                .with_data_type(new_dt)
                .with_nullable(new_nullable),
        )
    }
}

fn widen_newly_nullable_nested_type(
    target: &DataType,
    before_src: &DataType,
    after_src: &DataType,
) -> DataType {
    match (target, before_src, after_src) {
        (DataType::Struct(tf), DataType::Struct(bf), DataType::Struct(af))
            if tf.len() == bf.len() && bf.len() == af.len() =>
        {
            DataType::Struct(
                tf.iter()
                    .zip(bf.iter().zip(af.iter()))
                    .map(|(t, (b, a))| widen_newly_nullable_field(t, b, a))
                    .collect(),
            )
        }
        (
            DataType::List(tf)
            | DataType::LargeList(tf)
            | DataType::FixedSizeList(tf, _)
            | DataType::ListView(tf)
            | DataType::LargeListView(tf),
            DataType::List(bf)
            | DataType::LargeList(bf)
            | DataType::FixedSizeList(bf, _)
            | DataType::ListView(bf)
            | DataType::LargeListView(bf),
            DataType::List(af)
            | DataType::LargeList(af)
            | DataType::FixedSizeList(af, _)
            | DataType::ListView(af)
            | DataType::LargeListView(af),
        ) => {
            let widened = widen_newly_nullable_field(tf, bf, af);
            match target {
                DataType::List(_) => DataType::List(widened),
                DataType::LargeList(_) => DataType::LargeList(widened),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(widened, *size),
                DataType::ListView(_) => DataType::ListView(widened),
                DataType::LargeListView(_) => DataType::LargeListView(widened),
                _ => target.clone(),
            }
        }
        (DataType::Map(te, sorted), DataType::Map(be, _), DataType::Map(ae, _)) => {
            if let (DataType::Struct(tkv), DataType::Struct(bkv), DataType::Struct(akv)) =
                (te.data_type(), be.data_type(), ae.data_type())
                && let ([tk, tv], [bk, bv], [ak, av]) = (&**tkv, &**bkv, &**akv)
            {
                let new_key_dt = widen_newly_nullable_nested_type(
                    tk.data_type(),
                    bk.data_type(),
                    ak.data_type(),
                );
                let new_key = if &new_key_dt == tk.data_type() {
                    Arc::clone(tk)
                } else {
                    Arc::new(tk.as_ref().clone().with_data_type(new_key_dt))
                };
                let new_val = widen_newly_nullable_field(tv, bv, av);
                if Arc::ptr_eq(&new_key, tk) && Arc::ptr_eq(&new_val, tv) {
                    target.clone()
                } else {
                    DataType::Map(
                        Arc::new(
                            te.as_ref()
                                .clone()
                                .with_data_type(DataType::Struct(vec![new_key, new_val].into())),
                        ),
                        *sorted,
                    )
                }
            } else {
                target.clone()
            }
        }
        (
            DataType::RunEndEncoded(tr, tv),
            DataType::RunEndEncoded(_, bv),
            DataType::RunEndEncoded(_, av),
        ) => DataType::RunEndEncoded(Arc::clone(tr), widen_newly_nullable_field(tv, bv, av)),
        (DataType::Union(tf, mode), DataType::Union(bf, _), DataType::Union(af, _)) => {
            let new_fields = tf
                .iter()
                .map(|(id, t)| {
                    let b = bf.iter().find(|(bid, _)| *bid == id).map(|(_, f)| f);
                    let a = af.iter().find(|(aid, _)| *aid == id).map(|(_, f)| f);
                    let merged = match (b, a) {
                        (Some(b), Some(a)) => widen_newly_nullable_field(t, b, a),
                        _ => Arc::clone(t),
                    };
                    (id, merged)
                })
                .collect();
            DataType::Union(new_fields, *mode)
        }
        _ => target.clone(),
    }
}

fn refresh_outer_refs(outer_refs: Vec<Expr>, schema: &DFSchema) -> Vec<Expr> {
    outer_refs
        .into_iter()
        .map(|e| match e {
            Expr::OuterReferenceColumn(field, col) => {
                if let Ok((_, ext_field)) = schema.qualified_field_from_column(&col)
                    && ext_field.as_ref() != field.as_ref()
                {
                    Expr::OuterReferenceColumn(Arc::clone(ext_field), col)
                } else {
                    Expr::OuterReferenceColumn(field, col)
                }
            }
            other => other,
        })
        .collect()
}

fn cast_expr_to_type_preserving_metadata(
    expr: Expr,
    source_field: &Field,
    target_type: &DataType,
    schema: &dyn datafusion_common::ExprSchema,
) -> Result<Expr> {
    if source_field.data_type() == target_type {
        return Ok(expr);
    }
    if let Some(field) = time_cast_target_field(source_field, target_type)? {
        return Ok(Expr::Cast(Cast::new_from_field(Box::new(expr), field)));
    }
    if !source_field.metadata().is_empty()
        || matches!(source_field.data_type(), DataType::RunEndEncoded(_, _))
    {
        let target_field = Field::new("cast", target_type.clone(), source_field.is_nullable());
        let coerced = coerced_type_field(&target_field, &[source_field])?;
        if !coerced.metadata().is_empty() {
            let preserved = target_field.with_metadata(coerced.metadata().clone());
            return Ok(cast_with_type_metadata(expr, &preserved));
        }
    }
    expr.cast_to(target_type, schema)
}

fn unpack_scalar_function_args(
    func_name: &str,
    args: Vec<Expr>,
    schema: &DFSchema,
) -> Result<Vec<Expr>> {
    if func_name == "coalesce" {
        let fields = args
            .iter()
            .map(|a| a.to_field(schema).map(|(_, f)| f))
            .collect::<Result<Vec<_>>>()?;
        let mut non_null_types = fields
            .iter()
            .map(|f| f.data_type())
            .filter(|dt| !dt.is_null());
        if let Some(first) = non_null_types.next()
            && is_simple_flat_dictionary(first)
            && non_null_types.all(|dt| dt == first)
        {
            return Ok(args);
        }
        return unpack_agg_or_window_args(args, false, schema);
    }
    let preserve_flat_dict = matches!(
        func_name,
        "spark_murmur3_hash" | "hash" | "spark_xxhash64" | "xxhash64"
    );
    unpack_agg_or_window_args(args, preserve_flat_dict, schema)
}

fn unpack_agg_or_window_args(
    args: Vec<Expr>,
    preserve_flat_dict: bool,
    schema: &DFSchema,
) -> Result<Vec<Expr>> {
    if preserve_flat_dict {
        args.into_iter()
            .map(|arg| {
                let (_, field) = arg.to_field(schema)?;
                if is_simple_flat_dictionary(field.data_type()) {
                    Ok(arg)
                } else {
                    Ok(unpack_encoded_expr(arg, schema)?.0)
                }
            })
            .collect()
    } else {
        args.into_iter()
            .map(|arg| Ok(unpack_encoded_expr(arg, schema)?.0))
            .collect()
    }
}

pub fn propagate_case_field_metadata(
    case_expr: Expr,
    branch_fields: &[FieldRef],
    schema: &DFSchema,
) -> Result<Expr> {
    if !branch_fields.iter().any(|f| field_has_type_metadata(f)) {
        return Ok(case_expr);
    }
    let (_, out_field) = case_expr.to_field(schema)?;
    let branch_refs: Vec<&Field> = branch_fields.iter().map(AsRef::as_ref).collect();
    let expected = coerced_type_field(out_field.as_ref(), &branch_refs)?;
    if !fields_have_same_logical_type(out_field.as_ref(), &expected) {
        Ok(cast_expr_to_field(case_expr, out_field.as_ref(), &expected))
    } else {
        Ok(case_expr)
    }
}

/// Transform a schema to use non-view types for Utf8View and BinaryView
fn transform_schema_to_nonview(dfschema: &DFSchemaRef) -> Option<Result<DFSchema>> {
    let metadata = dfschema.as_arrow().metadata.clone();
    let mut transformed = false;

    let (qualifiers, transformed_fields): (Vec<Option<TableReference>>, Vec<Arc<Field>>) = dfschema
        .iter()
        .map(|(qualifier, field)| match field.data_type() {
            DataType::Utf8View => {
                transformed = true;
                (
                    qualifier.cloned() as Option<TableReference>,
                    Arc::new(Field::new(
                        field.name(),
                        DataType::LargeUtf8,
                        field.is_nullable(),
                    )),
                )
            }
            DataType::BinaryView => {
                transformed = true;
                (
                    qualifier.cloned() as Option<TableReference>,
                    Arc::new(Field::new(
                        field.name(),
                        DataType::LargeBinary,
                        field.is_nullable(),
                    )),
                )
            }
            _ => (
                qualifier.cloned() as Option<TableReference>,
                Arc::clone(field),
            ),
        })
        .unzip();

    if !transformed {
        return None;
    }

    let schema = Schema::new_with_metadata(transformed_fields, metadata);
    Some(DFSchema::from_field_specific_qualified_schema(
        qualifiers,
        &Arc::new(schema),
    ))
}

/// Casts the given `value` to `target_type`. Note that this function
/// only considers `Null` or `Utf8` values.
fn coerce_scalar(target_type: &DataType, value: &ScalarValue) -> Result<ScalarValue> {
    match value {
        // Coerce Utf8 values:
        ScalarValue::Utf8(Some(val)) => ScalarValue::try_from_string(val.clone(), target_type),
        s => {
            if s.is_null() {
                // Coerce `Null` values:
                ScalarValue::try_from(target_type)
            } else {
                // Values except `Utf8`/`Null` variants already have the right type
                // (casted before) since we convert `sqlparser` outputs to `Utf8`
                // for all possible cases. Therefore, we return a clone here.
                Ok(s.clone())
            }
        }
    }
}

/// This function coerces `value` to `target_type` in a range-aware fashion.
/// If the coercion is successful, we return an `Ok` value with the result.
/// If the coercion fails because `target_type` is not wide enough (i.e. we
/// can not coerce to `target_type`, but we can to a wider type in the same
/// family), we return a `Null` value of this type to signal this situation.
/// Downstream code uses this signal to treat these values as *unbounded*.
fn coerce_scalar_range_aware(target_type: &DataType, value: &ScalarValue) -> Result<ScalarValue> {
    coerce_scalar(target_type, value).or_else(|err| {
        // If type coercion fails, check if the largest type in family works:
        if let Some(largest_type) = get_widest_type_in_family(target_type) {
            coerce_scalar(largest_type, value).map_or_else(
                |_| exec_err!("Cannot cast {value} to {target_type}"),
                |_| ScalarValue::try_from(target_type),
            )
        } else {
            Err(err)
        }
    })
}

/// This function returns the widest type in the family of `given_type`.
/// If the given type is already the widest type, it returns `None`.
/// For example, if `given_type` is `Int8`, it returns `Int64`.
fn get_widest_type_in_family(given_type: &DataType) -> Option<&DataType> {
    match given_type {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => Some(&DataType::UInt64),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Some(&DataType::Int64),
        DataType::Float16 | DataType::Float32 => Some(&DataType::Float64),
        _ => None,
    }
}

/// Coerces the given (window frame) `bound` to `target_type`.
fn coerce_frame_bound(target_type: &DataType, bound: WindowFrameBound) -> Result<WindowFrameBound> {
    match bound {
        WindowFrameBound::Preceding(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Preceding)
        }
        WindowFrameBound::CurrentRow => Ok(WindowFrameBound::CurrentRow),
        WindowFrameBound::Following(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Following)
        }
    }
}

/// The type that RANGE frame offsets are coerced to for an ORDER BY column of
/// `col_type`, or `None` if there is no offset type to coerce to (the column
/// type has no arithmetic). `None` does not mean the type is unusable in a
/// RANGE frame: a free frame has no offsets.
fn extract_window_frame_target_type(col_type: &DataType) -> Option<DataType> {
    if col_type.is_numeric()
        || col_type.is_string()
        || col_type.is_binary()
        || col_type.is_null()
        || matches!(
            col_type,
            DataType::List(_)
                | DataType::LargeList(_)
                | DataType::FixedSizeList(_, _)
                | DataType::Boolean
                | DataType::Time32(_)
                | DataType::Time64(_)
        )
    {
        Some(col_type.clone())
    } else if is_datetime(col_type) {
        Some(DataType::Interval(IntervalUnit::MonthDayNano))
    } else if let DataType::Dictionary(_, value_type) = col_type {
        extract_window_frame_target_type(value_type)
    } else if let DataType::RunEndEncoded(_, value_type) = col_type {
        extract_window_frame_target_type(value_type.data_type())
    } else {
        None
    }
}

// Coerces the given `window_frame` to use appropriate natural types.
// For example, ROWS and GROUPS frames use `UInt64` during calculations.
fn coerce_window_frame(
    window_frame: WindowFrame,
    schema: &DFSchema,
    expressions: &[Sort],
) -> Result<WindowFrame> {
    let mut window_frame = window_frame;
    let target_type = match window_frame.units {
        WindowFrameUnits::Range => {
            let current_types = expressions
                .first()
                .map(|s| s.expr.get_type(schema))
                .transpose()?;
            if let Some(col_type) = current_types {
                let target_type = match extract_window_frame_target_type(&col_type) {
                    Some(target_type) => target_type,
                    // A free range frame has no offsets to coerce, and its peers
                    // only need the ORDER BY keys to be comparable.
                    None if window_frame.free_range() => return Ok(window_frame),
                    None => {
                        return plan_err!(
                            "RANGE window frames are not supported for ORDER BY type {col_type}"
                        );
                    }
                };
                // A finite offset bound (e.g. `5 PRECEDING`) is computed as
                // `current_value ± offset`, so it is only meaningful for target
                // types that support arithmetic. Other orderable target types can
                // still use free range frames, whose bounds require comparison only.
                let supports_offset_arithmetic =
                    target_type.is_numeric() || is_interval(&target_type);
                if !supports_offset_arithmetic && !window_frame.free_range() {
                    return plan_err!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for ORDER BY type {target_type}"
                    );
                }
                target_type
            } else {
                return internal_err!("ORDER BY column cannot be empty");
            }
        }
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => DataType::UInt64,
    };
    window_frame.start_bound = coerce_frame_bound(&target_type, window_frame.start_bound)?;
    window_frame.end_bound = coerce_frame_bound(&target_type, window_frame.end_bound)?;
    Ok(window_frame)
}

// Support the `IsTrue` `IsNotTrue` `IsFalse` `IsNotFalse` type coercion.
// The above op will be rewrite to the binary op when creating the physical op.
fn get_casted_expr_for_bool_op(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    let (expr, left_field) = unpack_encoded_expr(expr, schema)?;
    BinaryTypeCoercer::new(
        left_field.data_type(),
        &Operator::IsDistinctFrom,
        &DataType::Boolean,
    )
    .get_input_types()?;
    expr.cast_to(&DataType::Boolean, schema)
}

/// Returns `expressions` coerced to types compatible with
/// `signature`, if possible.
///
/// See the module level documentation for more detail on coercion.
fn coerce_arguments_for_signature<F: UDFCoercionExt>(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &F,
) -> Result<Vec<Expr>> {
    let current_fields = expressions
        .iter()
        .map(|e| e.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;
    let coerced_types = fields_with_udf(&current_fields, func)?
        .into_iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();

    expressions
        .into_iter()
        .zip(&current_fields)
        .zip(coerced_types)
        .map(|((expr, current_field), data_type)| {
            cast_expr_to_type_preserving_metadata(expr, current_field.as_ref(), &data_type, schema)
        })
        .collect()
}

fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match unwrap_dictionary_and_ree(data_type) {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

fn find_array_arg_kinds(sig: &TypeSignature, arity: usize) -> Option<&[ArrayFunctionArgument]> {
    match sig {
        TypeSignature::ArraySignature(ArrayFunctionSignature::Array { arguments, .. })
            if arguments.len() == arity =>
        {
            Some(arguments)
        }
        TypeSignature::OneOf(sigs) => sigs.iter().find_map(|sub| find_array_arg_kinds(sub, arity)),
        _ => None,
    }
}

fn replace_list_element_field(list_dt: &DataType, elem: FieldRef) -> Option<DataType> {
    match list_dt {
        DataType::List(_) => Some(DataType::List(elem)),
        DataType::LargeList(_) => Some(DataType::LargeList(elem)),
        DataType::FixedSizeList(_, n) => Some(DataType::FixedSizeList(elem, *n)),
        DataType::ListView(_) => Some(DataType::ListView(elem)),
        DataType::LargeListView(_) => Some(DataType::LargeListView(elem)),
        _ => None,
    }
}

fn unify_array_signature_time_args(
    sig: &TypeSignature,
    expressions: Vec<Expr>,
    current_fields: Vec<FieldRef>,
) -> Result<(Vec<Expr>, Vec<FieldRef>)> {
    let Some(kinds) = find_array_arg_kinds(sig, expressions.len()) else {
        return Ok((expressions, current_fields));
    };
    let mut time_elems: Vec<FieldRef> = Vec::new();
    for (field, kind) in current_fields.iter().zip(kinds) {
        let elem = match kind {
            ArrayFunctionArgument::Array => {
                if field.data_type().is_null() {
                    continue;
                }
                let Some(ef) = list_element_field(field.data_type()) else {
                    return Ok((expressions, current_fields));
                };
                Arc::clone(ef)
            }
            ArrayFunctionArgument::Element => Arc::clone(field),
            ArrayFunctionArgument::Index | ArrayFunctionArgument::String => continue,
        };
        if elem.data_type().is_null() {
            continue;
        }
        if !is_time_data_type(elem.data_type()) {
            return Ok((expressions, current_fields));
        }
        time_elems.push(elem);
    }
    if time_elems.len() < 2 {
        return Ok((expressions, current_fields));
    }
    let Some((first_elem, rest_elems)) = time_elems.split_first() else {
        return Ok((expressions, current_fields));
    };
    let mut common_dt = unwrap_dictionary_and_ree(first_elem.data_type()).clone();
    for ef in rest_elems {
        let Some(next) = comparison_coercion(&common_dt, unwrap_dictionary_and_ree(ef.data_type()))
        else {
            return Ok((expressions, current_fields));
        };
        common_dt = next;
    }
    let elem_refs: Vec<&Field> = time_elems.iter().map(AsRef::as_ref).collect();
    let unified_elem = coerced_type_field(&Field::new("item", common_dt, true), &elem_refs)?;
    let mut out_exprs = Vec::with_capacity(expressions.len());
    let mut out_fields = Vec::with_capacity(current_fields.len());
    for ((expr, field), kind) in expressions.into_iter().zip(current_fields).zip(kinds) {
        match kind {
            ArrayFunctionArgument::Array => {
                let raw_dt = unwrap_dictionary_and_ree(field.data_type());
                if let Some(src_elem) = list_element_field(raw_dt)
                    && !fields_have_same_logical_type(src_elem, &unified_elem)
                    && let Some(target_list_dt) = replace_list_element_field(
                        raw_dt,
                        Arc::new(
                            unified_elem
                                .clone()
                                .with_name(src_elem.name())
                                .with_nullable(
                                    src_elem.is_nullable() || unified_elem.is_nullable(),
                                ),
                        ),
                    )
                {
                    let target_field =
                        Field::new(field.name(), target_list_dt, field.is_nullable());
                    out_exprs.push(cast_expr_to_field(expr, field.as_ref(), &target_field));
                    out_fields.push(Arc::new(target_field));
                    continue;
                }
            }
            ArrayFunctionArgument::Element => {
                if !fields_have_same_logical_type(field.as_ref(), &unified_elem) {
                    let target_field = unified_elem
                        .clone()
                        .with_name(field.name())
                        .with_nullable(field.is_nullable());
                    out_exprs.push(cast_expr_to_field(expr, field.as_ref(), &target_field));
                    out_fields.push(Arc::new(target_field));
                    continue;
                }
            }
            ArrayFunctionArgument::Index | ArrayFunctionArgument::String => {}
        }
        out_exprs.push(expr);
        out_fields.push(field);
    }
    Ok((out_exprs, out_fields))
}

/// Coerces scalar function arguments while materializing successful implicit
/// casts of literals. This preserves the literal for subsequent calls to
/// `return_field_from_args` without treating user-written `Cast` or `TryCast`
/// expressions as scalar arguments.
fn coerce_scalar_function_arguments_for_signature<F: UDFCoercionExt>(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &F,
) -> Result<Vec<Expr>> {
    let current_fields = expressions
        .iter()
        .map(|e| e.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;
    let (expressions, current_fields) = unify_array_signature_time_args(
        &func.signature().type_signature,
        expressions,
        current_fields,
    )?;
    let coerced_types = fields_with_udf(&current_fields, func)?
        .into_iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    let time_source_peers: Vec<(FieldRef, &DataType)> = current_fields
        .iter()
        .zip(&coerced_types)
        .filter_map(|(src, tgt)| {
            if is_time_data_type(src.data_type()) {
                Some((Arc::clone(src), unwrap_dictionary_and_ree(tgt)))
            } else if let (Some(src_elem), Some(tgt_elem)) =
                (list_element_field(src.data_type()), list_element_field(tgt))
                && is_time_data_type(src_elem.data_type())
            {
                Some((
                    Arc::clone(src_elem),
                    unwrap_dictionary_and_ree(tgt_elem.data_type()),
                ))
            } else {
                None
            }
        })
        .collect();

    expressions
        .into_iter()
        .zip(&current_fields)
        .zip(&coerced_types)
        .map(|((expr, current_field), data_type)| {
            let mut peer_fields: Vec<FieldRef> = Vec::new();
            if !time_source_peers.is_empty()
                && !is_time_data_type(current_field.data_type())
                && is_time_data_type(data_type)
            {
                let target_leaf = unwrap_dictionary_and_ree(data_type);
                peer_fields = time_source_peers
                    .iter()
                    .filter(|&(_, peer_tgt)| *peer_tgt == target_leaf)
                    .map(|(src, _)| Arc::clone(src))
                    .collect();
            }
            coerce_scalar_function_argument(
                expr,
                current_field.as_ref(),
                data_type,
                &peer_fields,
                schema,
            )
        })
        .collect()
}

fn unwrap_encoded_scalar(mut value: ScalarValue) -> ScalarValue {
    loop {
        match value {
            ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
                value = *inner;
            }
            other => return other,
        }
    }
}

fn is_time_data_type(dt: &DataType) -> bool {
    matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Time32(_) | DataType::Time64(_)
    )
}

fn time_cast_target_field(
    source_field: &Field,
    target_type: &DataType,
) -> Result<Option<FieldRef>> {
    if source_field.data_type() != target_type
        && is_time_data_type(source_field.data_type())
        && is_time_data_type(target_type)
    {
        let coerced = coerced_type_field(
            &Field::new("cast", target_type.clone(), source_field.is_nullable()),
            &[source_field],
        )?;
        if coerced
            .metadata()
            .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
        {
            return Ok(Some(Arc::new(coerced)));
        }
    }
    Ok(None)
}

pub fn cast_with_coerced_time_precision(
    expr: Expr,
    target_type: &DataType,
    peer_fields: &[FieldRef],
    schema: &dyn datafusion_common::ExprSchema,
) -> Result<Expr> {
    let (_, source_field) = expr.to_field(schema)?;
    cast_with_coerced_time_precision_from_field(
        expr,
        source_field.as_ref(),
        target_type,
        peer_fields,
        schema,
    )
}

fn cast_with_coerced_time_precision_from_field(
    expr: Expr,
    source_field: &Field,
    target_type: &DataType,
    peer_fields: &[FieldRef],
    schema: &dyn datafusion_common::ExprSchema,
) -> Result<Expr> {
    if let Some(field) = time_cast_target_field(source_field, target_type)? {
        return Ok(Expr::Cast(Cast::new_from_field(Box::new(expr), field)));
    }
    if source_field.data_type() != target_type
        && !is_time_data_type(source_field.data_type())
        && is_time_data_type(target_type)
    {
        let time_peers: Vec<&Field> = peer_fields
            .iter()
            .filter(|peer| is_time_data_type(peer.data_type()))
            .map(AsRef::as_ref)
            .collect();
        if !time_peers.is_empty() {
            let coerced = coerced_type_field(
                &Field::new("cast", target_type.clone(), source_field.is_nullable()),
                &time_peers,
            )?;
            if coerced
                .metadata()
                .contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
            {
                return Ok(Expr::Cast(Cast::new_from_field(
                    Box::new(expr),
                    Arc::new(coerced),
                )));
            }
        }
    }
    cast_expr_to_type_preserving_metadata(expr, source_field, target_type, schema)
}

fn coerce_scalar_function_argument(
    expr: Expr,
    current_field: &Field,
    data_type: &DataType,
    peer_fields: &[FieldRef],
    schema: &DFSchema,
) -> Result<Expr> {
    if matches!(&expr, Expr::Cast(_) | Expr::TryCast(_)) && expr.get_type(schema)? == *data_type {
        return Ok(expr);
    }

    let Expr::Literal(value, metadata) = expr else {
        return cast_with_coerced_time_precision_from_field(
            expr,
            current_field,
            data_type,
            peer_fields,
            schema,
        );
    };

    let source_type = value.data_type();
    if source_type != *data_type {
        if matches!(
            source_type,
            DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
        ) && unwrap_dictionary_and_ree(&source_type) == data_type
        {
            return Ok(Expr::Literal(unwrap_encoded_scalar(value), metadata));
        }
        if !contains_temporal_or_interval_type(&source_type)
            && !contains_temporal_or_interval_type(data_type)
            && let Ok(value) = value.cast_to(data_type)
        {
            return Ok(Expr::Literal(value, metadata));
        }
    }

    cast_with_coerced_time_precision_from_field(
        Expr::Literal(value, metadata),
        current_field,
        data_type,
        peer_fields,
        schema,
    )
}

fn coerce_case_expression(case: Case, schema: &DFSchema) -> Result<Case> {
    let (case_expr_unpacked, case_field) = match case.expr {
        Some(expr) => {
            let (e, f) = unpack_encoded_expr(*expr, schema)?;
            (Some(e), Some(f))
        }
        None => (None, None),
    };
    let mut when_unpacked = Vec::with_capacity(case.when_then_expr.len());
    let mut then_unpacked = Vec::with_capacity(case.when_then_expr.len());
    let mut when_fields = case_field
        .as_ref()
        .map(|_| Vec::with_capacity(case.when_then_expr.len()));
    let mut then_fields = Vec::with_capacity(case.when_then_expr.len());
    for (when, then) in case.when_then_expr {
        let (w, wf) = unpack_encoded_expr(*when, schema)?;
        let (t, tf) = unpack_encoded_expr(*then, schema)?;
        when_unpacked.push(w);
        then_unpacked.push(t);
        if let Some(wfs) = &mut when_fields {
            wfs.push(wf);
        }
        then_fields.push(tf);
    }
    let (else_unpacked, else_field) = match case.else_expr {
        Some(expr) => {
            let (e, f) = unpack_encoded_expr(*expr, schema)?;
            (Some(e), Some(f))
        }
        None => (None, None),
    };

    let then_types: Vec<DataType> = then_fields
        .iter()
        .map(|field| field.data_type().clone())
        .collect();
    let else_type = else_field.as_ref().map(|field| field.data_type().clone());

    // find common coercible types
    let case_when_coerce_type = case_field
        .as_ref()
        .zip(when_fields.as_ref())
        .map(|(case_field, when_fields)| {
            let case_type = case_field.data_type();
            let coerced_type =
                when_fields
                    .iter()
                    .try_fold(case_type.clone(), |coerced_type, when_field| {
                        comparison_coercion(&coerced_type, when_field.data_type())
                    });
            coerced_type.ok_or_else(|| {
                plan_datafusion_err!(
                    "Failed to coerce case ({case_type}) and when ({}) \
                     to common types in CASE WHEN expression",
                    when_fields.iter().map(|f| f.data_type()).join(", ")
                )
            })
        })
        .transpose()?;
    let then_else_coerce_type =
        case_result_type(&then_types, else_type.as_ref()).ok_or_else(|| {
            if let Some(else_type) = &else_type {
                plan_datafusion_err!(
                    "Failed to coerce then ({}) and else ({else_type}) \
                         to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            } else {
                plan_datafusion_err!(
                    "Failed to coerce then ({}) and else (None) \
                         to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            }
        })?;

    let case_when_time_peers: Vec<FieldRef> = if case_when_coerce_type
        .as_ref()
        .is_some_and(is_time_data_type)
    {
        case_field
            .iter()
            .chain(when_fields.iter().flatten())
            .filter(|f| is_time_data_type(f.data_type()))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };
    let then_else_time_peers: Vec<FieldRef> = if is_time_data_type(&then_else_coerce_type) {
        then_fields
            .iter()
            .chain(else_field.iter())
            .filter(|f| is_time_data_type(f.data_type()))
            .cloned()
            .collect()
    } else {
        Vec::new()
    };

    // do cast if found common coercible types
    let case_expr = case_expr_unpacked
        .zip(case_field.as_ref())
        .zip(case_when_coerce_type.as_ref())
        .map(|((case_expr, case_field), coercible_type)| {
            cast_with_coerced_time_precision_from_field(
                case_expr,
                case_field.as_ref(),
                coercible_type,
                &case_when_time_peers,
                schema,
            )
        })
        .transpose()?
        .map(Box::new);
    let when_then = when_unpacked
        .into_iter()
        .zip(then_unpacked)
        .enumerate()
        .zip(&then_fields)
        .map(|((idx, (when, then)), then_field)| {
            let when_type = case_when_coerce_type.as_ref().unwrap_or(&DataType::Boolean);
            let when_result = match when_fields.as_ref().and_then(|fields| fields.get(idx)) {
                Some(when_field) => cast_with_coerced_time_precision_from_field(
                    when,
                    when_field.as_ref(),
                    when_type,
                    &case_when_time_peers,
                    schema,
                ),
                None => when.cast_to(when_type, schema),
            };
            let when = when_result.map_err(|e| {
                DataFusionError::Context(
                    format!(
                        "WHEN expressions in CASE couldn't be \
                         converted to common type ({when_type})"
                    ),
                    Box::new(e),
                )
            })?;
            let then = cast_case_result_value(
                then,
                then_field.as_ref(),
                &then_else_coerce_type,
                &then_else_time_peers,
                schema,
            )?;
            Ok((Box::new(when), Box::new(then)))
        })
        .collect::<Result<Vec<_>>>()?;
    let else_expr = else_unpacked
        .zip(else_field.as_ref())
        .map(|(expr, else_field)| {
            cast_case_result_value(
                expr,
                else_field.as_ref(),
                &then_else_coerce_type,
                &then_else_time_peers,
                schema,
            )
        })
        .transpose()?
        .map(Box::new);

    Ok(Case::new(case_expr, when_then, else_expr))
}

// The functions below are specific to Sail. They are shared by `coerce_case_expression` and the
// plan resolver.

/// Returns the common type of the result values of a CASE expression, given the types of its THEN
/// values and the type of its ELSE value if there is one.
///
/// The plan resolver casts the values of a CASE expression to this type when the expression is
/// resolved (see `coerce_conditional_values` in `sail-plan`), so that the resolved expression has
/// this type, which DataFusion would otherwise type by its first non-null value.
// TODO: Unlike Spark, the common type keeps the scale of DECIMAL values that exceed the maximum
//  precision instead of their integral digits, and it is DECIMAL rather than DOUBLE for FLOAT or
//  DOUBLE with DECIMAL values. The type coercion of `coalesce` and UNION shares this.
pub fn case_result_type(then_types: &[DataType], else_type: Option<&DataType>) -> Option<DataType> {
    let (first_type, other_types) = match else_type {
        Some(else_type) => (else_type, then_types),
        None => then_types.split_first()?,
    };
    let common_type = other_types
        .iter()
        .try_fold(first_type.clone(), |common_type, data_type| {
            type_union_coercion(&common_type, data_type)
        })?;
    let sources = then_types.iter().chain(else_type).collect::<Vec<_>>();
    coerce_nested_type(common_type, &sources).ok()
}

/// Casts a result value of a CASE expression from its type to the common type of the values.
///
/// A value of a nested type is cast even if it already has the common type. Constant folding can
/// make nested fields of the value non-nullable later (e.g. `array(named_struct('a', 1))`), but
/// CASE evaluation requires every value to have exactly the type of the expression.
pub fn cast_case_result_value(
    value: Expr,
    source_field: &Field,
    common_type: &DataType,
    peer_fields: &[FieldRef],
    schema: &DFSchema,
) -> Result<Expr> {
    let data_type = source_field.data_type();
    if data_type == common_type {
        Ok(cast_nested_value(value, source_field))
    } else {
        cast_with_coerced_time_precision_from_field(
            value,
            source_field,
            common_type,
            peer_fields,
            schema,
        )
    }
}

fn is_cast_or_cast_udf(expr: &Expr) -> bool {
    matches!(expr, Expr::Cast(_) | Expr::TryCast(_))
        || matches!(
            expr,
            Expr::ScalarFunction(func)
                if func.args.len() == 1 && func.func.inner().is::<SparkCast>()
        )
}

fn has_top_level_type_metadata(field: &Field) -> bool {
    !field.metadata().is_empty()
        && TYPE_METADATA_KEYS
            .iter()
            .any(|&key| field.metadata().contains_key(key))
}

/// Casts a value of a nested type to `target_field` explicitly (preserving any top-level
/// logical type metadata such as Variant), unless it is a cast already.
pub fn cast_nested_value(value: Expr, target_field: &Field) -> Expr {
    if target_field.data_type().is_nested() && !is_cast_or_cast_udf(&value) {
        if has_top_level_type_metadata(target_field) {
            cast_with_type_metadata(value, target_field)
        } else {
            Expr::Cast(Cast::new(Box::new(value), target_field.data_type().clone()))
        }
    } else {
        value
    }
}

/// Pins a nested comparison operand to `target_type` so constant folding
/// (`SimplifyExpressions`) cannot narrow nested field nullability after type
/// coercion. Leaves casts (including lowered Sail cast UDFs), column
/// references, and literals untouched.
pub fn pin_nested_comparison_value(
    value: Expr,
    data_type: &DataType,
    target_type: &DataType,
) -> Expr {
    if data_type == target_type {
        let skip = is_cast_or_cast_udf(&value)
            || matches!(
                value,
                Expr::Column(_) | Expr::OuterReferenceColumn(_, _) | Expr::Literal(_, _)
            );
        if target_type.is_nested() && !skip {
            Expr::Cast(Cast::new(Box::new(value), target_type.clone()))
        } else {
            value
        }
    } else {
        Expr::Cast(Cast::new(Box::new(value), target_type.clone()))
    }
}

fn cast_nested_comparison_value(
    value: Expr,
    source_field: &Field,
    target_type: &DataType,
    peer_fields: &[FieldRef],
    schema: &DFSchema,
) -> Result<Expr> {
    let data_type = source_field.data_type();
    if data_type == target_type {
        Ok(pin_nested_comparison_value(value, data_type, target_type))
    } else {
        cast_with_coerced_time_precision_from_field(
            value,
            source_field,
            target_type,
            peer_fields,
            schema,
        )
    }
}

/// Get a common schema that is compatible with all inputs of UNION.
///
/// This method presumes that the wildcard expansion is unneeded, or has already
/// been applied.
///
/// ## Schema and Field Handling in Union Coercion
///
/// **Processing order**: The function starts with the base schema (first input) and then
/// processes remaining inputs sequentially, with later inputs taking precedence in merging.
///
/// **Schema-level metadata merging**: Later schemas take precedence for duplicate keys.
///
/// **Field-level metadata merging**: Later fields take precedence for duplicate metadata keys.
///
/// **Type coercion precedence**: The coerced type is determined by iteratively applying
/// `type_union_coercion()` between the accumulated type and each new input's type. The
/// result depends on type coercion rules, not input order.
///
/// **Nullability merging**: Nullability is accumulated using logical OR (`||`).
/// Once any input field is nullable, the result field becomes nullable permanently.
/// Later inputs can make a field nullable but cannot make it non-nullable.
///
/// **Field precedence**: Field names come from the first (base) schema, but the field properties
/// (nullability and field-level metadata) have later schemas taking precedence.
///
/// **Example**:
/// ```sql
/// SELECT a, b FROM table1  -- a: Int32, metadata {"source": "t1"}, nullable=false
/// UNION
/// SELECT a, b FROM table2  -- a: Int64, metadata {"source": "t2"}, nullable=true
/// UNION
/// SELECT a, b FROM table3  -- a: Int32, metadata {"encoding": "utf8"}, nullable=false
/// -- Result:
/// -- a: Int64 (from type coercion), nullable=true (from table2),
/// -- metadata: {"source": "t2", "encoding": "utf8"} (later inputs take precedence)
/// ```
///
/// **Precedence Summary**:
/// - **Datatypes**: Determined by `type_union_coercion()` rules, not input order
/// - **Nullability**: Later inputs can add nullability but cannot remove it (logical OR)
/// - **Metadata**: Later inputs take precedence for same keys (HashMap::extend semantics)
pub fn coerce_union_schema(inputs: &[Arc<LogicalPlan>]) -> Result<DFSchema> {
    let Some(first) = inputs.first() else {
        return plan_err!("UNION requires at least one input");
    };
    coerce_union_schema_with_names(inputs, first.schema())
}

fn coerce_union_schema_with_names(
    inputs: &[Arc<LogicalPlan>],
    name_schema: &DFSchemaRef,
) -> Result<DFSchema> {
    let Some((first_plan, rest_plans)) = inputs.split_first() else {
        return Ok(name_schema.as_ref().clone());
    };
    let expected_cols = name_schema.fields().len();
    for (i, plan) in inputs.iter().enumerate() {
        let plan_cols = plan.schema().fields().len();
        if plan_cols != expected_cols {
            return plan_err!(
                "Union schemas have different number of fields: \
                query 1 has {} fields whereas query {} has {} fields",
                expected_cols,
                i + 1,
                plan_cols
            );
        }
    }

    let mut metadata = name_schema.metadata().clone();
    for plan in inputs {
        metadata.extend(plan.schema().metadata().clone());
    }

    let mut union_qualified_fields = Vec::with_capacity(expected_cols);
    for (col_idx, name_field) in name_schema.fields().iter().enumerate() {
        let first_field = first_plan
            .schema()
            .fields()
            .get(col_idx)
            .ok_or_else(|| internal_datafusion_err!("Union input missing column {col_idx}"))?;
        let mut union_datatype = if rest_plans.is_empty() {
            first_field.data_type().clone()
        } else {
            normalize_coercion_encoding(first_field.data_type(), false)
        };
        let mut union_nullable = first_field.is_nullable();
        let mut union_field_map = first_field.metadata().clone();
        let mut branch_fields = Vec::with_capacity(inputs.len());
        branch_fields.push(first_field.as_ref());

        for plan in rest_plans {
            let plan_field =
                plan.schema().fields().get(col_idx).ok_or_else(|| {
                    internal_datafusion_err!("Union input missing column {col_idx}")
                })?;
            let plan_dt = normalize_coercion_encoding(plan_field.data_type(), false);
            let coerced_type = type_union_coercion(&union_datatype, &plan_dt).ok_or_else(|| {
                plan_datafusion_err!(
                    "Incompatible inputs for Union: Previous inputs were \
                            of type {}, but got incompatible type {} on column '{}'",
                    union_datatype,
                    plan_field.data_type(),
                    plan_field.name()
                )
            })?;
            union_datatype = coerced_type;
            union_nullable = union_nullable || plan_field.is_nullable();
            union_field_map.extend(plan_field.metadata().clone());
            branch_fields.push(plan_field.as_ref());
        }

        let preserved = Field::new(name_field.name(), union_datatype, union_nullable)
            .with_metadata(union_field_map);
        let target = Field::new(
            name_field.name(),
            preserved.data_type().clone(),
            union_nullable,
        );
        let coerced = coerced_type_field(&target, &branch_fields)?;
        let field = overlay_type_metadata(&preserved, &coerced);
        union_qualified_fields.push((None, field.into()));
    }

    DFSchema::new_with_metadata(union_qualified_fields, metadata)
}

fn coerce_union_branch_expr(expr: Expr, src_schema: &DFSchema, dst_field: &Field) -> Result<Expr> {
    #[expect(deprecated)]
    if matches!(expr, Expr::Wildcard { .. }) {
        return Ok(expr);
    }
    let (_, src_field) = expr.to_field(src_schema)?;
    if fields_have_same_logical_type(src_field.as_ref(), dst_field) {
        return Ok(expr);
    }
    let type_meta_differs = TYPE_METADATA_KEYS
        .iter()
        .any(|key| src_field.metadata().get(key) != dst_field.metadata().get(key));
    let dst_has_type_meta = TYPE_METADATA_KEYS
        .iter()
        .any(|key| dst_field.metadata().contains_key(key));
    let (inner, saved_name, had_alias_metadata) = match expr {
        Expr::Alias(Alias {
            expr: inner,
            relation,
            name,
            metadata,
        }) => (*inner, Some((relation, name)), metadata.is_some()),
        Expr::Column(ref column) => {
            let name = column.name().to_owned();
            (expr, Some((None, name)), false)
        }
        other => (other, None, false),
    };
    let casted = if !type_meta_differs && !dst_has_type_meta && !had_alias_metadata {
        inner.cast_to(dst_field.data_type(), src_schema)?
    } else {
        let cast_meta = sync_top_level_type_metadata(src_field.metadata(), dst_field.metadata());
        let cast_field = Arc::new(
            Field::new(
                "cast",
                dst_field.data_type().clone(),
                src_field.is_nullable(),
            )
            .with_metadata(cast_meta),
        );
        Expr::Cast(Cast::new_from_field(Box::new(inner), cast_field))
    };
    Ok(match saved_name {
        Some((relation, name)) => casted.alias_qualified(relation, name),
        None => casted,
    })
}

fn coerce_union_branch_for_schema(plan: LogicalPlan, schema: &DFSchema) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Projection(Projection { expr, input, .. }) => {
            let src_schema = input.schema();
            let new_exprs = expr
                .into_iter()
                .enumerate()
                .map(|(idx, e)| {
                    let dst_field = schema.fields().get(idx).ok_or_else(|| {
                        internal_datafusion_err!("Union schema missing column index {idx}")
                    })?;
                    coerce_union_branch_expr(e, src_schema, dst_field)
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(LogicalPlan::Projection(Projection::try_new(
                new_exprs, input,
            )?))
        }
        _ => {
            let exprs: Vec<Expr> = plan.schema().iter().map(Expr::from).collect();
            let new_exprs = exprs
                .into_iter()
                .enumerate()
                .map(|(idx, e)| {
                    let dst_field = schema.fields().get(idx).ok_or_else(|| {
                        internal_datafusion_err!("Union schema missing column index {idx}")
                    })?;
                    coerce_union_branch_expr(e, plan.schema(), dst_field)
                })
                .collect::<Result<Vec<_>>>()?;
            let add_project = new_exprs.iter().any(|expr| expr.try_as_col().is_none());
            if add_project {
                Ok(LogicalPlan::Projection(Projection::try_new(
                    new_exprs,
                    Arc::new(plan),
                )?))
            } else {
                Ok(plan)
            }
        }
    }
}

/// See `<https://github.com/apache/datafusion/pull/2108>`
fn project_with_column_index(
    expr: Vec<Expr>,
    input: Arc<LogicalPlan>,
    schema: DFSchemaRef,
) -> Result<LogicalPlan> {
    let alias_expr = expr
        .into_iter()
        .enumerate()
        .map(|(i, e)| match e {
            Expr::Alias(Alias { ref name, .. }) if name != schema.field(i).name() => {
                Ok(e.unalias().alias(schema.field(i).name()))
            }
            Expr::Column(Column {
                relation: _,
                ref name,
                spans: _,
            }) if name != schema.field(i).name() => Ok(e.alias(schema.field(i).name())),
            Expr::Alias { .. } | Expr::Column { .. } => Ok(e),
            #[expect(deprecated)]
            Expr::Wildcard { .. } => {
                plan_err!("Wildcard should be expanded before type coercion")
            }
            _ => Ok(e.alias(schema.field(i).name())),
        })
        .collect::<Result<Vec<_>>>()?;

    Projection::try_new_with_schema(alias_expr, input, schema).map(LogicalPlan::Projection)
}

impl TypeCoercionRewriter<'_> {
    /// Coerces a multi-column `(a, b, ...) IN (SELECT x, y, ...)`.
    fn coerce_multi_column_in_subquery(
        &mut self,
        func: ScalarFunction,
        subquery: Subquery,
    ) -> Result<(Expr, Subquery)> {
        let schema = self.schema;
        let subquery_schema = Arc::clone(subquery.subquery.schema());
        let mut subquery_targets = Vec::with_capacity(func.args.len());
        let mut args = Vec::with_capacity(func.args.len());
        for (arg, field) in func.args.into_iter().zip(subquery_schema.fields()) {
            let (arg, expr_field) = unpack_encoded_expr(arg, schema)?;
            let expr_type = expr_field.data_type();
            let subquery_type = normalize_coercion_encoding(field.data_type(), false);
            let common_type =
                comparison_coercion(expr_type, &subquery_type).ok_or(plan_datafusion_err!(
                    "expr type {expr_type} can't cast to {subquery_type} in InSubquery"
                ))?;
            let casted = cast_nested_comparison_value(
                arg,
                expr_field.as_ref(),
                &common_type,
                std::slice::from_ref(field),
                schema,
            )?;
            args.push(self.lower_implicit_casts(casted, schema)?);
            subquery_targets.push((common_type, expr_field));
        }
        let subquery = self.cast_subquery_columns(subquery, &subquery_targets)?;
        Ok((
            Expr::ScalarFunction(ScalarFunction::new_udf(func.func, args)),
            subquery,
        ))
    }

    // SPDX-SnippetBegin
    // SPDX-License-Identifier: Apache-2.0
    // SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/c18e5d974c49382ba892fa9f89ce71d3aa0ab8ae/datafusion/expr/src/expr_schema.rs#L862-L919
    /// Cast the leading columns of a subquery to the given target types (preserving peer `TIME`
    /// precision metadata when coercing non-`TIME` subquery outputs against `TIME` outer operands).
    /// The result keeps only the `targets.len()` leading columns.
    fn cast_subquery_columns(
        &mut self,
        subquery: Subquery,
        targets: &[(DataType, FieldRef)],
    ) -> Result<Subquery> {
        let schema = subquery.subquery.schema();
        if schema
            .fields()
            .iter()
            .zip(targets)
            .all(|(field, (cast_to_type, _))| field.data_type() == cast_to_type)
        {
            return Ok(subquery);
        }

        let plan = subquery.subquery.as_ref();
        let names = NamePreserver::new_for_projection();
        let new_plan = match plan {
            LogicalPlan::Projection(projection) => {
                let cast_exprs = projection
                    .expr
                    .iter()
                    .zip(targets)
                    .map(|(expr, (cast_to_type, peer_field))| {
                        let casted = cast_with_coerced_time_precision(
                            expr.clone(),
                            cast_to_type,
                            std::slice::from_ref(peer_field),
                            projection.input.schema(),
                        )?;
                        let saved = names.save(&casted);
                        Ok(saved
                            .restore(self.lower_implicit_casts(casted, projection.input.schema())?))
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Projection(Projection::try_new(
                    cast_exprs,
                    Arc::clone(&projection.input),
                )?)
            }
            _ => {
                let cast_exprs = plan
                    .schema()
                    .iter()
                    .zip(targets)
                    .map(|(qualified_field, (cast_to_type, peer_field))| {
                        let casted = cast_with_coerced_time_precision(
                            Expr::from(qualified_field),
                            cast_to_type,
                            std::slice::from_ref(peer_field),
                            subquery.subquery.schema(),
                        )?;
                        let saved = names.save(&casted);
                        Ok(saved.restore(
                            self.lower_implicit_casts(casted, subquery.subquery.schema())?,
                        ))
                    })
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Projection(Projection::try_new(
                    cast_exprs,
                    Arc::clone(&subquery.subquery),
                )?)
            }
        };
        Ok(Subquery {
            subquery: Arc::new(new_plan),
            outer_ref_columns: subquery.outer_ref_columns,
            spans: Spans::new(),
        })
    }
    // SPDX-SnippetEnd
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/c18e5d974c49382ba892fa9f89ce71d3aa0ab8ae/datafusion/optimizer/src/utils.rs#L85-L94
/// Return the expression schema for a MERGE DML node.
fn merge_into_schema(plan: &LogicalPlan) -> Result<Option<DFSchema>> {
    let LogicalPlan::Dml(dml) = plan else {
        return Ok(None);
    };
    let WriteOp::MergeInto(_) = &dml.op else {
        return Ok(None);
    };
    dml.merge_schema().map(Some)
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/c18e5d974c49382ba892fa9f89ce71d3aa0ab8ae/datafusion/expr/src/expr.rs#L1405-L1451
/// The tuple elements of a multi-column `(a, b, ...) IN (SELECT x, y, ...)`,
/// given the compared expression `expr` and the `subquery` plan, or `None`
/// for a single-column `IN`.
///
/// The tuple is planned as a `struct` call, which `simplify_expressions` folds
/// into a struct literal when every element is a literal. It is a
/// multi-column `IN` only when the subquery returns more than one column;
/// against a single column the struct is one value compared with a
/// struct-typed column.
///
/// Errors when the number of tuple elements does not match the number of
/// subquery columns.
fn in_subquery_tuple_values<'a>(
    expr: &'a Expr,
    subquery: &LogicalPlan,
) -> Result<Option<Cow<'a, [Expr]>>> {
    let num_columns = subquery.schema().fields().len();
    if num_columns <= 1 {
        return Ok(None);
    }
    let values = match expr {
        Expr::ScalarFunction(func) if func.func.name() == "struct" => {
            Cow::Borrowed(func.args.as_slice())
        }
        Expr::Literal(ScalarValue::Struct(array), _)
            if arrow::array::Array::is_valid(array.as_ref(), 0) =>
        {
            Cow::Owned(
                array
                    .columns()
                    .iter()
                    .map(|column| Ok(Expr::Literal(ScalarValue::try_from_array(column, 0)?, None)))
                    .collect::<Result<_>>()?,
            )
        }
        _ => return Ok(None),
    };
    if values.len() != num_columns {
        return plan_err!(
            "The number of columns in the tuple ({}) must match the number of columns in the subquery ({num_columns})",
            values.len()
        );
    }
    Ok(Some(values))
}
// SPDX-SnippetEnd

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::disallowed_types
)]
mod test {

    use std::sync::Arc;

    use arrow::datatypes::DataType::Utf8;
    use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaBuilder, TimeUnit};
    use datafusion::functions_aggregate::average::AvgAccumulator;
    use datafusion::optimizer::{Analyzer, AnalyzerRule};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::tree_node::{TransformedResult, TreeNode, TreeNodeRecursion};
    use datafusion_common::{
        DFSchema, DFSchemaRef, Result, ScalarValue, Spans, TableReference, internal_err,
    };
    use datafusion_expr::expr::{
        self, InSubquery, Like, ScalarFunction, SetComparison, SetQuantifier,
    };
    use datafusion_expr::logical_plan::{EmptyRelation, Projection, Sort, table_scan};
    use datafusion_expr::test::function_stub::avg_udaf;
    use datafusion_expr::{
        AccumulatorFactoryFunction, AggregateUDF, BinaryExpr, Case, ColumnarValue, Expr,
        ExprSchemable, Filter, Limit, LogicalPlan, LogicalPlanBuilder, MaterializedCte,
        MaterializedCteId, MaterializedCtePlan, MaterializedCteScan, Operator, ReturnFieldArgs,
        ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SimpleAggregateUDF, Subquery,
        Union, Volatility, cast, col, create_udaf, exists, grouping_set, in_subquery, is_true, lit,
        placeholder,
    };
    use insta::assert_snapshot;
    use sail_common_datafusion::session::time_zone::set_spark_session_time_zone;

    use crate::type_coercion::{
        TypeCoercion, TypeCoercionRewriter, coerce_case_expression,
        with_materialized_cte_scan_schema,
    };

    fn empty() -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }))
    }

    fn empty_with_type(data_type: DataType) -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::from_unqualified_fields(
                    vec![Field::new("a", data_type, true)].into(),
                    std::collections::HashMap::new(),
                )
                .unwrap(),
            ),
        }))
    }

    macro_rules! assert_analyzed_plan_with_config_eq_snapshot {
    (
        $options:expr,
        $rule:expr,
        $plan:expr,
        @ $expected:literal $(,)?
    ) => {{
    let analyzed_plan = $crate::Analyzer::with_rules(vec![$rule]).execute_and_check($plan, &$options, |_, _| {})?;

    insta::assert_snapshot!(analyzed_plan, @ $expected);

    Ok::<(), datafusion_common::DataFusionError>(())
    }};
}

    macro_rules! assert_analyzed_plan_eq {
        (
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let options = ConfigOptions::default();
            let rule = Arc::new(TypeCoercion::new());
            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
            }};
    }

    macro_rules! coerce_on_output_if_viewtype {
        (
            $is_viewtype: expr,
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let mut options = ConfigOptions::default();
            // coerce on output
            if $is_viewtype {options.optimizer.expand_views_at_output = true;}
            let rule = Arc::new(TypeCoercion::new());

            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
        }};
    }

    fn assert_type_coercion_error(plan: LogicalPlan, expected_substr: &str) -> Result<()> {
        let options = ConfigOptions::default();
        let analyzer = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())]);

        match analyzer.execute_and_check(plan, &options, |_, _| {}) {
            Ok(succeeded_plan) => {
                panic!(
                    "Expected a type coercion error, but analysis succeeded: \n{succeeded_plan:#?}"
                );
            }
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains(expected_substr),
                    "Error did not contain expected substring.\n  expected to find: `{expected_substr}`\n  actual error: `{msg}`"
                );
            }
        }

        Ok(())
    }

    #[test]
    fn untyped_limit_parameter_remains_inferable_after_coercion() -> Result<()> {
        let plan = LogicalPlan::Limit(Limit {
            input: empty(),
            fetch: Some(Box::new(placeholder("$1"))),
            skip: None,
        });
        let analyzed = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;

        assert_eq!(analyzed.get_parameter_types()?["$1"], Some(DataType::Int64));
        Ok(())
    }

    #[test]
    fn simple_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn negative_expr_wrapped_by_is_null_errors() -> Result<()> {
        let predicate = Expr::IsNull(Box::new(Expr::Negative(Box::new(lit("a")))));
        let plan = LogicalPlan::Filter(Filter::try_new(predicate, empty())?);

        assert_type_coercion_error(
            plan,
            "Negation only supports numeric, interval and timestamp types",
        )
    }

    #[test]
    fn test_coerce_union() -> Result<()> {
        let left_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int32, false)]),
                )
                .unwrap(),
            ),
        }));
        let right_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                )
                .unwrap(),
            ),
        }));
        let union = LogicalPlan::Union(Union::try_new_with_loose_types(vec![
            left_plan, right_plan,
        ])?);
        let analyzed_union = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(union, &ConfigOptions::default(), |_, _| {})?;
        let top_level_plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(analyzed_union),
        )?);

        assert_analyzed_plan_eq!(
            top_level_plan,
            @r"
        Projection: a
          Union
            Projection: CAST(datafusion.test.foo.a AS Int64) AS a
              EmptyRelation: rows=0
            EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn merge_into_resolves_and_coerces_target_and_source_columns() -> Result<()> {
        use datafusion_expr::dml::{
            MergeIntoAction, MergeIntoClause, MergeIntoClauseKind, MergeIntoOp,
        };
        use datafusion_expr::logical_plan::table_scan;
        use datafusion_expr::{DmlStatement, WriteOp};

        // Target table `target(id: UInt32)`.
        let target_table_name = TableReference::bare("target");
        let target_arrow_schema = Schema::new(vec![Field::new("id", DataType::UInt32, false)]);
        let target_plan =
            table_scan(Some(target_table_name.clone()), &target_arrow_schema, None)?.build()?;
        let target_source = match &target_plan {
            LogicalPlan::TableScan(ts) => Arc::clone(&ts.source),
            _ => unreachable!("table_scan() always builds a TableScan"),
        };

        // Source plan `source(id: Int64)` — deliberately a different numeric
        // type than `target.id` so the `ON` comparison needs a CAST.
        let source_arrow_schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let source_plan = table_scan(Some("source"), &source_arrow_schema, None)?.build()?;

        // `ON target.id = source.id`. Resolving `target.id` requires the
        // target schema to be visible to the analyzer, which only sees
        // `plan.inputs()` (the source plan) by default.
        let on = col("target.id").eq(col("source.id"));
        let merge_op = MergeIntoOp::new(
            target_table_name.clone(),
            on,
            vec![
                MergeIntoClause {
                    kind: MergeIntoClauseKind::Matched,
                    predicate: None,
                    action: MergeIntoAction::Update(vec![("id".to_string(), col("source.id"))]),
                },
                MergeIntoClause {
                    kind: MergeIntoClauseKind::NotMatched,
                    predicate: None,
                    action: MergeIntoAction::Insert {
                        columns: vec!["id".to_string()],
                        values: vec![col("source.id")],
                    },
                },
            ],
        );
        let plan = LogicalPlan::Dml(DmlStatement::new(
            target_table_name,
            target_source,
            WriteOp::MergeInto(Box::new(merge_op)),
            Arc::new(source_plan),
        ));

        let analyzed = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(plan, &ConfigOptions::default(), |_, _| {})?;
        let LogicalPlan::Dml(dml) = analyzed else {
            panic!("expected Dml");
        };
        let WriteOp::MergeInto(merge_op) = dml.op else {
            panic!("expected MergeInto");
        };
        assert_eq!(
            merge_op.on.to_string(),
            "CAST(target.id AS Int64) = source.id"
        );
        let MergeIntoAction::Update(assignments) = &merge_op.clauses[0].action else {
            panic!("expected UPDATE");
        };
        assert_eq!(assignments[0].1.to_string(), "CAST(source.id AS UInt32)");
        let MergeIntoAction::Insert { values, .. } = &merge_op.clauses[1].action else {
            panic!("expected INSERT");
        };
        assert_eq!(values[0].to_string(), "CAST(source.id AS UInt32)");
        Ok(())
    }

    #[test]
    fn coerce_utf8view_output() -> Result<()> {
        // Plan A
        // scenario: outermost utf8view projection
        let expr = col("a");
        let empty = empty_with_type(DataType::Utf8View);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], Arc::clone(&empty))?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit("foo"));
        let bool_plan =
            LogicalPlan::Projection(Projection::try_new(vec![bool_expr], Arc::clone(&empty))?);
        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Utf8("foo") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;

        // Plan C: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![col("a")], Arc::new(sort_plan))?);
        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;
        // Plan B: coerce requested: Utf8View => LargeUtf8 only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn coerce_binaryview_output() -> Result<()> {
        // Plan A
        // scenario: outermost binaryview projection
        let expr = col("a");
        let empty = empty_with_type(DataType::BinaryView);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], Arc::clone(&empty))?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit(vec![8, 1, 8, 1]));
        let bool_plan =
            LogicalPlan::Projection(Projection::try_new(vec![bool_expr], Arc::clone(&empty))?);

        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;
        // Plan C: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![col("a")], Arc::new(sort_plan))?);

        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan B: coerce requested: BinaryView => LargeBinary only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn nested_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);

        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone().or(expr)], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64) OR a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestScalarUDF {
        signature: Signature,
    }

    impl ScalarUDFImpl for TestScalarUDF {
        fn name(&self) -> &str {
            "TestScalarUDF"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            internal_err!(
                "`return_type` should not be called; `return_field_from_args` is used instead"
            )
        }

        fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
            Ok(Arc::new(Field::new(self.name(), Utf8, true)))
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from("a")))
        }
    }

    #[derive(Debug, Hash, PartialEq, Eq)]
    struct TestArrayElementUDF;

    impl ScalarUDFImpl for TestArrayElementUDF {
        fn name(&self) -> &str {
            "TestArrayElementUDF"
        }

        fn signature(&self) -> &Signature {
            static SIGNATURE: std::sync::LazyLock<Signature> =
                std::sync::LazyLock::new(|| Signature::array_and_index(Volatility::Immutable));
            &SIGNATURE
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            internal_err!(
                "`return_type` should not be called; `return_field_from_args` is used instead"
            )
        }

        fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
            Ok(Arc::new(Field::new(self.name(), Utf8, true)))
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from("a")))
        }
    }

    #[test]
    fn scalar_udf() -> Result<()> {
        let empty = empty();

        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit(123_i32)]);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn scalar_udf_in_grouping_set() -> Result<()> {
        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit(123_i32)]);
        let schema = Schema::new(vec![Field::new("a", Utf8, false)]);
        let plan = table_scan(Some("t"), &schema, None)?
            .aggregate(
                vec![grouping_set(vec![
                    vec![col("t.a"), udf.clone()],
                    vec![udf],
                    vec![],
                ])],
                Vec::<Expr>::new(),
            )?
            .build()?;

        // Each renamed member is aliased to its original name, not the grouping set
        let analyzed = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;
        assert_snapshot!(
            analyzed,
            @r#"
        Aggregate: groupBy=[[GROUPING SETS ((t.a, TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))), (TestScalarUDF(Float32(123)) AS TestScalarUDF(Int32(123))), ())]], aggr=[[]]
          TableScan: t
        "#
        );

        // A second pass leaves the plan unchanged
        let reanalyzed =
            TypeCoercion::new().analyze(analyzed.clone(), &ConfigOptions::default())?;
        assert_eq!(analyzed, reanalyzed);
        Ok(())
    }

    #[test]
    fn scalar_udf_invalid_input() -> Result<()> {
        let empty = empty();
        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit("Apple")]);
        Projection::try_new(vec![udf], empty)
            .expect_err("Expected an error due to incorrect function input");

        Ok(())
    }

    #[test]
    fn scalar_function() -> Result<()> {
        // test that automatic argument type coercion for scalar functions work
        let empty = empty();
        let lit_expr = lit(10i64);
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        });
        let scalar_function_expr =
            Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![lit_expr]));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![scalar_function_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(Float32(10)) AS TestScalarUDF(Int64(10))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf() -> Result<()> {
        let empty = empty();
        let my_avg = create_udaf(
            "MY_AVG",
            vec![DataType::Float64],
            Arc::new(DataType::Float64),
            Volatility::Immutable,
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default())),
            Arc::new(vec![DataType::UInt64, DataType::Float64]),
        );
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit(10i64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udaf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: MY_AVG(CAST(Int64(10) AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf_invalid_input() -> Result<()> {
        let empty = empty();
        let return_type = DataType::Float64;
        let accumulator: AccumulatorFactoryFunction =
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default()));
        let my_avg = AggregateUDF::from(SimpleAggregateUDF::new_with_signature(
            "MY_AVG",
            Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
            return_type,
            accumulator,
            vec![
                Field::new("count", DataType::UInt64, true).into(),
                Field::new("avg", DataType::Float64, true).into(),
            ],
        ));
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit("10")],
            false,
            None,
            vec![],
            None,
        ));

        let err = Projection::try_new(vec![udaf], empty).err().unwrap();
        assert!(
            err.strip_backtrace().starts_with("Error during planning: Failed to coerce arguments to satisfy a call to 'MY_AVG' function: coercion from Utf8 to the signature Uniform(1, [Float64]) failed")
        );
        Ok(())
    }

    #[test]
    fn agg_function_case() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit(12f64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(Float64(12))
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int32);
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![cast(col("a"), DataType::Float64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(CAST(a AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_function_invalid_input_avg() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit("1")],
            false,
            None,
            vec![],
            None,
        ));
        let err = Projection::try_new(vec![agg_expr], empty)
            .err()
            .unwrap()
            .strip_backtrace();
        assert!(
            err.contains("Function 'avg' failed to match any signature"),
            "Err: {err:?}"
        );
        Ok(())
    }

    #[test]
    fn binary_op_date32_op_interval() -> Result<()> {
        // CAST(Utf8("1998-03-18") AS Date32) + IntervalDayTime("...")
        let expr =
            cast(lit("1998-03-18"), DataType::Date32) + lit(ScalarValue::new_interval_dt(123, 456));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: spark_cast(Utf8("1998-03-18")) + IntervalDayTime("IntervalDayTime { days: 123, milliseconds: 456 }") AS Utf8("1998-03-18") + IntervalDayTime("IntervalDayTime { days: 123, milliseconds: 456 }")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn inlist_case() -> Result<()> {
        // a in (1,4,8), a is int64
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IN ([CAST(Int32(1) AS Int64), CAST(Int8(4) AS Int64), Int64(8)])
          EmptyRelation: rows=0
        ")?;

        // a in (1,4,8), a is decimal
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::from_unqualified_fields(
                vec![Field::new("a", DataType::Decimal128(12, 4), true)].into(),
                std::collections::HashMap::new(),
            )?),
        }));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: CAST(a AS Decimal128(24, 4)) IN ([CAST(Int32(1) AS Decimal128(24, 4)), CAST(Int8(4) AS Decimal128(24, 4)), CAST(Int64(8) AS Decimal128(24, 4))])
          EmptyRelation: rows=0
        ")
    }

    #[test]
    fn between_case() -> Result<()> {
        let expr = col("a").between(
            lit("2002-05-08"),
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32) + lit(ScalarValue::new_interval_ym(0, 1)),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: spark_cast(a) BETWEEN spark_cast(Utf8("2002-05-08")) AND spark_cast(Utf8("2002-05-08")) + IntervalYearMonth("1")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_infer_cheap_type() -> Result<()> {
        let expr = col("a").between(
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32) + lit(ScalarValue::new_interval_ym(0, 1)),
            lit("2002-12-08"),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        // TODO: we should cast col(a).
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: spark_cast(a) BETWEEN spark_cast(Utf8("2002-05-08")) + IntervalYearMonth("1") AND spark_cast(Utf8("2002-12-08"))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_null() -> Result<()> {
        let expr = lit(ScalarValue::Null).between(lit(ScalarValue::Null), lit(2i64));
        let empty = empty();
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(NULL AS Int64) BETWEEN CAST(NULL AS Int64) AND Int64(2)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn is_bool_for_type_coercion() -> Result<()> {
        // is true
        let expr = col("a").is_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS TRUE
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Int64 IS DISTINCT FROM Boolean",
        )?;

        // is not true
        let expr = col("a").is_not_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT TRUE
          EmptyRelation: rows=0
        "
        )?;

        // is false
        let expr = col("a").is_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS FALSE
          EmptyRelation: rows=0
        "
        )?;

        // is not false
        let expr = col("a").is_not_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT FALSE
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn like_for_type_coercion() -> Result<()> {
        // like : utf8 like "abc"
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a LIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a LIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in LIKE expression",
        )?;

        // ilike
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a ILIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a ILIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in ILIKE expression",
        )?;

        Ok(())
    }

    #[test]
    fn similar_to_for_type_coercion() -> Result<()> {
        // similar to : utf8 similar to "abc"
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a SIMILAR TO Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // NULL pattern is coerced to a typed NULL instead of panicking
        // (https://github.com/apache/datafusion/issues/22886)
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a SIMILAR TO CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        // Utf8View value and Utf8 pattern are coerced to Utf8View
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Utf8View);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a SIMILAR TO CAST(Utf8("abc") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        // Utf8 value and Utf8View pattern are coerced to Utf8View
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Utf8View(Some("abc".to_string()))));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(a AS Utf8View) SIMILAR TO Utf8View("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // Dictionary values are coerced to the common regex operand type
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(Utf8),
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(a AS Utf8) SIMILAR TO Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        // incompatible types are a planning error, not a panic
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let similar_to_expr = Expr::SimilarTo(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![similar_to_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in SIMILAR TO expression",
        )?;

        Ok(())
    }

    #[test]
    fn unknown_for_type_coercion() -> Result<()> {
        // unknown
        let expr = col("a").is_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS UNKNOWN
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Utf8 IS DISTINCT FROM Boolean",
        )?;

        // is not unknown
        let expr = col("a").is_not_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT UNKNOWN
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn concat_for_type_coercion() -> Result<()> {
        let empty = empty_with_type(Utf8);
        let args = [col("a"), lit("b"), lit(true), lit(false), lit(13)];

        // concat-type signature
        let expr = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::variadic(vec![Utf8], Volatility::Immutable),
        })
        .call(args.to_vec());
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], Arc::clone(&empty))?);
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: TestScalarUDF(a, Utf8("b"), Utf8("true"), Utf8("false"), Utf8("13")) AS TestScalarUDF(a,Utf8("b"),Boolean(true),Boolean(false),Int32(13))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn test_type_coercion_rewrite() -> Result<()> {
        // gt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).gt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).gt(lit(13i64)));
        let result = expr.rewrite(&mut rewriter).data()?;
        assert_eq!(expected, result);

        // eq
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).eq(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).eq(lit(13i64)));
        let result = expr.rewrite(&mut rewriter).data()?;
        assert_eq!(expected, result);

        // lt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).lt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).lt(lit(13i64)));
        let result = expr.rewrite(&mut rewriter).data()?;
        assert_eq!(expected, result);

        Ok(())
    }

    #[test]
    fn binary_op_date32_eq_ts() -> Result<()> {
        let expr = cast(
            lit("1998-03-18"),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        )
        .eq(cast(lit("1998-03-18"), DataType::Date32));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: spark_cast(Utf8("1998-03-18")) = spark_cast(spark_cast(Utf8("1998-03-18"))) AS Utf8("1998-03-18") = Utf8("1998-03-18")
          EmptyRelation: rows=0
        "#
        )
    }

    #[expect(
        clippy::unnecessary_box_returns,
        reason = "`Case` stores boxed expressions, so returning the box reuses the allocation"
    )]
    fn cast_if_not_same_type(
        expr: Box<Expr>,
        data_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Box<Expr> {
        if &expr.get_type(schema).unwrap() != data_type {
            Box::map(expr, |expr| cast(expr, data_type.clone()))
        } else {
            expr
        }
    }

    /// Like [`cast_if_not_same_type`], but values of a nested type are cast even if they already
    /// have the type.
    fn cast_or_pin_if_not_same_type(
        expr: Box<Expr>,
        data_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Box<Expr> {
        if data_type.is_nested() && &expr.get_type(schema).unwrap() == data_type {
            Box::map(expr, |expr| cast(expr, data_type.clone()))
        } else {
            cast_if_not_same_type(expr, data_type, schema)
        }
    }

    fn cast_helper(
        case: Case,
        case_when_type: &DataType,
        then_else_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Case {
        let expr = case
            .expr
            .map(|e| cast_if_not_same_type(e, case_when_type, schema));
        let when_then_expr = case
            .when_then_expr
            .into_iter()
            .map(|(when, then)| {
                (
                    cast_if_not_same_type(when, case_when_type, schema),
                    cast_or_pin_if_not_same_type(then, then_else_type, schema),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = case
            .else_expr
            .map(|e| cast_or_pin_if_not_same_type(e, then_else_type, schema));

        Case {
            expr,
            when_then_expr,
            else_expr,
        }
    }

    /// The common type of CASE values is the same as in DataFusion, except for DECIMAL types whose
    /// common precision overflows `i8` in DataFusion (e.g. with negative scales), which are excluded.
    #[test]
    fn test_case_result_type_matches_datafusion() {
        use arrow::datatypes::{Fields, IntervalUnit};
        use datafusion_expr::type_coercion::other::get_coerce_type_for_case_expression;

        use crate::type_coercion::case_result_type;

        let item = |data_type: DataType, nullable: bool| {
            Arc::new(Field::new_list_field(data_type, nullable))
        };
        let dictionary =
            |value: DataType| DataType::Dictionary(Box::new(DataType::Int32), Box::new(value));
        let struct_type = |fields: Vec<Field>| DataType::Struct(Fields::from(fields));
        let types = [
            DataType::Null,
            DataType::Boolean,
            DataType::Int8,
            DataType::UInt32,
            DataType::Int64,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float64,
            DataType::Decimal32(9, 2),
            DataType::Decimal128(38, 0),
            DataType::Decimal128(38, 38),
            DataType::Decimal256(76, 0),
            Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::BinaryView,
            DataType::Date32,
            DataType::Date64,
            DataType::Timestamp(TimeUnit::Second, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+05:30".into())),
            DataType::Duration(TimeUnit::Microsecond),
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::MonthDayNano),
            dictionary(Utf8),
            dictionary(DataType::Int64),
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends", DataType::Int32, false)),
                Arc::new(Field::new("values", Utf8, true)),
            ),
            DataType::List(item(DataType::Int32, false)),
            DataType::List(item(DataType::Int64, true)),
            DataType::LargeList(item(DataType::Int32, true)),
            DataType::FixedSizeList(item(DataType::Int32, false), 2),
            struct_type(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", Utf8, true),
            ]),
            struct_type(vec![
                Field::new("b", Utf8, false),
                Field::new("a", DataType::Int64, true),
            ]),
            struct_type(vec![
                Field::new("x", DataType::Int32, true),
                Field::new("y", Utf8, true),
            ]),
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    struct_type(vec![
                        Field::new("key", Utf8, false),
                        Field::new("value", DataType::Int32, true),
                    ]),
                    false,
                )),
                false,
            ),
        ];
        let involves_timestamp = |dt: &DataType| {
            matches!(
                super::unwrap_dictionary_and_ree(dt),
                DataType::Timestamp(_, _)
            )
        };
        for first in &types {
            for second in &types {
                if first != second && (involves_timestamp(first) || involves_timestamp(second)) {
                    continue;
                }
                for else_type in [None, Some(second)] {
                    let then_types = match else_type {
                        Some(_) => vec![first.clone()],
                        None => vec![first.clone(), second.clone()],
                    };
                    assert_eq!(
                        case_result_type(&then_types, else_type),
                        get_coerce_type_for_case_expression(&then_types, else_type),
                        "{first} and {second}"
                    );
                }
            }
        }
    }

    /// Unlike DataFusion 55.2, the common precision of DECIMAL types is not computed with `i8`, which
    /// overflows for negative scales (the same as in DataFusion 56).
    #[test]
    fn test_case_result_type_of_decimals_with_negative_scales() {
        use crate::type_coercion::case_result_type;

        assert_eq!(
            case_result_type(
                &[DataType::Decimal128(10, 0)],
                Some(&DataType::Decimal128(38, -90))
            ),
            Some(DataType::Decimal128(38, 0))
        );
    }

    /// The common type of CASE values with nested types is nullable wherever a value is nullable,
    /// regardless of the order of the values.
    #[test]
    fn test_case_result_type_widens_nested_nullability() {
        use crate::type_coercion::case_result_type;

        let int_field =
            |name: &str, nullable| Arc::new(Field::new(name, DataType::Int32, nullable));
        let r#struct = |nullable| DataType::Struct(vec![int_field("a", nullable)].into());
        let renamed_struct = |nullable| DataType::Struct(vec![int_field("b", nullable)].into());
        let list =
            |nullable| DataType::List(Arc::new(Field::new_list_field(DataType::Int32, nullable)));
        let map = |nullable| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Utf8, false)),
                            int_field("value", nullable),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        let list_of_struct =
            |nullable| DataType::List(Arc::new(Field::new_list_field(r#struct(nullable), true)));
        let nested_struct = |nullable| {
            DataType::Struct(vec![Arc::new(Field::new("s", r#struct(nullable), true))].into())
        };

        for (nullable, non_nullable) in [
            (r#struct(true), r#struct(false)),
            (r#struct(true), renamed_struct(false)),
            (list(true), list(false)),
            (map(true), map(false)),
            (list_of_struct(true), list_of_struct(false)),
            (nested_struct(true), nested_struct(false)),
        ] {
            for (then_type, else_type) in [(&nullable, &non_nullable), (&non_nullable, &nullable)] {
                let common_type =
                    case_result_type(std::slice::from_ref(then_type), Some(else_type));
                assert!(
                    common_type
                        .as_ref()
                        .is_some_and(|common_type| common_type.equals_datatype(&nullable)),
                    "THEN {then_type} and ELSE {else_type} have the common type {common_type:?}"
                );
            }
        }
    }

    #[test]
    fn test_case_result_type_preserves_duplicate_field_metadata() {
        use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY};

        use crate::type_coercion::case_result_type;

        let uuid = Field::new("x", DataType::FixedSizeBinary(16), true).with_metadata([(
            UUID_METADATA_KEY.to_string(),
            UUID_EXTENSION_NAME.to_string(),
        )]);
        let string = Field::new("x", DataType::Utf8, true);
        for fields in [vec![uuid.clone(), string.clone()], vec![string, uuid]] {
            let data_type = DataType::Struct(fields.into());
            assert_eq!(
                case_result_type(std::slice::from_ref(&data_type), Some(&data_type)),
                Some(data_type.clone())
            );
            let nested = DataType::List(Arc::new(Field::new_list_field(data_type, true)));
            assert_eq!(
                case_result_type(std::slice::from_ref(&nested), Some(&nested)),
                Some(nested)
            );
        }
    }

    /// List views are coerced like lists, to a list type, unless the values have the same type.
    #[test]
    fn test_case_result_type_of_list_views() {
        use sail_common_datafusion::type_coercion::binary_type_coercion::comparison_coercion;

        use crate::type_coercion::case_result_type;

        let item = |data_type, nullable| Arc::new(Field::new_list_field(data_type, nullable));
        let int_item = |nullable| item(DataType::Int32, nullable);
        for (then_type, else_type, expected) in [
            (
                DataType::ListView(int_item(false)),
                DataType::List(int_item(true)),
                DataType::List(int_item(true)),
            ),
            (
                DataType::List(int_item(true)),
                DataType::ListView(item(DataType::Int64, false)),
                DataType::List(item(DataType::Int64, true)),
            ),
            (
                DataType::ListView(int_item(true)),
                DataType::ListView(int_item(false)),
                DataType::List(int_item(true)),
            ),
            (
                DataType::LargeListView(int_item(true)),
                DataType::List(int_item(true)),
                DataType::LargeList(int_item(true)),
            ),
            (
                DataType::ListView(int_item(true)),
                DataType::LargeList(int_item(true)),
                DataType::LargeList(int_item(true)),
            ),
            (
                DataType::ListView(int_item(true)),
                DataType::FixedSizeList(int_item(true), 2),
                DataType::List(int_item(true)),
            ),
            (
                DataType::LargeListView(int_item(true)),
                DataType::ListView(int_item(true)),
                DataType::LargeList(int_item(true)),
            ),
            (
                DataType::LargeList(int_item(true)),
                DataType::LargeListView(int_item(true)),
                DataType::LargeList(int_item(true)),
            ),
            (
                DataType::FixedSizeList(int_item(true), 2),
                DataType::LargeListView(int_item(true)),
                DataType::LargeList(int_item(true)),
            ),
            (
                DataType::ListView(int_item(true)),
                DataType::ListView(int_item(true)),
                DataType::ListView(int_item(true)),
            ),
            (
                DataType::LargeListView(int_item(true)),
                DataType::LargeListView(int_item(true)),
                DataType::LargeListView(int_item(true)),
            ),
        ] {
            assert_eq!(
                case_result_type(std::slice::from_ref(&then_type), Some(&else_type)),
                Some(expected),
                "THEN {then_type} and ELSE {else_type}"
            );
        }
        assert_eq!(
            comparison_coercion(
                &DataType::ListView(int_item(false)),
                &DataType::List(item(DataType::Int64, true))
            ),
            Some(DataType::List(item(DataType::Int64, true)))
        );
    }

    #[test]
    fn test_case_expression_coercion() -> Result<()> {
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new("integer", DataType::Int32, true),
                Field::new("float", DataType::Float32, true),
                Field::new(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    true,
                ),
                Field::new("date", DataType::Date32, true),
                Field::new(
                    "interval",
                    DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
                    true,
                ),
                Field::new("binary", DataType::Binary, true),
                Field::new("string", Utf8, true),
                Field::new("decimal", DataType::Decimal128(10, 10), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        let case = Case {
            expr: None,
            when_then_expr: vec![
                (Box::new(col("boolean")), Box::new(col("integer"))),
                (Box::new(col("integer")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: None,
        };
        let case_when_common_type = DataType::Boolean;
        let then_else_common_type = Utf8;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema)?;
        assert_eq!(expected, actual);

        // CASE string WHEN float/integer/string: comparison coercion
        // prefers numeric, so the common type for the CASE expr and
        // WHEN values is Float32.
        let case = Case {
            expr: Some(Box::new(col("string"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("integer")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: Some(Box::new(col("string"))),
        };
        let case_when_common_type = DataType::Float32;
        let then_else_common_type = Utf8;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema)?;
        assert_eq!(expected, actual);

        let case = Case {
            expr: Some(Box::new(col("interval"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("binary")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: Some(Box::new(col("string"))),
        };
        let err = coerce_case_expression(case, &schema).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"Error during planning: Failed to coerce case (Interval(MonthDayNano)) and when (Float32, Binary, Utf8) to common types in CASE WHEN expression"
        );

        let case = Case {
            expr: Some(Box::new(col("string"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("date"))),
                (Box::new(col("string")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("binary"))),
            ],
            else_expr: Some(Box::new(col("timestamp"))),
        };
        let err = coerce_case_expression(case, &schema).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"Error during planning: Failed to coerce then (Date32, Float32, Binary) and else (Timestamp(ns)) to common types in CASE WHEN expression"
        );

        Ok(())
    }

    macro_rules! test_case_expression {
        ($expr:expr, $when_then:expr, $case_when_type:expr, $then_else_type:expr, $schema:expr) => {
            let case = Case {
                expr: $expr.map(|e| Box::new(col(e))),
                when_then_expr: $when_then,
                else_expr: None,
            };

            let expected = cast_helper(case.clone(), &$case_when_type, &$then_else_type, &$schema);

            let actual = coerce_case_expression(case, &$schema)?;
            assert_eq!(expected, actual);
        };
    }

    #[test]
    fn tes_case_when_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );
        Ok(())
    }

    #[test]
    fn test_then_else_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        // large list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and large list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );
        Ok(())
    }

    #[test]
    fn test_map_with_diff_name() -> Result<()> {
        let mut builder = SchemaBuilder::new();
        builder.push(Field::new("key", Utf8, false));
        builder.push(Field::new("value", DataType::Float64, true));
        let struct_fields = builder.finish().fields;

        let fields = Field::new("entries", DataType::Struct(struct_fields.clone()), false);
        let map_type_entries = DataType::Map(Arc::new(fields), false);

        let fields = Field::new("key_value", DataType::Struct(struct_fields), false);
        let may_type_custom = DataType::Map(Arc::new(fields), false);

        let expr = col("a").eq(cast(col("a"), may_type_custom));
        let empty = empty_with_type(map_type_entries);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a = CAST(CAST(a AS Map("key_value": non-null Struct("key": non-null Utf8, "value": Float64), unsorted)) AS Map("entries": non-null Struct("key": non-null Utf8, "value": Float64), unsorted))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn array_element_preserves_parquet_list_field_name() -> Result<()> {
        let list_type = DataType::List(Arc::new(Field::new(
            "element",
            DataType::Struct(
                vec![
                    Field::new("id", Utf8, true),
                    Field::new("prim", DataType::Boolean, true),
                ]
                .into(),
            ),
            true,
        )));

        let expr = ScalarUDF::from(TestArrayElementUDF).call(vec![col("a"), lit(1_i64)]);
        let empty = empty_with_type(list_type);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: TestArrayElementUDF(a, Int64(1))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn interval_plus_timestamp() -> Result<()> {
        // SELECT INTERVAL '1' YEAR + '2000-01-01T00:00:00'::timestamp;
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lit(ScalarValue::IntervalYearMonth(Some(12)))),
            Operator::Plus,
            Box::new(cast(
                lit("2000-01-01T00:00:00"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: IntervalYearMonth("12") + spark_cast(Utf8("2000-01-01T00:00:00")) AS IntervalYearMonth("12") + Utf8("2000-01-01T00:00:00")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn timestamp_subtract_timestamp() -> Result<()> {
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
            Operator::Minus,
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: spark_cast(spark_cast(Utf8("1998-03-18"))) - spark_cast(spark_cast(Utf8("1998-03-18"))) AS Utf8("1998-03-18") - Utf8("1998-03-18")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn timestamp_subtraction_uses_session_timezone() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "tstz",
                    DataType::Timestamp(TimeUnit::Second, Some("America/New_York".into())),
                    true,
                ),
                Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        }));
        let subtract = |left, right| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col(left)),
                Operator::Minus,
                Box::new(col(right)),
            ))
        };
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![subtract("tstz", "ts"), subtract("ts", "tstz")],
            input,
        )?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "+08:00")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Projection: spark_cast(tstz) - spark_cast(ts) AS tstz - ts, spark_cast(ts) - spark_cast(tstz) AS ts - tstz
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn in_subquery_cast_subquery() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int32,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int64)?);
        // add cast for subquery

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: a IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Int64)
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_expr() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int64,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int32)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Int64) IN (<subquery>)
          Subquery:
            EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_all() -> Result<()> {
        let empty_inside = empty_with_type(DataType::Decimal128(10, 5));
        let empty_outside = empty_with_type(DataType::Decimal128(8, 8));

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_inside,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_outside)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Decimal128(13, 8)) IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Decimal128(13, 8))
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn timestamp_subtraction_uses_session_wall_clock() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "tstz",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        }));
        let subtract = |left, right| {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col(left)),
                Operator::Minus,
                Box::new(col(right)),
            ))
        };
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![subtract("tstz", "ts"), subtract("ts", "tstz")],
            input,
        )?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "America/Los_Angeles")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Projection: spark_cast(tstz) - ts AS tstz - ts, ts - spark_cast(tstz) AS ts - tstz
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn timestamp_comparison_with_constant_uses_wall_clock() -> Result<()> {
        let input = empty_with_type(DataType::Timestamp(TimeUnit::Microsecond, None));
        // 2020-06-13 21:00:00 in America/Los_Angeles
        let constant = lit(ScalarValue::TimestampMicrosecond(
            Some(1_592_107_200_000_000),
            Some("America/Los_Angeles".into()),
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(col("a").eq(constant), input)?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "America/Los_Angeles")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: a = TimestampMicrosecond(1592082000000000, None)
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn timestamp_comparison_with_constant_out_of_wall_clock_range_keeps_cast() -> Result<()> {
        let input = empty_with_type(DataType::Timestamp(TimeUnit::Microsecond, None));
        // The wall-clock time of the constant in the session time zone overflows `i64`.
        let constant = lit(ScalarValue::TimestampMicrosecond(
            Some(i64::MAX),
            Some("+05:30".into()),
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(col("a").lt_eq(constant), input)?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "+05:30")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: spark_cast(a) <= CAST(TimestampMicrosecond(9223372036854775807, Some("+05:30")) AS Timestamp(µs, "UTC"))
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn nested_timestamp_comparison_converts_in_session_time_zone() -> Result<()> {
        let item = |data_type| Arc::new(Field::new_list_field(data_type, true));
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "ntz",
                    DataType::List(item(DataType::Timestamp(TimeUnit::Microsecond, None))),
                    true,
                ),
                Field::new(
                    "ltz",
                    DataType::List(item(DataType::Timestamp(
                        TimeUnit::Microsecond,
                        Some("UTC".into()),
                    ))),
                    true,
                ),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let input = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(schema),
        }));
        let plan = LogicalPlan::Filter(Filter::try_new(col("ntz").eq(col("ltz")), input)?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "America/Los_Angeles")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: spark_cast(ntz) = ltz
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn timestamp_date_comparison_uses_session_day_start() -> Result<()> {
        let input = empty_with_type(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some("UTC".into()),
        ));
        // 2020-06-14
        let date = lit(ScalarValue::Date32(Some(18_427)));
        let plan = LogicalPlan::Filter(Filter::try_new(
            cast(col("a"), DataType::Date32).eq(date),
            input,
        )?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "America/Los_Angeles")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: a >= TimestampMicrosecond(1592118000000000, Some("UTC")) AND a < TimestampMicrosecond(1592204400000000, Some("UTC"))
          EmptyRelation: rows=0
        "#,
        )
    }

    #[test]
    fn timestamp_set_comparison_uses_session_timezone() -> Result<()> {
        let outer = empty_with_type(DataType::Timestamp(
            TimeUnit::Second,
            Some("America/New_York".into()),
        ));
        let subquery = empty_with_type(DataType::Timestamp(TimeUnit::Nanosecond, None));
        let set_comparison = Expr::SetComparison(SetComparison::new(
            Box::new(col("a")),
            Subquery {
                subquery,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            Operator::Eq,
            SetQuantifier::Any,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(set_comparison, outer)?);

        let mut options = ConfigOptions::default();
        set_spark_session_time_zone(&mut options, "+08:00")?;
        let rule = Arc::new(TypeCoercion::new());
        assert_analyzed_plan_with_config_eq_snapshot!(
            options,
            rule,
            plan,
            @r#"
        Filter: spark_cast(a) = ANY (<subquery>)
          Subquery:
            Projection: spark_cast(a) AS a
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "#,
        )
    }

    fn cte_scan(
        id: MaterializedCteId,
        qualifier: &str,
        data_type: &DataType,
    ) -> Result<LogicalPlan> {
        let schema = Schema::new(vec![Field::new("a", data_type.clone(), true)]);
        Ok(LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(
            MaterializedCteScan::new(
                id,
                "c",
                Arc::new(DFSchema::try_from_qualified_schema(qualifier, &schema)?),
            ),
        )))
    }

    /// A union whose schema is the schema of its first input, so that type
    /// coercion changes the type of its column.
    fn uncoerced_union(left: ScalarValue, right: ScalarValue) -> Result<Arc<LogicalPlan>> {
        let one_row = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::empty()),
        }));
        let inputs = [left, right]
            .into_iter()
            .map(|value| {
                Projection::try_new(vec![lit(value).alias("a")], Arc::clone(&one_row))
                    .map(|p| Arc::new(LogicalPlan::Projection(p)))
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = Arc::clone(inputs[0].schema());
        Ok(Arc::new(LogicalPlan::Union(Union { inputs, schema })))
    }

    /// The id, qualifier, and type of each materialized CTE scan in `plan`,
    /// also in subqueries, ordered by qualifier.
    fn cte_scan_fields(plan: &LogicalPlan) -> Result<Vec<(MaterializedCteId, String, DataType)>> {
        let mut fields = vec![];
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) = node {
                let (qualifier, field) = scan.schema.qualified_field(0);
                fields.push((
                    scan.id,
                    qualifier.map(|q| q.to_string()).unwrap_or_default(),
                    field.data_type().clone(),
                ));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        fields.sort_by(|a, b| a.1.cmp(&b.1));
        Ok(fields)
    }

    #[test]
    fn materialized_cte_scans_use_coerced_body_type() -> Result<()> {
        let id = MaterializedCteId::next();
        let body = uncoerced_union(ScalarValue::Null, ScalarValue::Int64(Some(1)))?;
        let subquery = LogicalPlanBuilder::from(cte_scan(id, "d", &DataType::Null)?)
            .project(vec![col("d.a") + lit(1_i32)])?
            .build()?;
        let continuation = LogicalPlanBuilder::from(cte_scan(id, "c", &DataType::Null)?)
            .filter(in_subquery(col("c.a"), Arc::new(subquery)))?
            .project(vec![col("c.a"), col("c.a") + lit(1_i32)])?
            .build()?;
        let plan = LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
            MaterializedCte::try_new(id, "c", body, Arc::new(continuation))?,
        ));

        let analyzed = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(plan, &ConfigOptions::default(), |_, _| {})?;

        assert_eq!(
            cte_scan_fields(&analyzed)?,
            vec![
                (id, "c".to_string(), DataType::Int64),
                (id, "d".to_string(), DataType::Int64),
            ]
        );
        let (qualifier, field) = analyzed.schema().qualified_field(0);
        assert_eq!(qualifier, Some(&TableReference::bare("c")));
        assert_eq!(field.data_type(), &DataType::Int64);
        assert_snapshot!(
            analyzed,
            @r"
        MaterializedCte: name=c
          Union
            Projection: CAST(NULL AS Int64) AS a
              EmptyRelation: rows=1
            Projection: Int64(1) AS a
              EmptyRelation: rows=1
          Projection: c.a, c.a + CAST(Int32(1) AS Int64)
            Filter: c.a IN (<subquery>)
              Subquery:
                Projection: d.a + CAST(Int32(1) AS Int64)
                  MaterializedCteScan: name=c
              MaterializedCteScan: name=c
        "
        );
        Ok(())
    }

    #[test]
    fn materialized_cte_scans_use_coerced_body_type_for_arrow_types() -> Result<()> {
        let cases = [
            (
                ScalarValue::Null,
                ScalarValue::Int64(Some(1)),
                DataType::Int64,
            ),
            (
                ScalarValue::Int32(Some(1)),
                ScalarValue::Int64(Some(1)),
                DataType::Int64,
            ),
            (
                ScalarValue::Float32(Some(1.0)),
                ScalarValue::Float64(Some(1.0)),
                DataType::Float64,
            ),
            (
                ScalarValue::Decimal128(Some(1), 5, 2),
                ScalarValue::Int64(Some(1)),
                DataType::Decimal128(22, 2),
            ),
            (
                ScalarValue::Utf8(Some("x".to_string())),
                ScalarValue::LargeUtf8(Some("x".to_string())),
                DataType::LargeUtf8,
            ),
            (
                ScalarValue::Null,
                ScalarValue::Utf8View(Some("x".to_string())),
                DataType::Utf8View,
            ),
            (
                ScalarValue::Binary(Some(vec![1])),
                ScalarValue::LargeBinary(Some(vec![1])),
                DataType::LargeBinary,
            ),
        ];
        for (left, right, expected) in cases {
            let case = format!("{left:?} UNION {right:?}");
            let id = MaterializedCteId::next();
            let body = uncoerced_union(left, right)?;
            let data_type = body.schema().field(0).data_type().clone();
            assert_ne!(data_type, expected, "{case}");
            let continuation = LogicalPlanBuilder::from(cte_scan(id, "c", &data_type)?)
                .filter(exists(Arc::new(cte_scan(id, "d", &data_type)?)))?
                .project(vec![col("c.a")])?
                .build()?;
            let plan = LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                MaterializedCte::try_new(id, "c", body, Arc::new(continuation))?,
            ));

            let analyzed = TypeCoercion::new().analyze(plan, &ConfigOptions::default())?;

            assert_eq!(
                cte_scan_fields(&analyzed)?,
                vec![
                    (id, "c".to_string(), expected.clone()),
                    (id, "d".to_string(), expected.clone()),
                ],
                "{case}"
            );
            let (qualifier, field) = analyzed.schema().qualified_field(0);
            assert_eq!(qualifier, Some(&TableReference::bare("c")), "{case}");
            assert_eq!(field.data_type(), &expected, "{case}");
        }
        Ok(())
    }

    #[test]
    fn materialized_cte_scan_schema_stops_at_nested_occurrence() -> Result<()> {
        let id = MaterializedCteId::next();
        let other = MaterializedCteId::next();
        let unrelated = MaterializedCteId::next();
        let body_schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        // Another CTE whose body and continuation read the CTE `id`.
        let nested_other = MaterializedCte::try_new(
            other,
            "n",
            Arc::new(cte_scan(id, "e", &DataType::Null)?),
            Arc::new(cte_scan(id, "f", &DataType::Null)?),
        )?;
        // A nested occurrence of the CTE `id`, which owns the scans below it.
        let nested_same = MaterializedCte::try_new(
            id,
            "c",
            empty_with_type(DataType::Int32),
            Arc::new(cte_scan(id, "g", &DataType::Int32)?),
        )?;
        let continuation = LogicalPlanBuilder::from(cte_scan(id, "c", &DataType::Null)?)
            .filter(exists(Arc::new(cte_scan(id, "d", &DataType::Null)?)))?
            .union(LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                nested_other,
            )))?
            .union(LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(
                nested_same,
            )))?
            .union(cte_scan(unrelated, "h", &DataType::Null)?)?
            .build()?;

        let continuation = with_materialized_cte_scan_schema(continuation, id, &body_schema)?;

        assert_eq!(
            cte_scan_fields(&continuation)?,
            vec![
                (id, "c".to_string(), DataType::Int64),
                (id, "d".to_string(), DataType::Int64),
                (id, "e".to_string(), DataType::Int64),
                (id, "f".to_string(), DataType::Int64),
                (id, "g".to_string(), DataType::Int32),
                (unrelated, "h".to_string(), DataType::Null),
            ]
        );
        Ok(())
    }
}
