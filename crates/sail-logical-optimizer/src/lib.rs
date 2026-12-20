// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::optimizer::analyzer::resolve_grouping_function::ResolveGroupingFunction;
use datafusion::optimizer::common_subexpr_eliminate::CommonSubexprEliminate;
use datafusion::optimizer::decorrelate_predicate_subquery::DecorrelatePredicateSubquery;
use datafusion::optimizer::optimize_projections::OptimizeProjections;
use datafusion::optimizer::push_down_limit::PushDownLimit as DataFusionPushDownLimit;
use datafusion::optimizer::scalar_subquery_to_join::ScalarSubqueryToJoin;
use datafusion::optimizer::{Analyzer, AnalyzerRule, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::logical_plan::{Projection, Window};
use datafusion_expr::{Expr, LogicalPlan};
use sail_function::scalar::datetime::timestamp_range_order::TimestampRangeOrder;
use sail_logical_plan::session_timestamp::{
    extract_timestamp_range_order_timezone, is_timestamp_range_order_logical_expr,
    wrap_timestamp_range_order,
};

mod correlated_limit;
mod deduplicate;
mod eliminate_sorts;
mod float_decimal_keys;
mod grouped_scalar_subquery;
mod input_file_metadata;
mod lateral_join;
mod nested_cast;
mod partition_sensitive_subquery;
mod prune_seeded_random;
mod resolve_lambda_variables;
mod rewrite_binary_grouping;
mod scalar_iterator_udf;
mod scalar_subquery_domain;
mod scalar_subquery_keys;
mod session_timestamp;
mod simplify_expressions;
mod subquery_aliases;
pub mod type_coercion;

pub use correlated_limit::exists_by_count;
use eliminate_sorts::EliminateSorts;
pub use eliminate_sorts::{is_order_irrelevant_aggregate, push_down_left_semi_anti_join};
use float_decimal_keys::RestorePredicateSubqueryCastKeys;
use input_file_metadata::PushDownLimit;
use lateral_join::DecorrelateLateralProjection;
pub use nested_cast::rewrite_nested_nullability_casts;
pub use partition_sensitive_subquery::pull_up_correlated_filters_in_predicate_subquery;
use prune_seeded_random::PruneSeededRandomColumns;
use resolve_lambda_variables::ResolveLambdaVariables;
use rewrite_binary_grouping::RewriteBinaryGrouping;
use scalar_iterator_udf::ExtractScalarIteratorUDF;
use scalar_subquery_keys::{NormalizePredicateSubqueryKeys, NormalizeScalarSubqueryKeys};

use crate::type_coercion::TypeCoercion;

pub fn default_analyzer_rules() -> Vec<Arc<dyn AnalyzerRule + Send + Sync>> {
    // Sail's `TypeCoercion` replaces DataFusion's, whose implementation is incorrect for Spark.
    let Analyzer {
        function_rewrites: _,
        rules: built_in_rules,
    } = Analyzer::default();
    let mut rules: Vec<Arc<dyn AnalyzerRule + Send + Sync>> = vec![
        Arc::new(ResolveLambdaVariables),
        Arc::new(subquery_aliases::NormalizeSubqueryAliases),
    ];
    rules.extend(built_in_rules.into_iter().map(|rule| {
        if rule.name() == datafusion::optimizer::analyzer::type_coercion::TypeCoercion::new().name()
        {
            Arc::new(TypeCoercion::new())
        } else {
            rule
        }
    }));
    // Iterator UDFs need partition streams and must be extracted before scalar folding.
    rules.push(Arc::new(ExtractScalarIteratorUDF));
    rules
}

/// Runs view/out-of-band analysis rules (`ResolveLambdaVariables`, `NormalizeSubqueryAliases`,
/// `ResolveGroupingFunction`, and Sail's session-aware `TypeCoercion`), omitting
/// `ExtractScalarIteratorUDF` so full query analysis extracts iterator UDFs once.
pub fn analyze_view_plan(mut plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    let rules: [Arc<dyn AnalyzerRule + Send + Sync>; 4] = [
        Arc::new(ResolveLambdaVariables),
        Arc::new(subquery_aliases::NormalizeSubqueryAliases),
        Arc::new(ResolveGroupingFunction::new()),
        Arc::new(TypeCoercion::new()),
    ];
    for rule in rules {
        plan = rule.analyze(plan, config)?;
    }
    Ok(plan)
}

pub fn default_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let Optimizer { rules } = Optimizer::default();
    // Custom rules are prepended so they run before DataFusion's built-in rules.
    // `DecorrelateLateralProjection` must run before `DecorrelateLateralJoin`
    // because it handles the simple case where OuterRef only appears in
    // Projection expressions (e.g. `LATERAL (SELECT t1.a + 1)`), rewriting
    // it into a CrossJoin + Projection. The remaining complex cases (OuterRef
    // in Filter/Aggregate) are left for DataFusion's `DecorrelateLateralJoin`.
    let mut custom: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        vec![Arc::new(DecorrelateLateralProjection::new())];
    for rule in rules {
        if rule.name() == simplify_expressions::SimplifyExpressions::default().name() {
            custom.push(Arc::new(
                simplify_expressions::SimplifyExpressions::default(),
            ));
            continue;
        }
        if rule.name() == deduplicate::SimplifyDeduplicate::default().name() {
            custom.push(Arc::new(deduplicate::SimplifyDeduplicate::default()));
            continue;
        }
        if rule.name() == DecorrelatePredicateSubquery::new().name() {
            // Partition-sensitive operators prevent the decorrelation of the subqueries.
            custom.push(Arc::new(
                partition_sensitive_subquery::PullUpCorrelatedFiltersAbovePartitionSensitiveNodes,
            ));
            // The top-level sort of a correlated subquery prevents its decorrelation.
            custom.push(Arc::new(EliminateSorts));
            // SimplifyExpressions must first fold LIMIT/OFFSET casts into
            // literals. Decorrelate before limit pushdown can turn the sort
            // into a global top-k, and before predicate or scalar subqueries
            // are converted to joins.
            custom.push(Arc::new(correlated_limit::RemoveExistsLimit));
            custom.push(Arc::new(correlated_limit::DecorrelateLimit));
            custom.push(Arc::new(NormalizePredicateSubqueryKeys));
            custom.push(Arc::new(RestorePredicateSubqueryCastKeys));
            custom.push(rule);
            continue;
        }
        if rule.name() == ScalarSubqueryToJoin::new().name() {
            custom.push(Arc::new(
                scalar_subquery_domain::NormalizeScalarSubqueryDomain,
            ));
            custom.push(Arc::new(NormalizeScalarSubqueryKeys));
            custom.push(rule);
            continue;
        }
        if rule.name() == CommonSubexprEliminate::new().name() {
            custom.push(rule);
            custom.push(Arc::new(RestoreWindowTimestampRangeOrder));
            continue;
        }
        if rule.name() == OptimizeProjections::new().name() {
            custom.push(Arc::new(
                deduplicate::OptimizeProjectionsWithGroupingKeys::default(),
            ));
            custom.push(Arc::new(PruneSeededRandomColumns));
            continue;
        }
        if rule.name() == DataFusionPushDownLimit::new().name() {
            // The sorts below the joins of decorrelated subqueries are removed before limit
            // pushdown would turn them into top-k sorts, which select rows and are kept.
            custom.push(Arc::new(EliminateSorts));
            custom.push(Arc::new(PushDownLimit));
            continue;
        }

        custom.push(rule);
    }
    custom.push(Arc::new(RewriteBinaryGrouping));
    // `ResolveLambdaVariables` must run after the built-in rules: constant
    // folding can change the type or nullability of higher-order function
    // arguments, and the lambda variable fields must be refreshed to match.
    custom.push(Arc::new(ResolveLambdaVariables));
    custom
}

/// Restores [`TimestampRangeOrder`] markers onto `LogicalPlan::Window` `ORDER BY` expressions
/// immediately after DataFusion's `CommonSubexprEliminate` hoists them into a child
/// `LogicalPlan::Projection`, keeping the underlying common subexpression deduplicated while
/// preserving `TimestampRangeOrder` directly on `LogicalPlan::Window`.
#[derive(Debug, Default)]
struct RestoreWindowTimestampRangeOrder;

impl OptimizerRule for RestoreWindowTimestampRangeOrder {
    fn name(&self) -> &str {
        "restore_window_timestamp_range_order"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        plan.transform_down_with_subqueries(|node| match node {
            LogicalPlan::Window(window) => restore_window_chain_range_order(window),
            other => Ok(Transformed::no(other)),
        })
    }
}

fn peel_alias_ref(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = alias.expr.as_ref();
    }
    expr
}

fn resolve_hoisted_range_order_in_projections(
    mut col: &Column,
    mut plan: &LogicalPlan,
) -> Option<(Option<Arc<str>>, usize, usize)> {
    let mut depth = 0usize;
    while let LogicalPlan::Projection(proj) = plan {
        let col_idx = proj.schema.index_of_column(col).ok()?;
        let proj_expr = proj.expr.get(col_idx)?;
        let inner = peel_alias_ref(proj_expr);
        if let Some(tz_opt) = extract_timestamp_range_order_timezone(inner) {
            return Some((tz_opt, depth, col_idx));
        }
        if let Expr::Column(next_col) = inner {
            col = next_col;
            plan = proj.input.as_ref();
            depth += 1;
        } else {
            return None;
        }
    }
    None
}

fn chain_has_hoisted_range_order(top_window: &Window) -> bool {
    let mut window_refs = vec![top_window];
    let mut cur = top_window.input.as_ref();
    while let LogicalPlan::Window(w) = cur {
        window_refs.push(w);
        cur = w.input.as_ref();
    }
    if !matches!(cur, LogicalPlan::Projection(_)) {
        return false;
    }
    window_refs.iter().any(|w| {
        w.window_expr.iter().any(|expr| {
            let mut found = false;
            let _ = expr.apply(|e| {
                if let Expr::WindowFunction(wf) = e
                    && let Some(first_sort) = wf.params.order_by.first()
                    && !is_timestamp_range_order_logical_expr(&first_sort.expr)
                    && let Expr::Column(col) = peel_alias_ref(&first_sort.expr)
                    && resolve_hoisted_range_order_in_projections(col, cur).is_some()
                {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            });
            found
        })
    })
}

fn unwrap_outer_timestamp_range_order(expr: Expr) -> Option<Expr> {
    match expr {
        Expr::Alias(mut alias) => {
            let inner = unwrap_outer_timestamp_range_order(*alias.expr)?;
            *alias.expr = inner;
            Some(Expr::Alias(alias))
        }
        Expr::ScalarFunction(func) if func.func.inner().is::<TimestampRangeOrder>() => {
            func.args.into_iter().next()
        }
        _ => None,
    }
}

fn strip_range_order_from_projection_chain(
    plan: LogicalPlan,
    depth: usize,
    slots_to_strip: &BTreeSet<(usize, usize)>,
    max_depth: usize,
) -> Result<LogicalPlan> {
    let LogicalPlan::Projection(mut proj) = plan else {
        return Ok(plan);
    };
    if depth < max_depth {
        proj.input = Arc::new(strip_range_order_from_projection_chain(
            Arc::unwrap_or_clone(proj.input),
            depth + 1,
            slots_to_strip,
            max_depth,
        )?);
    }
    let name_preserver = NamePreserver::new_for_projection();
    let mut changed = false;
    for &(_, col_idx) in slots_to_strip.range((depth, 0)..=(depth, usize::MAX)) {
        if let Some(slot) = proj.expr.get_mut(col_idx) {
            let saved = name_preserver.save(slot);
            let taken = std::mem::replace(slot, datafusion_expr::lit(false));
            if let Some(stripped) = unwrap_outer_timestamp_range_order(taken) {
                *slot = saved.restore(stripped);
                changed = true;
            } else {
                // Restore untouched expression if already unwrapped.
                *slot = taken;
            }
        }
    }
    if changed {
        Projection::try_new(proj.expr, proj.input).map(LogicalPlan::Projection)
    } else {
        Ok(LogicalPlan::Projection(proj))
    }
}

fn sync_window_group_range_order(
    window_exprs: Vec<Expr>,
    name_preserver: &NamePreserver,
) -> Result<Vec<Expr>> {
    let mut marker_tz = None;
    for expr in &window_exprs {
        let _ = expr.apply(|e| {
            if let Expr::WindowFunction(wf) = e
                && let Some(first_sort) = wf.params.order_by.first()
                && let Some(tz_opt) = extract_timestamp_range_order_timezone(&first_sort.expr)
            {
                marker_tz = Some(tz_opt);
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if marker_tz.is_some() {
            break;
        }
    }
    let Some(tz_opt) = marker_tz else {
        return Ok(window_exprs);
    };
    window_exprs
        .into_iter()
        .map(|expr| {
            let saved = name_preserver.save(&expr);
            let res = expr.transform_up(|mut e| {
                if let Expr::WindowFunction(ref mut wf) = e
                    && let Some(first_sort) = wf.params.order_by.first_mut()
                    && !is_timestamp_range_order_logical_expr(&first_sort.expr)
                {
                    let inner =
                        std::mem::replace(&mut first_sort.expr, datafusion_expr::lit(false));
                    first_sort.expr = wrap_timestamp_range_order(inner, tz_opt.clone());
                    return Ok(Transformed::yes(e));
                }
                Ok(Transformed::no(e))
            })?;
            Ok(saved.restore(res.data))
        })
        .collect()
}

fn restore_window_chain_range_order(window: Window) -> Result<Transformed<LogicalPlan>> {
    if !chain_has_hoisted_range_order(&window) {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }

    let mut window_expr_groups = Vec::new();
    let mut base_plan = LogicalPlan::Window(window);
    while let LogicalPlan::Window(Window {
        input, window_expr, ..
    }) = base_plan
    {
        window_expr_groups.push(window_expr);
        base_plan = Arc::unwrap_or_clone(input);
    }

    let name_preserver = NamePreserver::new_for_projection();
    let mut slots_to_strip = BTreeSet::new();
    let mut rewritten_groups = Vec::with_capacity(window_expr_groups.len());

    for group in window_expr_groups {
        let rewritten = group
            .into_iter()
            .map(|expr| {
                let saved = name_preserver.save(&expr);
                let res = expr.transform_up(|mut e| {
                    if let Expr::WindowFunction(ref mut wf) = e
                        && let Some(first_sort) = wf.params.order_by.first_mut()
                        && !is_timestamp_range_order_logical_expr(&first_sort.expr)
                    {
                        let resolved = if let Expr::Column(col) = peel_alias_ref(&first_sort.expr) {
                            resolve_hoisted_range_order_in_projections(col, &base_plan).map(
                                |(tz_opt, depth, col_idx)| (col.clone(), tz_opt, depth, col_idx),
                            )
                        } else {
                            None
                        };
                        if let Some((col, tz_opt, depth, col_idx)) = resolved {
                            slots_to_strip.insert((depth, col_idx));
                            first_sort.expr = wrap_timestamp_range_order(Expr::Column(col), tz_opt);
                            return Ok(Transformed::yes(e));
                        }
                    }
                    Ok(Transformed::no(e))
                })?;
                Ok(saved.restore(res.data))
            })
            .collect::<Result<Vec<_>>>()?;
        rewritten_groups.push(sync_window_group_range_order(rewritten, &name_preserver)?);
    }

    let max_depth = slots_to_strip.iter().map(|&(d, _)| d).max().unwrap_or(0);
    let stripped_base =
        strip_range_order_from_projection_chain(base_plan, 0, &slots_to_strip, max_depth)?;

    let rebuilt = rewritten_groups
        .into_iter()
        .rev()
        .try_fold(stripped_base, |child, exprs| {
            Window::try_new(exprs, Arc::new(child)).map(LogicalPlan::Window)
        })?;
    Ok(Transformed::yes(rebuilt))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_optimizer_rules_eliminate_sorts_before_decorrelation_and_limit_pushdown() {
        let names = default_optimizer_rules()
            .iter()
            .map(|rule| rule.name().to_string())
            .collect::<Vec<_>>();
        let positions = names
            .iter()
            .enumerate()
            .filter(|(_, name)| *name == "eliminate_sorts")
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        let position = |name: &str| names.iter().position(|n| n == name);
        assert_eq!(positions.len(), 2, "{names:?}");
        assert!(position(DecorrelatePredicateSubquery::new().name()) > Some(positions[0]));
        assert!(position("decorrelate_limit") > Some(positions[0]));
        assert!(position(ScalarSubqueryToJoin::new().name()) > Some(positions[0]));
        assert!(position(ScalarSubqueryToJoin::new().name()) < Some(positions[1]));
        assert_eq!(position(PushDownLimit.name()), Some(positions[1] + 1));
    }

    #[test]
    fn default_optimizer_rules_decorrelate_limits_before_subqueries() {
        let names = default_optimizer_rules()
            .iter()
            .map(|rule| rule.name().to_string())
            .collect::<Vec<_>>();
        let position = |name: &str| names.iter().position(|n| n == name);
        assert!(position("remove_exists_limit").is_some());
        assert!(position("remove_exists_limit") < position("decorrelate_limit"));
        assert!(
            position("decorrelate_limit") < position(DecorrelatePredicateSubquery::new().name())
        );
        assert!(position("decorrelate_limit") < position(ScalarSubqueryToJoin::new().name()));
    }

    #[test]
    fn default_analyzer_rules_skip_datafusion_type_coercion() {
        let Analyzer {
            function_rewrites: _,
            rules: datafusion_built_in_rules,
        } = Analyzer::default();
        assert!(
            datafusion_built_in_rules
                .iter()
                .any(|r| r.name() == "type_coercion")
        );

        let datafusion_built_in_rules: Vec<_> = datafusion_built_in_rules
            .into_iter()
            .filter(|r| r.name() != "type_coercion")
            .collect();
        assert!(
            !datafusion_built_in_rules
                .iter()
                .any(|r| r.name() == "type_coercion")
        );

        let rules = default_analyzer_rules();
        let datafusion_analyzer_names: Vec<&str> = datafusion_built_in_rules
            .iter()
            .map(|rule| rule.name())
            .collect();
        let actual_datafusion_analyzer_names: Vec<&str> = rules
            .iter()
            .map(|rule| rule.name())
            .filter(|name| datafusion_analyzer_names.contains(name))
            .collect();
        assert_eq!(
            datafusion_analyzer_names, actual_datafusion_analyzer_names,
            "the custom analyzer rules should include all the default DataFusion analyzer rules except type_coercion in the same order"
        );
    }
}
