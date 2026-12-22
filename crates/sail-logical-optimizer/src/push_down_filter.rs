// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/push_down_filter.rs

//! [`PushDownFilter`] applies filters as early as possible while upholding Sail's
//! Left-to-Right Fallibility Barrier Invariant so fallible expressions never move
//! ahead of an earlier guard or join/unnest boundary.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::optimizer::simplify_expressions::simplify_predicates;
use datafusion::optimizer::utils::is_restrict_null_predicate;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::instant::Instant;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, Result, ScalarValue, TableReference, assert_eq_or_internal_err, internal_err,
    plan_err, qualified_name,
};
use datafusion_expr::expr_rewriter::replace_col;
use datafusion_expr::logical_plan::{Join, JoinType, LogicalPlan, MaterializedCtePlan};
use datafusion_expr::utils::{
    conjunction, expr_to_columns, split_conjunction, split_conjunction_owned,
};
use datafusion_expr::{
    BinaryExpr, Distinct, EmptyRelation, Expr, ExpressionPlacement, Filter, Operator, Projection,
    TableProviderFilterPushDown, and, or,
};
use indexmap::IndexSet;
use itertools::Itertools;
use log::{Level, debug, log_enabled};

use crate::lower_spark_casts::expr_can_fail;

/// Optimizer rule for pushing (moving) filter expressions down in a plan so
/// they are applied as early as possible.
#[derive(Default, Debug)]
pub struct PushDownFilter {}

/// For a given JOIN type, determine whether each input of the join is preserved
/// for post-join (`WHERE` clause) filters.
fn lr_is_preserved(join_type: JoinType) -> (bool, bool) {
    match join_type {
        JoinType::Inner => (true, true),
        JoinType::Left => (true, false),
        JoinType::Right => (false, true),
        JoinType::Full => (false, false),
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark => (true, false),
        JoinType::RightSemi | JoinType::RightAnti | JoinType::RightMark => (false, true),
    }
}

/// See [`JoinType::on_lr_is_preserved`] for details.
fn on_lr_is_preserved(join_type: JoinType) -> (bool, bool) {
    join_type.on_lr_is_preserved()
}

/// Evaluates the columns referenced in the given expression to see if they refer
/// only to the left or right columns.
#[derive(Debug)]
struct ColumnChecker<'a> {
    /// schema of left join input
    left_schema: &'a DFSchema,
    /// columns in left_schema, computed on demand
    left_columns: Option<HashSet<ColumnReference<'a>>>,
    /// schema of right join input
    right_schema: &'a DFSchema,
    /// columns in right_schema, computed on demand
    right_columns: Option<HashSet<ColumnReference<'a>>>,
}

impl<'a> ColumnChecker<'a> {
    fn new(left_schema: &'a DFSchema, right_schema: &'a DFSchema) -> Self {
        Self {
            left_schema,
            left_columns: None,
            right_schema,
            right_columns: None,
        }
    }

    /// Return true if the expression references only columns from the left side of the join.
    fn is_left_only(&mut self, predicate: &Expr) -> bool {
        let left_columns = self
            .left_columns
            .get_or_insert_with(|| schema_columns(self.left_schema));
        has_all_column_refs(predicate, left_columns)
    }

    /// Return true if the expression references only columns from the right side of the join.
    fn is_right_only(&mut self, predicate: &Expr) -> bool {
        let right_columns = self
            .right_columns
            .get_or_insert_with(|| schema_columns(self.right_schema));
        has_all_column_refs(predicate, right_columns)
    }
}

/// Splits `predicates` into `(push_predicates, keep_predicates)` while preserving
/// left-to-right evaluation order for fallible expressions. Once any earlier conjunct
/// stays in `keep_predicates`, every subsequent conjunct where [`expr_can_fail`] holds
/// is also forced into `keep_predicates`.
fn split_pushable_with_fallibility_barrier<F>(
    predicates: Vec<Expr>,
    schema: &DFSchema,
    mut can_push: F,
) -> Result<(Vec<Expr>, Vec<Expr>)>
where
    F: FnMut(&Expr) -> Result<bool>,
{
    let mut push_predicates = Vec::new();
    let mut keep_predicates = Vec::new();
    let mut barrier = false;
    for expr in predicates {
        if (barrier && expr_can_fail(&expr, Some(schema))) || !can_push(&expr)? {
            barrier = true;
            keep_predicates.push(expr);
        } else {
            push_predicates.push(expr);
        }
    }
    Ok((push_predicates, keep_predicates))
}

/// Determine whether the predicate can evaluate as the join conditions.
fn can_evaluate_as_join_condition(predicate: &Expr) -> Result<bool> {
    Ok(!predicate.exists(|expr| match expr {
        Expr::Exists { .. }
        | Expr::InSubquery(_)
        | Expr::SetComparison(_)
        | Expr::ScalarSubquery(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::Unnest(_) => Ok(true),
        Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::Placeholder(_)
        | Expr::ScalarVariable(_, _)
        | Expr::Alias(_)
        | Expr::BinaryExpr(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Negative(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::InList { .. }
        | Expr::ScalarFunction(_)
        | Expr::HigherOrderFunction(_)
        | Expr::Lambda(_)
        | Expr::LambdaVariable(_) => Ok(false),
        _ => internal_err!("Unsupported predicate type"),
    })?)
}

/// Examine OR clauses to see if any useful clauses can be extracted and pushed down.
fn extract_or_clauses_for_join<'a>(
    filters: &'a [Expr],
    schema_cols: &'a HashSet<ColumnReference>,
    join_schema: &'a DFSchema,
) -> impl Iterator<Item = Expr> + 'a {
    // New formed OR clauses and their column references.
    filters.iter().filter_map(move |expr| {
        if expr_can_fail(expr, Some(join_schema)) {
            return None;
        }
        if let Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) = expr
        {
            let left_expr = extract_or_clause(left.as_ref(), schema_cols);
            let right_expr = extract_or_clause(right.as_ref(), schema_cols);

            // If nothing can be extracted from any sub clauses, do nothing for this OR clause.
            if let (Some(left_expr), Some(right_expr)) = (left_expr, right_expr) {
                return Some(or(left_expr, right_expr));
            }
        }
        None
    })
}

/// Extract qual from OR sub-clause.
fn extract_or_clause(expr: &Expr, schema_columns: &HashSet<ColumnReference>) -> Option<Expr> {
    let mut predicate = None;

    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::Or,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            if let (Some(l_expr), Some(r_expr)) = (l_expr, r_expr) {
                predicate = Some(or(l_expr, r_expr));
            }
        }
        Expr::BinaryExpr(BinaryExpr {
            left: l_expr,
            op: Operator::And,
            right: r_expr,
        }) => {
            let l_expr = extract_or_clause(l_expr, schema_columns);
            let r_expr = extract_or_clause(r_expr, schema_columns);

            match (l_expr, r_expr) {
                (Some(l_expr), Some(r_expr)) => {
                    predicate = Some(and(l_expr, r_expr));
                }
                (Some(l_expr), None) => {
                    predicate = Some(l_expr);
                }
                (None, Some(r_expr)) => {
                    predicate = Some(r_expr);
                }
                (None, None) => {
                    predicate = None;
                }
            }
        }
        _ => {
            if has_all_column_refs(expr, schema_columns) {
                predicate = Some(expr.clone());
            }
        }
    }

    predicate
}

/// Push down join/cross-join predicates while preserving the Join Fallibility Barrier.
fn push_down_all_join(
    predicates: Vec<Expr>,
    inferred_join_predicates: Vec<Expr>,
    mut join: Join,
    on_filter: Vec<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    let is_inner_join = join.join_type == JoinType::Inner;
    let (left_preserved, mut right_preserved) = lr_is_preserved(join.join_type);
    let (on_left_preserved, mut on_right_preserved) = on_lr_is_preserved(join.join_type);

    if join.null_aware {
        right_preserved = false;
        on_right_preserved = false;
    }

    let left_schema = join.left.schema();
    let right_schema = join.right.schema();
    let join_schema = Arc::clone(&join.schema);

    let left_schema_columns = schema_columns(left_schema.as_ref());
    let right_schema_columns = schema_columns(right_schema.as_ref());

    let mut left_push = vec![];
    let mut right_push = vec![];
    let mut keep_predicates = vec![];
    let mut join_conditions = vec![];
    let mut checker = ColumnChecker::new(left_schema, right_schema);
    for predicate in predicates {
        // Never move a fallible parent WHERE conjunct into left_push, right_push, or
        // join_conditions: it must remain above the Join so it cannot execute before
        // join matching, ON filters, or on unmatched rows, nor be hoisted onto TableScan
        // via ExtractEquijoinPredicate + FilterNullJoinKeys on subsequent passes.
        if expr_can_fail(&predicate, Some(join_schema.as_ref())) {
            keep_predicates.push(predicate);
        } else if left_preserved && checker.is_left_only(&predicate) {
            left_push.push(predicate);
        } else if right_preserved && checker.is_right_only(&predicate) {
            right_push.push(predicate);
        } else if is_inner_join && can_evaluate_as_join_condition(&predicate)? {
            join_conditions.push(predicate);
        } else {
            keep_predicates.push(predicate);
        }
    }

    // Push predicates inferred from the join expression
    for predicate in inferred_join_predicates {
        if checker.is_left_only(&predicate) {
            if !expr_can_fail(&predicate, Some(left_schema.as_ref())) {
                left_push.push(predicate);
            }
        } else if checker.is_right_only(&predicate)
            && !expr_can_fail(&predicate, Some(right_schema.as_ref()))
        {
            right_push.push(predicate);
        }
    }

    let mut on_filter_join_conditions = vec![];
    for on in on_filter {
        if expr_can_fail(&on, Some(join_schema.as_ref())) {
            on_filter_join_conditions.push(on);
        } else if on_left_preserved && checker.is_left_only(&on) {
            left_push.push(on);
        } else if on_right_preserved && checker.is_right_only(&on) {
            right_push.push(on);
        } else {
            on_filter_join_conditions.push(on);
        }
    }

    // Extract from OR clause, generate new predicates for both sides of join if possible.
    if left_preserved {
        left_push.extend(extract_or_clauses_for_join(
            &keep_predicates,
            &left_schema_columns,
            join_schema.as_ref(),
        ));
        left_push.extend(extract_or_clauses_for_join(
            &join_conditions,
            &left_schema_columns,
            join_schema.as_ref(),
        ));
    }
    if right_preserved {
        right_push.extend(extract_or_clauses_for_join(
            &keep_predicates,
            &right_schema_columns,
            join_schema.as_ref(),
        ));
        right_push.extend(extract_or_clauses_for_join(
            &join_conditions,
            &right_schema_columns,
            join_schema.as_ref(),
        ));
    }

    if on_left_preserved {
        left_push.extend(extract_or_clauses_for_join(
            &on_filter_join_conditions,
            &left_schema_columns,
            join_schema.as_ref(),
        ));
    }
    if on_right_preserved {
        right_push.extend(extract_or_clauses_for_join(
            &on_filter_join_conditions,
            &right_schema_columns,
            join_schema.as_ref(),
        ));
    }

    // Keep ON filter conditions before any non-fallible WHERE conditions moved into the join.
    let join_conditions_empty = join_conditions.is_empty();
    on_filter_join_conditions.extend(join_conditions);
    join.filter = conjunction(on_filter_join_conditions);

    if join_conditions_empty && left_push.is_empty() && right_push.is_empty() {
        return Ok(Transformed::no(with_filters(
            keep_predicates,
            LogicalPlan::Join(join),
        )));
    }

    if let Some(predicate) = conjunction(left_push) {
        join.left = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.left)));
    }

    if let Some(predicate) = conjunction(right_push) {
        join.right = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
    }

    Ok(Transformed::yes(with_filters(
        keep_predicates,
        LogicalPlan::Join(join),
    )))
}

fn push_down_join(
    mut join: Join,
    parent_predicate: Option<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    let predicates = parent_predicate.map_or_else(Vec::new, split_conjunction_owned);

    let on_filters = join
        .filter
        .take()
        .map_or_else(Vec::new, split_conjunction_owned);

    let inferred_join_predicates = with_debug_timing("infer_join_predicates", || {
        infer_join_predicates(&join, &predicates, &on_filters)
    })?;

    if log_enabled!(Level::Debug) {
        debug!(
            "push_down_filter: join_type={:?}, parent_predicates={}, on_filters={}, inferred_join_predicates={}",
            join.join_type,
            predicates.len(),
            on_filters.len(),
            inferred_join_predicates.len()
        );
    }

    if on_filters.is_empty() && predicates.is_empty() && inferred_join_predicates.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Join(join)));
    }

    push_down_all_join(predicates, inferred_join_predicates, join, on_filters)
}

/// Extracts any equi-join predicates from the given filter expressions.
fn infer_join_predicates(
    join: &Join,
    predicates: &[Expr],
    on_filters: &[Expr],
) -> Result<Vec<Expr>> {
    if join.null_aware {
        return Ok(vec![]);
    }

    let join_col_keys = join
        .on
        .iter()
        .filter_map(|(l, r)| {
            let left_col = l.try_as_col()?;
            let right_col = r.try_as_col()?;
            Some((left_col, right_col))
        })
        .collect::<Vec<_>>();

    let join_type = join.join_type;

    let mut inferred_predicates = InferredPredicates::new(join_type);

    infer_join_predicates_from_predicates(
        &join_col_keys,
        predicates,
        join.schema.as_ref(),
        &mut inferred_predicates,
    )?;

    infer_join_predicates_from_on_filters(
        &join_col_keys,
        join_type,
        on_filters,
        join.schema.as_ref(),
        &mut inferred_predicates,
    )?;

    Ok(inferred_predicates.predicates)
}

struct InferredPredicates {
    predicates: Vec<Expr>,
    is_inner_join: bool,
}

impl InferredPredicates {
    fn new(join_type: JoinType) -> Self {
        Self {
            predicates: vec![],
            is_inner_join: join_type == JoinType::Inner,
        }
    }

    fn try_build_predicate(
        &mut self,
        predicate: Expr,
        replace_map: &HashMap<&Column, &Column>,
    ) -> Result<()> {
        if self.is_inner_join
            || matches!(
                is_restrict_null_predicate(predicate.clone(), replace_map.keys().copied()),
                Ok(true)
            )
        {
            self.predicates.push(replace_col(predicate, replace_map)?);
        }

        Ok(())
    }
}

fn infer_join_predicates_from_predicates(
    join_col_keys: &[(&Column, &Column)],
    predicates: &[Expr],
    join_schema: &DFSchema,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    infer_join_predicates_impl::<true, true>(
        join_col_keys,
        predicates,
        join_schema,
        inferred_predicates,
    )
}

fn infer_join_predicates_from_on_filters(
    join_col_keys: &[(&Column, &Column)],
    join_type: JoinType,
    on_filters: &[Expr],
    join_schema: &DFSchema,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    match join_type {
        JoinType::Full | JoinType::LeftAnti | JoinType::RightAnti => Ok(()),
        JoinType::Inner => infer_join_predicates_impl::<true, true>(
            join_col_keys,
            on_filters,
            join_schema,
            inferred_predicates,
        ),
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftMark => {
            infer_join_predicates_impl::<true, false>(
                join_col_keys,
                on_filters,
                join_schema,
                inferred_predicates,
            )
        }
        JoinType::Right | JoinType::RightSemi | JoinType::RightMark => {
            infer_join_predicates_impl::<false, true>(
                join_col_keys,
                on_filters,
                join_schema,
                inferred_predicates,
            )
        }
    }
}

fn infer_join_predicates_impl<
    const ENABLE_LEFT_TO_RIGHT: bool,
    const ENABLE_RIGHT_TO_LEFT: bool,
>(
    join_col_keys: &[(&Column, &Column)],
    input_predicates: &[Expr],
    join_schema: &DFSchema,
    inferred_predicates: &mut InferredPredicates,
) -> Result<()> {
    let mut join_cols_to_replace = HashMap::new();
    for predicate in input_predicates {
        if expr_can_fail(predicate, Some(join_schema)) {
            continue;
        }
        join_cols_to_replace.clear();

        for &col in &predicate.column_refs() {
            for (l, r) in join_col_keys.iter() {
                if ENABLE_LEFT_TO_RIGHT && col == *l {
                    join_cols_to_replace.insert(col, *r);
                    break;
                }
                if ENABLE_RIGHT_TO_LEFT && col == *r {
                    join_cols_to_replace.insert(col, *l);
                    break;
                }
            }
        }
        if join_cols_to_replace.is_empty() {
            continue;
        }

        inferred_predicates.try_build_predicate(predicate.clone(), &join_cols_to_replace)?;
    }
    Ok(())
}

/// Whether `expr` depends on any of the columns named in `names`.
fn references_any_column(expr: &Expr, names: &HashSet<String>) -> Result<bool> {
    let mut found = false;
    expr.apply(|e| {
        let outer_refs = match e {
            Expr::Column(col) => {
                if names.contains(&col.name) {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            Expr::Exists(exists) => &exists.subquery.outer_ref_columns,
            Expr::InSubquery(in_subquery) => &in_subquery.subquery.outer_ref_columns,
            Expr::ScalarSubquery(subquery) => &subquery.outer_ref_columns,
            Expr::SetComparison(set_comparison) => &set_comparison.subquery.outer_ref_columns,
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        if outer_refs.iter().any(|outer_ref| {
            matches!(outer_ref, Expr::OuterReferenceColumn(_, c) if names.contains(&c.name))
        }) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

impl OptimizerRule for PushDownFilter {
    fn name(&self) -> &str {
        "push_down_filter"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let _ = config;
        if let LogicalPlan::Join(join) = plan {
            return push_down_join(join, None);
        }

        let LogicalPlan::Filter(mut filter) = plan else {
            return Ok(Transformed::no(plan));
        };

        let filter_schema = Arc::clone(filter.input.schema());
        let predicate = split_conjunction_owned(filter.predicate.clone());
        let old_predicate_len = predicate.len();
        let has_fallible = predicate
            .iter()
            .any(|p| expr_can_fail(p, Some(filter_schema.as_ref())));

        // Preserve exact left-to-right conjunct order whenever any conjunct can fail.
        let new_predicates = if has_fallible {
            predicate
        } else {
            with_debug_timing("simplify_predicates", || simplify_predicates(predicate))?
        };

        if log_enabled!(Level::Debug) {
            debug!(
                "push_down_filter: simplify_predicates old_count={}, new_count={}",
                old_predicate_len,
                new_predicates.len()
            );
        }

        let (new_predicates, reorder_changed) = if has_fallible {
            (new_predicates, false)
        } else {
            reorder_predicates(new_predicates, filter_schema.as_ref())
        };

        let predicates_changed = if old_predicate_len != new_predicates.len() {
            true
        } else {
            let old_predicates = split_conjunction(&filter.predicate);
            new_predicates
                .iter()
                .zip(&old_predicates)
                .any(|(new, old)| new != *old)
                && {
                    let new_predicates: IndexSet<_> = new_predicates.iter().collect();
                    old_predicates
                        .iter()
                        .any(|old| !new_predicates.contains(old))
                }
        };
        if predicates_changed || reorder_changed {
            let Some(new_predicate) = conjunction(new_predicates) else {
                return Ok(Transformed::yes(Arc::unwrap_or_clone(filter.input)));
            };
            filter.predicate = new_predicate;
        }

        if matches!(
            filter.predicate,
            Expr::Literal(ScalarValue::Boolean(Some(false)), _)
        ) {
            return Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::clone(filter.input.schema()),
                },
            )));
        }

        if filter.input.fetch()?.is_some() || filter.input.skip()?.is_some() {
            return Ok(Transformed::new(
                LogicalPlan::Filter(filter),
                predicates_changed || reorder_changed,
                TreeNodeRecursion::Continue,
            ));
        }

        let result = match Arc::unwrap_or_clone(filter.input) {
            LogicalPlan::Filter(mut child_filter) => {
                // Child filters first to preserve execution order.
                let new_predicates: IndexSet<Expr> =
                    split_conjunction_owned(child_filter.predicate)
                        .into_iter()
                        .chain(split_conjunction_owned(filter.predicate))
                        .collect();

                let Some(new_predicate) = conjunction(new_predicates) else {
                    return plan_err!("at least one expression exists");
                };

                child_filter.predicate = new_predicate;
                self.rewrite(LogicalPlan::Filter(child_filter), config)
            }
            LogicalPlan::Repartition(mut repartition) => {
                filter.input = repartition.input;
                repartition.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Repartition(repartition)))
            }
            LogicalPlan::Distinct(distinct) => {
                let distinct = match distinct {
                    Distinct::All(input) => {
                        filter.input = input;
                        Distinct::All(Arc::new(LogicalPlan::Filter(filter)))
                    }
                    Distinct::On(mut distinct) => {
                        filter.input = distinct.input;
                        distinct.input = Arc::new(LogicalPlan::Filter(filter));
                        Distinct::On(distinct)
                    }
                };

                Ok(Transformed::yes(LogicalPlan::Distinct(distinct)))
            }
            LogicalPlan::Sort(mut sort) => {
                filter.input = sort.input;
                sort.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::Sort(sort)))
            }
            LogicalPlan::SubqueryAlias(mut subquery_alias) => {
                let mut replace_map =
                    HashMap::with_capacity(subquery_alias.input.schema().fields().len());
                for (i, (qualifier, field)) in subquery_alias.input.schema().iter().enumerate() {
                    let (sub_qualifier, sub_field) = subquery_alias.schema.qualified_field(i);
                    replace_map.insert(
                        qualified_name(sub_qualifier, sub_field.name()),
                        Expr::Column(Column::new(qualifier.cloned(), field.name())),
                    );
                }

                filter.predicate = replace_cols_by_name(filter.predicate, &replace_map)?;
                filter.input = subquery_alias.input;
                subquery_alias.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(LogicalPlan::SubqueryAlias(subquery_alias)))
            }
            LogicalPlan::Projection(projection) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let (mut result, keep_predicates) = rewrite_projection(predicates, projection)?;
                if result.transformed {
                    result.data = with_filters(keep_predicates, result.data)
                } else {
                    filter.input = Arc::new(result.data);
                    result.data = LogicalPlan::Filter(filter)
                }

                Ok(result)
            }
            LogicalPlan::Unnest(mut unnest) => {
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let mut unnest_struct_columns = vec![];

                for idx in &unnest.struct_type_columns {
                    let (sub_qualifier, field) = unnest.input.schema().qualified_field(*idx);
                    if let DataType::Struct(children) = field.data_type() {
                        let field_name = field.name();
                        for child in children {
                            let child_name = child.name();
                            unnest_struct_columns.push(Column::new(
                                sub_qualifier.cloned(),
                                format!("{field_name}.{child_name}"),
                            ));
                        }
                    }
                }

                let mut accum: HashSet<Column> = HashSet::new();
                // Unnest can drop rows for empty/NULL lists, so never push fallible predicates
                // below Unnest.
                let (non_unnest_predicates, unnest_predicates) =
                    split_pushable_with_fallibility_barrier(
                        predicates,
                        filter_schema.as_ref(),
                        |predicate| {
                            if expr_can_fail(predicate, Some(filter_schema.as_ref())) {
                                return Ok(false);
                            }
                            accum.clear();
                            expr_to_columns(predicate, &mut accum)?;

                            let contains_list_columns = unnest
                                .list_type_columns
                                .iter()
                                .any(|(_, unnest_list)| accum.contains(&unnest_list.output_column));
                            let contains_struct_columns =
                                unnest_struct_columns.iter().any(|c| accum.contains(c));

                            Ok(!contains_list_columns && !contains_struct_columns)
                        },
                    )?;

                let Some(push_predicate) = conjunction(non_unnest_predicates) else {
                    filter.input = Arc::new(LogicalPlan::Unnest(unnest));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                };

                filter.predicate = push_predicate;
                filter.input = unnest.input;
                unnest.input = Arc::new(LogicalPlan::Filter(filter));
                Ok(Transformed::yes(with_filters(
                    unnest_predicates,
                    LogicalPlan::Unnest(unnest),
                )))
            }
            LogicalPlan::Union(mut union) => {
                let mut inputs = Vec::with_capacity(union.inputs.len());
                let mut replace_map = HashMap::with_capacity(union.schema.fields().len());
                for input in union.inputs {
                    replace_map.clear();
                    for (i, (qualifier, field)) in input.schema().iter().enumerate() {
                        let (union_qualifier, union_field) = union.schema.qualified_field(i);
                        replace_map.insert(
                            qualified_name(union_qualifier, union_field.name()),
                            Expr::Column(Column::new(qualifier.cloned(), field.name())),
                        );
                    }

                    let push_predicate =
                        replace_cols_by_name(filter.predicate.clone(), &replace_map)?;
                    inputs.push(Arc::new(LogicalPlan::Filter(Filter::new(
                        push_predicate,
                        input,
                    ))))
                }

                union.inputs = inputs;
                Ok(Transformed::yes(LogicalPlan::Union(union)))
            }
            LogicalPlan::Aggregate(mut agg) => {
                let non_volatile_group_exprs: Vec<Expr> = agg
                    .group_expr
                    .iter()
                    .filter(|expr| !expr.is_volatile())
                    .cloned()
                    .collect();
                let group_expr_columns = expr_columns(&non_volatile_group_exprs);

                let mut replace_map = HashMap::with_capacity(agg.group_expr.len());
                for expr in &agg.group_expr {
                    let (relation, name) = expr.qualified_name();
                    replace_map.insert(Column::new(relation, name), unalias(expr));
                }

                let predicates = split_conjunction_owned(filter.predicate);
                let mut keep_predicates = vec![];
                let mut push_predicates = vec![];
                let mut barrier = false;
                let empty_group_by = agg.group_expr.is_empty();
                let agg_input_schema = Arc::clone(agg.input.schema());
                for expr in predicates {
                    let cols = expr.column_refs();
                    let eligible = cols.iter().all(|c| group_expr_columns.contains(c))
                        && !(empty_group_by && expr_can_fail(&expr, Some(filter_schema.as_ref())));
                    if !eligible || (barrier && expr_can_fail(&expr, Some(filter_schema.as_ref())))
                    {
                        barrier = true;
                        keep_predicates.push(expr);
                        continue;
                    }
                    let rewritten = replace_cols_by_column(expr.clone(), &replace_map)?;
                    if (barrier || empty_group_by)
                        && expr_can_fail(&rewritten, Some(agg_input_schema.as_ref()))
                    {
                        barrier = true;
                        keep_predicates.push(expr);
                    } else {
                        push_predicates.push(rewritten);
                    }
                }

                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = agg.input;
                    agg.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Aggregate(agg))
                } else {
                    Transformed::no(LogicalPlan::Aggregate(agg))
                };

                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::Window(mut window) => {
                let mut potential_partition_keys: Option<Vec<&Expr>> = None;
                for expr in &window.window_expr {
                    let window_func = match expr {
                        Expr::WindowFunction(window_func) => window_func,
                        Expr::Alias(alias) => match alias.expr.as_ref() {
                            Expr::WindowFunction(window_func) => window_func,
                            _ => {
                                return internal_err!(
                                    "Window expression alias must wrap Expr::WindowFunction"
                                );
                            }
                        },
                        _ => {
                            return internal_err!("Window expression must be Expr::WindowFunction");
                        }
                    };
                    let keys: Vec<&Expr> = window_func.params.partition_by.iter().collect();
                    potential_partition_keys = Some(match potential_partition_keys {
                        None => keys,
                        Some(existing) => existing
                            .into_iter()
                            .filter(|key| keys.contains(key))
                            .collect(),
                    });
                }
                let potential_partition_keys = potential_partition_keys.unwrap_or_default();

                let predicates = split_conjunction_owned(filter.predicate);
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    |expr| {
                        Ok(!expr.is_volatile()
                            && reads_only_partition_keys(expr, &potential_partition_keys)?)
                    },
                )?;

                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = window.input;
                    window.input = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::Window(window))
                } else {
                    Transformed::no(LogicalPlan::Window(window))
                };

                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::Join(join) => push_down_join(join, Some(filter.predicate)),
            LogicalPlan::AsOfJoin(mut join) => {
                let predicates = split_conjunction_owned(filter.predicate);
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    |predicate| {
                        Ok(!predicate.is_volatile()
                            && predicate
                                .column_refs()
                                .iter()
                                .all(|column| join.left.schema().is_column_from_schema(column)))
                    },
                )?;

                let key_replacements = join
                    .on
                    .iter()
                    .filter_map(|(left, right)| Some((left.try_as_col()?, right.try_as_col()?)))
                    .collect::<HashMap<_, _>>();
                let mut right_predicates = Vec::new();
                for predicate in &push_predicates {
                    // Never mirror fallible predicates onto the right side of an ASOF join.
                    if expr_can_fail(predicate, Some(join.left.schema().as_ref())) {
                        continue;
                    }
                    let columns = predicate.column_refs();
                    if !columns.is_empty()
                        && columns
                            .iter()
                            .all(|column| key_replacements.contains_key(column))
                    {
                        right_predicates.push(replace_col(predicate.clone(), &key_replacements)?);
                    }
                }
                if let Some(predicate) = conjunction(right_predicates) {
                    join.right = Arc::new(LogicalPlan::Filter(Filter::new(predicate, join.right)));
                }

                let result = if let Some(predicate) = conjunction(push_predicates) {
                    filter.predicate = predicate;
                    filter.input = join.left;
                    join.left = Arc::new(LogicalPlan::Filter(filter));
                    Transformed::yes(LogicalPlan::AsOfJoin(join))
                } else {
                    Transformed::no(LogicalPlan::AsOfJoin(join))
                };

                result.map_data(|plan| Ok(with_filters(keep_predicates, plan)))
            }
            LogicalPlan::TableScan(mut scan) => {
                let filter_predicates = split_conjunction(&filter.predicate);
                let candidate_indices: Vec<usize> = filter_predicates
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, pred)| {
                        (!pred.contains_scalar_subquery() && !pred.is_volatile()).then_some(idx)
                    })
                    .collect();
                let candidate_filters: Vec<&Expr> = candidate_indices
                    .iter()
                    .filter_map(|&idx| filter_predicates.get(idx).copied())
                    .collect();

                let supported_filters = scan
                    .source
                    .supports_filters_pushdown(candidate_filters.as_slice())?;
                assert_eq_or_internal_err!(
                    candidate_filters.len(),
                    supported_filters.len(),
                    "Vec returned length: {} from supports_filters_pushdown is not the same size as the filters passed, which length is: {}",
                    supported_filters.len(),
                    candidate_filters.len()
                );

                let mut support_by_index: HashMap<usize, TableProviderFilterPushDown> =
                    HashMap::with_capacity(candidate_indices.len());
                for (idx, support) in candidate_indices.into_iter().zip(supported_filters) {
                    support_by_index.insert(idx, support);
                }

                // Single left-to-right pass preserving exact original conjunct order in
                // `new_predicate`. Every non-Exact conjunct (subquery, volatile, Unsupported,
                // or Inexact) trips `barrier = true` so no subsequent fallible conjunct enters
                // `scan.filters`.
                let mut push_to_scan: Vec<&Expr> = Vec::new();
                let mut new_predicate: Vec<Expr> = Vec::with_capacity(filter_predicates.len());
                let mut removed_exact = false;
                let mut barrier = false;

                for (idx, &pred) in filter_predicates.iter().enumerate() {
                    let Some(support) = support_by_index.get(&idx) else {
                        barrier = true;
                        new_predicate.push(pred.clone());
                        continue;
                    };
                    if barrier && expr_can_fail(pred, Some(filter_schema.as_ref())) {
                        new_predicate.push(pred.clone());
                        continue;
                    }
                    match support {
                        TableProviderFilterPushDown::Exact => {
                            push_to_scan.push(pred);
                            removed_exact = true;
                            barrier = true;
                        }
                        TableProviderFilterPushDown::Inexact => {
                            push_to_scan.push(pred);
                            new_predicate.push(pred.clone());
                            barrier = true;
                        }
                        TableProviderFilterPushDown::Unsupported => {
                            new_predicate.push(pred.clone());
                            barrier = true;
                        }
                    }
                }

                let new_scan_filters: Vec<Expr> = scan
                    .filters
                    .iter()
                    .chain(push_to_scan)
                    .unique()
                    .cloned()
                    .collect();

                if !removed_exact && scan.filters == new_scan_filters {
                    filter.input = Arc::new(LogicalPlan::TableScan(scan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }

                scan.filters = new_scan_filters;
                Ok(Transformed::yes(with_filters(
                    new_predicate,
                    LogicalPlan::TableScan(scan),
                )))
            }
            LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(mut cte)) => {
                cte.continuation = Arc::new(LogicalPlan::Filter(Filter::new(
                    filter.predicate,
                    cte.continuation,
                )));
                Ok(Transformed::yes(LogicalPlan::MaterializedCte(
                    MaterializedCtePlan::Cte(cte),
                )))
            }
            scan @ LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(_)) => {
                filter.input = Arc::new(scan);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
            LogicalPlan::Extension(extension_plan) => {
                if extension_plan.node.inputs().is_empty() {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                }
                let prevent_cols = extension_plan.node.prevent_predicate_push_down_columns();
                let predicates = split_conjunction_owned(filter.predicate.clone());
                let (push_predicates, keep_predicates) = split_pushable_with_fallibility_barrier(
                    predicates,
                    filter_schema.as_ref(),
                    |expr| Ok(!references_any_column(expr, &prevent_cols)?),
                )?;

                let Some(predicate) = conjunction(push_predicates) else {
                    filter.input = Arc::new(LogicalPlan::Extension(extension_plan));
                    return Ok(Transformed::new(
                        LogicalPlan::Filter(filter),
                        predicates_changed || reorder_changed,
                        TreeNodeRecursion::Continue,
                    ));
                };

                let new_children = extension_plan
                    .node
                    .inputs()
                    .into_iter()
                    .map(|child| {
                        LogicalPlan::Filter(Filter::new(predicate.clone(), Arc::new(child.clone())))
                    })
                    .collect();

                let extension = LogicalPlan::Extension(extension_plan);
                let new_plan = extension.with_new_exprs(extension.expressions(), new_children)?;
                Ok(Transformed::yes(with_filters(keep_predicates, new_plan)))
            }
            child => {
                filter.input = Arc::new(child);
                Ok(Transformed::no(LogicalPlan::Filter(filter)))
            }
        };
        result.map(|mut result| {
            result.transformed |= predicates_changed || reorder_changed;
            result
        })
    }
}

/// Attempts to push `predicates` into a `Filter` below `projection`.
fn rewrite_projection(
    predicates: Vec<Expr>,
    mut projection: Projection,
) -> Result<(Transformed<LogicalPlan>, Vec<Expr>)> {
    if is_pure_extraction_projection(&projection.expr) {
        return Ok((
            Transformed::no(LogicalPlan::Projection(projection)),
            predicates,
        ));
    }

    let (non_pushable_map, pushable_map): (HashMap<_, _>, HashMap<_, _>) = projection
        .schema
        .iter()
        .zip(projection.expr.iter())
        .map(|((qualifier, field), expr)| {
            (Column::new(qualifier.cloned(), field.name()), unalias(expr))
        })
        .partition(|(_, value)| {
            value.is_volatile() || value.placement() == ExpressionPlacement::MoveTowardsLeafNodes
        });

    let proj_schema = Arc::clone(&projection.schema);
    let proj_input_schema = Arc::clone(projection.input.schema());
    let mut push_predicates = vec![];
    let mut keep_predicates = vec![];
    let mut barrier = false;
    for expr in predicates {
        if contains_column(&expr, &non_pushable_map)?
            || (barrier && expr_can_fail(&expr, Some(proj_schema.as_ref())))
        {
            barrier = true;
            keep_predicates.push(expr);
            continue;
        }
        let rewritten = replace_cols_by_column(expr.clone(), &pushable_map)?;
        if barrier && expr_can_fail(&rewritten, Some(proj_input_schema.as_ref())) {
            keep_predicates.push(expr);
        } else {
            push_predicates.push(rewritten);
        }
    }

    let projection = if let Some(expr) = conjunction(push_predicates) {
        projection.input = Arc::new(LogicalPlan::Filter(Filter::new(expr, projection.input)));
        Transformed::yes(LogicalPlan::Projection(projection))
    } else {
        Transformed::no(LogicalPlan::Projection(projection))
    };

    Ok((projection, keep_predicates))
}

impl PushDownFilter {
    pub fn new() -> Self {
        Self {}
    }
}

fn with_debug_timing<T, F>(label: &'static str, f: F) -> Result<T>
where
    F: FnOnce() -> Result<T>,
{
    if !log_enabled!(Level::Debug) {
        return f();
    }
    let start = Instant::now();
    let result = f();
    debug!(
        "push_down_filter_timing: section={label}, elapsed_us={}",
        start.elapsed().as_micros()
    );
    result
}

/// Replaces columns by their flat name on the projection.
fn replace_cols_by_name(e: Expr, replace_map: &HashMap<String, impl AsRef<Expr>>) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(&c.flat_name())
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Replaces column references by the expression the node below computes for that column.
fn replace_cols_by_column(
    e: Expr,
    replace_map: &HashMap<Column, impl AsRef<Expr>>,
) -> Result<Expr> {
    e.transform_up(|expr| {
        if let Expr::Column(c) = &expr
            && let Some(new_expr) = replace_map.get(c)
        {
            Ok(Transformed::yes(new_expr.as_ref().clone()))
        } else {
            Ok(Transformed::no(expr))
        }
    })
    .data()
}

/// Unalias expression reference.
fn unalias(expr: &Expr) -> &Expr {
    if let Expr::Alias(alias) = expr {
        unalias(&alias.expr)
    } else {
        expr
    }
}

/// Check whether the expression uses the columns in `check_map`.
fn contains_column<T>(e: &Expr, check_map: &HashMap<Column, T>) -> Result<bool> {
    e.exists(|expr| Ok(matches!(expr, Expr::Column(c) if check_map.contains_key(c))))
}

fn with_filters(predicates: Vec<Expr>, plan: LogicalPlan) -> LogicalPlan {
    if let Some(predicate) = conjunction(predicates) {
        LogicalPlan::Filter(Filter::new(predicate, Arc::new(plan)))
    } else {
        plan
    }
}

/// Can `expr` be evaluated below a window with these `PARTITION BY` keys?
fn reads_only_partition_keys(expr: &Expr, partition_keys: &[&Expr]) -> Result<bool> {
    let mut reads_something_else = false;
    expr.apply(|node| {
        Ok(if partition_keys.contains(&node) {
            TreeNodeRecursion::Jump
        } else if reads_beyond_this_node(node) {
            reads_something_else = true;
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(!reads_something_else)
}

fn reads_beyond_this_node(node: &Expr) -> bool {
    matches!(
        node,
        Expr::Column(_)
            | Expr::OuterReferenceColumn(..)
            | Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_)
    )
}

fn expr_columns(exprs: &[Expr]) -> HashSet<Column> {
    exprs
        .iter()
        .map(|expr| {
            let (relation, name) = expr.qualified_name();
            Column::new(relation, name)
        })
        .collect()
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/utils.rs#L134-L197
fn has_all_column_refs(expr: &Expr, schema_cols: &HashSet<ColumnReference>) -> bool {
    let column_refs = expr.column_refs();
    column_refs
        .iter()
        .filter(|c| schema_cols.contains(&ColumnReference::new(c.relation.as_ref(), c.name())))
        .count()
        == column_refs.len()
}

#[derive(PartialEq, Eq, Hash, Debug)]
struct ColumnReference<'a> {
    relation: Option<&'a TableReference>,
    name: &'a str,
}

impl<'a> ColumnReference<'a> {
    fn new(relation: Option<&'a TableReference>, name: &'a str) -> Self {
        Self { relation, name }
    }

    fn new_unqualified(name: &'a str) -> Self {
        Self {
            relation: None,
            name,
        }
    }
}

fn schema_columns(schema: &DFSchema) -> HashSet<ColumnReference<'_>> {
    schema
        .iter()
        .flat_map(|(qualifier, field)| {
            [
                ColumnReference::new(qualifier, field.name()),
                ColumnReference::new_unqualified(field.name()),
            ]
        })
        .collect::<HashSet<_>>()
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/extract_leaf_expressions.rs#L74-L1265
const EXTRACTED_EXPR_PREFIX: &str = "__datafusion_extracted";

fn is_pure_extraction_projection(exprs: &[Expr]) -> bool {
    let mut has_extraction = false;
    for expr in exprs {
        match expr {
            Expr::Alias(alias) if alias.name.starts_with(EXTRACTED_EXPR_PREFIX) => {
                has_extraction = true;
            }
            Expr::Column(_) => {}
            _ => return false,
        }
    }
    has_extraction
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/simplify_expressions/reorder_predicates.rs#L29-L115
fn reorder_predicates(predicates: Vec<Expr>, schema: &DFSchema) -> (Vec<Expr>, bool) {
    if predicates.len() <= 1 {
        return (predicates, false);
    }

    if predicates
        .iter()
        .any(|p| p.is_volatile() || expr_can_fail(p, Some(schema)))
    {
        return (predicates, false);
    }

    let classes: Vec<bool> = predicates.iter().map(is_cheap_predicate).collect();

    let needs_reorder = classes.windows(2).any(|w| matches!(w, [false, true]));
    if !needs_reorder {
        return (predicates, false);
    }

    let mut cheap = Vec::with_capacity(predicates.len());
    let mut expensive = Vec::new();
    for (p, is_cheap) in predicates.into_iter().zip(classes) {
        if is_cheap {
            cheap.push(p);
        } else {
            expensive.push(p);
        }
    }
    cheap.extend(expensive);
    (cheap, true)
}

fn is_cheap_predicate(expr: &Expr) -> bool {
    !expr.exists(|node| Ok(!is_cheap_node(node))).unwrap_or(true)
}

fn is_cheap_node(expr: &Expr) -> bool {
    match expr {
        Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::ScalarVariable(_, _)
        | Expr::Placeholder(_)
        | Expr::OuterReferenceColumn(_, _)
        | Expr::LambdaVariable(_)
        | Expr::Alias(_)
        | Expr::Not(_)
        | Expr::Negative(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::InList(_) => true,
        Expr::BinaryExpr(BinaryExpr { op, .. }) => !matches!(
            op,
            Operator::LikeMatch
                | Operator::ILikeMatch
                | Operator::NotLikeMatch
                | Operator::NotILikeMatch
                | Operator::RegexMatch
                | Operator::RegexIMatch
                | Operator::RegexNotMatch
                | Operator::RegexNotIMatch
        ),
        _ => false,
    }
}
// SPDX-SnippetEnd
