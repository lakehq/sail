// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::Not;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DataFusionError, JoinType, Result, TableReference};
use datafusion_expr::expr::{Alias, Exists, InSubquery};
use datafusion_expr::{
    BinaryExpr, Expr, LogicalPlan, LogicalPlanBuilder, Operator, Subquery, SubqueryAlias, lit, when,
};

/// Decorrelates `ScalarSubquery`, `InSubquery`, and `Exists` expressions inside a DataFusion
/// `LogicalPlan` produced by row-level `UPDATE` / `DELETE` expansion without invoking any
/// DataFusion `OptimizerRule`.
pub(crate) fn decorrelate_row_level_plan(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut counter = 0usize;
    rewrite_plan(plan, &mut counter)
}

fn rewrite_plan(plan: LogicalPlan, counter: &mut usize) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Extension(ext) => {
            let new_inputs = ext
                .node
                .inputs()
                .into_iter()
                .cloned()
                .map(|child| rewrite_plan(child, counter))
                .collect::<Result<Vec<_>>>()?;
            let new_node = ext
                .node
                .with_exprs_and_inputs(ext.node.expressions(), new_inputs)?;
            Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                node: new_node,
            }))
        }
        LogicalPlan::Filter(filter) => {
            let input = rewrite_plan(Arc::unwrap_or_clone(filter.input), counter)?;
            decorrelate_filter(input, filter.predicate, counter)
        }
        LogicalPlan::Projection(proj) => {
            let input = rewrite_plan(Arc::unwrap_or_clone(proj.input), counter)?;
            decorrelate_projection(input, proj.expr, counter)
        }
        other => {
            let exprs = other.expressions();
            let inputs = other
                .inputs()
                .into_iter()
                .cloned()
                .map(|child| rewrite_plan(child, counter))
                .collect::<Result<Vec<_>>>()?;
            if inputs.is_empty() {
                Ok(other)
            } else {
                other.with_new_exprs(exprs, inputs)
            }
        }
    }
}

pub(crate) fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if matches!(
            node,
            Expr::ScalarSubquery(_) | Expr::InSubquery(_) | Expr::Exists(_)
        ) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn expr_contains_outer_ref(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if matches!(node, Expr::OuterReferenceColumn(_, _)) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn split_conjuncts(expr: Expr, out: &mut Vec<Expr>) {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            split_conjuncts(*left, out);
            split_conjuncts(*right, out);
        }
        other => out.push(other),
    }
}

fn combine_conjuncts(exprs: Vec<Expr>) -> Option<Expr> {
    exprs.into_iter().reduce(|acc, e| acc.and(e))
}

fn restore_original_schema(plan: LogicalPlan, orig_schema: &DFSchema) -> Result<LogicalPlan> {
    if plan.schema().fields().len() == orig_schema.fields().len() {
        return Ok(plan);
    }
    let proj_exprs: Vec<Expr> = orig_schema
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    LogicalPlanBuilder::from(plan).project(proj_exprs)?.build()
}

fn decorrelate_filter(
    input: LogicalPlan,
    predicate: Expr,
    counter: &mut usize,
) -> Result<LogicalPlan> {
    if !expr_contains_subquery(&predicate) {
        return LogicalPlanBuilder::from(input).filter(predicate)?.build();
    }
    let orig_schema = input.schema().as_ref().clone();
    let mut conjuncts = Vec::new();
    split_conjuncts(predicate, &mut conjuncts);

    let mut current = input;
    let mut kept_predicates = Vec::new();
    for conjunct in conjuncts {
        if !expr_contains_subquery(&conjunct) {
            kept_predicates.push(conjunct);
            continue;
        }
        match conjunct {
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated: false,
            }) => {
                current = lower_in_subquery_semi_anti(
                    current,
                    *expr,
                    subquery,
                    JoinType::LeftSemi,
                    counter,
                )?;
            }
            Expr::IsNotTrue(inner) => match *inner {
                Expr::InSubquery(InSubquery {
                    expr,
                    subquery,
                    negated: false,
                }) => {
                    current = lower_in_subquery_semi_anti(
                        current,
                        *expr,
                        subquery,
                        JoinType::LeftAnti,
                        counter,
                    )?;
                }
                Expr::Exists(Exists {
                    subquery,
                    negated: false,
                }) => {
                    current =
                        lower_exists_semi_anti(current, subquery, JoinType::LeftAnti, counter)?;
                }
                other => {
                    let rewritten = lower_expr_subqueries(&mut current, other, counter)?;
                    kept_predicates.push(Expr::IsNotTrue(Box::new(rewritten)));
                }
            },
            Expr::Exists(Exists { subquery, negated }) => {
                let join_type = if negated {
                    JoinType::LeftAnti
                } else {
                    JoinType::LeftSemi
                };
                current = lower_exists_semi_anti(current, subquery, join_type, counter)?;
            }
            other => {
                let rewritten = lower_expr_subqueries(&mut current, other, counter)?;
                kept_predicates.push(rewritten);
            }
        }
    }

    if let Some(pred) = combine_conjuncts(kept_predicates) {
        current = LogicalPlanBuilder::from(current).filter(pred)?.build()?;
    }
    restore_original_schema(current, &orig_schema)
}

fn decorrelate_projection(
    input: LogicalPlan,
    exprs: Vec<Expr>,
    counter: &mut usize,
) -> Result<LogicalPlan> {
    if !exprs.iter().any(expr_contains_subquery) {
        return LogicalPlanBuilder::from(input).project(exprs)?.build();
    }
    let mut current = input;
    let mut rewritten_exprs = Vec::with_capacity(exprs.len());
    for expr in exprs {
        if expr_contains_subquery(&expr) {
            rewritten_exprs.push(lower_expr_subqueries(&mut current, expr, counter)?);
        } else {
            rewritten_exprs.push(expr);
        }
    }
    LogicalPlanBuilder::from(current)
        .project(rewritten_exprs)?
        .build()
}

fn lower_expr_subqueries(
    current: &mut LogicalPlan,
    expr: Expr,
    counter: &mut usize,
) -> Result<Expr> {
    let transformed = expr.transform_up(|node| match node {
        Expr::ScalarSubquery(subquery) => {
            let replacement = lower_scalar_subquery(current, subquery, counter)?;
            Ok(Transformed::yes(replacement))
        }
        Expr::InSubquery(InSubquery {
            expr: lhs,
            subquery,
            negated,
        }) => {
            let replacement = lower_value_in_subquery(current, *lhs, subquery, negated, counter)?;
            Ok(Transformed::yes(replacement))
        }
        Expr::Exists(Exists { subquery, negated }) => {
            let replacement = lower_value_exists(current, subquery, negated, counter)?;
            Ok(Transformed::yes(replacement))
        }
        other => Ok(Transformed::no(other)),
    })?;
    Ok(transformed.data)
}

fn alias_plan_uniquely(
    plan: LogicalPlan,
    alias: &str,
) -> Result<(LogicalPlan, HashMap<Column, Column>, Vec<Column>)> {
    let orig_schema = plan.schema().as_ref().clone();
    let mut proj_exprs = Vec::with_capacity(orig_schema.fields().len());
    let mut col_map = HashMap::with_capacity(orig_schema.fields().len());
    let mut new_cols = Vec::with_capacity(orig_schema.fields().len());
    for (idx, (qual, field)) in orig_schema.iter().enumerate() {
        let orig_col = Column::new(qual.cloned(), field.name());
        let unique_name = format!("{alias}_c{idx}");
        proj_exprs.push(Expr::Column(orig_col.clone()).alias(&unique_name));
        let mapped = Column::new(
            Some(TableReference::Bare {
                table: Arc::from(alias),
            }),
            &unique_name,
        );
        col_map.insert(orig_col, mapped.clone());
        col_map.insert(Column::from_name(field.name()), mapped.clone());
        new_cols.push(mapped);
    }
    let projected = LogicalPlanBuilder::from(plan)
        .project(proj_exprs)?
        .build()?;
    let aliased = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
        Arc::new(projected),
        TableReference::Bare {
            table: Arc::from(alias),
        },
    )?);
    Ok((aliased, col_map, new_cols))
}

fn rewrite_corr_expr_for_join(
    expr: Expr,
    outer_schema: &DFSchema,
    inner_col_map: &HashMap<Column, Column>,
) -> Result<Expr> {
    let transformed = expr.transform_up(|node| match node {
        Expr::OuterReferenceColumn(_, col) => {
            let resolved = resolve_column_in_schema(&col, outer_schema);
            Ok(Transformed::yes(Expr::Column(resolved)))
        }
        Expr::Column(col) => {
            if let Some(mapped) = inner_col_map
                .get(&col)
                .or_else(|| inner_col_map.get(&Column::from_name(col.name())))
            {
                Ok(Transformed::yes(Expr::Column(mapped.clone())))
            } else {
                Ok(Transformed::no(Expr::Column(col)))
            }
        }
        other => Ok(Transformed::no(other)),
    })?;
    Ok(transformed.data)
}

fn resolve_column_in_schema(col: &Column, schema: &DFSchema) -> Column {
    if let Ok((qual, field)) = schema.qualified_field_from_column(col) {
        return Column::new(qual.cloned(), field.name());
    }
    if let Ok((qual, field)) = schema.qualified_field_with_unqualified_name(col.name()) {
        return Column::new(qual.cloned(), field.name());
    }
    col.clone()
}

fn collect_inner_columns(exprs: &[Expr]) -> Vec<Column> {
    let mut cols = Vec::new();
    for expr in exprs {
        let _ = expr.apply(|node| {
            if let Expr::Column(col) = node
                && !cols.contains(col)
            {
                cols.push(col.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    cols
}

/// Strips correlated `Filter` predicates referencing `OuterReferenceColumn` from `plan`,
/// propagating any referenced inner columns through `Projection`, `SubqueryAlias`, and `Aggregate`
/// wrappers above the filter.
fn strip_correlated_filters(plan: LogicalPlan) -> Result<(LogicalPlan, Vec<Expr>, bool)> {
    match plan {
        LogicalPlan::Filter(filter) => {
            let (child, mut outer_conjuncts, has_count) =
                strip_correlated_filters(Arc::unwrap_or_clone(filter.input))?;
            let mut parts = Vec::new();
            split_conjuncts(filter.predicate, &mut parts);
            let mut inner_parts = Vec::new();
            for part in parts {
                if expr_contains_outer_ref(&part) {
                    outer_conjuncts.push(part);
                } else {
                    inner_parts.push(part);
                }
            }
            let next = if let Some(pred) = combine_conjuncts(inner_parts) {
                LogicalPlanBuilder::from(child).filter(pred)?.build()?
            } else {
                child
            };
            Ok((next, outer_conjuncts, has_count))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let (child, outer_conjuncts, has_count) =
                strip_correlated_filters(Arc::unwrap_or_clone(alias.input))?;
            if outer_conjuncts.is_empty() {
                let rebuilt = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    Arc::new(child),
                    alias.alias,
                )?);
                return Ok((rebuilt, outer_conjuncts, has_count));
            }
            let rebuilt = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                Arc::new(child),
                alias.alias.clone(),
            )?);
            Ok((rebuilt, outer_conjuncts, has_count))
        }
        LogicalPlan::Projection(proj) => {
            let (child, outer_conjuncts, has_count) =
                strip_correlated_filters(Arc::unwrap_or_clone(proj.input))?;
            if outer_conjuncts.is_empty() {
                let rebuilt = LogicalPlanBuilder::from(child)
                    .project(proj.expr)?
                    .build()?;
                return Ok((rebuilt, outer_conjuncts, has_count));
            }
            let inner_cols = collect_inner_columns(&outer_conjuncts);
            let mut exprs = proj.expr;
            for col in inner_cols {
                let resolved = resolve_column_in_schema(&col, child.schema());
                let already_present = exprs.iter().any(|e| match e {
                    Expr::Column(c) => c == &resolved || c.name() == resolved.name(),
                    Expr::Alias(Alias { name, .. }) => name == resolved.name(),
                    _ => false,
                });
                if !already_present {
                    exprs.push(Expr::Column(resolved));
                }
            }
            let rebuilt = LogicalPlanBuilder::from(child).project(exprs)?.build()?;
            Ok((rebuilt, outer_conjuncts, has_count))
        }
        LogicalPlan::Aggregate(agg) => {
            let (child, outer_conjuncts, _) =
                strip_correlated_filters(Arc::unwrap_or_clone(agg.input))?;
            if outer_conjuncts.is_empty() {
                let rebuilt = LogicalPlanBuilder::from(child)
                    .aggregate(agg.group_expr, agg.aggr_expr)?
                    .build()?;
                return Ok((rebuilt, outer_conjuncts, false));
            }
            let is_count = agg.aggr_expr.len() == 1
                && matches!(
                    &agg.aggr_expr[0],
                    Expr::AggregateFunction(func) if func.func.name().eq_ignore_ascii_case("count")
                );
            let inner_cols = collect_inner_columns(&outer_conjuncts);
            let mut group_expr = agg.group_expr;
            for col in inner_cols {
                let resolved = resolve_column_in_schema(&col, child.schema());
                let col_expr = Expr::Column(resolved);
                if !group_expr.contains(&col_expr) {
                    group_expr.push(col_expr);
                }
            }
            let orig_agg_len = agg.aggr_expr.len();
            let group_len = group_expr.len();
            let rebuilt = LogicalPlanBuilder::from(child)
                .aggregate(group_expr, agg.aggr_expr)?
                .build()?;
            // Move aggregate output columns to the front so index 0 remains the scalar output.
            if orig_agg_len > 0 && group_len > 0 {
                let schema = rebuilt.schema();
                let mut proj_exprs = Vec::with_capacity(schema.fields().len());
                for idx in group_len..schema.fields().len() {
                    let (qual, field) = schema.qualified_field(idx);
                    proj_exprs.push(Expr::Column(Column::new(qual.cloned(), field.name())));
                }
                for idx in 0..group_len {
                    let (qual, field) = schema.qualified_field(idx);
                    proj_exprs.push(Expr::Column(Column::new(qual.cloned(), field.name())));
                }
                let reordered = LogicalPlanBuilder::from(rebuilt)
                    .project(proj_exprs)?
                    .build()?;
                return Ok((reordered, outer_conjuncts, is_count));
            }
            Ok((rebuilt, outer_conjuncts, is_count))
        }
        other => Ok((other, Vec::new(), false)),
    }
}

fn lower_in_subquery_semi_anti(
    current: LogicalPlan,
    lhs: Expr,
    subquery: Subquery,
    join_type: JoinType,
    counter: &mut usize,
) -> Result<LogicalPlan> {
    let sub_plan = rewrite_plan(Arc::unwrap_or_clone(subquery.subquery), counter)?;
    let (stripped, corr_conjuncts, _) = strip_correlated_filters(sub_plan)?;
    let alias = format!("__sail_rl_in_{}", *counter);
    *counter += 1;
    let (aliased_sub, col_map, sub_cols) = alias_plan_uniquely(stripped, &alias)?;
    let Some(first_sub_col) = sub_cols.first().cloned() else {
        return Err(DataFusionError::Plan(
            "IN subquery must produce at least one column".to_string(),
        ));
    };
    let mut join_exprs = vec![lhs.eq(Expr::Column(first_sub_col))];
    for corr in corr_conjuncts {
        join_exprs.push(rewrite_corr_expr_for_join(
            corr,
            current.schema(),
            &col_map,
        )?);
    }
    LogicalPlanBuilder::from(current)
        .join_on(aliased_sub, join_type, join_exprs)?
        .build()
}

fn lower_exists_semi_anti(
    current: LogicalPlan,
    subquery: Subquery,
    join_type: JoinType,
    counter: &mut usize,
) -> Result<LogicalPlan> {
    let sub_plan = rewrite_plan(Arc::unwrap_or_clone(subquery.subquery), counter)?;
    let (stripped, corr_conjuncts, _) = strip_correlated_filters(sub_plan)?;
    let alias = format!("__sail_rl_ex_{}", *counter);
    *counter += 1;
    let (aliased_sub, col_map, _) = alias_plan_uniquely(stripped, &alias)?;
    let mut join_exprs = Vec::with_capacity(corr_conjuncts.len().max(1));
    for corr in corr_conjuncts {
        join_exprs.push(rewrite_corr_expr_for_join(
            corr,
            current.schema(),
            &col_map,
        )?);
    }
    if join_exprs.is_empty() {
        join_exprs.push(lit(true));
    }
    LogicalPlanBuilder::from(current)
        .join_on(aliased_sub, join_type, join_exprs)?
        .build()
}

fn lower_scalar_subquery(
    current: &mut LogicalPlan,
    subquery: Subquery,
    counter: &mut usize,
) -> Result<Expr> {
    let sub_plan = rewrite_plan(Arc::unwrap_or_clone(subquery.subquery), counter)?;
    let (stripped, corr_conjuncts, is_count) = strip_correlated_filters(sub_plan)?;
    let alias = format!("__sail_rl_sq_{}", *counter);
    *counter += 1;
    let (aliased_sub, col_map, sub_cols) = alias_plan_uniquely(stripped, &alias)?;
    let Some(val_col) = sub_cols.first().cloned() else {
        return Err(DataFusionError::Plan(
            "scalar subquery must produce at least one column".to_string(),
        ));
    };
    let left = std::mem::replace(
        current,
        LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }),
    );
    let mut join_exprs = Vec::with_capacity(corr_conjuncts.len().max(1));
    for corr in corr_conjuncts {
        join_exprs.push(rewrite_corr_expr_for_join(corr, left.schema(), &col_map)?);
    }
    if join_exprs.is_empty() {
        join_exprs.push(lit(true));
    }
    *current = LogicalPlanBuilder::from(left)
        .join_on(aliased_sub, JoinType::Left, join_exprs)?
        .build()?;
    let col_expr = Expr::Column(val_col);
    if is_count {
        when(col_expr.clone().is_not_null(), col_expr).otherwise(lit(0i64))
    } else {
        Ok(col_expr)
    }
}

fn lower_value_in_subquery(
    current: &mut LogicalPlan,
    lhs: Expr,
    subquery: Subquery,
    negated: bool,
    counter: &mut usize,
) -> Result<Expr> {
    use datafusion::functions_aggregate::count::count;
    use datafusion_common::ScalarValue;

    let sub_plan = rewrite_plan(Arc::unwrap_or_clone(subquery.subquery), counter)?;
    let (stripped, corr_conjuncts, _) = strip_correlated_filters(sub_plan)?;
    let first_field = stripped.schema().qualified_field(0);
    let first_col = Column::new(first_field.0.cloned(), first_field.1.name());
    let corr_inner_exprs: Vec<Expr> = collect_inner_columns(&corr_conjuncts)
        .into_iter()
        .map(|col| Expr::Column(resolve_column_in_schema(&col, stripped.schema())))
        .collect();

    // 1. Deduplicated match side (`lhs = first_col AND corr_conjuncts`).
    let match_alias = format!("__sail_rl_inm_{}", *counter);
    *counter += 1;
    let mut match_group_exprs = vec![Expr::Column(first_col.clone())];
    for expr in &corr_inner_exprs {
        if !match_group_exprs.contains(expr) {
            match_group_exprs.push(expr.clone());
        }
    }
    let distinct_sub = LogicalPlanBuilder::from(stripped.clone())
        .aggregate(match_group_exprs, Vec::<Expr>::new())?
        .build()?;
    let (aliased_sub, col_map, sub_cols) = alias_plan_uniquely(distinct_sub, &match_alias)?;
    let first_sub_col = sub_cols[0].clone();
    let left = std::mem::replace(
        current,
        LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }),
    );
    let mut join_exprs = vec![lhs.clone().eq(Expr::Column(first_sub_col.clone()))];
    for corr in &corr_conjuncts {
        join_exprs.push(rewrite_corr_expr_for_join(
            corr.clone(),
            left.schema(),
            &col_map,
        )?);
    }
    *current = LogicalPlanBuilder::from(left)
        .join_on(aliased_sub, JoinType::Left, join_exprs)?
        .build()?;

    // 2. Null-aware cardinality side (`COUNT(*)` and `COUNT(first_col)` per correlation group)
    //    to preserve exact SQL three-valued logic for `IN` / `NOT IN` when `lhs` or subquery
    //    rows contain NULL, or when the subquery is empty.
    let count_alias = format!("__sail_rl_inc_{}", *counter);
    *counter += 1;
    let mut count_group_exprs = Vec::new();
    for expr in &corr_inner_exprs {
        if !count_group_exprs.contains(expr) {
            count_group_exprs.push(expr.clone());
        }
    }
    let group_len = count_group_exprs.len();
    let count_aggrs = vec![
        count(lit(1i64)).alias("__total_cnt"),
        count(Expr::Column(first_col)).alias("__non_null_cnt"),
    ];
    let counts_sub = LogicalPlanBuilder::from(stripped)
        .aggregate(count_group_exprs, count_aggrs)?
        .build()?;
    let (aliased_counts, count_col_map, count_cols) =
        alias_plan_uniquely(counts_sub, &count_alias)?;
    let total_col = count_cols[group_len].clone();
    let non_null_col = count_cols[group_len + 1].clone();
    let left2 = std::mem::replace(
        current,
        LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }),
    );
    let mut count_join_exprs = Vec::with_capacity(corr_conjuncts.len().max(1));
    for corr in corr_conjuncts {
        count_join_exprs.push(rewrite_corr_expr_for_join(
            corr,
            left2.schema(),
            &count_col_map,
        )?);
    }
    if count_join_exprs.is_empty() {
        count_join_exprs.push(lit(true));
    }
    *current = LogicalPlanBuilder::from(left2)
        .join_on(aliased_counts, JoinType::Left, count_join_exprs)?
        .build()?;

    let matched = Expr::Column(first_sub_col).is_not_null();
    let total_cnt = Expr::Column(total_col);
    let non_null_cnt = Expr::Column(non_null_col);
    let is_empty = total_cnt
        .clone()
        .is_null()
        .or(total_cnt.clone().eq(lit(0i64)));
    let has_null = total_cnt.gt(non_null_cnt);
    let null_bool = Expr::Literal(ScalarValue::Boolean(None), None);
    let (on_match, on_empty, on_miss) = if negated {
        (lit(false), lit(true), lit(true))
    } else {
        (lit(true), lit(false), lit(false))
    };
    when(matched, on_match)
        .when(is_empty, on_empty)
        .when(lhs.is_null(), null_bool.clone())
        .when(has_null, null_bool)
        .otherwise(on_miss)
}

fn lower_value_exists(
    current: &mut LogicalPlan,
    subquery: Subquery,
    negated: bool,
    counter: &mut usize,
) -> Result<Expr> {
    let sub_plan = rewrite_plan(Arc::unwrap_or_clone(subquery.subquery), counter)?;
    let (stripped, corr_conjuncts, _) = strip_correlated_filters(sub_plan)?;
    let alias = format!("__sail_rl_exm_{}", *counter);
    *counter += 1;
    let group_exprs: Vec<Expr> = collect_inner_columns(&corr_conjuncts)
        .into_iter()
        .map(|col| Expr::Column(resolve_column_in_schema(&col, stripped.schema())))
        .collect();
    let mut proj_exprs = vec![lit(true).alias("__exists")];
    for expr in &group_exprs {
        proj_exprs.push(expr.clone());
    }
    let distinct_sub = LogicalPlanBuilder::from(stripped)
        .aggregate(group_exprs, Vec::<Expr>::new())?
        .project(proj_exprs)?
        .build()?;
    let (aliased_sub, col_map, sub_cols) = alias_plan_uniquely(distinct_sub, &alias)?;
    let marker_col = sub_cols[0].clone();
    let left = std::mem::replace(
        current,
        LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }),
    );
    let mut join_exprs = Vec::with_capacity(corr_conjuncts.len().max(1));
    for corr in corr_conjuncts {
        join_exprs.push(rewrite_corr_expr_for_join(corr, left.schema(), &col_map)?);
    }
    if join_exprs.is_empty() {
        join_exprs.push(lit(true));
    }
    *current = LogicalPlanBuilder::from(left)
        .join_on(aliased_sub, JoinType::Left, join_exprs)?
        .build()?;
    let exists_expr = Expr::Column(marker_col).is_not_null();
    if negated {
        Ok(exists_expr.not())
    } else {
        Ok(exists_expr)
    }
}
