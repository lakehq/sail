// SPDX-License-Identifier: Apache-2.0

use std::mem;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, Result, internal_datafusion_err, internal_err};
use datafusion_expr::expr::{BinaryExpr, Cast, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan, Operator};
use sail_function::scalar::datetime::lower_cast::cast_udf_info;

use crate::scalar_subquery_keys::is_encoded_unpack_try_cast;
use crate::simplify_expressions::plan_expr_schema;
use crate::type_coercion::sync_explicit_cast_field;

const RESTORE_CAST_TAG_KEY: &str = "__sail_decorrelate_cast_tag";

#[derive(Clone, Copy, Debug)]
enum DecorrelateKind {
    Predicate,
    Scalar,
    Lateral,
}

/// Wraps a native DataFusion decorrelation rule so correlated equalities over Sail's cast
/// rewrites (lossless encoded-column `TryCast` unpacks from `widen_encoded_cast_nullability` and
/// 1-argument non-try Sail cast UDFs from `lower_cast`) are temporarily presented as tagged
/// `Expr::Cast(Column, ...)` for `PullUpCorrelatedExpr`, then atomically restored to the exact
/// original cast chain on the re-qualified join column immediately after decorrelation.
///
/// Keeping the wrapped rule's exact `name()` preserves optimizer rule names and snapshot plans,
/// and returning the unmodified input plan whenever decorrelation makes no progress prevents
/// oscillation and leaked placeholders.
#[derive(Debug)]
pub(crate) struct DecorrelateWithCastRestore {
    inner: Arc<dyn OptimizerRule + Send + Sync>,
    kind: DecorrelateKind,
}

impl DecorrelateWithCastRestore {
    pub(crate) fn predicate(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Predicate,
        }
    }

    pub(crate) fn scalar(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Scalar,
        }
    }

    pub(crate) fn lateral(inner: Arc<dyn OptimizerRule + Send + Sync>) -> Self {
        Self {
            inner,
            kind: DecorrelateKind::Lateral,
        }
    }
}

impl OptimizerRule for DecorrelateWithCastRestore {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.inner.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if !has_restorable_subquery(&plan, self.kind)? {
            return self.inner.rewrite(plan, config);
        }
        let original = plan.clone();
        let mut saved = Vec::new();
        let prepared = prepare_plan(plan, self.kind, &mut saved)?;
        if saved.is_empty() {
            return self.inner.rewrite(original, config);
        }
        let result = self.inner.rewrite(prepared, config)?;
        if !result.transformed {
            return Ok(Transformed::no(original));
        }
        let restored = restore_plan(result.data, &saved)?;
        if restored == original {
            return Ok(Transformed::no(original));
        }
        Ok(Transformed::new(restored, true, result.tnr))
    }
}

/// Returns the single inner [`Column`] if `expr` is a cast chain containing at least one lossless
/// encoded-column `TryCast` unpack (when `schema` is provided) or 1-argument non-try Sail cast
/// UDF, with no other operators. Plain `Column`, single `Cast(Column)`, pure `Cast(Cast(Column))`,
/// and fallible user `TRY_CAST` return `None`.
pub(crate) fn restorable_cast_column<'a>(
    expr: &'a Expr,
    schema: Option<&DFSchema>,
) -> Option<&'a Column> {
    fn visit<'a>(
        expr: &'a Expr,
        schema: Option<&DFSchema>,
        has_sail_cast: bool,
    ) -> Option<&'a Column> {
        match expr {
            Expr::Column(col) => has_sail_cast.then_some(col),
            Expr::Cast(cast) => visit(&cast.expr, schema, has_sail_cast),
            Expr::TryCast(try_cast)
                if schema.is_some_and(|s| is_encoded_unpack_try_cast(try_cast, s)) =>
            {
                match try_cast.expr.as_ref() {
                    Expr::Column(col) => Some(col),
                    _ => None,
                }
            }
            Expr::ScalarFunction(func)
                if func.args.len() == 1
                    && cast_udf_info(func.func.inner().as_ref())
                        .is_some_and(|info| !info.is_try) =>
            {
                func.args.first().and_then(|arg| visit(arg, schema, true))
            }
            _ => None,
        }
    }

    visit(expr, schema, false)
}

fn is_outer_only(expr: &Expr) -> bool {
    expr.contains_outer() && !expr.any_column_refs()
}

fn has_restorable_conjunct(expr: &Expr, schema: &DFSchema) -> bool {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => has_restorable_conjunct(left, schema) || has_restorable_conjunct(right, schema),
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => {
            (is_outer_only(right) && restorable_cast_column(left, Some(schema)).is_some())
                || (is_outer_only(left) && restorable_cast_column(right, Some(schema)).is_some())
        }
        _ => false,
    }
}

fn has_restorable_cast_below_aggregate(plan: &LogicalPlan, below_aggregate: bool) -> bool {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return false;
    }
    if below_aggregate
        && let LogicalPlan::Filter(filter) = plan
        && has_restorable_conjunct(&filter.predicate, filter.input.schema())
    {
        return true;
    }
    let below =
        below_aggregate || matches!(plan, LogicalPlan::Aggregate(agg) if !agg.aggr_expr.is_empty());
    plan.inputs()
        .into_iter()
        .any(|child| has_restorable_cast_below_aggregate(child, below))
}

fn has_restorable_subquery(plan: &LogicalPlan, kind: DecorrelateKind) -> Result<bool> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            if !matches!(plan, LogicalPlan::Filter(_) | LogicalPlan::Projection(_)) {
                return Ok(false);
            }
            let mut found = false;
            plan.apply_expressions(|expr| {
                found = expr.exists(|e| {
                    Ok(match (kind, e) {
                        (DecorrelateKind::Scalar, Expr::ScalarSubquery(query)) => {
                            has_restorable_cast_below_aggregate(query.subquery.as_ref(), false)
                        }
                        (DecorrelateKind::Predicate, Expr::Exists(exists)) => {
                            has_restorable_cast_below_aggregate(
                                exists.subquery.subquery.as_ref(),
                                false,
                            )
                        }
                        (DecorrelateKind::Predicate, Expr::InSubquery(in_subquery)) => {
                            has_restorable_cast_below_aggregate(
                                in_subquery.subquery.subquery.as_ref(),
                                false,
                            )
                        }
                        _ => false,
                    })
                })?;
                Ok(if found {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })?;
            Ok(found)
        }
        DecorrelateKind::Lateral => {
            let LogicalPlan::Join(join) = plan else {
                return Ok(false);
            };
            if !matches!(join.join_type, JoinType::Inner | JoinType::Left) {
                return Ok(false);
            }
            let subquery = match join.right.as_ref() {
                LogicalPlan::Subquery(sq) => Some(sq.subquery.as_ref()),
                LogicalPlan::SubqueryAlias(sa) => match sa.input.as_ref() {
                    LogicalPlan::Subquery(sq) => Some(sq.subquery.as_ref()),
                    _ => None,
                },
                _ => None,
            };
            Ok(subquery.is_some_and(|sq| has_restorable_cast_below_aggregate(sq, false)))
        }
    }
}

fn prepare_arc_subquery(subquery: &mut Arc<LogicalPlan>, saved: &mut Vec<Expr>) -> Result<bool> {
    if !has_restorable_cast_below_aggregate(subquery.as_ref(), false) {
        return Ok(false);
    }
    let owned = Arc::unwrap_or_clone(mem::take(subquery));
    let result = prepare_subquery(owned, false, saved)?;
    *subquery = Arc::new(result.data);
    Ok(result.transformed)
}

fn prepare_plan(
    plan: LogicalPlan,
    kind: DecorrelateKind,
    saved: &mut Vec<Expr>,
) -> Result<LogicalPlan> {
    match kind {
        DecorrelateKind::Predicate | DecorrelateKind::Scalar => {
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expression| {
                let name = names.save(&expression);
                expression
                    .transform_up(|expr| match (kind, expr) {
                        (DecorrelateKind::Scalar, Expr::ScalarSubquery(mut query)) => {
                            let transformed = prepare_arc_subquery(&mut query.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::ScalarSubquery(query),
                                transformed,
                            ))
                        }
                        (DecorrelateKind::Predicate, Expr::Exists(mut exists)) => {
                            let transformed =
                                prepare_arc_subquery(&mut exists.subquery.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::Exists(exists),
                                transformed,
                            ))
                        }
                        (DecorrelateKind::Predicate, Expr::InSubquery(mut in_subquery)) => {
                            let transformed =
                                prepare_arc_subquery(&mut in_subquery.subquery.subquery, saved)?;
                            Ok(Transformed::new_transformed(
                                Expr::InSubquery(in_subquery),
                                transformed,
                            ))
                        }
                        (_, other) => Ok(Transformed::no(other)),
                    })
                    .map(|result| result.update_data(|expr| name.restore(expr)))
            })
            .map(|result| result.data)
        }
        DecorrelateKind::Lateral => {
            let LogicalPlan::Join(mut join) = plan else {
                return Ok(plan);
            };
            let right = match Arc::unwrap_or_clone(join.right) {
                LogicalPlan::Subquery(mut sq) => {
                    prepare_arc_subquery(&mut sq.subquery, saved)?;
                    LogicalPlan::Subquery(sq)
                }
                LogicalPlan::SubqueryAlias(mut sa) => {
                    sa.input = Arc::new(match Arc::unwrap_or_clone(sa.input) {
                        LogicalPlan::Subquery(mut sq) => {
                            prepare_arc_subquery(&mut sq.subquery, saved)?;
                            LogicalPlan::Subquery(sq)
                        }
                        other => other,
                    });
                    LogicalPlan::SubqueryAlias(sa)
                }
                other => other,
            };
            join.right = Arc::new(right);
            Ok(LogicalPlan::Join(join))
        }
    }
}

fn prepare_subquery(
    plan: LogicalPlan,
    below_aggregate: bool,
    saved: &mut Vec<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    if matches!(plan, LogicalPlan::Subquery(_)) {
        return Ok(Transformed::no(plan));
    }
    let below = below_aggregate
        || matches!(&plan, LogicalPlan::Aggregate(agg) if !agg.aggr_expr.is_empty());
    plan.map_children(|child| prepare_subquery(child, below, saved))?
        .transform_data(|node| match node {
            LogicalPlan::Filter(mut filter) if below_aggregate => {
                let schema = Arc::clone(filter.input.schema());
                let predicate = rewrite_conjuncts(filter.predicate, &mut |conjunct| {
                    prepare_correlated_equality(conjunct, &schema, saved)
                })?;
                filter.predicate = predicate.data;
                Ok(Transformed::new_transformed(
                    LogicalPlan::Filter(filter),
                    predicate.transformed,
                ))
            }
            other => Ok(Transformed::no(other)),
        })
}

fn rewrite_conjuncts(
    expr: Expr,
    f: &mut impl FnMut(Expr) -> Result<Transformed<Expr>>,
) -> Result<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            let left = rewrite_conjuncts(*left, f)?;
            let right = rewrite_conjuncts(*right, f)?;
            let transformed = left.transformed || right.transformed;
            Ok(Transformed::new_transformed(
                Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left.data),
                    Operator::And,
                    Box::new(right.data),
                )),
                transformed,
            ))
        }
        other => f(other),
    }
}

fn prepare_correlated_equality(
    expr: Expr,
    schema: &DFSchema,
    saved: &mut Vec<Expr>,
) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Eq,
        right,
    }) = expr
    else {
        return Ok(Transformed::no(expr));
    };
    let (left, right, transformed) = if is_outer_only(&right)
        && let Some(column) = restorable_cast_column(&left, Some(schema)).cloned()
    {
        let placeholder = make_placeholder(*left, column, schema, saved)?;
        (placeholder, *right, true)
    } else if is_outer_only(&left)
        && let Some(column) = restorable_cast_column(&right, Some(schema)).cloned()
    {
        let placeholder = make_placeholder(*right, column, schema, saved)?;
        (*left, placeholder, true)
    } else {
        (*left, *right, false)
    };
    Ok(Transformed::new_transformed(
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Eq,
            Box::new(right),
        )),
        transformed,
    ))
}

fn make_placeholder(
    original: Expr,
    column: Column,
    schema: &DFSchema,
    saved: &mut Vec<Expr>,
) -> Result<Expr> {
    let (_, orig_field) = original.to_field(schema)?;
    let token = saved.len();
    saved.push(original);
    let mut metadata = orig_field.metadata().clone();
    metadata.insert(RESTORE_CAST_TAG_KEY.to_string(), token.to_string());
    let name = if orig_field.name().is_empty() {
        "cast"
    } else {
        orig_field.name().as_str()
    };
    let field = Arc::new(
        Field::new(
            name,
            orig_field.data_type().clone(),
            orig_field.is_nullable(),
        )
        .with_metadata(metadata),
    );
    Ok(Expr::Cast(Cast::new_from_field(
        Box::new(Expr::Column(column)),
        field,
    )))
}

fn restore_plan(plan: LogicalPlan, saved: &[Expr]) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| restore_node_casts(node, saved))
        .map(|result| result.data)
}

fn restore_node_casts(plan: LogicalPlan, saved: &[Expr]) -> Result<Transformed<LogicalPlan>> {
    let mut has_tag = false;
    plan.apply_expressions(|expr| {
        has_tag = expr.exists(|e| {
            Ok(matches!(
                e,
                Expr::Cast(Cast { field, .. })
                    if field.metadata().contains_key(RESTORE_CAST_TAG_KEY)
            ))
        })?;
        Ok(if has_tag {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    if !has_tag {
        return Ok(Transformed::no(plan));
    }
    let schema = plan_expr_schema(&plan)?;
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let name = names.save(&expr);
        expr.transform_up(|e| restore_cast_expr(e, saved, &schema))
            .map(|result| result.update_data(|expr| name.restore(expr)))
    })
}

fn restore_cast_expr(expr: Expr, saved: &[Expr], schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::Cast(Cast { expr: inner, field }) = expr else {
        return Ok(Transformed::no(expr));
    };
    let Some(token_str) = field.metadata().get(RESTORE_CAST_TAG_KEY) else {
        return Ok(Transformed::no(Expr::Cast(Cast::new_from_field(
            inner, field,
        ))));
    };
    let token: usize = token_str
        .parse()
        .map_err(|_| internal_datafusion_err!("invalid decorrelation cast tag: {token_str}"))?;
    let Some(template) = saved.get(token) else {
        return internal_err!("missing decorrelation cast template for tag {token}");
    };
    let restored = rebind_cast_chain(template.clone(), *inner, schema)?;
    Ok(Transformed::yes(restored))
}

fn rebind_cast_chain(template: Expr, replacement: Expr, schema: &DFSchema) -> Result<Expr> {
    match template {
        Expr::Column(_) => Ok(replacement),
        Expr::Cast(Cast { expr, field }) => {
            let rebound = Box::new(rebind_cast_chain(*expr, replacement, schema)?);
            let (synced_field, _) = sync_explicit_cast_field(field, &rebound, schema);
            Ok(Expr::Cast(Cast::new_from_field(rebound, synced_field)))
        }
        Expr::TryCast(TryCast { expr, field }) => {
            let rebound = Box::new(rebind_cast_chain(*expr, replacement, schema)?);
            Ok(Expr::TryCast(TryCast::new_from_field(rebound, field)))
        }
        Expr::ScalarFunction(mut func) => {
            if func.args.len() != 1 {
                return internal_err!("expected single-argument cast UDF in decorrelation restore");
            }
            if let Some(arg) = func.args.pop() {
                let rebound = rebind_cast_chain(arg, replacement, schema)?;
                func.args.push(rebound);
            }
            Ok(Expr::ScalarFunction(func))
        }
        other => internal_err!("unexpected expression in decorrelation cast template: {other}"),
    }
}
