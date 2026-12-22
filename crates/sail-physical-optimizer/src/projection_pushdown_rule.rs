// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/physical-optimizer/src/projection_pushdown.rs

//! This file implements the `ProjectionPushdown` physical optimization rule.
//! Adapted from DataFusion's `ProjectionPushdown` so nested-loop join-filter
//! projection pushdown respects Sail's fallibility and short-circuit barriers
//! and never hoists guarded fallible or short-circuit predicates onto a join side.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{Fields, Schema, SchemaRef};
use datafusion::common::alias::AliasGenerator;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    JoinSide, JoinType, Result, assert_eq_or_internal_err, internal_datafusion_err, internal_err,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, LambdaExpr, LambdaVariable};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::projection::{ProjectionExec, remove_unnecessary_projections};

use crate::short_circuit::{
    physical_expr_is_volatile_or_can_fail, physical_expr_needs_short_circuit,
};

/// This rule inspects `ProjectionExec`'s in the given physical plan and tries to
/// remove or swap with its child.
///
/// Furthermore, tries to push down projections from nested loop join filters that only depend on
/// one side of the join. By pushing these projections down, functions that only depend on one side
/// of the join must be evaluated for the cartesian product of the two sides.
#[derive(Default, Debug)]
pub struct ProjectionPushdown {}

impl ProjectionPushdown {
    pub fn new() -> Self {
        Self {}
    }
}

impl PhysicalOptimizerRule for ProjectionPushdown {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let alias_generator = AliasGenerator::new();
        let ansi_mode = config.execution.enable_ansi_mode;
        let plan = plan
            .transform_up(|plan| match plan.downcast_ref::<NestedLoopJoinExec>() {
                None => Ok(Transformed::no(plan)),
                Some(join) => {
                    try_push_down_join_filter(Arc::clone(&plan), join, &alias_generator, ansi_mode)
                }
            })
            .map(|t| t.data)?;

        plan.transform_down(remove_unnecessary_projections).data()
    }

    fn name(&self) -> &str {
        "ProjectionPushdown"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Tries to push down parts of the filter.
///
/// See [JoinFilterRewriter] for details.
fn try_push_down_join_filter(
    original_plan: Arc<dyn ExecutionPlan>,
    join: &NestedLoopJoinExec,
    alias_generator: &AliasGenerator,
    ansi_mode: bool,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    // Mark joins are currently not supported.
    if matches!(join.join_type(), JoinType::LeftMark | JoinType::RightMark) {
        return Ok(Transformed::no(original_plan));
    }

    let projections = join.projection();
    let Some(filter) = join.filter() else {
        return Ok(Transformed::no(original_plan));
    };

    let original_lhs_length = join.left().schema().fields().len();
    let original_rhs_length = join.right().schema().fields().len();

    let lhs_rewrite = try_push_down_projection(
        Arc::clone(&join.right().schema()),
        Arc::clone(join.left()),
        JoinSide::Left,
        filter.clone(),
        alias_generator,
        ansi_mode,
    )?;
    let rhs_rewrite = try_push_down_projection(
        Arc::clone(&lhs_rewrite.data.0.schema()),
        Arc::clone(join.right()),
        JoinSide::Right,
        lhs_rewrite.data.1,
        alias_generator,
        ansi_mode,
    )?;
    if !lhs_rewrite.transformed && !rhs_rewrite.transformed {
        return Ok(Transformed::no(original_plan));
    }

    let join_filter = minimize_join_filter(
        Arc::clone(rhs_rewrite.data.1.expression()),
        rhs_rewrite.data.1.column_indices(),
        lhs_rewrite.data.0.schema().as_ref(),
        rhs_rewrite.data.0.schema().as_ref(),
    )?;

    let new_lhs_length = lhs_rewrite.data.0.schema().fields.len();
    let projections = match projections.as_ref() {
        None => match join.join_type() {
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                // Build projections that ignore the newly projected columns.
                let mut projections = Vec::with_capacity(original_lhs_length + original_rhs_length);
                projections.extend(0..original_lhs_length);
                projections.extend(new_lhs_length..new_lhs_length + original_rhs_length);
                projections
            }
            JoinType::LeftSemi | JoinType::LeftAnti => {
                // Only return original left columns
                let mut projections = Vec::new();
                projections.extend(0..original_lhs_length);
                projections
            }
            JoinType::RightSemi | JoinType::RightAnti => {
                // Only return original right columns
                let mut projections = Vec::new();
                projections.extend(0..original_rhs_length);
                projections
            }
            other => return internal_err!("Unsupported join type: {other}"),
        },
        Some(projections) => {
            let rhs_offset = new_lhs_length.saturating_sub(original_lhs_length);
            projections
                .iter()
                .map(|idx| {
                    if *idx >= original_lhs_length {
                        idx + rhs_offset
                    } else {
                        *idx
                    }
                })
                .collect()
        }
    };

    Ok(Transformed::yes(Arc::new(NestedLoopJoinExec::try_new(
        lhs_rewrite.data.0,
        rhs_rewrite.data.0,
        Some(join_filter),
        join.join_type(),
        Some(projections),
    )?)))
}

/// Tries to push down parts of `expr` into the `join_side`.
fn try_push_down_projection(
    other_schema: SchemaRef,
    plan: Arc<dyn ExecutionPlan>,
    join_side: JoinSide,
    join_filter: JoinFilter,
    alias_generator: &AliasGenerator,
    ansi_mode: bool,
) -> Result<Transformed<(Arc<dyn ExecutionPlan>, JoinFilter)>> {
    let expr = Arc::clone(join_filter.expression());
    let original_plan_schema = plan.schema();
    let filter_schema = Arc::clone(join_filter.schema());
    let mut rewriter = JoinFilterRewriter::new(
        join_side,
        original_plan_schema.as_ref(),
        filter_schema.as_ref(),
        join_filter.column_indices().to_vec(),
        alias_generator,
        ansi_mode,
    );
    let new_expr = rewriter.rewrite(expr)?;

    if new_expr.transformed {
        let new_join_side = ProjectionExec::try_new(rewriter.join_side_projections, plan)?;
        let new_schema = Arc::clone(&new_join_side.schema());

        let (lhs_schema, rhs_schema) = match join_side {
            JoinSide::Left => (new_schema, other_schema),
            JoinSide::Right => (other_schema, new_schema),
            JoinSide::None => return internal_err!("Mark join not supported"),
        };
        let intermediate_schema = rewriter
            .intermediate_column_indices
            .iter()
            .map(|ci| match ci.side {
                JoinSide::Left => lhs_schema.fields.get(ci.index).map(Arc::clone).ok_or_else(
                    || {
                        internal_datafusion_err!(
                            "Join filter left column index {} out of bounds for schema length {}",
                            ci.index,
                            lhs_schema.fields.len()
                        )
                    },
                ),
                JoinSide::Right => rhs_schema.fields.get(ci.index).map(Arc::clone).ok_or_else(
                    || {
                        internal_datafusion_err!(
                            "Join filter right column index {} out of bounds for schema length {}",
                            ci.index,
                            rhs_schema.fields.len()
                        )
                    },
                ),
                JoinSide::None => internal_err!("Mark join not supported"),
            })
            .collect::<Result<Fields>>()?;

        let expression = remap_filter_expr(
            new_expr.data,
            join_filter.schema().fields().len(),
            rewriter.intermediate_column_indices.len(),
            |column| Ok(column.clone()),
        )?;
        let join_filter = JoinFilter::new(
            expression,
            rewriter.intermediate_column_indices,
            Arc::new(Schema::new(intermediate_schema)),
        );
        Ok(Transformed::yes((Arc::new(new_join_side), join_filter)))
    } else {
        Ok(Transformed::no((plan, join_filter)))
    }
}

/// Creates a new [JoinFilter] and tries to minimize the internal schema.
///
/// This could eliminate some columns that were only part of a computation that has been pushed
/// down. As this computation is now materialized on one side of the join, the original input
/// columns are not needed anymore.
fn minimize_join_filter(
    expr: Arc<dyn PhysicalExpr>,
    old_column_indices: &[ColumnIndex],
    lhs_schema: &Schema,
    rhs_schema: &Schema,
) -> Result<JoinFilter> {
    let mut used_columns = HashSet::with_capacity(old_column_indices.len());
    expr.apply(|expr| {
        if let Some(col) = expr.downcast_ref::<Column>() {
            used_columns.insert(col.index());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let new_column_indices = old_column_indices
        .iter()
        .enumerate()
        .filter(|(idx, _)| used_columns.contains(idx))
        .map(|(_, ci)| ci.clone())
        .collect::<Vec<_>>();
    let fields = new_column_indices
        .iter()
        .map(|ci| match ci.side {
            JoinSide::Left => lhs_schema
                .fields()
                .get(ci.index)
                .map(Arc::clone)
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Join filter left column index {} out of bounds for schema length {}",
                        ci.index,
                        lhs_schema.fields().len()
                    )
                }),
            JoinSide::Right => rhs_schema
                .fields()
                .get(ci.index)
                .map(Arc::clone)
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Join filter right column index {} out of bounds for schema length {}",
                        ci.index,
                        rhs_schema.fields().len()
                    )
                }),
            JoinSide::None => internal_err!("Mark join not supported"),
        })
        .collect::<Result<Fields>>()?;

    let final_expr = remap_filter_expr(
        expr,
        old_column_indices.len(),
        new_column_indices.len(),
        |column| {
            let new_idx = used_columns
                .iter()
                .filter(|idx| **idx < column.index())
                .count();
            Ok(Column::new(column.name(), new_idx))
        },
    )?;

    Ok(JoinFilter::new(
        final_expr,
        new_column_indices,
        Arc::new(Schema::new(fields)),
    ))
}

/// Implements the push-down machinery.
///
/// The rewriter starts at the top of the filter expression and traverses the expression tree. For
/// each (sub-)expression, the rewriter checks whether it only refers to one side of the join. If
/// this is never the case, no subexpressions of the filter can be pushed down. If there is a
/// subexpression that can be computed using only one side of the join, the entire subexpression is
/// pushed down to the join side.
struct JoinFilterRewriter<'a> {
    join_side: JoinSide,
    join_side_schema: &'a Schema,
    filter_schema: &'a Schema,
    join_side_projections: Vec<(Arc<dyn PhysicalExpr>, String)>,
    intermediate_column_indices: Vec<ColumnIndex>,
    original_filter_column_count: usize,
    alias_generator: &'a AliasGenerator,
    ansi_mode: bool,
}

impl<'a> JoinFilterRewriter<'a> {
    /// Creates a new [JoinFilterRewriter].
    fn new(
        join_side: JoinSide,
        join_side_schema: &'a Schema,
        filter_schema: &'a Schema,
        column_indices: Vec<ColumnIndex>,
        alias_generator: &'a AliasGenerator,
        ansi_mode: bool,
    ) -> Self {
        let projections = join_side_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(idx, field)| {
                (
                    Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                    field.name().to_string(),
                )
            })
            .collect();

        Self {
            join_side,
            join_side_schema,
            filter_schema,
            join_side_projections: projections,
            original_filter_column_count: column_indices.len(),
            intermediate_column_indices: column_indices,
            alias_generator,
            ansi_mode,
        }
    }

    /// Executes the push-down machinery on `expr`.
    ///
    /// See the [JoinFilterRewriter] for further information.
    fn rewrite(
        &mut self,
        expr: Arc<dyn PhysicalExpr>,
    ) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
        // A lambda is evaluated by its enclosing high-order function. Keep its
        // body in that scope; a complete high-order function may still be moved.
        if expr.is::<LambdaExpr>() {
            return Ok(Transformed::no(expr));
        }
        let depends_on_this_side = self.depends_on_join_side(&expr, self.join_side)?;
        // We don't push down things that do not depend on this side (other side or no side).
        if !depends_on_this_side {
            return Ok(Transformed::no(expr));
        }

        // Recurse if there is a dependency to both sides or if the expression is volatile,
        // fallible, or requires short-circuit evaluation, so guarded fallible subexpressions
        // are never hoisted out of `CASE`/`AND`/`OR` onto a join side.
        let depends_on_other_side = self.depends_on_join_side(&expr, self.join_side.negate())?;
        if depends_on_other_side
            || physical_expr_is_volatile_or_can_fail(&expr, self.filter_schema, self.ansi_mode)
            || physical_expr_needs_short_circuit(&expr, self.filter_schema, self.ansi_mode)
        {
            return expr.map_children(|expr| self.rewrite(expr));
        }

        // There is only a dependency on this side.

        // If this expression has no children, we do not push down, as it should already be a column
        // reference.
        if expr.children().is_empty() {
            return Ok(Transformed::no(expr));
        }

        // Otherwise, we push down a projection.
        let alias = self.alias_generator.next("join_proj_push_down");
        let idx = self.create_new_column(alias.clone(), expr)?;

        Ok(Transformed::yes(
            Arc::new(Column::new(&alias, idx)) as Arc<dyn PhysicalExpr>
        ))
    }

    /// Creates a new column in the current join side.
    fn create_new_column(&mut self, name: String, expr: Arc<dyn PhysicalExpr>) -> Result<usize> {
        // First, add a new projection. The expression must be rewritten, as it is no longer
        // executed against the filter schema.
        let new_idx = self.join_side_projections.len();
        let rewritten_expr = remap_filter_expr(
            expr,
            self.original_filter_column_count,
            self.join_side_schema.fields().len(),
            |column| {
                let intermediate_column = self
                    .intermediate_column_indices
                    .get(column.index())
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Join filter column index {} out of bounds for length {}",
                            column.index(),
                            self.intermediate_column_indices.len()
                        )
                    })?;
                assert_eq_or_internal_err!(
                    intermediate_column.side,
                    self.join_side,
                    "Expected join filter column on side {:?}, got {:?}",
                    self.join_side,
                    intermediate_column.side
                );

                let join_side_index = intermediate_column.index;
                let field = self
                    .join_side_schema
                    .fields()
                    .get(join_side_index)
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Join side column index {} out of bounds for schema length {}",
                            join_side_index,
                            self.join_side_schema.fields().len()
                        )
                    })?;
                Ok(Column::new(field.name(), join_side_index))
            },
        )?;
        self.join_side_projections.push((rewritten_expr, name));

        // Then, update the column indices
        let new_intermediate_idx = self.intermediate_column_indices.len();
        let idx = ColumnIndex {
            index: new_idx,
            side: self.join_side,
        };
        self.intermediate_column_indices.push(idx);

        Ok(new_intermediate_idx)
    }

    /// Checks whether the expression references any columns from `join_side`.
    fn depends_on_join_side(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        join_side: JoinSide,
    ) -> Result<bool> {
        expr.exists(|expr| {
            let Some(c) = expr.downcast_ref::<Column>() else {
                return Ok(false);
            };
            let ci = self
                .intermediate_column_indices
                .get(c.index())
                .ok_or_else(|| {
                    internal_datafusion_err!(
                        "Join filter column index {} out of bounds for length {}",
                        c.index(),
                        self.intermediate_column_indices.len()
                    )
                })?;
            Ok(ci.side == join_side)
        })
    }
}

/// Remaps captured columns and rebases lambda parameters when the input changes.
/// Parameters are appended after the input columns, including at nested lambda
/// scopes. Moving a complete high-order expression preserves their relative
/// offsets, so every parameter shifts by the change in the root input width.
fn remap_filter_expr(
    expr: Arc<dyn PhysicalExpr>,
    old_input_len: usize,
    new_input_len: usize,
    map_column: impl Fn(&Column) -> Result<Column>,
) -> Result<Arc<dyn PhysicalExpr>> {
    expr.transform_up(|expr| {
        if let Some(column) = expr.downcast_ref::<Column>() {
            let new_column = map_column(column)?;
            if new_column != *column {
                return Ok(Transformed::yes(Arc::new(new_column) as _));
            }
        } else if let Some(variable) = expr.downcast_ref::<LambdaVariable>()
            && old_input_len != new_input_len
        {
            let offset = variable.index().checked_sub(old_input_len).ok_or_else(|| {
                internal_datafusion_err!(
                    "Lambda parameter {variable} precedes the {old_input_len} input columns"
                )
            })?;
            return Ok(Transformed::yes(Arc::new(LambdaVariable::new(
                new_input_len + offset,
                Arc::clone(variable.field()),
            )) as _));
        }
        Ok(Transformed::no(expr))
    })
    .data()
}
