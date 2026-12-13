// SPDX-License-Identifier: Apache-2.0

//! Spark's hidden `_metadata` column of file sources.
//!
//! A file source read has a hidden metadata field that is computed by `file_metadata()`
//! in a projection right above the scan, so that the value of each row comes from the file
//! of that scan (even after joins). The field is hidden: it is excluded from the output and
//! from wildcards, and resolved by name only when no data column matches. The scan-level
//! projection is added eagerly, and removed again if the plan does not reference the field.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::logical_expr::ScalarUDF;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, TableReference};
use datafusion_expr::{
    Distinct, DistinctOn, Expr, LogicalPlan, LogicalPlanBuilder, Projection, lit,
};
use sail_common::spec;
use sail_common_datafusion::input_file::FileMetadataFunc;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

/// The name of Spark's hidden file metadata column.
pub(in crate::resolver) const FILE_METADATA_COLUMN: &str = "_metadata";

impl PlanResolver<'_> {
    /// Appends the hidden `_metadata` field to the scan of a file source.
    pub(super) fn append_file_metadata_field(
        &self,
        plan: LogicalPlan,
        enabled: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !enabled {
            return Ok(plan);
        }
        let time_zone = self.config.session_timezone_label();
        let function = ScalarUDF::from(FileMetadataFunc::new()).call(vec![lit(time_zone.as_ref())]);
        let qualifier: Option<TableReference> = plan
            .schema()
            .iter()
            .next()
            .and_then(|(qualifier, _)| qualifier.cloned());
        let id = state.register_metadata_field_name(FILE_METADATA_COLUMN);
        let metadata = function.alias_qualified(qualifier, id);
        // The field is added to the projection that renames the fields of the scan, if any,
        // so that the plan is the same as without the field once the field is pruned.
        if let LogicalPlan::Projection(projection) = &plan {
            let mut expr = projection.expr.clone();
            expr.push(metadata);
            return Ok(LogicalPlan::Projection(Projection::try_new(
                expr,
                Arc::clone(&projection.input),
            )?));
        }
        let expr = plan
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .chain([metadata])
            .collect::<Vec<_>>();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }

    /// Resolves the query plan, keeping only the hidden metadata fields (e.g. `_metadata`).
    /// All other hidden fields are removed.
    pub(super) async fn resolve_query_plan_with_metadata_fields(
        &self,
        plan: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let plan = self
            .resolve_query_plan_with_hidden_fields(plan, state)
            .await?;
        self.retain_metadata_fields(plan, state)
    }

    /// Removes the hidden fields from the plan, except for the hidden metadata fields.
    pub(super) fn retain_metadata_fields(
        &self,
        plan: LogicalPlan,
        state: &PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut columns = vec![];
        let mut removed = false;
        for column in plan.schema().columns() {
            let info = state.get_field_info(column.name())?;
            if info.is_hidden() && !info.is_metadata() {
                removed = true;
            } else {
                columns.push(Expr::Column(column));
            }
        }
        if removed {
            Ok(LogicalPlanBuilder::new(plan).project(columns)?.build()?)
        } else {
            Ok(plan)
        }
    }

    /// Removes all the hidden metadata fields from the plan.
    pub(super) fn remove_metadata_fields(
        &self,
        plan: LogicalPlan,
        state: &PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut columns = vec![];
        for column in plan.schema().columns() {
            if !state.get_field_info(column.name())?.is_metadata() {
                columns.push(Expr::Column(column));
            }
        }
        if columns.len() == plan.schema().fields().len() {
            Ok(plan)
        } else {
            Ok(LogicalPlanBuilder::new(plan).project(columns)?.build()?)
        }
    }

    /// Returns the column expressions of the hidden metadata fields in the schema.
    pub(super) fn metadata_field_columns(
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> Vec<Expr> {
        if !state.has_metadata_fields() {
            return vec![];
        }
        schema
            .columns()
            .into_iter()
            .filter(|column| {
                state
                    .get_field_info(column.name())
                    .is_ok_and(|info| info.is_metadata())
            })
            .map(Expr::Column)
            .collect()
    }
}

fn is_file_metadata_function(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(function) if function.func.inner().is::<FileMetadataFunc>())
}

/// Returns the name of the field that the expression passes through unchanged.
fn passthrough_field(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(column) => Some(&column.name),
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::Column(column) if column.name == alias.name => Some(&alias.name),
            _ => None,
        },
        _ => None,
    }
}

/// Removes the `file_metadata()` fields that the plan does not reference, along with the
/// projections that only pass them through. A field is referenced if any expression other
/// than a plain pass-through projection of the field refers to it.
pub(super) fn prune_unused_file_metadata(plan: LogicalPlan) -> PlanResult<LogicalPlan> {
    let mut defined = HashSet::new();
    let mut has_positional_node = false;
    plan.apply_with_subqueries(|node| {
        // `Unnest` refers to the columns of its input by position,
        // so the columns of its input must not be removed.
        has_positional_node |= matches!(node, LogicalPlan::Unnest(_));
        if let LogicalPlan::Projection(projection) = node {
            for expr in &projection.expr {
                if let Expr::Alias(alias) = expr
                    && is_file_metadata_function(&alias.expr)
                {
                    defined.insert(alias.name.clone());
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    if defined.is_empty() || has_positional_node {
        return Ok(plan);
    }

    let mut used = HashSet::new();
    plan.apply_with_subqueries(|node| {
        let is_projection = matches!(node, LogicalPlan::Projection(_));
        // The select list of `DISTINCT ON` passes the columns through, like a projection.
        let select_exprs = match node {
            LogicalPlan::Distinct(Distinct::On(on)) => on.select_expr.as_slice(),
            _ => &[],
        };
        for expr in node.expressions() {
            let is_passthrough = (is_projection || select_exprs.contains(&expr))
                && passthrough_field(&expr).is_some_and(|name| defined.contains(name));
            if is_passthrough {
                continue;
            }
            expr.apply(|expr| {
                if let Expr::Column(column) | Expr::OuterReferenceColumn(_, column) = expr
                    && defined.contains(&column.name)
                {
                    used.insert(column.name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let unused = defined
        .into_iter()
        .filter(|name| !used.contains(name))
        .collect::<HashSet<_>>();
    if unused.is_empty() {
        return Ok(plan);
    }

    Ok(prune_node(&plan, &unused)?.unwrap_or(plan))
}

/// Removes the unused metadata fields from the plan, and returns `None` if the plan is unchanged.
/// The subtrees that do not change are not rebuilt, so that they keep their identity.
fn prune_node(plan: &LogicalPlan, unused: &HashSet<String>) -> PlanResult<Option<LogicalPlan>> {
    let mut changed = false;
    let mut inputs = Vec::new();
    for input in plan.inputs() {
        match prune_node(input, unused)? {
            Some(input) => {
                changed = true;
                inputs.push(input);
            }
            None => inputs.push(input.clone()),
        }
    }
    let is_unused = |expr: &Expr| match expr {
        Expr::Alias(alias) if is_file_metadata_function(&alias.expr) => {
            unused.contains(&alias.name)
        }
        expr => passthrough_field(expr).is_some_and(|name| unused.contains(name)),
    };
    match plan {
        LogicalPlan::Projection(projection) => {
            let expr = projection
                .expr
                .iter()
                .filter(|expr| !is_unused(expr))
                .cloned()
                .collect::<Vec<_>>();
            if !changed && expr.len() == projection.expr.len() {
                return Ok(None);
            }
            let input = match inputs.pop() {
                Some(input) => Arc::new(input),
                None => Arc::clone(&projection.input),
            };
            // The projection that only added the hidden fields is not needed anymore.
            let input_columns = input.schema().columns();
            let is_identity = expr.len() == input_columns.len()
                && expr
                    .iter()
                    .zip(input_columns.iter())
                    .all(|(expr, column)| match expr {
                        Expr::Column(c) => c.name == column.name && c.relation == column.relation,
                        Expr::Alias(alias) => {
                            alias.relation == column.relation
                                && alias.name == column.name
                                && matches!(alias.expr.as_ref(), Expr::Column(c) if c.name == column.name)
                        }
                        _ => false,
                    });
            if is_identity {
                return Ok(Some(input.as_ref().clone()));
            }
            Ok(Some(LogicalPlan::Projection(Projection::try_new(
                expr, input,
            )?)))
        }
        LogicalPlan::Distinct(Distinct::On(on)) => {
            let select_expr = on
                .select_expr
                .iter()
                .filter(|expr| !passthrough_field(expr).is_some_and(|n| unused.contains(n)))
                .cloned()
                .collect::<Vec<_>>();
            if !changed && select_expr.len() == on.select_expr.len() {
                return Ok(None);
            }
            let input = match inputs.pop() {
                Some(input) => Arc::new(input),
                None => Arc::clone(&on.input),
            };
            Ok(Some(LogicalPlan::Distinct(Distinct::On(
                DistinctOn::try_new(on.on_expr.clone(), select_expr, on.sort_expr.clone(), input)?,
            ))))
        }
        _ if changed => Ok(Some(plan.with_new_exprs(plan.expressions(), inputs)?)),
        _ => Ok(None),
    }
}
