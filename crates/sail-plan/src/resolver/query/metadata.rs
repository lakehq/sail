// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::{Expr, LogicalPlan, TableSource};
use sail_common::spec;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::MetadataScan;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::expression::attribute::qualifier_matches;
use crate::resolver::state::PlanResolverState;

/// Limit resolution hints to the subtree being analyzed, including error paths.
pub(super) struct MetadataScope<'a> {
    state: &'a mut PlanResolverState,
    previous: Vec<spec::ObjectName>,
}

impl<'a> MetadataScope<'a> {
    pub(super) fn new(state: &'a mut PlanResolverState, paths: Vec<spec::ObjectName>) -> Self {
        let previous = std::mem::replace(&mut state.metadata_references, paths);
        Self { state, previous }
    }

    pub(super) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for MetadataScope<'_> {
    fn drop(&mut self) {
        self.state.metadata_references = std::mem::take(&mut self.previous);
    }
}

impl PlanResolver<'_> {
    /// Collect *potential* metadata paths before resolving the child. This only
    /// determines the scan schema. Binding, ambiguity and shadowing are handled
    /// by the normal attribute resolver after the data columns are available.
    pub(super) fn metadata_references(
        &self,
        plan: &spec::QueryPlan,
        inherited: &[spec::ObjectName],
        state: &PlanResolverState,
        identifiers: &mut Vec<spec::Expr>,
    ) -> Vec<spec::ObjectName> {
        let mut visited_subqueries = HashSet::new();
        self.metadata_references_inner(plan, inherited, state, identifiers, &mut visited_subqueries)
    }

    fn metadata_references_inner(
        &self,
        plan: &spec::QueryPlan,
        inherited: &[spec::ObjectName],
        state: &PlanResolverState,
        identifiers: &mut Vec<spec::Expr>,
        visited_subqueries: &mut HashSet<i64>,
    ) -> Vec<spec::ObjectName> {
        use spec::QueryNode;
        let mut paths = inherited.to_vec();
        let mut collect = |expr: &spec::Expr| {
            visit_expression(expr, &mut |expr| match expr {
                spec::Expr::UnresolvedAttribute { name, .. }
                    if name
                        .parts()
                        .iter()
                        .any(|part| part.as_ref().starts_with('_')) =>
                {
                    paths.push(name.clone());
                }
                spec::Expr::IdentifierClause { expr } => identifiers.push(*expr.clone()),
                spec::Expr::ScalarSubquery { subquery }
                | spec::Expr::Exists { subquery, .. }
                | spec::Expr::InSubquery { subquery, .. } => {
                    self.collect_outer_metadata(
                        subquery,
                        state,
                        &mut paths,
                        identifiers,
                        visited_subqueries,
                    );
                }
                spec::Expr::Subquery { plan_id, .. } => {
                    if visited_subqueries.insert(*plan_id)
                        && let Some(subquery) = state.subquery_reference(*plan_id)
                    {
                        self.collect_outer_metadata(
                            subquery,
                            state,
                            &mut paths,
                            identifiers,
                            visited_subqueries,
                        );
                    }
                }
                _ => {}
            })
        };
        match &plan.node {
            QueryNode::Project { expressions, .. }
            | QueryNode::WithColumns {
                aliases: expressions,
                ..
            }
            | QueryNode::RepartitionByExpression {
                partition_expressions: expressions,
                ..
            } => expressions.iter().for_each(collect),
            QueryNode::LateralView {
                arguments,
                named_arguments,
                ..
            } => {
                arguments.iter().for_each(&mut collect);
                for (_, expr) in named_arguments {
                    collect(expr);
                }
            }
            QueryNode::LateralJoin {
                right,
                join_condition,
                ..
            } => {
                if let Some(condition) = join_condition {
                    collect(condition);
                }
                self.collect_outer_metadata(
                    right,
                    state,
                    &mut paths,
                    identifiers,
                    visited_subqueries,
                );
            }
            QueryNode::Deduplicate(dedup)
                if plan.plan_id.is_none()
                    && dedup.all_columns_as_keys
                    && dedup.column_names.is_empty() =>
            {
                // An outer reference makes the entire metadata struct a SQL
                // DISTINCT key, including fields not extracted by the parent.
                for path in inherited {
                    for (index, part) in path.parts().iter().enumerate() {
                        if part.as_ref().starts_with('_') && index + 1 < path.parts().len() {
                            paths.push(spec::ObjectName::from(
                                path.parts()[..=index].iter().cloned(),
                            ));
                        }
                    }
                }
            }
            QueryNode::Filter { condition, .. } => collect(condition),
            QueryNode::Sort { order, .. } => order.iter().for_each(|s| collect(&s.child)),
            QueryNode::NamedWindows { windows, .. } => {
                for (_, window) in windows {
                    visit_window(window, &mut collect);
                }
            }
            QueryNode::Aggregate(a) => a
                .grouping
                .iter()
                .chain(&a.aggregate)
                .chain(&a.having)
                .for_each(collect),
            QueryNode::Join(join) => {
                match &join.join_criteria {
                    Some(spec::JoinCriteria::On(expr)) => collect(expr),
                    // USING and NATURAL synthesize a projection of the joined data columns.
                    Some(spec::JoinCriteria::Using(_) | spec::JoinCriteria::Natural) => {
                        paths.clear()
                    }
                    None => {}
                }
            }
            QueryNode::TableAlias { name, .. } | QueryNode::SubqueryAlias { alias: name, .. } => {
                // An alias may also be the name of the hidden struct. Keep
                // both interpretations until the scan schema is available.
                for path in inherited {
                    if let [first, rest @ ..] = path.parts()
                        && !rest.is_empty()
                        && self.merge_name_key(first.as_ref()) == self.merge_name_key(name.as_ref())
                    {
                        paths.push(spec::ObjectName::from(rest.iter().cloned()));
                    }
                }
            }
            _ => {}
        }
        paths
    }

    /// Correlated attributes must be available on the outer input before
    /// the subquery enters its own resolution scope. Both qualified and
    /// unqualified names may bind to the outer input. Local columns win.
    fn collect_outer_metadata(
        &self,
        query: &spec::QueryPlan,
        state: &PlanResolverState,
        paths: &mut Vec<spec::ObjectName>,
        identifiers: &mut Vec<spec::Expr>,
        visited_subqueries: &mut HashSet<i64>,
    ) {
        use spec::QueryNode;
        let mut pending = vec![query];
        while let Some(plan) = pending.pop() {
            let node = &plan.node;
            paths.extend(self.metadata_references_inner(
                plan,
                &[],
                state,
                identifiers,
                visited_subqueries,
            ));
            match node {
                QueryNode::Project {
                    input: Some(input), ..
                }
                | QueryNode::LateralView {
                    input: Some(input), ..
                }
                | QueryNode::TableAlias { input, .. }
                | QueryNode::SubqueryAlias { input, .. }
                | QueryNode::Filter { input, .. }
                | QueryNode::Sort { input, .. }
                | QueryNode::Limit { input, .. }
                | QueryNode::NamedWindows { input, .. }
                | QueryNode::WithColumns { input, .. }
                | QueryNode::WithColumnsRenamed { input, .. }
                | QueryNode::Drop { input, .. }
                | QueryNode::ToDf { input, .. }
                | QueryNode::Repartition { input, .. }
                | QueryNode::RepartitionByExpression { input, .. }
                | QueryNode::Deduplicate(spec::Deduplicate { input, .. }) => pending.push(input),
                QueryNode::WithCtes { input, ctes, .. } => {
                    pending.push(input);
                    pending.extend(ctes.iter().map(|(_, cte)| cte));
                }
                QueryNode::WithRelations { root, references } => {
                    pending.push(root);
                    pending.extend(references.iter());
                }
                QueryNode::Aggregate(a) => pending.push(&a.input),
                QueryNode::Join(join) => pending.extend([join.left.as_ref(), join.right.as_ref()]),
                QueryNode::LateralJoin { left, right, .. } => {
                    pending.extend([left.as_ref(), right.as_ref()])
                }
                QueryNode::SetOperation(set) => {
                    pending.extend([set.left.as_ref(), set.right.as_ref()])
                }
                _ => {}
            }
        }
    }

    /// Metadata hints only reserve scan fields. References in a completed
    /// operator, including correlated expressions, determine which of those
    /// fields Spark has already bound. A passthrough projection does not count.
    pub(super) fn bound_metadata_fields(
        plan: &LogicalPlan,
        state: &PlanResolverState,
    ) -> datafusion_common::Result<HashSet<String>> {
        let mut used = HashSet::new();
        if matches!(plan, LogicalPlan::Distinct(_)) {
            return Ok(used);
        }
        let metadata = |name: &str| {
            state
                .get_field_info(name)
                .is_ok_and(|info| info.is_metadata())
        };
        let mut collect = |expr: &Expr| {
            expr.apply(|expr| {
                if let Expr::Column(column) | Expr::OuterReferenceColumn(_, column) = expr
                    && metadata(column.name())
                {
                    used.insert(column.name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        };
        if let LogicalPlan::Projection(projection) = plan {
            for (expr, field) in projection.expr.iter().zip(projection.schema.fields()) {
                if !metadata(field.name()) {
                    collect(expr)?;
                }
            }
        } else {
            for expr in plan.expressions() {
                collect(&expr)?;
            }
        }
        let mut outer = |query: &LogicalPlan| {
            if let LogicalPlan::Subquery(query) = query {
                for reference in &query.outer_ref_columns {
                    collect(reference)?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        };
        plan.apply_subqueries(&mut outer)?;
        for input in plan.inputs() {
            outer(input)?;
        }
        Ok(used)
    }

    pub(super) fn metadata_scan(
        &self,
        source: &Arc<dyn TableSource>,
        table: &TableReference,
        state: &PlanResolverState,
    ) -> PlanResult<Option<MetadataScan>> {
        if state.metadata_references.is_empty() {
            return Ok(None);
        }
        let schema = source.schema();
        let matches = |a: &str, b: &str| {
            if self.config.case_sensitive {
                a == b
            } else {
                a.eq_ignore_ascii_case(b)
            }
        };
        let requested = |name: &str, child: Option<&str>| {
            if schema.fields().iter().any(|f| matches(f.name(), name)) {
                return false;
            }
            state.metadata_references.iter().any(|path| {
                Self::generate_qualified_nested_field_candidates(path.parts()).any(
                    |(q, root, inner)| {
                        matches(name, root.as_ref())
                            && qualifier_matches(
                                q.as_ref(),
                                Some(table),
                                self.config.case_sensitive,
                                state,
                            )
                            && inner.first().is_none_or(|f| {
                                child.is_some_and(|child| matches(f.as_ref(), child))
                            })
                    },
                )
            })
        };
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        for (_, lake) in registry.lake_sources()? {
            if let Some(scan) = lake.with_metadata_columns(source.as_ref(), &requested)? {
                return Ok(Some(scan));
            }
        }
        Ok(None)
    }
}

/// Visit expressions in this scope, without entering subqueries.
pub(in crate::resolver) fn visit_expression(
    expr: &spec::Expr,
    visit: &mut impl FnMut(&spec::Expr),
) {
    visit_expression_with_lambda_scope(expr, false, &mut |expr, _| visit(expr));
}

pub(in crate::resolver) fn visit_expression_with_lambda_scope(
    expr: &spec::Expr,
    in_lambda: bool,
    visit: &mut impl FnMut(&spec::Expr, bool),
) {
    visit_expression_in_scope(expr, &mut |expr| {
        visit(expr, in_lambda);
        if let spec::Expr::LambdaFunction { function, .. } = expr {
            visit_expression_with_lambda_scope(function, true, visit);
        }
    });
}

/// Visit the current scope without entering subqueries or lambda bodies.
pub(in crate::resolver) fn visit_expression_in_scope(
    expr: &spec::Expr,
    visit: &mut impl FnMut(&spec::Expr),
) {
    visit(expr);
    visit_expression_children_in_scope(expr, |child| visit_expression_in_scope(child, visit));
}

/// Visit direct children without entering subqueries or lambda bodies.
pub(in crate::resolver) fn visit_expression_children_in_scope(
    expr: &spec::Expr,
    mut child: impl FnMut(&spec::Expr),
) {
    use spec::Expr;
    match expr {
        Expr::UnresolvedAttribute { .. } | Expr::LambdaFunction { .. } => {}
        Expr::Alias { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::InSubquery { expr, .. }
        | Expr::NamedArgument { value: expr, .. }
        | Expr::IdentifierClause { expr }
        | Expr::Table { expr }
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsNull(expr)
        | Expr::IsNotNull(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => child(expr),
        Expr::UnresolvedFunction(f) => {
            f.arguments.iter().for_each(&mut child);
            for (_, arg) in &f.named_arguments {
                child(arg);
            }
            if let Some(filter) = &f.filter {
                child(filter);
            }
            for sort in f.order_by.iter().flatten() {
                child(&sort.child);
            }
        }
        Expr::UnresolvedExtractValue {
            child: left,
            extraction: right,
        }
        | Expr::SimilarTo {
            expr: left,
            pattern: right,
            ..
        }
        | Expr::IsDistinctFrom { left, right }
        | Expr::IsNotDistinctFrom { left, right } => {
            child(left);
            child(right);
        }
        Expr::InList { expr, list, .. } => {
            child(expr);
            list.iter().for_each(child);
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            child(expr);
            child(low);
            child(high);
        }
        Expr::Window {
            window_function,
            window,
        } => {
            child(window_function);
            visit_window(window, &mut child);
        }
        Expr::UpdateFields {
            struct_expression,
            value_expression,
            ..
        } => {
            child(struct_expression);
            if let Some(value) = value_expression {
                child(value);
            }
        }
        Expr::CommonInlineUserDefinedFunction(f) => f.arguments.iter().for_each(child),
        Expr::SortOrder(sort) => child(&sort.child),
        Expr::CallFunction { arguments, .. }
        | Expr::Subquery {
            in_subquery_values: arguments,
            ..
        }
        | Expr::Rollup(arguments)
        | Expr::Cube(arguments) => arguments.iter().for_each(child),
        Expr::GroupingSets(sets) => sets.iter().flatten().for_each(child),
        Expr::UnresolvedStar {
            wildcard_options, ..
        } => {
            for replacement in wildcard_options.replace_columns.iter().flatten() {
                child(&replacement.expression);
            }
        }
        Expr::UnresolvedNamedLambdaVariable(_)
        | Expr::UnresolvedRegex { .. }
        | Expr::Literal(_)
        | Expr::ScalarSubquery { .. }
        | Expr::Exists { .. }
        | Expr::UnresolvedDate { .. }
        | Expr::UnresolvedTime { .. }
        | Expr::UnresolvedTimestamp { .. }
        | Expr::DefaultColumnValue
        | Expr::Placeholder(_) => {}
    }
}

fn visit_window(window: &spec::Window, visit: &mut impl FnMut(&spec::Expr)) {
    if let spec::Window::Unnamed {
        cluster_by,
        partition_by,
        order_by,
        ..
    } = window
    {
        cluster_by.iter().chain(partition_by).for_each(&mut *visit);
        for sort in order_by {
            visit(&sort.child);
        }
    }
}
