// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_expr::TableSource;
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
        node: &spec::QueryNode,
        inherited: &[spec::ObjectName],
    ) -> Vec<spec::ObjectName> {
        use spec::QueryNode;
        let mut paths = inherited.to_vec();
        let mut collect = |expr: &spec::Expr| {
            visit_expression(expr, &mut |expr| {
                if let spec::Expr::UnresolvedAttribute { name, .. } = expr
                    && name
                        .parts()
                        .iter()
                        .any(|part| part.as_ref().starts_with('_'))
                {
                    paths.push(name.clone());
                }
            })
        };
        match node {
            QueryNode::Project { expressions, .. } => expressions.iter().for_each(collect),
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
                if let Some(spec::JoinCriteria::On(expr)) = &join.join_criteria {
                    collect(expr);
                }
            }
            QueryNode::TableAlias { name, .. } | QueryNode::SubqueryAlias { alias: name, .. } => {
                for path in &mut paths {
                    if let [first, rest @ ..] = path.parts()
                        && !rest.is_empty()
                        && self.merge_name_key(first.as_ref()) == self.merge_name_key(name.as_ref())
                    {
                        *path = spec::ObjectName::from(rest.iter().cloned());
                    }
                }
            }
            _ => {}
        }
        paths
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
pub(super) fn visit_expression(expr: &spec::Expr, visit: &mut impl FnMut(&spec::Expr)) {
    use spec::Expr;
    visit(expr);
    let mut child = |expr: &spec::Expr| visit_expression(expr, visit);
    match expr {
        Expr::UnresolvedAttribute { .. } => {}
        Expr::Alias { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::InSubquery { expr, .. }
        | Expr::LambdaFunction { function: expr, .. }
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
