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
    previous_projection: Vec<spec::ObjectName>,
}

impl<'a> MetadataScope<'a> {
    pub(super) fn new(
        state: &'a mut PlanResolverState,
        paths: Vec<spec::ObjectName>,
        projection: Vec<spec::ObjectName>,
    ) -> Self {
        let previous = std::mem::replace(&mut state.metadata_references, paths);
        let previous_projection = std::mem::replace(&mut state.metadata_projection, projection);
        Self {
            state,
            previous,
            previous_projection,
        }
    }

    pub(super) fn state(&mut self) -> &mut PlanResolverState {
        self.state
    }
}

impl Drop for MetadataScope<'_> {
    fn drop(&mut self) {
        self.state.metadata_references = std::mem::take(&mut self.previous);
        self.state.metadata_projection = std::mem::take(&mut self.previous_projection);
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
        projected: &[spec::ObjectName],
    ) -> (Vec<spec::ObjectName>, Vec<spec::ObjectName>) {
        use spec::QueryNode;
        let mut paths = inherited.to_vec();
        let mut projection = Vec::new();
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
                spec::Expr::IdentifierClause { expr } => {
                    if let spec::Expr::Literal(
                        spec::Literal::Utf8 { value: Some(value) }
                        | spec::Literal::LargeUtf8 { value: Some(value) }
                        | spec::Literal::Utf8View { value: Some(value) },
                    ) = expr.as_ref()
                        && let Ok(ast) = sail_sql_analyzer::parser::parse_object_name(value)
                        && let Ok(name) = sail_sql_analyzer::expression::from_ast_object_name(ast)
                    {
                        paths.push(name);
                    }
                }
                spec::Expr::ScalarSubquery { subquery }
                | spec::Expr::Exists { subquery, .. }
                | spec::Expr::InSubquery { subquery, .. } => {
                    self.collect_outer_metadata(subquery, &mut paths);
                }
                _ => {}
            })
        };
        match node {
            QueryNode::Project { expressions, .. } => {
                // Only a plain attribute list proves the parent needs particular
                // children. Stars and complex expressions may consume the struct.
                let mut simple = true;
                let mut selected = Vec::new();
                for expression in expressions {
                    let (expr, alias) = match expression {
                        spec::Expr::Alias { expr, name, .. } if name.len() == 1 => {
                            (expr.as_ref(), name.first())
                        }
                        expr => (expr, None),
                    };
                    if let spec::Expr::UnresolvedAttribute { name, .. } = expr
                        && let Some(root) = name.parts().last()
                    {
                        projection.push(name.clone());
                        if root.as_ref().starts_with('_') && !projected.is_empty() {
                            let output = self.merge_name_key(alias.unwrap_or(root).as_ref());
                            let children = projected
                                .iter()
                                .filter_map(|path| {
                                    let (first, rest) = path.parts().split_first()?;
                                    (self.merge_name_key(first.as_ref()) == output).then_some(rest)
                                })
                                .collect::<Vec<_>>();
                            if !children.is_empty() && children.iter().all(|parts| parts.len() == 1)
                            {
                                selected.extend(
                                    children
                                        .into_iter()
                                        .map(|parts| name.clone().child(parts[0].clone())),
                                );
                                continue;
                            }
                        }
                    } else {
                        simple = false;
                    }
                    collect(expression);
                }
                paths.extend(selected);
                if !simple || projection.iter().all(|name| name.parts().len() == 1) {
                    projection.clear();
                }
            }
            QueryNode::WithColumns {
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
                projection = projected
                    .iter()
                    .map(|path| {
                        if let [first, rest @ ..] = path.parts()
                            && !rest.is_empty()
                            && self.merge_name_key(first.as_ref())
                                == self.merge_name_key(name.as_ref())
                        {
                            return spec::ObjectName::from(rest.iter().cloned());
                        }
                        path.clone()
                    })
                    .collect();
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
        (paths, projection)
    }

    /// Correlated attributes must be available on the outer input before
    /// the subquery enters its own resolution scope. Retain their qualifiers,
    /// leaving local aliases to the subquery's own resolver.
    fn collect_outer_metadata(&self, query: &spec::QueryPlan, paths: &mut Vec<spec::ObjectName>) {
        use spec::QueryNode;
        let mut pending = vec![query];
        while let Some(plan) = pending.pop() {
            let node = &plan.node;
            paths.extend(
                self.metadata_references(node, &[], &[])
                    .0
                    .into_iter()
                    .filter(|name| {
                        name.parts()
                            .iter()
                            .skip(1)
                            .any(|part| part.as_ref().starts_with('_'))
                    }),
            );
            match node {
                QueryNode::Project {
                    input: Some(input), ..
                }
                | QueryNode::LateralView {
                    input: Some(input), ..
                }
                | QueryNode::Filter { input, .. }
                | QueryNode::Sort { input, .. }
                | QueryNode::Limit { input, .. }
                | QueryNode::NamedWindows { input, .. }
                | QueryNode::WithCtes { input, .. }
                | QueryNode::Deduplicate(spec::Deduplicate { input, .. }) => pending.push(input),
                QueryNode::Aggregate(a) => pending.push(&a.input),
                QueryNode::Join(join) => pending.extend([join.left.as_ref(), join.right.as_ref()]),
                QueryNode::SetOperation(set) => {
                    pending.extend([set.left.as_ref(), set.right.as_ref()])
                }
                _ => {}
            }
        }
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
