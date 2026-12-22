// SPDX-License-Identifier: Apache-2.0

//! Sail fallibility oracle integration and private DataFusion 56.0.0 helper snippets
//! shared by [`crate::push_down_filter`] and [`crate::eliminate_cross_join`].

use std::collections::HashSet;

use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, Result, TableReference};
use datafusion_expr::expr::BinaryExpr;
use datafusion_expr::{Expr, Operator};
use indexmap::{Equivalent, IndexSet};
use sail_common_datafusion::fallibility::{ScalarUdfCall, logical_expr_can_fail_with};
use sail_python_udf::udf::pyspark_cogroup_map_udf::PySparkCoGroupMapUDF;
use sail_python_udf::udf::pyspark_udf::PySparkUDF;
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

fn scalar_udf_can_fail_override(call: &ScalarUdfCall<'_>) -> Option<bool> {
    let any: &dyn std::any::Any = call.udf;
    if any.is::<PySparkUDF>()
        || any.is::<PySparkUnresolvedUDF>()
        || any.is::<PySparkCoGroupMapUDF>()
    {
        return Some(true);
    }
    sail_function::scalar::scalar_udf_can_fail_override(call)
}

/// Returns `true` when evaluating `expr` can raise a runtime error under `ansi_mode`.
pub(crate) fn expr_can_fail(expr: &Expr, schema: Option<&DFSchema>, ansi_mode: bool) -> bool {
    logical_expr_can_fail_with(expr, schema, ansi_mode, scalar_udf_can_fail_override)
}

/// Returns `true` when `expr` contains a boolean `AND`/`OR` whose right-hand side is volatile or
/// can fail under `ansi_mode`, so pushing it directly into a `TableScan` provider would bypass
/// physical [`ShortCircuitBinaryExpr`](sail_common_datafusion::short_circuit::ShortCircuitBinaryExpr).
pub(crate) fn expr_needs_short_circuit(
    expr: &Expr,
    schema: Option<&DFSchema>,
    ansi_mode: bool,
) -> bool {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::And | Operator::Or,
                right,
                ..
            }) if right.is_volatile() || expr_can_fail(right, schema, ansi_mode)
        ))
    })
    .unwrap_or(true)
}

/// Splits `predicates` into `(push_predicates, keep_predicates)` while upholding Sail's
/// left-to-right fallibility barrier: once any earlier conjunct stays in `keep_predicates`,
/// every subsequent conjunct where [`expr_can_fail`] holds must also stay in `keep_predicates`.
pub(crate) fn split_pushable_with_fallibility_barrier<F>(
    predicates: Vec<Expr>,
    schema: &DFSchema,
    ansi_mode: bool,
    mut can_push: F,
) -> Result<(Vec<Expr>, Vec<Expr>)>
where
    F: FnMut(&Expr) -> Result<bool>,
{
    let mut push_predicates = Vec::new();
    let mut keep_predicates = Vec::new();
    let mut barrier = false;
    for expr in predicates {
        if (barrier && expr_can_fail(&expr, Some(schema), ansi_mode)) || !can_push(&expr)? {
            barrier = true;
            keep_predicates.push(expr);
        } else {
            push_predicates.push(expr);
        }
    }
    Ok((push_predicates, keep_predicates))
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/join_key_set.rs
/// Tracks a set of equality Join keys.
#[derive(Debug)]
pub(crate) struct JoinKeySet {
    inner: IndexSet<(Expr, Expr)>,
}

impl JoinKeySet {
    pub(crate) fn new() -> Self {
        Self {
            inner: IndexSet::new(),
        }
    }

    pub(crate) fn contains(&self, left: &Expr, right: &Expr) -> bool {
        self.inner.contains(&ExprPair::new(left, right))
            || self.inner.contains(&ExprPair::new(right, left))
    }

    pub(crate) fn insert(&mut self, left: &Expr, right: &Expr) -> bool {
        if self.contains(left, right) {
            false
        } else {
            self.inner.insert((left.clone(), right.clone()));
            true
        }
    }

    pub(crate) fn insert_owned(&mut self, left: Expr, right: Expr) -> bool {
        if self.contains(&left, &right) {
            false
        } else {
            self.inner.insert((left, right));
            true
        }
    }

    pub(crate) fn insert_all<'a>(
        &mut self,
        iter: impl IntoIterator<Item = &'a (Expr, Expr)>,
    ) -> bool {
        let mut inserted = false;
        for (left, right) in iter {
            inserted |= self.insert(left, right);
        }
        inserted
    }

    pub(crate) fn insert_all_owned(
        &mut self,
        iter: impl IntoIterator<Item = (Expr, Expr)>,
    ) -> bool {
        let mut inserted = false;
        for (left, right) in iter {
            inserted |= self.insert_owned(left, right);
        }
        inserted
    }

    pub(crate) fn insert_intersection(&mut self, s1: &JoinKeySet, s2: &JoinKeySet) {
        for (left, right) in s1.inner.iter() {
            if s2.contains(left, right) {
                self.insert(left, right);
            }
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&Expr, &Expr)> {
        self.inner.iter().map(|(l, r)| (l, r))
    }
}

#[derive(Debug, Eq, PartialEq, Hash)]
struct ExprPair<'a>(&'a Expr, &'a Expr);

impl<'a> ExprPair<'a> {
    fn new(left: &'a Expr, right: &'a Expr) -> Self {
        Self(left, right)
    }
}

impl Equivalent<(Expr, Expr)> for ExprPair<'_> {
    fn equivalent(&self, other: &(Expr, Expr)) -> bool {
        self.0 == &other.0 && self.1 == &other.1
    }
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/utils.rs#L134-L197
pub(crate) fn has_all_column_refs(expr: &Expr, schema_cols: &HashSet<ColumnReference>) -> bool {
    let column_refs = expr.column_refs();
    column_refs
        .iter()
        .filter(|c| schema_cols.contains(&ColumnReference::new(c.relation.as_ref(), c.name())))
        .count()
        == column_refs.len()
}

#[derive(PartialEq, Eq, Hash, Debug)]
pub(crate) struct ColumnReference<'a> {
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

pub(crate) fn schema_columns(schema: &DFSchema) -> HashSet<ColumnReference<'_>> {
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
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/extract_leaf_expressions.rs#L78
const EXTRACTED_EXPR_PREFIX: &str = "__datafusion_extracted";
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/extract_leaf_expressions.rs#L1249-L1260
pub(crate) fn is_pure_extraction_projection(exprs: &[Expr]) -> bool {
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
pub(crate) fn reorder_predicates(
    predicates: Vec<Expr>,
    schema: &DFSchema,
    ansi_mode: bool,
) -> (Vec<Expr>, bool) {
    if predicates.len() <= 1 || predicates.iter().any(Expr::is_volatile) {
        return (predicates, false);
    }

    // Treat every fallible conjunct as a two-sided reordering barrier: cheap infallible
    // conjuncts may move ahead of expensive infallible conjuncts only within each
    // contiguous infallible segment. This guarantees neither can a fallible conjunct move
    // ahead of an earlier guard nor can a later conjunct jump ahead of an earlier fallible
    // conjunct to suppress its error.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum PredicateClass {
        Cheap,
        Expensive,
        Fallible,
    }

    let classes: Vec<PredicateClass> = predicates
        .iter()
        .map(|p| {
            if expr_can_fail(p, Some(schema), ansi_mode) {
                PredicateClass::Fallible
            } else if is_cheap_predicate(p) {
                PredicateClass::Cheap
            } else {
                PredicateClass::Expensive
            }
        })
        .collect();

    let mut needs_reorder = false;
    let mut seen_expensive = false;
    for &class in &classes {
        match class {
            PredicateClass::Fallible => seen_expensive = false,
            PredicateClass::Expensive => seen_expensive = true,
            PredicateClass::Cheap => {
                if seen_expensive {
                    needs_reorder = true;
                    break;
                }
            }
        }
    }
    if !needs_reorder {
        return (predicates, false);
    }

    let mut reordered = Vec::with_capacity(predicates.len());
    let mut cheap = Vec::new();
    let mut expensive = Vec::new();
    for (p, class) in predicates.into_iter().zip(classes) {
        match class {
            PredicateClass::Cheap => cheap.push(p),
            PredicateClass::Expensive => expensive.push(p),
            PredicateClass::Fallible => {
                reordered.append(&mut cheap);
                reordered.append(&mut expensive);
                reordered.push(p);
            }
        }
    }
    reordered.append(&mut cheap);
    reordered.append(&mut expensive);
    (reordered, true)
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
