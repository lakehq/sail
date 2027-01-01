// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    BinaryOperator, DataType, DataTypeId, Deferred, Expression, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, SelectItem, SymbolId, TypedValue, UnaryOperator, Value, expressions_equal_bound,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, combine_conjuncts, is_pure_total_expression,
    require_mapped_expression, require_mapped_relation, rewrite_expression, rewrite_relations,
    split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{rebuild_analyzed_expression, remap_relation_children};

/// Simplifies boolean predicates while preserving SQL three-valued logic, nullability, and errors.
#[rule(
    method = run,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(
        Desugared,
        ColumnsResolved,
        FunctionsResolved,
        Decorrelated,
        SourcesPrepared,
        EffectsPlanned,
        DomainsConsistent,
    ),
)]
pub struct SimplifyPredicates;

impl SimplifyPredicates {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let and_name = graph.intern_symbol("and")?;
        let or_name = graph.intern_symbol("or")?;
        let mut rewriter = SimplifyPredicatesRelationRewriter {
            boolean_type,
            and_name,
            or_name,
            changed: false,
        };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for SimplifyPredicates {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct SimplifyPredicatesRelationRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    or_name: SymbolId,
    changed: bool,
}

impl RelationRewriter for SimplifyPredicatesRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        let schema = relation.schema;
        let kind = match relation.kind.into_filter() {
            Ok(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let (predicate, expr_changed) =
                    self.simplify_expression(graph, filter.predicate)?;
                if expr_changed {
                    self.changed = true;
                }
                // Drop a trivial `WHERE true` filter.
                if boolean_literal_value(graph, predicate) == Some(true) {
                    self.changed = true;
                    return Ok(mapped_input);
                }
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate,
                    }),
                    schema,
                    origin,
                });
            }
            Err(kind) => kind,
        };
        let kind = match kind.into_project() {
            Ok(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let items = self.simplify_project_items(graph, project.items.as_slice())?;
                return graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: mapped_input,
                        items,
                    }),
                    schema,
                    origin,
                });
            }
            Err(kind) => kind,
        };
        remap_relation_children(
            graph,
            id,
            Relation {
                kind,
                schema,
                origin,
            },
            mapped,
        )
    }
}

impl SimplifyPredicatesRelationRewriter {
    fn simplify_project_items(
        &mut self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
    ) -> PlanResult<Vec<SelectItem>> {
        let mut simplified_items = Vec::with_capacity(items.len());
        for item in items {
            simplified_items.push(self.simplify_project_item(graph, item)?);
        }
        Ok(simplified_items)
    }

    fn simplify_project_item(
        &mut self,
        graph: &mut PlanGraph,
        item: &SelectItem,
    ) -> PlanResult<SelectItem> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let (simplified, expr_changed) = self.simplify_expression(graph, *expression)?;
                // Keep simplified expression only if it preserves the exact output nullability
                // so `WellTyped` on `Project` remains satisfied without altering public schema.
                let original_field = graph.expression_field(*expression).cloned();
                let simplified_field = graph.expression_field(simplified).cloned();
                let expression = match (original_field, simplified_field) {
                    (Some(original_field), Some(simplified_field))
                        if original_field.data_type == simplified_field.data_type
                            && original_field.nullable == simplified_field.nullable =>
                    {
                        if expr_changed {
                            self.changed = true;
                        }
                        simplified
                    }
                    _ => *expression,
                };
                Ok(SelectItem::Expression {
                    expression,
                    alias: *alias,
                    metadata: metadata.clone(),
                })
            }
            SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => Ok(item.clone()),
        }
    }

    fn simplify_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
    ) -> PlanResult<(ExpressionId, bool)> {
        let mut rewriter = SimplifyPredicatesExpressionRewriter {
            boolean_type: self.boolean_type,
            and_name: self.and_name,
            or_name: self.or_name,
            changed: false,
        };
        let result = rewrite_expression(graph, root, false, &mut rewriter)?;
        Ok((result, rewriter.changed))
    }
}

struct SimplifyPredicatesExpressionRewriter {
    boolean_type: DataTypeId,
    and_name: SymbolId,
    or_name: SymbolId,
    changed: bool,
}

impl ExpressionRewriter for SimplifyPredicatesExpressionRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let Deferred::Ready(field) = expression.field else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        match expression.kind {
            ExpressionKind::Literal(_) | ExpressionKind::Column(_) => Ok(id),
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                self.simplify_unary(graph, operator, child, field, expression.properties, origin)
            }
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => {
                let left = require_mapped_expression(mapped, left, origin)?;
                let right = require_mapped_expression(mapped, right, origin)?;
                self.simplify_binary(
                    graph,
                    operator,
                    left,
                    right,
                    field,
                    expression.properties,
                    origin,
                )
            }
            _ => rebuild_analyzed_expression(
                graph,
                Expression {
                    kind: expression.kind,
                    field: Deferred::Ready(field),
                    properties: expression.properties,
                    origin,
                },
                mapped,
            ),
        }
    }
}

impl SimplifyPredicatesExpressionRewriter {
    fn simplify_unary(
        &mut self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        match operator {
            UnaryOperator::Not => {
                if let Some(boolean) = boolean_literal_value(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, !boolean, field, origin)
                } else if let Some(grandchild) = inner_not_child(graph, child) {
                    self.changed = true;
                    Ok(grandchild)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNull => {
                if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            UnaryOperator::IsNotNull => {
                if is_null_literal(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, false, field, origin)
                } else if is_non_null_pure_total(graph, child) {
                    self.changed = true;
                    self.add_boolean_literal(graph, true, field, origin)
                } else {
                    graph.add_expression(Expression {
                        kind: ExpressionKind::Unary {
                            operator,
                            expression: child,
                        },
                        field: Deferred::Ready(field),
                        properties,
                        origin,
                    })
                }
            }
            _ => graph.add_expression(Expression {
                kind: ExpressionKind::Unary {
                    operator,
                    expression: child,
                },
                field: Deferred::Ready(field),
                properties,
                origin,
            }),
        }
    }

    fn try_simplify_logical_binary(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        identity: bool,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let left_value = boolean_literal_value(graph, left);
        let right_value = boolean_literal_value(graph, right);
        if left_value == Some(identity) {
            self.changed = true;
            return Ok(Some(right));
        }
        if right_value == Some(identity) {
            self.changed = true;
            return Ok(Some(left));
        }
        // Only discard the other side of AND false or OR true if it is pure and total.
        let can_absorb = (left_value == Some(!identity) && is_pure_total_expression(graph, right))
            || (right_value == Some(!identity) && is_pure_total_expression(graph, left));
        if can_absorb {
            self.changed = true;
            return Ok(Some(self.add_boolean_literal(
                graph,
                !identity,
                field.clone(),
                origin,
            )?));
        }
        if operator == BinaryOperator::Or
            && let Some(factored) =
                self.try_factor_or_common_conjuncts(graph, left, right, field, origin)?
        {
            self.changed = true;
            return Ok(Some(factored));
        }
        Ok(None)
    }

    fn simplify_binary(
        &mut self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        field: Field,
        properties: Deferred<ExpressionProperties>,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let identity = match operator {
            BinaryOperator::And => Some(true),
            BinaryOperator::Or => Some(false),
            _ => None,
        };
        if let Some(identity) = identity
            && let Some(simplified) = self.try_simplify_logical_binary(
                graph, operator, identity, left, right, &field, origin,
            )?
        {
            return Ok(simplified);
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            field: Deferred::Ready(field),
            properties,
            origin,
        })
    }

    fn try_factor_or_common_conjuncts(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        field: &Field,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let disjuncts = split_disjuncts(graph, left, right)?;
        if disjuncts.len() < 2 {
            return Ok(None);
        }
        let branch_conjuncts = collect_branch_conjuncts(graph, disjuncts.as_slice())?;
        let common = find_common_conjuncts(graph, branch_conjuncts.as_slice());
        if common.is_empty() {
            return Ok(None);
        }
        let (mut remaining_branches, has_true_branch) = build_remaining_branches(
            graph,
            branch_conjuncts.as_slice(),
            common.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )?;
        let mut all_conjuncts = common;
        if has_true_branch {
            if !all_branches_pure(graph, remaining_branches.as_slice()) {
                let true_lit = self.add_boolean_literal(graph, true, field.clone(), origin)?;
                remaining_branches.push(true_lit);
                if let Some(or_expr) = combine_disjuncts(
                    graph,
                    remaining_branches.as_slice(),
                    self.boolean_type,
                    self.or_name,
                    origin,
                )? {
                    all_conjuncts.push(or_expr);
                }
            }
        } else if let Some(or_expr) = combine_disjuncts(
            graph,
            remaining_branches.as_slice(),
            self.boolean_type,
            self.or_name,
            origin,
        )? {
            all_conjuncts.push(or_expr);
        }
        combine_conjuncts(
            graph,
            all_conjuncts.as_slice(),
            self.boolean_type,
            self.and_name,
            origin,
        )
    }

    fn add_boolean_literal(
        &self,
        graph: &mut PlanGraph,
        value: bool,
        field: Field,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let value_id = graph.add_value(Value::Boolean(value))?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: self.boolean_type,
                value: Some(value_id),
            }),
            field: Deferred::Ready(Field {
                name: field.name,
                data_type: self.boolean_type,
                nullable: false,
                metadata: field.metadata,
            }),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin,
        })
    }
}

fn boolean_literal_value(graph: &PlanGraph, id: ExpressionId) -> Option<bool> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value_id = typed_value.value?;
    let value = graph.value(value_id)?;
    match value {
        Value::Boolean(boolean) => Some(*boolean),
        _ => None,
    }
}

fn is_null_literal(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expression) = graph.expression(id) else {
        return false;
    };
    match expression.kind {
        ExpressionKind::Literal(typed_value) => typed_value.value.is_none(),
        _ => false,
    }
}

fn inner_not_child(graph: &PlanGraph, id: ExpressionId) -> Option<ExpressionId> {
    let inner = graph.expression(id)?;
    match inner.kind {
        ExpressionKind::Unary {
            operator: UnaryOperator::Not,
            expression: grandchild,
        } => Some(grandchild),
        _ => None,
    }
}

fn is_non_null_pure_total(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(field) = graph.expression_field(id) else {
        return false;
    };
    !field.nullable && is_pure_total_expression(graph, id)
}

fn split_disjuncts(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
) -> PlanResult<Vec<ExpressionId>> {
    let mut disjuncts = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    let mut stack = Vec::new();
    stack.push((right, false));
    stack.push((left, false));
    while let Some((expr_id, exiting)) = stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= active.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if exiting {
            active[idx] = false;
            continue;
        }
        let expr = graph.require_expression(expr_id, Origin::none())?;
        if active[idx] {
            return Err(PlanError::InvalidGraph {
                origin: expr.origin,
            });
        }
        if let ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        } = expr.kind
        {
            active[idx] = true;
            stack.push((expr_id, true));
            stack.push((right, false));
            stack.push((left, false));
        } else {
            disjuncts.push(expr_id);
        }
    }
    Ok(disjuncts)
}

fn combine_or(
    graph: &mut PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (left_field, left_properties) =
        graph.require_expression_field_and_properties(left, origin)?;
    let left_nullable = left_field.nullable;
    let (right_field, right_properties) =
        graph.require_expression_field_and_properties(right, origin)?;
    let right_nullable = right_field.nullable;
    graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator: BinaryOperator::Or,
            left,
            right,
        },
        field: Deferred::Ready(Field::new(
            name,
            boolean_type,
            left_nullable || right_nullable,
        )),
        properties: Deferred::Ready(left_properties.combine(right_properties)),
        origin,
    })
}

fn combine_disjuncts(
    graph: &mut PlanGraph,
    disjuncts: &[ExpressionId],
    boolean_type: DataTypeId,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if disjuncts.is_empty() {
        return Ok(None);
    }
    let mut combined = disjuncts[0];
    for &disjunct in &disjuncts[1..] {
        combined = combine_or(graph, combined, disjunct, boolean_type, name, origin)?;
    }
    Ok(Some(combined))
}

fn collect_branch_conjuncts(
    graph: &PlanGraph,
    disjuncts: &[ExpressionId],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut branch_conjuncts = Vec::with_capacity(disjuncts.len());
    let mut i = 0usize;
    while i < disjuncts.len() {
        branch_conjuncts.push(split_conjuncts(graph, disjuncts[i])?);
        i += 1;
    }
    Ok(branch_conjuncts)
}

fn is_in_all_branches(
    graph: &PlanGraph,
    branches: &[Vec<ExpressionId>],
    candidate: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < branches.len() {
        if !contains_equivalent_expr(graph, branches[i].as_slice(), candidate) {
            return false;
        }
        i += 1;
    }
    true
}

fn find_common_conjuncts(
    graph: &PlanGraph,
    branch_conjuncts: &[Vec<ExpressionId>],
) -> Vec<ExpressionId> {
    let mut common = Vec::new();
    if branch_conjuncts.is_empty() {
        return common;
    }
    let first = branch_conjuncts[0].as_slice();
    let rest = &branch_conjuncts[1..];
    let mut i = 0usize;
    while i < first.len() {
        let candidate = first[i];
        if is_pure_total_expression(graph, candidate)
            && !contains_equivalent_expr(graph, common.as_slice(), candidate)
            && is_in_all_branches(graph, rest, candidate)
        {
            common.push(candidate);
        }
        i += 1;
    }
    common
}

fn filter_non_common_conjuncts(
    graph: &PlanGraph,
    branch: &[ExpressionId],
    common: &[ExpressionId],
) -> Vec<ExpressionId> {
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < branch.len() {
        let expr_id = branch[i];
        if !contains_equivalent_expr(graph, common, expr_id) {
            kept.push(expr_id);
        }
        i += 1;
    }
    kept
}

fn build_remaining_branches(
    graph: &mut PlanGraph,
    branch_conjuncts: &[Vec<ExpressionId>],
    common: &[ExpressionId],
    boolean_type: DataTypeId,
    and_name: SymbolId,
    origin: Origin,
) -> PlanResult<(Vec<ExpressionId>, bool)> {
    let mut remaining_branches = Vec::with_capacity(branch_conjuncts.len());
    let mut has_true_branch = false;
    let mut i = 0usize;
    while i < branch_conjuncts.len() {
        let kept = filter_non_common_conjuncts(graph, branch_conjuncts[i].as_slice(), common);
        if let Some(combined_branch) =
            combine_conjuncts(graph, kept.as_slice(), boolean_type, and_name, origin)?
        {
            remaining_branches.push(combined_branch);
        } else {
            has_true_branch = true;
        }
        i += 1;
    }
    Ok((remaining_branches, has_true_branch))
}

fn all_branches_pure(graph: &PlanGraph, branches: &[ExpressionId]) -> bool {
    let mut i = 0usize;
    while i < branches.len() {
        if !is_pure_total_expression(graph, branches[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn contains_equivalent_expr(
    graph: &PlanGraph,
    haystack: &[ExpressionId],
    needle: ExpressionId,
) -> bool {
    for &candidate in haystack {
        if expressions_structurally_equal(graph, candidate, needle) {
            return true;
        }
    }
    false
}

fn expressions_structurally_equal(
    graph: &PlanGraph,
    left_root: ExpressionId,
    right_root: ExpressionId,
) -> bool {
    if expressions_equal_bound(graph, left_root, right_root) {
        return true;
    }
    let Some((op_a, la, ra)) = extract_commutative_binary(graph, left_root) else {
        return false;
    };
    let Some((op_b, lb, rb)) = extract_commutative_binary(graph, right_root) else {
        return false;
    };
    op_a == op_b && expressions_equal_bound(graph, la, rb) && expressions_equal_bound(graph, ra, lb)
}

fn extract_commutative_binary(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(BinaryOperator, ExpressionId, ExpressionId)> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    match operator {
        BinaryOperator::Equal
        | BinaryOperator::NotEqual
        | BinaryOperator::IsDistinctFrom
        | BinaryOperator::IsNotDistinctFrom => Some((operator, left, right)),
        _ => None,
    }
}
