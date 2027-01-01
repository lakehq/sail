// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    CallArgument, Deferred, Join, JoinCondition, JoinCriteriaSyntax, JoinDataType, JoinKeyPair,
    JoinKind, JoinStrategy, LateralJoin, Origin, PlanGraph, Project, Relation, RelationId,
    RelationKind, SelectItem, SymbolId,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{
    contains_symbol, contains_usize, dedup_symbol_list, make_indexed_unresolved_col,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, column_origin_matches, require_scope, scope_contains_visible_name,
    scoped_columns_same_origin,
};

struct UsingJoinSpec<'a> {
    left: RelationId,
    right: RelationId,
    kind: JoinKind,
    using_names: &'a [SymbolId],
    left_scope: &'a ScopeInfo,
    right_scope: &'a ScopeInfo,
    join_data_type: Option<JoinDataType>,
    strategy: Deferred<JoinStrategy>,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct UsingJoinMergeContext<'a> {
    kind: JoinKind,
    coalesce_symbol: SymbolId,
    using_names: &'a [SymbolId],
    left_key_indices: &'a [usize],
    right_key_indices: &'a [usize],
    left_scope: &'a ScopeInfo,
    right_scope: &'a ScopeInfo,
    left_len: usize,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct UsingJoinSideContext<'a> {
    side_columns: &'a [ScopedColumn],
    index_offset: usize,
    using_names: &'a [SymbolId],
    key_indices: &'a [usize],
    case_sensitive: bool,
    origin: Origin,
}

struct UsingJoinProjection {
    items: Vec<SelectItem>,
    columns: Vec<ScopedColumn>,
}

impl UsingJoinProjection {
    fn new() -> Self {
        Self {
            items: Vec::new(),
            columns: Vec::new(),
        }
    }

    fn extend(&mut self, other: Self) {
        for item in other.items {
            self.items.push(item);
        }
        for column in other.columns {
            self.columns.push(column);
        }
    }
}

fn supports_using_or_natural_join(kind: JoinKind) -> bool {
    !matches!(
        kind,
        JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::RightSemi
            | JoinKind::RightAnti
            | JoinKind::LeftMark
            | JoinKind::RightMark
    )
}

impl DesugarPlanRelationRewriter {
    fn desugar_join_condition(
        &self,
        graph: &mut PlanGraph,
        condition: Deferred<JoinCondition, JoinCriteriaSyntax>,
        left_scope: &ScopeInfo,
        right_scope: &ScopeInfo,
        combined_scope: &ScopeInfo,
    ) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
        match condition {
            Deferred::Pending(JoinCriteriaSyntax::On(expr)) => {
                let expr = self.desugar_expression(graph, expr, combined_scope)?;
                Ok(Deferred::Pending(JoinCriteriaSyntax::On(expr)))
            }
            Deferred::Pending(other) => Ok(Deferred::Pending(other)),
            Deferred::Ready(cond) => {
                let equi_keys = self.desugar_join_keys(
                    graph,
                    cond.equi_keys.as_slice(),
                    left_scope,
                    right_scope,
                )?;
                let filter = match cond.filter {
                    Some(f) => Some(self.desugar_expression(graph, f, combined_scope)?),
                    None => None,
                };
                Ok(Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter,
                    null_aware: cond.null_aware,
                }))
            }
        }
    }

    pub(crate) fn desugar_join(
        &self,
        graph: &mut PlanGraph,
        join_relation_id: RelationId,
        join: Join,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), join.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), join.right, origin)?;
        if supports_using_or_natural_join(join.kind) {
            match &join.condition {
                Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                    let spec = UsingJoinSpec {
                        left,
                        right,
                        kind: join.kind,
                        using_names: names.as_slice(),
                        left_scope: &left_scope,
                        right_scope: &right_scope,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                        origin,
                    };
                    return self.desugar_using_join(graph, spec);
                }
                Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                    let common = find_natural_join_names(
                        graph,
                        &left_scope,
                        &right_scope,
                        self.case_sensitive,
                    );
                    let spec = UsingJoinSpec {
                        left,
                        right,
                        kind: join.kind,
                        using_names: common.as_slice(),
                        left_scope: &left_scope,
                        right_scope: &right_scope,
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                        origin,
                    };
                    return self.desugar_using_join(graph, spec);
                }
                _ => {}
            }
        }
        let combined_scope = left_scope.concat_for_join(&right_scope, join_relation_id);
        let condition = self.desugar_join_condition(
            graph,
            join.condition,
            &left_scope,
            &right_scope,
            &combined_scope,
        )?;
        let output_scope = compute_join_scope(
            graph,
            join_relation_id,
            join.kind,
            &condition,
            &left_scope,
            &right_scope,
            self.case_sensitive,
        );
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Join(Join {
                left,
                right,
                kind: join.kind,
                condition,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }

    fn desugar_using_join(
        &self,
        graph: &mut PlanGraph,
        spec: UsingJoinSpec<'_>,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let dedup_names = dedup_symbol_list(graph, spec.using_names, self.case_sensitive);
        let (left_key_indices, right_key_indices) = resolve_using_key_indices(
            graph,
            dedup_names.as_slice(),
            spec.left_scope,
            spec.right_scope,
            self.case_sensitive,
            spec.origin,
        )?;
        let equi_keys = build_using_equi_keys(
            graph,
            left_key_indices.as_slice(),
            right_key_indices.as_slice(),
            spec.left_scope,
            spec.right_scope,
            spec.origin,
        )?;
        let join_id = graph.add_relation_detached(Relation::new(
            RelationKind::Join(Join {
                left: spec.left,
                right: spec.right,
                kind: spec.kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type: spec.join_data_type,
                strategy: spec.strategy,
            }),
            spec.origin,
        ))?;
        let coalesce_symbol = graph.intern_symbol("coalesce")?;
        let left_len = spec.left_scope.columns.len();
        let merge_context = UsingJoinMergeContext {
            kind: spec.kind,
            coalesce_symbol,
            using_names: dedup_names.as_slice(),
            left_key_indices: left_key_indices.as_slice(),
            right_key_indices: right_key_indices.as_slice(),
            left_scope: spec.left_scope,
            right_scope: spec.right_scope,
            left_len,
            origin: spec.origin,
        };
        let mut projection = build_using_merged_key_items(graph, merge_context)?;
        let left_side = UsingJoinSideContext {
            side_columns: spec.left_scope.columns.as_slice(),
            index_offset: 0,
            using_names: dedup_names.as_slice(),
            key_indices: left_key_indices.as_slice(),
            case_sensitive: self.case_sensitive,
            origin: spec.origin,
        };
        projection.extend(build_using_side_items(graph, left_side)?);
        let right_side = UsingJoinSideContext {
            side_columns: spec.right_scope.columns.as_slice(),
            index_offset: left_len,
            using_names: dedup_names.as_slice(),
            key_indices: right_key_indices.as_slice(),
            case_sensitive: self.case_sensitive,
            origin: spec.origin,
        };
        projection.extend(build_using_side_items(graph, right_side)?);
        let project_id = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: join_id,
                items: projection.items,
            }),
            spec.origin,
        ))?;
        Ok((
            project_id,
            ScopeInfo {
                columns: projection.columns,
                transparent_parent: None,
            },
        ))
    }

    pub(crate) fn desugar_lateral_join(
        &self,
        graph: &mut PlanGraph,
        join_relation_id: RelationId,
        join: LateralJoin,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), join.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), join.right, origin)?;
        let combined = left_scope.concat_for_join(&right_scope, join_relation_id);
        let condition = match join.condition {
            Some(c) => Some(self.desugar_expression(graph, c, &combined)?),
            None => None,
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::LateralJoin(LateralJoin {
                left,
                right,
                kind: join.kind,
                condition,
            }),
            origin,
        ))?;
        Ok((rewritten, combined))
    }
}

fn compute_join_scope(
    graph: &PlanGraph,
    join_relation_id: RelationId,
    kind: JoinKind,
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> ScopeInfo {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right.clone(),
        _ => match condition {
            Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                build_using_join_scope(graph, left, right, names.as_slice(), case_sensitive)
            }
            Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                let common = find_natural_join_names(graph, left, right, case_sensitive);
                build_using_join_scope(graph, left, right, common.as_slice(), case_sensitive)
            }
            _ => left.concat_for_join(right, join_relation_id),
        },
    }
}

fn find_natural_join_names(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> Vec<SymbolId> {
    let mut common = Vec::new();
    for left_column in &left.columns {
        if !left_column.is_hidden()
            && scope_contains_visible_name(graph, right, left_column.name, case_sensitive)
        {
            common.push(left_column.name);
        }
    }
    common
}

fn build_using_join_scope(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    using_names: &[SymbolId],
    case_sensitive: bool,
) -> ScopeInfo {
    let mut columns = Vec::new();
    for &name in using_names {
        columns.push(ScopedColumn::plain(name));
    }
    for column in &left.columns {
        if !column.hidden_metadata
            && !contains_symbol(graph, using_names, column.name, case_sensitive)
        {
            columns.push(column.clone());
        }
    }
    for column in &right.columns {
        if !column.hidden_metadata
            && !contains_symbol(graph, using_names, column.name, case_sensitive)
        {
            columns.push(column.clone());
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn resolve_using_key_indices(
    graph: &PlanGraph,
    using_names: &[SymbolId],
    left_scope: &ScopeInfo,
    right_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<usize>, Vec<usize>)> {
    let mut left_indices = Vec::with_capacity(using_names.len());
    let mut right_indices = Vec::with_capacity(using_names.len());
    for &name in using_names {
        let left_idx =
            find_using_key_index_in_scope(graph, left_scope, name, case_sensitive, origin)?;
        let right_idx =
            find_using_key_index_in_scope(graph, right_scope, name, case_sensitive, origin)?;
        left_indices.push(left_idx);
        right_indices.push(right_idx);
    }
    Ok((left_indices, right_indices))
}

fn find_using_key_index_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<usize> {
    let Some(first_idx) = find_first_visible_using_key_index(graph, scope, name, case_sensitive)
    else {
        return Err(PlanError::UnresolvedColumn { origin });
    };
    if has_conflicting_using_key_in_scope(graph, scope, name, first_idx, case_sensitive) {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(first_idx)
}

fn find_first_visible_using_key_index(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < scope.columns.len() {
        let column = &scope.columns[i];
        if !column.is_hidden() && graph.symbols().matches(column.name, name, case_sensitive) {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn has_conflicting_using_key_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    first_idx: usize,
    case_sensitive: bool,
) -> bool {
    let first_column = &scope.columns[first_idx];
    let mut i = first_idx + 1;
    while i < scope.columns.len() {
        let column = &scope.columns[i];
        if !column.is_hidden()
            && graph.symbols().matches(column.name, name, case_sensitive)
            && !scoped_columns_same_origin(graph, first_column, column, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn build_using_equi_keys(
    graph: &mut PlanGraph,
    left_key_indices: &[usize],
    right_key_indices: &[usize],
    left_scope: &ScopeInfo,
    right_scope: &ScopeInfo,
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut equi_keys = Vec::with_capacity(left_key_indices.len());
    let mut i = 0usize;
    while i < left_key_indices.len() {
        let left_idx = left_key_indices[i];
        let right_idx = right_key_indices[i];
        let left_expr = make_indexed_unresolved_col(
            graph,
            left_scope.columns[left_idx].name,
            left_idx,
            origin,
        )?;
        let right_expr = make_indexed_unresolved_col(
            graph,
            right_scope.columns[right_idx].name,
            right_idx,
            origin,
        )?;
        equi_keys.push(JoinKeyPair {
            left: left_expr,
            right: right_expr,
            null_safe: false,
        });
        i += 1;
    }
    Ok(equi_keys)
}

fn build_using_merged_key_items(
    graph: &mut PlanGraph,
    context: UsingJoinMergeContext<'_>,
) -> PlanResult<UsingJoinProjection> {
    let mut projection = UsingJoinProjection::new();
    let mut i = 0usize;
    while i < context.using_names.len() {
        let (item, column) = build_single_using_merged_key(graph, context, i)?;
        projection.items.push(item);
        projection.columns.push(column);
        i += 1;
    }
    Ok(projection)
}

fn build_single_using_merged_key(
    graph: &mut PlanGraph,
    context: UsingJoinMergeContext<'_>,
    key_position: usize,
) -> PlanResult<(SelectItem, ScopedColumn)> {
    let name = context.using_names[key_position];
    let left_idx = context.left_key_indices[key_position];
    let right_idx = context.right_key_indices[key_position];
    let left_column = &context.left_scope.columns[left_idx];
    let right_column = &context.right_scope.columns[right_idx];
    match context.kind {
        JoinKind::RightOuter => {
            let expr = make_indexed_unresolved_col(
                graph,
                right_column.name,
                context.left_len + right_idx,
                context.origin,
            )?;
            let mut column = ScopedColumn::plain(right_column.name);
            column.data_type = right_column.data_type;
            column.plan_ids = right_column.plan_ids.clone();
            column.origin = right_column.origin;
            Ok((
                SelectItem::Expression {
                    expression: expr,
                    alias: Some(right_column.name),
                    metadata: None,
                },
                column,
            ))
        }
        JoinKind::FullOuter => {
            let left_expr =
                make_indexed_unresolved_col(graph, left_column.name, left_idx, context.origin)?;
            let right_expr = make_indexed_unresolved_col(
                graph,
                right_column.name,
                context.left_len + right_idx,
                context.origin,
            )?;
            let coalesced = graph.add_system_call(
                context.coalesce_symbol,
                vec![
                    CallArgument {
                        name: None,
                        expression: left_expr,
                    },
                    CallArgument {
                        name: None,
                        expression: right_expr,
                    },
                ],
                false,
                None,
                None,
                Vec::new(),
                context.origin,
            )?;
            let mut column = ScopedColumn::plain(name);
            column.data_type = left_column.data_type;
            Ok((
                SelectItem::Expression {
                    expression: coalesced,
                    alias: Some(name),
                    metadata: None,
                },
                column,
            ))
        }
        _ => {
            let expr =
                make_indexed_unresolved_col(graph, left_column.name, left_idx, context.origin)?;
            let mut column = ScopedColumn::plain(left_column.name);
            column.data_type = left_column.data_type;
            column.plan_ids = left_column.plan_ids.clone();
            column.origin = left_column.origin;
            Ok((
                SelectItem::Expression {
                    expression: expr,
                    alias: Some(left_column.name),
                    metadata: None,
                },
                column,
            ))
        }
    }
}

fn build_using_side_items(
    graph: &mut PlanGraph,
    context: UsingJoinSideContext<'_>,
) -> PlanResult<UsingJoinProjection> {
    let mut projection = UsingJoinProjection::new();
    for (i, column) in context.side_columns.iter().enumerate() {
        if let Some((item, next_column)) = build_single_using_side_item(graph, context, column, i)?
        {
            projection.items.push(item);
            projection.columns.push(next_column);
        }
    }
    Ok(projection)
}

fn col_shares_origin_with_key_indices(
    col: &ScopedColumn,
    side_cols: &[ScopedColumn],
    key_indices: &[usize],
) -> bool {
    let Some(orig) = col.origin else {
        return false;
    };
    let mut i = 0usize;
    while i < key_indices.len() {
        let k = key_indices[i];
        if k < side_cols.len() && column_origin_matches(side_cols[k].origin, orig) {
            return true;
        }
        i += 1;
    }
    false
}

fn build_single_using_side_item(
    graph: &mut PlanGraph,
    context: UsingJoinSideContext<'_>,
    column: &ScopedColumn,
    column_index: usize,
) -> PlanResult<Option<(SelectItem, ScopedColumn)>> {
    if column.hidden_metadata {
        return Ok(None);
    }
    let is_primary_key = contains_usize(context.key_indices, column_index);
    let is_duplicate_key = !is_primary_key
        && !column.is_hidden()
        && if column.origin.is_some() {
            col_shares_origin_with_key_indices(column, context.side_columns, context.key_indices)
        } else {
            contains_symbol(
                graph,
                context.using_names,
                column.name,
                context.case_sensitive,
            )
        };
    if is_duplicate_key {
        return Ok(None);
    }
    let expr = make_indexed_unresolved_col(
        graph,
        column.name,
        context.index_offset + column_index,
        context.origin,
    )?;
    let mut next_column = column.clone();
    if is_primary_key {
        next_column.hidden_using_key = true;
    }
    Ok(Some((
        SelectItem::Expression {
            expression: expr,
            alias: None,
            metadata: None,
        },
        next_column,
    )))
}
