// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Expression, ExpressionId, ExpressionKind, Origin, PlanGraph, Relation, RelationId,
    RelationKind, Scan, SourceSyntax, SubqueryAlias, SymbolId, WindowSpec,
};
use sail_plan_core::rewrite::{ExpressionVisitor, WalkControl, walk_expressions_unique};

use crate::analysis::bind_scopes::helpers::{
    bytes_match, clone_relation_with_fresh_sites, has_duplicate_window_name,
    strip_param_prefix_bytes,
};
use crate::analysis::bind_scopes::rewrite::{bind_window_spec, rebuild_relation_with_bound_scope};

#[derive(Clone)]
pub(crate) struct LexicalScope {
    pub(crate) case_sensitive: bool,
    pub(crate) ctes: Vec<(SymbolId, RelationId)>,
    pub(crate) plan_relations: Vec<(i64, RelationId)>,
    pub(crate) positional_params: Vec<ExpressionId>,
    pub(crate) named_params: Vec<(SymbolId, ExpressionId)>,
    pub(crate) named_windows: Vec<(SymbolId, WindowSpec)>,
}

impl LexicalScope {
    pub(crate) fn empty(case_sensitive: bool) -> Self {
        Self {
            case_sensitive,
            ctes: Vec::new(),
            plan_relations: Vec::new(),
            positional_params: Vec::new(),
            named_params: Vec::new(),
            named_windows: Vec::new(),
        }
    }

    pub(crate) fn find_cte(&self, graph: &PlanGraph, name: SymbolId) -> Option<RelationId> {
        let mut i = self.ctes.len();
        while i > 0 {
            i -= 1;
            let (cte_name, cte_relation) = self.ctes[i];
            if graph.symbols().matches(cte_name, name, self.case_sensitive) {
                return Some(cte_relation);
            }
        }
        None
    }

    pub(crate) fn find_plan_relation(&self, plan_id: i64) -> Option<RelationId> {
        let mut i = self.plan_relations.len();
        while i > 0 {
            i -= 1;
            let (id, relation) = self.plan_relations[i];
            if id == plan_id {
                return Some(relation);
            }
        }
        None
    }

    pub(crate) fn find_named_param_by_bytes(
        &self,
        graph: &PlanGraph,
        target: &[u8],
    ) -> Option<ExpressionId> {
        let mut i = self.named_params.len();
        while i > 0 {
            i -= 1;
            let (param_name, expr) = self.named_params[i];
            if let Some(raw) = graph.symbols().get(param_name) {
                let candidate = strip_param_prefix_bytes(raw.as_bytes());
                if bytes_match(candidate, target, self.case_sensitive) {
                    return Some(expr);
                }
            }
        }
        None
    }

    pub(crate) fn find_named_window(
        &self,
        graph: &PlanGraph,
        name: SymbolId,
    ) -> Option<WindowSpec> {
        let mut i = self.named_windows.len();
        while i > 0 {
            i -= 1;
            let (win_name, ref spec) = self.named_windows[i];
            if graph.symbols().matches(win_name, name, self.case_sensitive) {
                return Some(spec.clone());
            }
        }
        None
    }
}

pub(crate) fn bind_relation_iterative(
    graph: &mut PlanGraph,
    root: RelationId,
    initial_scope: LexicalScope,
) -> PlanResult<RelationId> {
    let mut state = BindScopeState {
        scope_stack: vec![initial_scope],
        work_stack: vec![WorkItem::EvalRelation(root)],
        value_stack: Vec::new(),
        active_relations: vec![false; graph.relations().len()],
    };
    state.run(graph)?;
    state.value_stack.pop().ok_or(PlanError::InvalidGraph {
        origin: Origin::none(),
    })
}

enum WorkItem {
    EvalRelation(RelationId),
    ExitRelation(RelationId),
    PushScope(LexicalScope),
    PopScope,
    BindCteResult(SymbolId),
    BindPlanRelationResult(Option<i64>),
    BindNamedWindow {
        name: SymbolId,
        spec: WindowSpec,
        origin: Origin,
    },
    FinishRelation {
        id: RelationId,
        direct_children: Vec<RelationId>,
        subquery_children: Vec<RelationId>,
    },
}

struct BindScopeState {
    scope_stack: Vec<LexicalScope>,
    work_stack: Vec<WorkItem>,
    value_stack: Vec<RelationId>,
    active_relations: Vec<bool>,
}

impl BindScopeState {
    fn run(&mut self, graph: &mut PlanGraph) -> PlanResult<()> {
        while let Some(item) = self.work_stack.pop() {
            self.step(graph, item)?;
        }
        Ok(())
    }

    fn step(&mut self, graph: &mut PlanGraph, item: WorkItem) -> PlanResult<()> {
        match item {
            WorkItem::ExitRelation(id) => {
                let idx = id.0 as usize;
                if idx < self.active_relations.len() {
                    self.active_relations[idx] = false;
                }
                Ok(())
            }
            WorkItem::PushScope(scope) => {
                self.scope_stack.push(scope);
                Ok(())
            }
            WorkItem::PopScope => {
                self.scope_stack.pop();
                Ok(())
            }
            WorkItem::BindCteResult(name) => {
                let Some(relation) = self.value_stack.pop() else {
                    return Err(PlanError::InvalidGraph {
                        origin: Origin::none(),
                    });
                };
                if !self.scope_stack.is_empty() {
                    let top_idx = self.scope_stack.len() - 1;
                    self.scope_stack[top_idx].ctes.push((name, relation));
                }
                Ok(())
            }
            WorkItem::BindPlanRelationResult(plan_id) => {
                let Some(relation) = self.value_stack.pop() else {
                    return Err(PlanError::InvalidGraph {
                        origin: Origin::none(),
                    });
                };
                let alias_sym = extract_relation_alias_symbol(graph, relation);
                if !self.scope_stack.is_empty() {
                    let top_idx = self.scope_stack.len() - 1;
                    if let Some(id) = plan_id {
                        self.scope_stack[top_idx]
                            .plan_relations
                            .push((id, relation));
                    }
                    if let Some(alias) = alias_sym {
                        self.scope_stack[top_idx].ctes.push((alias, relation));
                    }
                }
                Ok(())
            }
            WorkItem::BindNamedWindow { name, spec, origin } => {
                let Some(scope) = self.scope_stack.last().cloned() else {
                    return Err(PlanError::InvalidGraph { origin });
                };
                let resolved = bind_window_spec(graph, &spec, &scope, &[], origin)?;
                if !self.scope_stack.is_empty() {
                    let top_idx = self.scope_stack.len() - 1;
                    self.scope_stack[top_idx]
                        .named_windows
                        .push((name, resolved));
                }
                Ok(())
            }
            WorkItem::EvalRelation(id) => {
                let Some(scope) = self.scope_stack.last().cloned() else {
                    return Err(PlanError::InvalidGraph {
                        origin: Origin::none(),
                    });
                };
                let idx = id.0 as usize;
                while self.active_relations.len() <= idx {
                    self.active_relations.push(false);
                }
                if self.active_relations[idx] {
                    return Err(PlanError::CycleDetected {
                        origin: Origin::none(),
                    });
                }
                self.active_relations[idx] = true;
                self.work_stack.push(WorkItem::ExitRelation(id));
                self.eval_relation(graph, id, &scope)
            }
            WorkItem::FinishRelation {
                id,
                direct_children,
                subquery_children,
            } => {
                let Some(scope) = self.scope_stack.last().cloned() else {
                    return Err(PlanError::InvalidGraph {
                        origin: Origin::none(),
                    });
                };
                self.finish_relation(
                    graph,
                    id,
                    direct_children.as_slice(),
                    subquery_children.as_slice(),
                    &scope,
                )
            }
        }
    }

    fn eval_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        scope: &LexicalScope,
    ) -> PlanResult<()> {
        let relation = graph.require_relation(id, Origin::none())?.clone();
        let origin = relation.origin;
        match relation.kind {
            RelationKind::WithParameters(params) => {
                let mut next_scope = scope.clone();
                next_scope.positional_params = params.positional;
                next_scope.named_params = params.named;
                self.work_stack.push(WorkItem::PopScope);
                self.work_stack.push(WorkItem::EvalRelation(params.input));
                self.work_stack.push(WorkItem::PushScope(next_scope));
                Ok(())
            }
            RelationKind::WithRelations(with_relations) => {
                let next_scope = scope.clone();
                self.work_stack.push(WorkItem::PopScope);
                self.work_stack
                    .push(WorkItem::EvalRelation(with_relations.root));
                push_plan_relation_work_items(
                    with_relations.references.as_slice(),
                    &mut self.work_stack,
                );
                self.work_stack.push(WorkItem::PushScope(next_scope));
                Ok(())
            }
            RelationKind::NamedWindows(named) => {
                if has_duplicate_window_name(graph, named.windows.as_slice(), scope.case_sensitive)
                {
                    return Err(PlanError::AmbiguousColumn { origin });
                }
                let next_scope = scope.clone();
                self.work_stack.push(WorkItem::PopScope);
                self.work_stack.push(WorkItem::EvalRelation(named.input));
                push_named_window_work_items(
                    named.windows.as_slice(),
                    origin,
                    &mut self.work_stack,
                );
                self.work_stack.push(WorkItem::PushScope(next_scope));
                Ok(())
            }
            RelationKind::WithCtes(with_ctes) => {
                if with_ctes.recursive {
                    return Err(PlanError::NotImplemented { origin });
                }
                let next_scope = scope.clone();
                self.work_stack.push(WorkItem::PopScope);
                self.work_stack
                    .push(WorkItem::EvalRelation(with_ctes.input));
                push_cte_work_items(with_ctes.ctes.as_slice(), &mut self.work_stack);
                self.work_stack.push(WorkItem::PushScope(next_scope));
                Ok(())
            }
            RelationKind::Scan(ref scan) => {
                if let Some((alias, cte_relation)) = find_scan_cte(graph, scan, scope) {
                    let cloned = clone_relation_with_fresh_sites(graph, cte_relation, origin)?;
                    let aliased = graph.add_relation_detached(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: cloned,
                            alias,
                            qualifier: Vec::new(),
                            columns: Vec::new(),
                        }),
                        origin,
                    ))?;
                    self.value_stack.push(aliased);
                    return Ok(());
                }
                schedule_general_relation(graph, id, &relation, &mut self.work_stack);
                Ok(())
            }
            _ => {
                schedule_general_relation(graph, id, &relation, &mut self.work_stack);
                Ok(())
            }
        }
    }

    fn finish_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        direct_children: &[RelationId],
        subquery_children: &[RelationId],
        scope: &LexicalScope,
    ) -> PlanResult<()> {
        let total = direct_children.len() + subquery_children.len();
        if self.value_stack.len() < total {
            return Err(PlanError::InvalidGraph {
                origin: Origin::none(),
            });
        }
        let start = self.value_stack.len() - total;
        let popped = self.value_stack.split_off(start);
        let mut direct_map = Vec::with_capacity(direct_children.len());
        for i in 0..direct_children.len() {
            direct_map.push((direct_children[i], popped[i]));
        }
        let mut sub_map = Vec::with_capacity(subquery_children.len());
        for j in 0..subquery_children.len() {
            sub_map.push((subquery_children[j], popped[direct_children.len() + j]));
        }
        let bound = rebuild_relation_with_bound_scope(
            graph,
            id,
            direct_map.as_slice(),
            sub_map.as_slice(),
            scope,
        )?;
        self.value_stack.push(bound);
        Ok(())
    }
}

fn extract_relation_alias_symbol(graph: &PlanGraph, relation_id: RelationId) -> Option<SymbolId> {
    let relation = graph.relation(relation_id)?;
    match &relation.kind {
        RelationKind::SubqueryAlias(alias) => Some(alias.alias),
        RelationKind::PlanIdScope(scope) => {
            let inner = graph.relation(scope.input)?;
            match &inner.kind {
                RelationKind::SubqueryAlias(alias) => Some(alias.alias),
                _ => None,
            }
        }
        _ => None,
    }
}

fn push_plan_relation_work_items(
    references: &[(Option<i64>, RelationId)],
    work_stack: &mut Vec<WorkItem>,
) {
    let mut i = references.len();
    while i > 0 {
        i -= 1;
        let (plan_id, referenced_relation) = references[i];
        work_stack.push(WorkItem::BindPlanRelationResult(plan_id));
        work_stack.push(WorkItem::EvalRelation(referenced_relation));
    }
}

fn push_named_window_work_items(
    windows: &[(SymbolId, WindowSpec)],
    origin: Origin,
    work_stack: &mut Vec<WorkItem>,
) {
    let mut i = windows.len();
    while i > 0 {
        i -= 1;
        let (name, spec) = windows[i].clone();
        work_stack.push(WorkItem::BindNamedWindow { name, spec, origin });
    }
}

fn push_cte_work_items(ctes: &[(SymbolId, RelationId)], work_stack: &mut Vec<WorkItem>) {
    let mut i = ctes.len();
    while i > 0 {
        i -= 1;
        let (name, cte_relation) = ctes[i];
        work_stack.push(WorkItem::BindCteResult(name));
        work_stack.push(WorkItem::EvalRelation(cte_relation));
    }
}

fn find_scan_cte(
    graph: &PlanGraph,
    scan: &Scan,
    scope: &LexicalScope,
) -> Option<(SymbolId, RelationId)> {
    let Deferred::Pending(SourceSyntax::NamedTable { name, options }) = &scan.source else {
        return None;
    };
    if name.len() != 1 || !options.is_empty() {
        return None;
    }
    let sym = name[0];
    let cte_relation = scope.find_cte(graph, sym)?;
    Some((sym, cte_relation))
}

fn schedule_general_relation(
    graph: &PlanGraph,
    id: RelationId,
    relation: &Relation,
    work_stack: &mut Vec<WorkItem>,
) {
    let mut direct_children = Vec::new();
    relation.kind.push_inputs(&mut direct_children);
    let subquery_children = collect_subquery_relations_for_relation(graph, relation);

    work_stack.push(WorkItem::FinishRelation {
        id,
        direct_children: direct_children.clone(),
        subquery_children: subquery_children.clone(),
    });
    // Push in reverse so first child is evaluated first and pushed onto `value_stack` in order.
    let mut j = subquery_children.len();
    while j > 0 {
        j -= 1;
        work_stack.push(WorkItem::EvalRelation(subquery_children[j]));
    }
    let mut i = direct_children.len();
    while i > 0 {
        i -= 1;
        work_stack.push(WorkItem::EvalRelation(direct_children[i]));
    }
}

fn collect_subquery_relations_for_relation(
    graph: &PlanGraph,
    relation: &Relation,
) -> Vec<RelationId> {
    let mut exprs = Vec::new();
    relation.kind.push_root_expressions(&mut exprs);
    let mut visitor = CollectSubqueryRelationsVisitor {
        subqueries: Vec::new(),
    };
    let _ = walk_expressions_unique(graph, exprs.as_slice(), &mut visitor);
    visitor.subqueries
}

struct CollectSubqueryRelationsVisitor {
    subqueries: Vec<RelationId>,
}

impl ExpressionVisitor for CollectSubqueryRelationsVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        match expr.kind {
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. }
            | ExpressionKind::InSubquery { subquery, .. } => {
                push_unique_relation(&mut self.subqueries, subquery);
            }
            ExpressionKind::TableArgument { relation: sub } => {
                push_unique_relation(&mut self.subqueries, sub);
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    }
}

fn push_unique_relation(list: &mut Vec<RelationId>, id: RelationId) {
    for &existing in list.iter() {
        if existing == id {
            return;
        }
    }
    list.push(id);
}
