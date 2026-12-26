// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    AliasSyntax, BetweenSyntax, CallArgument, CaseExpression, CastExpression, CommandId,
    CommandKind, Deferred, DmlCommand, Expression, ExpressionId, ExpressionKind, Filter,
    FunctionCall, FunctionSyntax, Generate, GetStructField, GroupingSetExpr, Hint,
    InListExpression, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LambdaExpression,
    LateralJoin, LikeExpression, Limit, MonotonicId, MultiAliasSyntax, Origin, PivotSyntax,
    PivotValueSyntax, PlanGraph, PlanIdScope, PlanRoot, Project, Relation, RelationExtension,
    RelationId, RelationKind, Repartition, RepartitionKind, Sample, Scan, SchemaPivot,
    SeededRandom, SelectItem, SetOperation, SnapshotSelector, Sort, SortOrderExpr, SourceSyntax,
    SparkPartitionId, SubqueryAlias, SubqueryRefKind, SurfaceRelationOp, SymbolId, Tail,
    UnpivotSyntax, UnpivotValueSyntax, UpdateFields, Values, WildcardOptions,
    WildcardReplaceColumn, WindowExpression, WindowFrame, WindowFrameBoundary, WindowItem,
    WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, remap_call_arguments, require_mapped_expression, rewrite_expression,
};
use sail_plan_macro::rule;

const MAX_BIND_STEPS: usize = 65536;

/// Binds top-down lexical scopes (`WithParameters`, `WithRelations`, `NamedWindows`, `WithCtes`)
/// before asynchronous source resolution and surface desugaring.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct BindScopes;

impl BindScopes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let case_sensitive = graph.context().semantic.case_sensitive;
        if !has_any_scope_node(&graph) {
            return Ok(graph);
        }
        let scope = LexicalScope::empty(case_sensitive);
        match graph.root() {
            PlanRoot::Relation(root) => {
                let bound = bind_relation_iterative(&mut graph, root, scope)?;
                graph.set_relation_root(bound)?;
            }
            PlanRoot::Command(command_id) => {
                let Some(command) = graph.command(command_id).cloned() else {
                    return Err(PlanError::InvalidIndex {
                        origin: Origin::none(),
                    });
                };
                let mut inputs = Vec::new();
                command.push_input_relations(&mut inputs);
                let bound_inputs = bind_command_inputs(&mut graph, inputs.as_slice(), &scope)?;
                apply_bound_command_inputs(&mut graph, command_id, bound_inputs.as_slice())?;
            }
        }
        graph.compact()
    }
}

fn bind_command_inputs(
    graph: &mut PlanGraph,
    inputs: &[RelationId],
    scope: &LexicalScope,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(inputs.len());
    for &input in inputs {
        out.push(bind_relation_iterative(graph, input, scope.clone())?);
    }
    Ok(out)
}

fn is_scope_relation_kind(kind: &RelationKind) -> bool {
    matches!(
        kind,
        RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
    )
}

fn is_reachable_scope_node(relations: &[Relation], reachable: &[bool], i: usize) -> bool {
    if i < reachable.len() && reachable[i] {
        is_scope_relation_kind(&relations[i].kind)
    } else {
        false
    }
}

fn has_any_scope_node(graph: &PlanGraph) -> bool {
    let reachable = graph.reachable_relations();
    let relations = graph.relations();
    let mut found = false;
    let mut i = 0;
    while i < relations.len() {
        if is_reachable_scope_node(relations, reachable.as_slice(), i) {
            found = true;
        }
        i += 1;
    }
    found
}

fn apply_bound_command_inputs(
    graph: &mut PlanGraph,
    command_id: CommandId,
    bound: &[RelationId],
) -> PlanResult<()> {
    let Some(command) = graph.command_mut(command_id) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    match &mut command.kind {
        CommandKind::Noop
        | CommandKind::Explain {
            target: PlanRoot::Command(_),
        } => {}
        CommandKind::Explain {
            target: PlanRoot::Relation(rel),
        }
        | CommandKind::ShowString { input: rel, .. }
        | CommandKind::HtmlString { input: rel, .. } => {
            if let Some(&mapped) = bound.first() {
                *rel = mapped;
            }
        }
        CommandKind::Action { inputs, .. } => {
            *inputs = bound.to_vec();
        }
        CommandKind::Dml(dml) => match dml {
            DmlCommand::Delete { target, .. } | DmlCommand::Update { target, .. } => {
                if let Some(&mapped) = bound.first() {
                    *target = mapped;
                }
            }
            DmlCommand::Merge { target, source, .. } => {
                if let Some(&mapped_target) = bound.first() {
                    *target = mapped_target;
                }
                if let Some(&mapped_source) = bound.get(1) {
                    *source = mapped_source;
                }
            }
            DmlCommand::ScopedExpressions { target, source, .. } => {
                if let Some(&mapped_target) = bound.first() {
                    *target = mapped_target;
                }
                if source.is_some()
                    && let Some(&mapped_source) = bound.get(1)
                {
                    *source = Some(mapped_source);
                }
            }
        },
    }
    Ok(())
}

#[derive(Clone)]
struct LexicalScope {
    case_sensitive: bool,
    ctes: Vec<(SymbolId, RelationId)>,
    plan_relations: Vec<(i64, RelationId)>,
    positional_params: Vec<ExpressionId>,
    named_params: Vec<(SymbolId, ExpressionId)>,
    named_windows: Vec<(SymbolId, WindowSpec)>,
}

impl LexicalScope {
    fn empty(case_sensitive: bool) -> Self {
        Self {
            case_sensitive,
            ctes: Vec::new(),
            plan_relations: Vec::new(),
            positional_params: Vec::new(),
            named_params: Vec::new(),
            named_windows: Vec::new(),
        }
    }

    fn find_cte(&self, graph: &PlanGraph, name: SymbolId) -> Option<RelationId> {
        let mut i = self.ctes.len();
        while i > 0 {
            i -= 1;
            let (cte_name, cte_rel) = self.ctes[i];
            if graph.symbols().matches(cte_name, name, self.case_sensitive) {
                return Some(cte_rel);
            }
        }
        None
    }

    fn find_plan_relation(&self, plan_id: i64) -> Option<RelationId> {
        let mut i = self.plan_relations.len();
        while i > 0 {
            i -= 1;
            let (id, rel) = self.plan_relations[i];
            if id == plan_id {
                return Some(rel);
            }
        }
        None
    }

    fn find_named_param_by_bytes(&self, graph: &PlanGraph, target: &[u8]) -> Option<ExpressionId> {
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

    fn find_named_window(&self, graph: &PlanGraph, name: SymbolId) -> Option<WindowSpec> {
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

enum WorkItem {
    EvalRelation(RelationId),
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

fn bind_relation_iterative(
    graph: &mut PlanGraph,
    root: RelationId,
    initial_scope: LexicalScope,
) -> PlanResult<RelationId> {
    let mut scope_stack = vec![initial_scope];
    let mut work_stack = vec![WorkItem::EvalRelation(root)];
    let mut value_stack = Vec::new();
    run_bind_work_loop(graph, &mut scope_stack, &mut work_stack, &mut value_stack)?;
    value_stack.pop().ok_or(PlanError::InvalidGraph {
        origin: Origin::none(),
    })
}

fn run_bind_work_loop(
    graph: &mut PlanGraph,
    scope_stack: &mut Vec<LexicalScope>,
    work_stack: &mut Vec<WorkItem>,
    value_stack: &mut Vec<RelationId>,
) -> PlanResult<()> {
    let mut steps = 0usize;
    while let Some(item) = work_stack.pop() {
        if steps >= MAX_BIND_STEPS {
            return Err(PlanError::CycleDetected {
                origin: Origin::none(),
            });
        }
        steps += 1;
        step_bind_work_item(graph, item, scope_stack, work_stack, value_stack)?;
    }
    Ok(())
}

fn step_bind_work_item(
    graph: &mut PlanGraph,
    item: WorkItem,
    scope_stack: &mut Vec<LexicalScope>,
    work_stack: &mut Vec<WorkItem>,
    value_stack: &mut Vec<RelationId>,
) -> PlanResult<()> {
    match item {
        WorkItem::PushScope(scope) => {
            scope_stack.push(scope);
            Ok(())
        }
        WorkItem::PopScope => {
            scope_stack.pop();
            Ok(())
        }
        WorkItem::BindCteResult(name) => {
            let Some(rel) = value_stack.pop() else {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            };
            if !scope_stack.is_empty() {
                let top_idx = scope_stack.len() - 1;
                scope_stack[top_idx].ctes.push((name, rel));
            }
            Ok(())
        }
        WorkItem::BindPlanRelationResult(plan_id) => {
            let Some(rel) = value_stack.pop() else {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            };
            let alias_sym = extract_relation_alias_symbol(graph, rel);
            if !scope_stack.is_empty() {
                let top_idx = scope_stack.len() - 1;
                if let Some(id) = plan_id {
                    scope_stack[top_idx].plan_relations.push((id, rel));
                }
                if let Some(alias) = alias_sym {
                    scope_stack[top_idx].ctes.push((alias, rel));
                }
            }
            Ok(())
        }
        WorkItem::BindNamedWindow { name, spec, origin } => {
            let Some(scope) = scope_stack.last().cloned() else {
                return Err(PlanError::InvalidGraph { origin });
            };
            let resolved = bind_window_spec(graph, &spec, &scope, &[], origin)?;
            if !scope_stack.is_empty() {
                let top_idx = scope_stack.len() - 1;
                scope_stack[top_idx].named_windows.push((name, resolved));
            }
            Ok(())
        }
        WorkItem::EvalRelation(id) => {
            let Some(scope) = scope_stack.last().cloned() else {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            };
            eval_relation_item(graph, id, &scope, work_stack, value_stack)
        }
        WorkItem::FinishRelation {
            id,
            direct_children,
            subquery_children,
        } => {
            let Some(scope) = scope_stack.last().cloned() else {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            };
            finish_relation_item(
                graph,
                id,
                direct_children.as_slice(),
                subquery_children.as_slice(),
                &scope,
                value_stack,
            )
        }
    }
}

fn eval_relation_item(
    graph: &mut PlanGraph,
    id: RelationId,
    scope: &LexicalScope,
    work_stack: &mut Vec<WorkItem>,
    value_stack: &mut Vec<RelationId>,
) -> PlanResult<()> {
    let relation = graph.require_relation(id, Origin::none())?.clone();
    let origin = relation.origin;
    match relation.kind {
        RelationKind::WithParameters(params) => {
            let mut next_scope = scope.clone();
            next_scope.positional_params = params.positional;
            next_scope.named_params = params.named;
            work_stack.push(WorkItem::PopScope);
            work_stack.push(WorkItem::EvalRelation(params.input));
            work_stack.push(WorkItem::PushScope(next_scope));
            Ok(())
        }
        RelationKind::WithRelations(with_rel) => {
            let next_scope = scope.clone();
            work_stack.push(WorkItem::PopScope);
            work_stack.push(WorkItem::EvalRelation(with_rel.root));
            push_plan_relation_work_items(with_rel.references.as_slice(), work_stack);
            work_stack.push(WorkItem::PushScope(next_scope));
            Ok(())
        }
        RelationKind::NamedWindows(named) => {
            if has_duplicate_window_name(graph, named.windows.as_slice(), scope.case_sensitive) {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            let next_scope = scope.clone();
            work_stack.push(WorkItem::PopScope);
            work_stack.push(WorkItem::EvalRelation(named.input));
            push_named_window_work_items(named.windows.as_slice(), origin, work_stack);
            work_stack.push(WorkItem::PushScope(next_scope));
            Ok(())
        }
        RelationKind::WithCtes(with_ctes) => {
            if with_ctes.recursive {
                return Err(PlanError::NotImplemented { origin });
            }
            let next_scope = scope.clone();
            work_stack.push(WorkItem::PopScope);
            work_stack.push(WorkItem::EvalRelation(with_ctes.input));
            push_cte_work_items(with_ctes.ctes.as_slice(), work_stack);
            work_stack.push(WorkItem::PushScope(next_scope));
            Ok(())
        }
        RelationKind::Scan(ref scan) => {
            if let Some((alias, cte_rel)) = lookup_scan_cte(graph, scan, scope) {
                let cloned = clone_relation_with_fresh_sites(graph, cte_rel, origin)?;
                let aliased = graph.add_relation_detached(Relation::new(
                    RelationKind::SubqueryAlias(SubqueryAlias {
                        input: cloned,
                        alias,
                        qualifier: Vec::new(),
                        columns: Vec::new(),
                    }),
                    origin,
                ))?;
                value_stack.push(aliased);
                return Ok(());
            }
            schedule_general_relation(graph, id, &relation, work_stack);
            Ok(())
        }
        _ => {
            schedule_general_relation(graph, id, &relation, work_stack);
            Ok(())
        }
    }
}

fn extract_relation_alias_symbol(graph: &PlanGraph, rel_id: RelationId) -> Option<SymbolId> {
    let rel = graph.relation(rel_id)?;
    match &rel.kind {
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
        let (plan_id, ref_rel) = references[i];
        work_stack.push(WorkItem::BindPlanRelationResult(plan_id));
        work_stack.push(WorkItem::EvalRelation(ref_rel));
    }
}

fn strip_param_prefix_bytes(bytes: &[u8]) -> &[u8] {
    if bytes.is_empty() {
        return bytes;
    }
    if bytes[0] == b'$' || bytes[0] == b':' {
        &bytes[1..]
    } else {
        bytes
    }
}

#[expect(clippy::manual_range_contains)]
fn parse_positive_index_bytes(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc: usize = 0;
    let mut valid = true;
    let mut i = 0;
    while i < bytes.len() && valid {
        let b = bytes[i];
        if b < b'0' || b > b'9' {
            valid = false;
        } else {
            let digit = (b - b'0') as usize;
            match acc.checked_mul(10).and_then(|v| v.checked_add(digit)) {
                Some(next) => acc = next,
                None => valid = false,
            }
        }
        i += 1;
    }
    if !valid || acc == 0 { None } else { Some(acc) }
}

#[expect(clippy::manual_range_contains)]
fn ascii_lower_byte(b: u8) -> u8 {
    if b >= b'A' && b <= b'Z' { b + 32 } else { b }
}

fn bytes_match(a: &[u8], b: &[u8], case_sensitive: bool) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if case_sensitive {
            if a[i] != b[i] {
                return false;
            }
        } else if ascii_lower_byte(a[i]) != ascii_lower_byte(b[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn has_duplicate_window_name(
    graph: &PlanGraph,
    windows: &[(SymbolId, WindowSpec)],
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0;
    while i < windows.len() && !found {
        if window_name_repeats_after(graph, windows, i, case_sensitive) {
            found = true;
        }
        i += 1;
    }
    found
}

fn window_name_repeats_after(
    graph: &PlanGraph,
    windows: &[(SymbolId, WindowSpec)],
    index: usize,
    case_sensitive: bool,
) -> bool {
    let target = windows[index].0;
    let mut found = false;
    let mut j = index + 1;
    while j < windows.len() && !found {
        if graph
            .symbols()
            .matches(target, windows[j].0, case_sensitive)
        {
            found = true;
        }
        j += 1;
    }
    found
}

#[expect(clippy::needless_as_bytes)]
fn resolve_placeholder_param(
    graph: &PlanGraph,
    scope: &LexicalScope,
    next_positional: &mut usize,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let text = graph.require_symbol(name, origin)?;
    if text == "?" || text.as_bytes().is_empty() {
        let idx = *next_positional;
        *next_positional += 1;
        if idx >= scope.positional_params.len() {
            return Err(PlanError::UnsupportedSyntax { origin });
        }
        return Ok(scope.positional_params[idx]);
    }
    let stripped = strip_param_prefix_bytes(text.as_bytes());
    if let Some(pos) = parse_positive_index_bytes(stripped) {
        let idx = pos - 1;
        if idx < scope.positional_params.len() {
            return Ok(scope.positional_params[idx]);
        }
    }
    match scope.find_named_param_by_bytes(graph, stripped) {
        Some(expr) => Ok(expr),
        None => Err(PlanError::UnsupportedSyntax { origin }),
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
        let (name, cte_rel) = ctes[i];
        work_stack.push(WorkItem::BindCteResult(name));
        work_stack.push(WorkItem::EvalRelation(cte_rel));
    }
}

fn lookup_scan_cte(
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
    let cte_rel = scope.find_cte(graph, sym)?;
    Some((sym, cte_rel))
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
    // Push in reverse so first child is evaluated first and pushed onto value_stack in order.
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
    let mut subqueries = Vec::new();
    let mut stack = exprs;
    let max_visits = graph.expressions().len() + 1;
    let mut visits = 0usize;
    while let Some(expr_id) = stack.pop() {
        if visits >= max_visits {
            break;
        }
        visits += 1;
        if let Some(expr) = graph.expression(expr_id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { subquery }
                | ExpressionKind::Exists { subquery, .. }
                | ExpressionKind::InSubquery { subquery, .. } => {
                    push_unique_rel(&mut subqueries, subquery);
                }
                ExpressionKind::TableArgument { relation: sub } => {
                    push_unique_rel(&mut subqueries, sub);
                }
                _ => {}
            }
            expr.push_children(&mut stack);
        }
    }
    subqueries
}

fn push_unique_rel(list: &mut Vec<RelationId>, id: RelationId) {
    for &existing in list.iter() {
        if existing == id {
            return;
        }
    }
    list.push(id);
}

fn finish_relation_item(
    graph: &mut PlanGraph,
    id: RelationId,
    direct_children: &[RelationId],
    subquery_children: &[RelationId],
    scope: &LexicalScope,
    value_stack: &mut Vec<RelationId>,
) -> PlanResult<()> {
    let total = direct_children.len() + subquery_children.len();
    if value_stack.len() < total {
        return Err(PlanError::InvalidGraph {
            origin: Origin::none(),
        });
    }
    let start = value_stack.len() - total;
    let popped: Vec<RelationId> = value_stack.split_off(start);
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
    value_stack.push(bound);
    Ok(())
}

fn lookup_rel_map(map: &[(RelationId, RelationId)], target: RelationId) -> RelationId {
    for &(from, to) in map {
        if from == target {
            return to;
        }
    }
    target
}

fn lookup_rel_list(map: &[(RelationId, RelationId)], targets: &[RelationId]) -> Vec<RelationId> {
    let mut out = Vec::with_capacity(targets.len());
    for &t in targets {
        out.push(lookup_rel_map(map, t));
    }
    out
}

fn rebuild_relation_with_bound_scope(
    graph: &mut PlanGraph,
    id: RelationId,
    direct_map: &[(RelationId, RelationId)],
    sub_map: &[(RelationId, RelationId)],
    scope: &LexicalScope,
) -> PlanResult<RelationId> {
    let relation = graph.require_relation(id, Origin::none())?.clone();
    let origin = relation.origin;
    let schema = relation.schema;

    match relation.kind {
        RelationKind::Scan(scan) => {
            let source = match scan.source {
                Deferred::Ready(s) => Deferred::Ready(s),
                Deferred::Pending(syntax) => {
                    Deferred::Pending(bind_source_syntax(graph, syntax, scope, sub_map)?)
                }
            };
            let snapshot = match scan.snapshot {
                Deferred::Ready(s) => Deferred::Ready(s),
                Deferred::Pending(sel) => {
                    Deferred::Pending(bind_snapshot_selector(graph, sel, scope, sub_map)?)
                }
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Scan(Scan {
                    site: scan.site,
                    source,
                    snapshot,
                    read: scan.read,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Project(project) => {
            let input = lookup_rel_map(direct_map, project.input);
            let items = bind_select_items(graph, project.items.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Project(Project { input, items }),
                schema,
                origin,
            })
        }
        RelationKind::Filter(filter) => {
            let input = lookup_rel_map(direct_map, filter.input);
            let predicate = bind_expression(graph, filter.predicate, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter { input, predicate }),
                schema,
                origin,
            })
        }
        RelationKind::Join(join) => {
            let left = lookup_rel_map(direct_map, join.left);
            let right = lookup_rel_map(direct_map, join.right);
            let condition = match join.condition {
                Deferred::Pending(JoinCriteriaSyntax::On(expr)) => Deferred::Pending(
                    JoinCriteriaSyntax::On(bind_expression(graph, expr, scope, sub_map)?),
                ),
                Deferred::Pending(other) => Deferred::Pending(other),
                Deferred::Ready(cond) => Deferred::Ready(JoinCondition {
                    equi_keys: bind_join_keys(graph, cond.equi_keys.as_slice(), scope, sub_map)?,
                    filter: bind_opt_expr(graph, cond.filter, scope, sub_map)?,
                    null_aware: cond.null_aware,
                }),
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left,
                    right,
                    kind: join.kind,
                    condition,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Aggregate(agg) => {
            let input = lookup_rel_map(direct_map, agg.input);
            let grouping = bind_expr_list(graph, agg.grouping.as_slice(), scope, sub_map)?;
            let aggregates = bind_expr_list(graph, agg.aggregates.as_slice(), scope, sub_map)?;
            let having = bind_opt_expr(graph, agg.having, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(sail_plan_core::graph::Aggregate {
                    input,
                    grouping,
                    aggregates,
                    aggregate_aliases: agg.aggregate_aliases,
                    having,
                    with_grouping_expressions: agg.with_grouping_expressions,
                    mode: agg.mode,
                    slot_mapping: None,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Window(window) => {
            let input = lookup_rel_map(direct_map, window.input);
            let items = bind_window_items(graph, window.items.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Window(WindowRelation { input, items }),
                schema,
                origin,
            })
        }
        RelationKind::Sort(sort) => {
            let input = lookup_rel_map(direct_map, sort.input);
            let order = bind_sort_orders(graph, sort.order.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Sort(Sort {
                    input,
                    order,
                    is_global: sort.is_global,
                    fetch: sort.fetch,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Limit(limit) => {
            let input = lookup_rel_map(direct_map, limit.input);
            let skip = bind_opt_expr(graph, limit.skip, scope, sub_map)?;
            let fetch = bind_opt_expr(graph, limit.fetch, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Limit(Limit {
                    input,
                    skip,
                    fetch,
                    resolved_skip: limit.resolved_skip,
                    resolved_fetch: limit.resolved_fetch,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Distinct(distinct) => {
            let input = lookup_rel_map(direct_map, distinct.input);
            let on_exprs = match distinct.on_exprs {
                Some(exprs) => Some(bind_expr_list(graph, exprs.as_slice(), scope, sub_map)?),
                None => None,
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Distinct(sail_plan_core::graph::Distinct { input, on_exprs }),
                schema,
                origin,
            })
        }
        RelationKind::SetOperation(op) => {
            let left = lookup_rel_map(direct_map, op.left);
            let right = lookup_rel_map(direct_map, op.right);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left,
                    right,
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: op.by_name,
                    allow_missing_columns: op.allow_missing_columns,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Values(values) => {
            let rows = bind_value_rows(graph, values.rows.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Values(Values { rows }),
                schema,
                origin,
            })
        }
        RelationKind::Range(_)
        | RelationKind::LocalRelation(_)
        | RelationKind::Empty(_)
        | RelationKind::FragmentInput(_) => Ok(id),
        RelationKind::Generate(gen_node) => {
            let input = lookup_rel_map(direct_map, gen_node.input);
            let generator = bind_expression(graph, gen_node.generator, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Generate(Generate {
                    input,
                    generator,
                    outer: gen_node.outer,
                    qualifier: gen_node.qualifier,
                    column_names: gen_node.column_names,
                }),
                schema,
                origin,
            })
        }
        RelationKind::LateralJoin(join) => {
            let left = lookup_rel_map(direct_map, join.left);
            let right = lookup_rel_map(direct_map, join.right);
            let condition = bind_opt_expr(graph, join.condition, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::LateralJoin(LateralJoin {
                    left,
                    right,
                    kind: join.kind,
                    condition,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Repartition(rep) => {
            let input = lookup_rel_map(direct_map, rep.input);
            let kind = match rep.kind {
                RepartitionKind::RoundRobin => RepartitionKind::RoundRobin,
                RepartitionKind::Coalesce => RepartitionKind::Coalesce,
                RepartitionKind::Hash(exprs) => {
                    RepartitionKind::Hash(bind_expr_list(graph, exprs.as_slice(), scope, sub_map)?)
                }
            };
            graph.add_relation_detached(Relation {
                kind: RelationKind::Repartition(Repartition {
                    input,
                    kind,
                    num_partitions: rep.num_partitions,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Sample(sample) => {
            let input = lookup_rel_map(direct_map, sample.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::Sample(Sample {
                    input,
                    lower_bound_bits: sample.lower_bound_bits,
                    upper_bound_bits: sample.upper_bound_bits,
                    with_replacement: sample.with_replacement,
                    seed: sample.seed,
                    deterministic_order: sample.deterministic_order,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Tail(tail) => {
            let input = lookup_rel_map(direct_map, tail.input);
            let limit = bind_expression(graph, tail.limit, scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Tail(Tail {
                    input,
                    limit,
                    resolved_limit: tail.resolved_limit,
                }),
                schema,
                origin,
            })
        }
        RelationKind::MonotonicId(node) => {
            let input = lookup_rel_map(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::MonotonicId(MonotonicId {
                    input,
                    column_name: node.column_name,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SparkPartitionId(node) => {
            let input = lookup_rel_map(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SparkPartitionId(SparkPartitionId {
                    input,
                    column_name: node.column_name,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SeededRandom(node) => {
            let input = lookup_rel_map(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SeededRandom(SeededRandom {
                    input,
                    column_name: node.column_name,
                    seed: node.seed,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SchemaPivot(node) => {
            let input = lookup_rel_map(direct_map, node.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SchemaPivot(SchemaPivot {
                    input,
                    names: node.names,
                    values: node.values,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Extension(ext) => {
            let inputs = lookup_rel_list(direct_map, ext.inputs.as_slice());
            graph.add_relation_detached(Relation {
                kind: RelationKind::Extension(RelationExtension {
                    site: ext.site,
                    kind: ext.kind,
                    payload_id: ext.payload_id,
                    inputs,
                    effect: ext.effect,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SubqueryAlias(alias) => {
            let input = lookup_rel_map(direct_map, alias.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::SubqueryAlias(SubqueryAlias {
                    input,
                    alias: alias.alias,
                    qualifier: alias.qualifier,
                    columns: alias.columns,
                }),
                schema,
                origin,
            })
        }
        RelationKind::PlanIdScope(plan_scope) => {
            let input = lookup_rel_map(direct_map, plan_scope.input);
            graph.add_relation_detached(Relation {
                kind: RelationKind::PlanIdScope(PlanIdScope {
                    input,
                    plan_id: plan_scope.plan_id,
                }),
                schema,
                origin,
            })
        }
        RelationKind::Hint(hint) => {
            let input = lookup_rel_map(direct_map, hint.input);
            let parameters = bind_expr_list(graph, hint.parameters.as_slice(), scope, sub_map)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::Hint(Hint {
                    input,
                    name: hint.name,
                    parameters,
                }),
                schema,
                origin,
            })
        }
        RelationKind::SurfaceOp(op) => {
            let op = bind_surface_op(graph, op, direct_map, sub_map, scope)?;
            graph.add_relation_detached(Relation {
                kind: RelationKind::SurfaceOp(op),
                schema,
                origin,
            })
        }
        RelationKind::WithCtes(_)
        | RelationKind::WithRelations(_)
        | RelationKind::WithParameters(_)
        | RelationKind::NamedWindows(_)
        | RelationKind::ExchangeWrite(_)
        | RelationKind::ExchangeRead(_) => Err(PlanError::ConstraintViolation { origin }),
    }
}

fn bind_source_syntax(
    graph: &mut PlanGraph,
    syntax: SourceSyntax,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SourceSyntax> {
    match syntax {
        SourceSyntax::NamedTable { name, options } => {
            Ok(SourceSyntax::NamedTable { name, options })
        }
        SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates,
            is_streaming,
        } => Ok(SourceSyntax::DataSource {
            format,
            schema,
            paths,
            options,
            predicates: bind_expr_list(graph, predicates.as_slice(), scope, sub_map)?,
            is_streaming,
        }),
        SourceSyntax::TableFunction {
            name,
            arguments,
            options,
            payload_id,
        } => Ok(SourceSyntax::TableFunction {
            name,
            arguments: bind_call_arguments(graph, arguments.as_slice(), scope, sub_map)?,
            options,
            payload_id,
        }),
        SourceSyntax::DynamicTable {
            name_expression,
            options,
        } => Ok(SourceSyntax::DynamicTable {
            name_expression: bind_expression(graph, name_expression, scope, sub_map)?,
            options,
        }),
    }
}

fn bind_snapshot_selector(
    graph: &mut PlanGraph,
    selector: SnapshotSelector,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SnapshotSelector> {
    match selector {
        SnapshotSelector::VersionExpression(expr) => Ok(SnapshotSelector::VersionExpression(
            bind_expression(graph, expr, scope, sub_map)?,
        )),
        SnapshotSelector::TimestampExpression(expr) => Ok(SnapshotSelector::TimestampExpression(
            bind_expression(graph, expr, scope, sub_map)?,
        )),
        other => Ok(other),
    }
}

fn bind_select_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<SelectItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(bind_select_item(graph, item, scope, sub_map)?);
    }
    Ok(out)
}

fn bind_select_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => Ok(SelectItem::Expression {
            expression: bind_expression(graph, *expression, scope, sub_map)?,
            alias: *alias,
            metadata: metadata.clone(),
        }),
        SelectItem::Wildcard {
            qualifier,
            plan_id,
            options,
        } => {
            let replace_columns = match &options.replace_columns {
                Some(replaces) => Some(bind_wildcard_replaces(
                    graph,
                    replaces.as_slice(),
                    scope,
                    sub_map,
                )?),
                None => None,
            };
            Ok(SelectItem::Wildcard {
                qualifier: qualifier.clone(),
                plan_id: *plan_id,
                options: WildcardOptions {
                    ilike_pattern: options.ilike_pattern,
                    exclude_columns: options.exclude_columns.clone(),
                    except_columns: options.except_columns.clone(),
                    replace_columns,
                    rename_columns: options.rename_columns.clone(),
                },
            })
        }
        SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
            pattern: *pattern,
            plan_id: *plan_id,
        }),
    }
}

fn bind_wildcard_replaces(
    graph: &mut PlanGraph,
    replaces: &[WildcardReplaceColumn],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<WildcardReplaceColumn>> {
    let mut out = Vec::with_capacity(replaces.len());
    for r in replaces {
        out.push(WildcardReplaceColumn {
            expression: bind_expression(graph, r.expression, scope, sub_map)?,
            column_name: r.column_name,
            as_keyword: r.as_keyword,
        });
    }
    Ok(out)
}

fn bind_join_keys(
    graph: &mut PlanGraph,
    keys: &[JoinKeyPair],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut out = Vec::with_capacity(keys.len());
    for pair in keys {
        out.push(JoinKeyPair {
            left: bind_expression(graph, pair.left, scope, sub_map)?,
            right: bind_expression(graph, pair.right, scope, sub_map)?,
            null_safe: pair.null_safe,
        });
    }
    Ok(out)
}

fn bind_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<WindowItem>> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(WindowItem {
            expression: bind_expression(graph, item.expression, scope, sub_map)?,
            alias: item.alias,
        });
    }
    Ok(out)
}

fn bind_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpr],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpr {
            expression: bind_expression(graph, order.expression, scope, sub_map)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

fn bind_value_rows(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(bind_expr_list(graph, row.as_slice(), scope, sub_map)?);
    }
    Ok(out)
}

fn bind_call_arguments(
    graph: &mut PlanGraph,
    args: &[CallArgument],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        out.push(CallArgument {
            name: arg.name,
            expression: bind_expression(graph, arg.expression, scope, sub_map)?,
        });
    }
    Ok(out)
}

fn bind_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(bind_expression(graph, id, scope, sub_map)?);
    }
    Ok(out)
}

fn bind_opt_expr(
    graph: &mut PlanGraph,
    expr: Option<ExpressionId>,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(bind_expression(graph, id, scope, sub_map)?)),
        None => Ok(None),
    }
}

fn bind_window_spec(
    graph: &mut PlanGraph,
    spec: &WindowSpec,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
    origin: Origin,
) -> PlanResult<WindowSpec> {
    match spec {
        WindowSpec::Named(name) => scope
            .find_named_window(graph, *name)
            .ok_or(PlanError::UnsupportedSyntax { origin }),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            let cluster_by = bind_expr_list(graph, cluster_by.as_slice(), scope, sub_map)?;
            let partition_by = bind_expr_list(graph, partition_by.as_slice(), scope, sub_map)?;
            let order_by = bind_sort_orders(graph, order_by.as_slice(), scope, sub_map)?;
            let frame = match frame {
                Some(f) => Some(WindowFrame {
                    kind: f.kind,
                    lower: bind_window_boundary(graph, &f.lower, scope, sub_map)?,
                    upper: bind_window_boundary(graph, &f.upper, scope, sub_map)?,
                }),
                None => None,
            };
            Ok(WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            })
        }
    }
}

fn bind_window_boundary(
    graph: &mut PlanGraph,
    boundary: &WindowFrameBoundary,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::Preceding(expr) => Ok(WindowFrameBoundary::Preceding(
            bind_expression(graph, *expr, scope, sub_map)?,
        )),
        WindowFrameBoundary::Following(expr) => Ok(WindowFrameBoundary::Following(
            bind_expression(graph, *expr, scope, sub_map)?,
        )),
        WindowFrameBoundary::Value(expr) => Ok(WindowFrameBoundary::Value(bind_expression(
            graph, *expr, scope, sub_map,
        )?)),
        other => Ok(*other),
    }
}

fn bind_pivot_values(
    graph: &mut PlanGraph,
    values: &[PivotValueSyntax],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<PivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        out.push(PivotValueSyntax {
            values: bind_expr_list(graph, v.values.as_slice(), scope, sub_map)?,
            alias: v.alias,
        });
    }
    Ok(out)
}

fn bind_unpivot_values(
    graph: &mut PlanGraph,
    values: &[UnpivotValueSyntax],
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<Vec<UnpivotValueSyntax>> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        out.push(UnpivotValueSyntax {
            columns: bind_expr_list(graph, v.columns.as_slice(), scope, sub_map)?,
            alias: v.alias,
        });
    }
    Ok(out)
}

fn bind_surface_op(
    graph: &mut PlanGraph,
    op: SurfaceRelationOp,
    direct_map: &[(RelationId, RelationId)],
    sub_map: &[(RelationId, RelationId)],
    scope: &LexicalScope,
) -> PlanResult<SurfaceRelationOp> {
    match op {
        SurfaceRelationOp::ToDf {
            input,
            column_names,
        } => Ok(SurfaceRelationOp::ToDf {
            input: lookup_rel_map(direct_map, input),
            column_names,
        }),
        SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
            Ok(SurfaceRelationOp::WithColumnsRenamed {
                input: lookup_rel_map(direct_map, input),
                renames,
            })
        }
        SurfaceRelationOp::Drop {
            input,
            columns,
            column_names,
        } => Ok(SurfaceRelationOp::Drop {
            input: lookup_rel_map(direct_map, input),
            columns: bind_expr_list(graph, columns.as_slice(), scope, sub_map)?,
            column_names,
        }),
        SurfaceRelationOp::WithColumns { input, aliases } => Ok(SurfaceRelationOp::WithColumns {
            input: lookup_rel_map(direct_map, input),
            aliases: bind_expr_list(graph, aliases.as_slice(), scope, sub_map)?,
        }),
        SurfaceRelationOp::ToSchema {
            input,
            target_schema,
        } => Ok(SurfaceRelationOp::ToSchema {
            input: lookup_rel_map(direct_map, input),
            target_schema,
        }),
        SurfaceRelationOp::Pivot(pivot) => Ok(SurfaceRelationOp::Pivot(PivotSyntax {
            site: pivot.site,
            input: lookup_rel_map(direct_map, pivot.input),
            grouping: match pivot.grouping {
                Some(g) => Some(bind_expr_list(graph, g.as_slice(), scope, sub_map)?),
                None => None,
            },
            aggregate: bind_expr_list(graph, pivot.aggregate.as_slice(), scope, sub_map)?,
            columns: bind_expr_list(graph, pivot.columns.as_slice(), scope, sub_map)?,
            values: bind_pivot_values(graph, pivot.values.as_slice(), scope, sub_map)?,
            resolved: pivot.resolved,
        })),
        SurfaceRelationOp::Unpivot(unpivot) => Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
            input: lookup_rel_map(direct_map, unpivot.input),
            ids: match unpivot.ids {
                Some(ids) => Some(bind_expr_list(graph, ids.as_slice(), scope, sub_map)?),
                None => None,
            },
            values: match unpivot.values {
                Some(v) => Some(bind_unpivot_values(graph, v.as_slice(), scope, sub_map)?),
                None => None,
            },
            variable_column_name: unpivot.variable_column_name,
            value_column_names: unpivot.value_column_names,
            include_nulls: unpivot.include_nulls,
        })),
        SurfaceRelationOp::TableSample {
            input,
            method,
            seed,
        } => {
            let input = lookup_rel_map(direct_map, input);
            let method = match method {
                sail_plan_core::graph::TableSampleMethod::Percent(expr) => {
                    sail_plan_core::graph::TableSampleMethod::Percent(bind_expression(
                        graph, expr, scope, sub_map,
                    )?)
                }
                sail_plan_core::graph::TableSampleMethod::Rows(expr) => {
                    sail_plan_core::graph::TableSampleMethod::Rows(bind_expression(
                        graph, expr, scope, sub_map,
                    )?)
                }
                other => other,
            };
            Ok(SurfaceRelationOp::TableSample {
                input,
                method,
                seed,
            })
        }
        SurfaceRelationOp::LateralView {
            input,
            function,
            arguments,
            table_alias,
            column_aliases,
            outer,
        } => Ok(SurfaceRelationOp::LateralView {
            input: input.map(|id| lookup_rel_map(direct_map, id)),
            function,
            arguments: bind_call_arguments(graph, arguments.as_slice(), scope, sub_map)?,
            table_alias,
            column_aliases,
            outer,
        }),
        SurfaceRelationOp::StatSummary { input, statistics } => {
            Ok(SurfaceRelationOp::StatSummary {
                input: lookup_rel_map(direct_map, input),
                statistics,
            })
        }
        SurfaceRelationOp::StatDescribe { input, columns } => Ok(SurfaceRelationOp::StatDescribe {
            input: lookup_rel_map(direct_map, input),
            columns,
        }),
        SurfaceRelationOp::StatCov {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCov {
            input: lookup_rel_map(direct_map, input),
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatCorr {
            input,
            left_column,
            right_column,
            method,
        } => Ok(SurfaceRelationOp::StatCorr {
            input: lookup_rel_map(direct_map, input),
            left_column,
            right_column,
            method,
        }),
        SurfaceRelationOp::StatCrosstab {
            input,
            left_column,
            right_column,
        } => Ok(SurfaceRelationOp::StatCrosstab {
            input: lookup_rel_map(direct_map, input),
            left_column,
            right_column,
        }),
        SurfaceRelationOp::StatSampleBy {
            input,
            column,
            fractions,
            seed,
        } => Ok(SurfaceRelationOp::StatSampleBy {
            input: lookup_rel_map(direct_map, input),
            column: bind_expression(graph, column, scope, sub_map)?,
            fractions,
            seed,
        }),
        SurfaceRelationOp::FillNa {
            input,
            columns,
            values,
        } => Ok(SurfaceRelationOp::FillNa {
            input: lookup_rel_map(direct_map, input),
            columns,
            values: bind_expr_list(graph, values.as_slice(), scope, sub_map)?,
        }),
        SurfaceRelationOp::DropNa {
            input,
            columns,
            min_non_nulls,
        } => Ok(SurfaceRelationOp::DropNa {
            input: lookup_rel_map(direct_map, input),
            columns,
            min_non_nulls,
        }),
        SurfaceRelationOp::Replace {
            input,
            columns,
            replacements,
        } => Ok(SurfaceRelationOp::Replace {
            input: lookup_rel_map(direct_map, input),
            columns,
            replacements,
        }),
        SurfaceRelationOp::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } => Ok(SurfaceRelationOp::Deduplicate {
            input: lookup_rel_map(direct_map, input),
            column_names,
            all_columns_as_keys,
            within_watermark,
        }),
    }
}

fn bind_expression(
    graph: &mut PlanGraph,
    root: ExpressionId,
    scope: &LexicalScope,
    sub_map: &[(RelationId, RelationId)],
) -> PlanResult<ExpressionId> {
    let mut rewriter = BindScopesExpressionRewriter {
        scope,
        sub_map,
        next_positional: 0,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}

struct BindScopesExpressionRewriter<'a> {
    scope: &'a LexicalScope,
    sub_map: &'a [(RelationId, RelationId)],
    next_positional: usize,
}

impl ExpressionRewriter for BindScopesExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Placeholder { name } => resolve_placeholder_param(
                graph,
                self.scope,
                &mut self.next_positional,
                name,
                origin,
            ),
            ExpressionKind::SubqueryRef {
                plan_id,
                kind,
                in_values,
                negated,
            } => {
                let Some(target) = self.scope.find_plan_relation(plan_id) else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let subquery = clone_relation_with_fresh_sites(graph, target, origin)?;
                match kind {
                    SubqueryRefKind::Exists => graph.add_expression(Expression::new(
                        ExpressionKind::Exists { subquery, negated },
                        origin,
                    )),
                    SubqueryRefKind::Scalar => graph.add_expression(Expression::new(
                        ExpressionKind::ScalarSubquery { subquery },
                        origin,
                    )),
                    SubqueryRefKind::In => {
                        let values = remap_mapped_exprs(in_values.as_slice(), mapped, origin)?;
                        if values.is_empty() {
                            return Err(PlanError::InvalidArity { origin });
                        }
                        let lhs = if values.len() == 1 {
                            values[0]
                        } else {
                            let struct_sym = graph.intern_symbol("struct")?;
                            let site = graph.allocate_site_id()?;
                            let args = wrap_unnamed_args(values.as_slice());
                            graph.add_expression(Expression::new(
                                ExpressionKind::FunctionCall(FunctionCall {
                                    site,
                                    function: Deferred::Pending(FunctionSyntax::simple(
                                        vec![struct_sym],
                                        false,
                                    )),
                                    arguments: args,
                                    is_distinct: false,
                                    ignore_nulls: None,
                                    filter: None,
                                    order_by: Vec::new(),
                                }),
                                origin,
                            ))?
                        };
                        graph.add_expression(Expression::new(
                            ExpressionKind::InSubquery {
                                expression: lhs,
                                subquery,
                                negated,
                            },
                            origin,
                        ))
                    }
                }
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let bound = lookup_rel_map(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: bound },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let bound = lookup_rel_map(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let lhs = require_mapped_expression(mapped, lhs, origin)?;
                let bound = lookup_rel_map(self.sub_map, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: lhs,
                        subquery: bound,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::TableArgument { relation } => {
                let bound = lookup_rel_map(self.sub_map, relation);
                graph.add_expression(Expression::new(
                    ExpressionKind::TableArgument { relation: bound },
                    origin,
                ))
            }
            ExpressionKind::Window(window) => {
                let function = require_mapped_expression(mapped, window.function, origin)?;
                let spec = match window.spec {
                    WindowSpec::Named(name) => {
                        let Some(resolved) = self.scope.find_named_window(graph, name) else {
                            return Err(PlanError::UnsupportedSyntax { origin });
                        };
                        resolved
                    }
                    WindowSpec::Inline {
                        cluster_by,
                        partition_by,
                        order_by,
                        frame,
                    } => WindowSpec::Inline {
                        cluster_by: remap_mapped_exprs(cluster_by.as_slice(), mapped, origin)?,
                        partition_by: remap_mapped_exprs(partition_by.as_slice(), mapped, origin)?,
                        order_by: remap_mapped_sort_orders(order_by.as_slice(), mapped, origin)?,
                        frame: remap_mapped_window_frame(frame, mapped, origin)?,
                    },
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Window(WindowExpression { function, spec }),
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn wrap_unnamed_args(exprs: &[ExpressionId]) -> Vec<CallArgument> {
    let mut args = Vec::with_capacity(exprs.len());
    for &expression in exprs {
        args.push(CallArgument {
            name: None,
            expression,
        });
    }
    args
}

pub(crate) fn remap_mapped_exprs(
    exprs: &[ExpressionId],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(require_mapped_expression(mapped, id, origin)?);
    }
    Ok(out)
}

pub(crate) fn remap_mapped_opt_expr(
    expr: Option<ExpressionId>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match expr {
        Some(id) => Ok(Some(require_mapped_expression(mapped, id, origin)?)),
        None => Ok(None),
    }
}

pub(crate) fn remap_mapped_sort_orders(
    orders: &[SortOrderExpr],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out = Vec::with_capacity(orders.len());
    for order in orders {
        out.push(SortOrderExpr {
            expression: require_mapped_expression(mapped, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
    }
    Ok(out)
}

pub(crate) fn remap_mapped_window_frame(
    frame: Option<WindowFrame>,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Option<WindowFrame>> {
    match frame {
        Some(f) => Ok(Some(WindowFrame {
            kind: f.kind,
            lower: remap_mapped_window_boundary(f.lower, mapped, origin)?,
            upper: remap_mapped_window_boundary(f.upper, mapped, origin)?,
        })),
        None => Ok(None),
    }
}

fn remap_mapped_window_boundary(
    boundary: WindowFrameBoundary,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
            require_mapped_expression(mapped, id, origin)?,
        )),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(
            require_mapped_expression(mapped, id, origin)?,
        )),
        other => Ok(other),
    }
}

fn remap_mapped_case_branches(
    branches: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    for &(w, t) in branches {
        out.push((
            require_mapped_expression(mapped, w, origin)?,
            require_mapped_expression(mapped, t, origin)?,
        ));
    }
    Ok(out)
}

fn remap_mapped_grouping_sets(
    sets: &[Vec<ExpressionId>],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    for set in sets {
        out.push(remap_mapped_exprs(set.as_slice(), mapped, origin)?);
    }
    Ok(out)
}

/// Rebuilds an `ExpressionKind` with all child `ExpressionId`s remapped through `mapped`.
pub(crate) fn rebuild_expression_with_mapped_children(
    graph: &mut PlanGraph,
    kind: ExpressionKind,
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let rebuilt = match kind {
        ExpressionKind::Literal(tv) => ExpressionKind::Literal(tv),
        ExpressionKind::Column(c) => ExpressionKind::Column(c),
        ExpressionKind::OuterReference { attribute } => {
            ExpressionKind::OuterReference { attribute }
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => ExpressionKind::Unary {
            operator,
            expression: require_mapped_expression(mapped, child, origin)?,
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => ExpressionKind::Binary {
            operator,
            left: require_mapped_expression(mapped, left, origin)?,
            right: require_mapped_expression(mapped, right, origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expression: require_mapped_expression(mapped, cast.expression, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::Case(case) => ExpressionKind::Case(CaseExpression {
            operand: remap_mapped_opt_expr(case.operand, mapped, origin)?,
            when_then: remap_mapped_case_branches(case.when_then.as_slice(), mapped, origin)?,
            else_expr: remap_mapped_opt_expr(case.else_expr, mapped, origin)?,
        }),
        ExpressionKind::InList(in_list) => ExpressionKind::InList(InListExpression {
            expression: require_mapped_expression(mapped, in_list.expression, origin)?,
            list: remap_mapped_exprs(in_list.list.as_slice(), mapped, origin)?,
            negated: in_list.negated,
        }),
        ExpressionKind::Like(like) => ExpressionKind::Like(LikeExpression {
            expression: require_mapped_expression(mapped, like.expression, origin)?,
            pattern: require_mapped_expression(mapped, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        }),
        ExpressionKind::GetStructField(get) => ExpressionKind::GetStructField(GetStructField {
            expression: require_mapped_expression(mapped, get.expression, origin)?,
            field_index: get.field_index,
            field_name: get.field_name,
        }),
        ExpressionKind::ExtractValue { child, extraction } => ExpressionKind::ExtractValue {
            child: require_mapped_expression(mapped, child, origin)?,
            extraction: require_mapped_expression(mapped, extraction, origin)?,
        },
        ExpressionKind::UpdateFields(update) => ExpressionKind::UpdateFields(UpdateFields {
            struct_expr: require_mapped_expression(mapped, update.struct_expr, origin)?,
            field_path: update.field_path,
            value_expr: remap_mapped_opt_expr(update.value_expr, mapped, origin)?,
        }),
        ExpressionKind::FunctionCall(call) => {
            let function = match call.function {
                Deferred::Ready(id) => Deferred::Ready(id),
                Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                    name: syntax.name,
                    inline_id: syntax.inline_id,
                    inline_is_aggregate: syntax.inline_is_aggregate,
                    is_distinct: syntax.is_distinct,
                    is_user_defined: syntax.is_user_defined,
                    is_internal: syntax.is_internal,
                    ignore_nulls: syntax.ignore_nulls,
                    filter: remap_mapped_opt_expr(syntax.filter, mapped, origin)?,
                    order_by: remap_mapped_sort_orders(syntax.order_by.as_slice(), mapped, origin)?,
                    capabilities: syntax.capabilities,
                }),
            };
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function,
                arguments: remap_call_arguments(call.arguments.as_slice(), mapped, origin)?,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: remap_mapped_opt_expr(call.filter, mapped, origin)?,
                order_by: remap_mapped_sort_orders(call.order_by.as_slice(), mapped, origin)?,
            })
        }
        ExpressionKind::Window(window) => {
            let spec = match window.spec {
                WindowSpec::Named(sym) => WindowSpec::Named(sym),
                WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                } => WindowSpec::Inline {
                    cluster_by: remap_mapped_exprs(cluster_by.as_slice(), mapped, origin)?,
                    partition_by: remap_mapped_exprs(partition_by.as_slice(), mapped, origin)?,
                    order_by: remap_mapped_sort_orders(order_by.as_slice(), mapped, origin)?,
                    frame: remap_mapped_window_frame(frame, mapped, origin)?,
                },
            };
            ExpressionKind::Window(WindowExpression {
                function: require_mapped_expression(mapped, window.function, origin)?,
                spec,
            })
        }
        ExpressionKind::Lambda(lambda) => ExpressionKind::Lambda(LambdaExpression {
            parameters: lambda.parameters,
            body: require_mapped_expression(mapped, lambda.body, origin)?,
        }),
        ExpressionKind::LambdaVariable { name, id } => ExpressionKind::LambdaVariable { name, id },
        ExpressionKind::GroupingSet(grouping) => {
            let g = match grouping {
                GroupingSetExpr::Rollup(items) => {
                    GroupingSetExpr::Rollup(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
                }
                GroupingSetExpr::Cube(items) => {
                    GroupingSetExpr::Cube(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
                }
                GroupingSetExpr::GroupingSets(sets) => GroupingSetExpr::GroupingSets(
                    remap_mapped_grouping_sets(sets.as_slice(), mapped, origin)?,
                ),
            };
            ExpressionKind::GroupingSet(g)
        }
        ExpressionKind::ScalarSubquery { subquery } => ExpressionKind::ScalarSubquery { subquery },
        ExpressionKind::Exists { subquery, negated } => {
            ExpressionKind::Exists { subquery, negated }
        }
        ExpressionKind::InSubquery {
            expression: child,
            subquery,
            negated,
        } => ExpressionKind::InSubquery {
            expression: require_mapped_expression(mapped, child, origin)?,
            subquery,
            negated,
        },
        ExpressionKind::Wildcard { qualifier } => ExpressionKind::Wildcard { qualifier },
        ExpressionKind::TableArgument { relation } => ExpressionKind::TableArgument { relation },
        ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
            expression: require_mapped_expression(mapped, alias.expression, origin)?,
            name: alias.name,
            metadata: alias.metadata,
        }),
        ExpressionKind::MultiAlias(alias) => ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: require_mapped_expression(mapped, alias.expression, origin)?,
            names: alias.names,
            metadata: alias.metadata,
        }),
        ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
            expression: require_mapped_expression(mapped, between.expression, origin)?,
            low: require_mapped_expression(mapped, between.low, origin)?,
            high: require_mapped_expression(mapped, between.high, origin)?,
            negated: between.negated,
        }),
        ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values,
            negated,
        } => ExpressionKind::SubqueryRef {
            plan_id,
            kind,
            in_values: remap_mapped_exprs(in_values.as_slice(), mapped, origin)?,
            negated,
        },
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
            ExpressionKind::UnresolvedRegex { pattern, plan_id }
        }
        ExpressionKind::Placeholder { name } => ExpressionKind::Placeholder { name },
        ExpressionKind::ArgumentSlot(index) => ExpressionKind::ArgumentSlot(index),
        ExpressionKind::DefaultColumnValue => ExpressionKind::DefaultColumnValue,
        ExpressionKind::IdentifierClause { expression: child } => {
            ExpressionKind::IdentifierClause {
                expression: require_mapped_expression(mapped, child, origin)?,
            }
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            ExpressionKind::UnresolvedTemporal { kind, value }
        }
        ExpressionKind::SortOrder(order) => ExpressionKind::SortOrder(SortOrderExpr {
            expression: require_mapped_expression(mapped, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        }),
    };
    graph.add_expression(Expression::new(rebuilt, origin))
}

/// Clones a relation subgraph within `graph`, assigning fresh `SiteId`s to scans and calls so
/// repeated CTE / `WithRelations` references remain independent.
pub(crate) fn clone_relation_with_fresh_sites(
    graph: &mut PlanGraph,
    root: RelationId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut snapshot = graph.clone();
    snapshot.set_relation_root(root)?;
    let compacted = snapshot.compact()?;
    crate::analysis::source::import_plan_graph_fragment(graph, &compacted, origin)
}
