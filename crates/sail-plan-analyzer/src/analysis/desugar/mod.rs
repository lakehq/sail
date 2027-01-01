// SPDX-License-Identifier: Apache-2.0

mod aggregate;
mod command;
mod expression;
mod generator;
mod grouping;
mod helpers;
mod join;
mod partition;
mod pivot;
mod project;
mod recovery;
mod scope;
mod sort;
mod surface;
mod temporal;
mod wildcard;
mod window;

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Deferred, Hint, MonotonicId, Origin, PlanGraph, PlanIdScope, Relation, RelationExtension,
    RelationId, RelationKind, Sample, SchemaPivot, SeededRandom, SharedCteRef, SparkPartitionId,
    SymbolId, Tail, Values,
};
use sail_plan_core::rewrite::{
    RelationRewriter, require_mapped_relation, rewrite_relations,
    rewrite_relations_without_compact, set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::command::reachable_commands_with_expressions;
use crate::analysis::desugar::command::{
    collect_deferred_command_wrapper_relations, desugar_commands,
};
use crate::analysis::desugar::helpers::{
    contains_relation_id, intern_value_column_names, remap_inputs,
};
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, append_seeded_random_scope_columns, collect_plan_root_relations,
    fill_scope_types_from_schema, populate_values_scope_types, require_scope,
    scope_from_deferred_schema, scope_has_hidden_columns, stamp_default_column_origins,
    strip_hidden_columns_from_relation, update_shared_cte_scope_columns,
};
use crate::analysis::desugar::temporal::split_scan_qualifier;
use crate::analysis::helpers::relation_inputs_unchanged;

/// Desugars surface relations and expressions (`SubqueryAlias`, `Hint`, `PlanIdScope`,
/// `SurfaceOp`, `Wildcard`, `Regex`, `Alias`, `MultiAlias`, `Between`, `IsUnknown`, `HAVING`,
/// and generator/window/aggregate extractions) before resolution.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(Desugared),
    preserves(),
)]
pub struct DesugarPlan;

impl DesugarPlan {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let relation_count = graph.relations().len();
        let root_relations = collect_plan_root_relations(&graph);
        let outer_index_sentinel = graph.intern_symbol("__sail_outer_index")?;
        let unqualified_file_meta_sentinel = graph.intern_symbol("__sail_unqualified_file_meta")?;
        let command_ids = reachable_commands_with_expressions(&graph);
        let preserve_wrappers = collect_deferred_command_wrapper_relations(&graph);
        let has_plan_id_parent = collect_plan_id_scope_children(&graph);
        let is_leaf_or_alias = collect_leaf_or_alias_rels(&graph);
        let lateral_outer_relation = collect_lateral_outer_relations(&graph);
        let mut rewriter = DesugarPlanRelationRewriter {
            case_sensitive: graph.context().semantic.case_sensitive,
            group_by_aliases: graph.context().semantic.group_by_aliases,
            group_by_ordinal: graph.context().semantic.group_by_ordinal,
            order_by_ordinal: graph.context().semantic.order_by_ordinal,
            outer_index_sentinel,
            unqualified_file_meta_sentinel,
            root_relations,
            preserve_wrappers,
            has_plan_id_parent,
            is_leaf_or_alias,
            lateral_outer_relation,
            current_relation: None,
            scopes: vec![None; relation_count],
            mapped_relations: vec![None; relation_count],
            plan_id_scopes: Vec::new(),
        };
        if !command_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            desugar_commands(&mut graph, &rewriter, command_ids.as_slice())?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            graph.compact()
        } else {
            rewrite_relations(graph, &mut rewriter)
        }
    }
}

pub(crate) struct DesugarPlanRelationRewriter {
    pub(crate) case_sensitive: bool,
    pub(crate) group_by_aliases: bool,
    pub(crate) group_by_ordinal: bool,
    pub(crate) order_by_ordinal: bool,
    pub(crate) outer_index_sentinel: SymbolId,
    pub(crate) unqualified_file_meta_sentinel: SymbolId,
    pub(crate) root_relations: Vec<RelationId>,
    pub(crate) preserve_wrappers: Vec<bool>,
    pub(crate) has_plan_id_parent: Vec<bool>,
    pub(crate) is_leaf_or_alias: Vec<bool>,
    pub(crate) lateral_outer_relation: Vec<Option<RelationId>>,
    pub(crate) current_relation: Option<RelationId>,
    pub(crate) scopes: Vec<Option<ScopeInfo>>,
    pub(crate) mapped_relations: Vec<Option<RelationId>>,
    pub(crate) plan_id_scopes: Vec<(i64, ScopeInfo)>,
}

fn collect_lateral_outer_relations(graph: &PlanGraph) -> Vec<Option<RelationId>> {
    let relations = graph.relations();
    let mut outer = vec![None; relations.len()];
    let mut i = 0usize;
    while i < relations.len() {
        if let RelationKind::LateralJoin(join) = &relations[i].kind {
            let mut stack = vec![join.right];
            let mut visited = vec![false; relations.len()];
            while let Some(rel_id) = stack.pop() {
                let idx = rel_id.0 as usize;
                if idx >= visited.len() || visited[idx] {
                    continue;
                }
                visited[idx] = true;
                outer[idx] = Some(join.left);
                if let Some(rel) = graph.relation(rel_id) {
                    if let RelationKind::LateralJoin(inner) = &rel.kind {
                        stack.push(inner.left);
                    } else {
                        rel.kind.push_inputs(&mut stack);
                    }
                }
            }
        }
        i += 1;
    }
    outer
}

fn collect_leaf_or_alias_rels(graph: &PlanGraph) -> Vec<bool> {
    let relations = graph.relations();
    let mut marked = vec![false; relations.len()];
    let mut i = 0usize;
    while i < relations.len() {
        let mut cur = RelationId(i as u32);
        let mut steps = 0usize;
        let mut is_leaf = false;
        while steps < relations.len() {
            steps += 1;
            let Some(rel) = graph.relation(cur) else {
                break;
            };
            match &rel.kind {
                RelationKind::Scan(_) => {
                    is_leaf = true;
                    break;
                }
                RelationKind::SubqueryAlias(a) => cur = a.input,
                RelationKind::PlanIdScope(p) => cur = p.input,
                RelationKind::Hint(h) => cur = h.input,
                _ => break,
            }
        }
        marked[i] = is_leaf;
        i += 1;
    }
    marked
}

#[expect(clippy::collapsible_if)]
fn collect_plan_id_scope_children(graph: &PlanGraph) -> Vec<bool> {
    let relations = graph.relations();
    let mut marked = vec![false; relations.len()];
    let mut i = 0usize;
    while i < relations.len() {
        let child_opt = match &relations[i].kind {
            RelationKind::PlanIdScope(scope) => Some(scope.input.0 as usize),
            _ => None,
        };
        if let Some(child_idx) = child_opt {
            if child_idx < marked.len() {
                marked[child_idx] = true;
            }
        }
        i += 1;
    }
    marked
}

impl RelationRewriter for DesugarPlanRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        self.current_relation = Some(id);
        let rewritten = self.rewrite_relation(graph, id, relation, mapped)?;
        self.current_relation = None;
        let index = id.0 as usize;
        if let Some(Some(scope)) = self.scopes.get_mut(index) {
            stamp_default_column_origins(scope, id);
        }
        let final_relation = self.maybe_strip_root_hidden_columns(graph, id, rewritten, origin)?;
        if index < self.mapped_relations.len() {
            self.mapped_relations[index] = Some(final_relation);
        }
        Ok(final_relation)
    }
}

impl DesugarPlanRelationRewriter {
    fn maybe_strip_root_hidden_columns(
        &mut self,
        graph: &mut PlanGraph,
        original_id: RelationId,
        rewritten: RelationId,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        if !contains_relation_id(self.root_relations.as_slice(), original_id) {
            return Ok(rewritten);
        }
        let index = original_id.0 as usize;
        let Some(scope) = self.scopes.get(index).and_then(|s| s.clone()) else {
            return Ok(rewritten);
        };
        if !scope_has_hidden_columns(&scope) {
            return Ok(rewritten);
        }
        let (stripped, visible_scope) =
            strip_hidden_columns_from_relation(graph, rewritten, scope, origin)?;
        self.scopes[index] = Some(visible_scope);
        Ok(stripped)
    }

    fn can_reuse_desugared_relation(relation: &Relation, mapped: &[Option<RelationId>]) -> bool {
        let is_wrapper_or_scan = matches!(
            relation.kind,
            RelationKind::SubqueryAlias(_)
                | RelationKind::PlanIdScope(_)
                | RelationKind::Hint(_)
                | RelationKind::Scan(_)
        );
        !is_wrapper_or_scan
            && relation.schema.is_ready()
            && relation_inputs_unchanged(&relation.kind, mapped)
    }

    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let index = id.0 as usize;
        let origin = relation.origin;
        if Self::can_reuse_desugared_relation(&relation, mapped) {
            self.scopes[index] = Some(scope_from_deferred_schema(graph, &relation.schema));
            return Ok(id);
        }
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource { origin });
                };
                let (identifier, fields) = {
                    let source = graph.require_source(source_id, origin)?;
                    let fields = match &relation.schema {
                        Deferred::Ready(relation_schema) => relation_schema.to_schema().fields,
                        Deferred::Pending(_) => source.schema.fields.clone(),
                    };
                    (source.key.identifier, fields)
                };
                let qualifier = split_scan_qualifier(graph, identifier, origin)?;
                let scope = ScopeInfo::from_fields(graph, fields.as_slice(), qualifier);
                self.scopes[index] = Some(scope);
                Ok(id)
            }
            RelationKind::Empty(_) => {
                self.scopes[index] = Some(ScopeInfo::empty());
                Ok(id)
            }
            RelationKind::Range(_) => {
                let id_symbol = graph.intern_symbol("id")?;
                self.scopes[index] = Some(ScopeInfo::from_names(&[id_symbol]));
                Ok(id)
            }
            RelationKind::LocalRelation(_) | RelationKind::FragmentInput(_) => {
                let scope = scope_from_deferred_schema(graph, &relation.schema);
                self.scopes[index] = Some(scope);
                Ok(id)
            }
            RelationKind::Extension(ext) => {
                let scope = scope_from_deferred_schema(graph, &relation.schema);
                self.scopes[index] = Some(scope);
                let inputs = remap_inputs(mapped, ext.inputs.as_slice(), origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Extension(RelationExtension {
                        site: ext.site,
                        kind: ext.kind,
                        payload_id: ext.payload_id,
                        inputs,
                        effect: ext.effect,
                        volatile: ext.volatile,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::SharedCteRef(cte) => {
                let mapped_body = require_mapped_relation(mapped, cte.body, origin)?;
                let body_scope = require_scope(self.scopes.as_slice(), cte.body, origin)?;
                let (mapped_body, mut body_scope) =
                    strip_hidden_columns_from_relation(graph, mapped_body, body_scope, origin)?;
                update_shared_cte_scope_columns(id, cte.renewed, &mut body_scope);
                self.scopes[index] = Some(body_scope);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SharedCteRef(SharedCteRef {
                        id: cte.id,
                        name: cte.name,
                        body: mapped_body,
                        renewed: cte.renewed,
                        nested: cte.nested,
                        from_view: cte.from_view,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Values(values) => {
                let empty_scope = ScopeInfo::empty();
                let rows = self.desugar_value_rows(graph, values.rows.as_slice(), &empty_scope)?;
                let column_count = if rows.is_empty() { 0 } else { rows[0].len() };
                let names = intern_value_column_names(graph, column_count)?;
                let mut scope = ScopeInfo::from_names(names.as_slice());
                populate_values_scope_types(
                    graph,
                    rows.as_slice(),
                    &mut scope,
                    &empty_scope,
                    self.case_sensitive,
                )?;
                self.scopes[index] = Some(scope);
                graph.add_relation_detached(Relation::new(
                    RelationKind::Values(Values { rows }),
                    origin,
                ))
            }
            RelationKind::SubqueryAlias(alias) => {
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                let (rewritten, scope) =
                    self.desugar_subquery_alias(graph, alias, mapped, keep_wrapper, origin)?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::PlanIdScope(plan_scope) => {
                let mapped_input = require_mapped_relation(mapped, plan_scope.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), plan_scope.input, origin)?;
                let scoped = input_scope.with_plan_id(plan_scope.plan_id);
                self.plan_id_scopes
                    .push((plan_scope.plan_id, scoped.clone()));
                self.scopes[index] = Some(scoped.with_transparent_parent(plan_scope.input));
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                if keep_wrapper {
                    graph.add_relation_detached(Relation::new(
                        RelationKind::PlanIdScope(PlanIdScope {
                            input: mapped_input,
                            plan_id: plan_scope.plan_id,
                        }),
                        origin,
                    ))
                } else {
                    Ok(mapped_input)
                }
            }
            RelationKind::Hint(hint) => {
                let mapped_input = require_mapped_relation(mapped, hint.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), hint.input, origin)?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(hint.input));
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                if keep_wrapper {
                    graph.add_relation_detached(Relation::new(
                        RelationKind::Hint(Hint {
                            input: mapped_input,
                            name: hint.name,
                            parameters: hint.parameters,
                        }),
                        origin,
                    ))
                } else {
                    Ok(mapped_input)
                }
            }
            RelationKind::Filter(filter) => {
                let (rewritten, output_scope) =
                    self.desugar_filter(graph, filter, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), project.input, origin)?;
                let (rewritten, mut output_scope, has_global_agg) = self.desugar_project(
                    graph,
                    mapped_input,
                    project.items.as_slice(),
                    &input_scope,
                    origin,
                )?;
                if let Deferred::Ready(ref relation_schema) = relation.schema {
                    fill_scope_types_from_schema(&mut output_scope, relation_schema);
                }
                let final_scope = if has_global_agg {
                    output_scope
                } else {
                    output_scope.with_transparent_parent(project.input)
                };
                self.scopes[index] = Some(final_scope);
                Ok(rewritten)
            }
            RelationKind::Join(join) => {
                let (rewritten, output_scope) =
                    self.desugar_join(graph, id, join, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::LateralJoin(join) => {
                let (rewritten, output_scope) =
                    self.desugar_lateral_join(graph, id, join, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Aggregate(aggregate) => {
                let (rewritten, output_scope) =
                    self.desugar_aggregate(graph, aggregate, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Window(window) => {
                let (rewritten, output_scope) =
                    self.desugar_window_relation(graph, window, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Sort(sort) => {
                let (rewritten, output_scope) = self.desugar_sort(graph, sort, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Limit(limit) => {
                let (rewritten, output_scope) = self.desugar_limit(graph, limit, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Distinct(distinct) => {
                let is_dataframe = (id.0 as usize) < self.has_plan_id_parent.len()
                    && self.has_plan_id_parent[id.0 as usize];
                let (rewritten, output_scope) =
                    self.desugar_distinct(graph, distinct, mapped, is_dataframe, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::SetOperation(operation) => {
                let (rewritten, output_scope) =
                    self.desugar_set_operation(graph, operation, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Generate(generate) => {
                let (rewritten, output_scope) =
                    self.desugar_generate(graph, generate, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Repartition(repartition) => {
                let (rewritten, output_scope) =
                    self.desugar_repartition(graph, repartition, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Sample(sample) => {
                let input = require_mapped_relation(mapped, sample.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), sample.input, origin)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Sample(Sample {
                        input,
                        lower_bound_bits: sample.lower_bound_bits,
                        upper_bound_bits: sample.upper_bound_bits,
                        with_replacement: sample.with_replacement,
                        seed: sample.seed,
                        deterministic_order: sample.deterministic_order,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(sample.input));
                Ok(rewritten)
            }
            RelationKind::Tail(tail) => {
                let input = require_mapped_relation(mapped, tail.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), tail.input, origin)?;
                let limit = self.desugar_expression(graph, tail.limit, &input_scope)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Tail(Tail {
                        input,
                        limit,
                        resolved_limit: tail.resolved_limit,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(tail.input));
                Ok(rewritten)
            }
            RelationKind::MonotonicId(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                input_scope
                    .columns
                    .push(ScopedColumn::plain(node.column_name));
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::MonotonicId(MonotonicId {
                        input,
                        column_name: node.column_name,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SparkPartitionId(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                input_scope
                    .columns
                    .push(ScopedColumn::plain(node.column_name));
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SparkPartitionId(SparkPartitionId {
                        input,
                        column_name: node.column_name,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SeededRandom(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                append_seeded_random_scope_columns(&mut input_scope, node.columns.as_slice());
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SeededRandom(SeededRandom {
                        input,
                        columns: node.columns,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SchemaPivot(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let scope = ScopeInfo::from_names(node.names.as_slice());
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SchemaPivot(SchemaPivot {
                        input,
                        names: node.names,
                        values: node.values,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::SurfaceOp(operation) => {
                let (rewritten, scope) =
                    self.desugar_surface_op(graph, id, operation, mapped, origin)?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
            | RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::PartitionedTopK(_)
            | RelationKind::LocalLimit(_)
            | RelationKind::Buffer(_)
            | RelationKind::Cooperative(_)
            | RelationKind::OutputRequirement(_) => Err(PlanError::ConstraintViolation { origin }),
        }
    }
}
