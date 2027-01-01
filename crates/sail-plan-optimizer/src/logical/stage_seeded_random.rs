// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, BinaryOperator, CaseExpression, CastExpression, ColumnReference,
    Deferred, Expression, ExpressionComparePolicy, ExpressionId, ExpressionKind,
    ExpressionProperties, Field, Filter, FunctionCall, FunctionKind, Generate, GetStructField,
    GroupingSetExpression, InListExpression, LikeExpression, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind, SeededRandom,
    SeededRandomColumn, SelectItem, Sort, SortOrderExpression, UnaryOperator, WindowExpression,
    WindowItem, WindowRelation, WindowSpec, expressions_equal,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, require_mapped_relation, rewrite_relations,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{all_attrs_in_schema, remap_relation_children};

/// Stages reproducible seeded random calls (`rand`, `random`, `randn`, `uuid`, `shuffle`) into
/// explicit `RelationKind::SeededRandom` operators placed below `Project`, `Filter`, `Sort`,
/// `Repartition`, `Aggregate`, `Window`, and `Generate`.
///
/// Running before subquery rewrite and distribution enforcement preserves input partitioning for
/// partition-seeded random evaluation and lets `OptimizeProjections` prune unused seeded columns.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(Decorrelated, EffectsPlanned, DomainsConsistent),
)]
pub struct StageSeededRandom;

impl StageSeededRandom {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let mut rewriter = StageSeededRandomRewriter { changed: false };
        let graph = rewrite_relations(graph, &mut rewriter)?;
        Ok((graph, rewriter.changed))
    }
}

impl TrackedRule for StageSeededRandom {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct StageSeededRandomRewriter {
    changed: bool,
}

fn split_filter_subquery_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
) -> (Vec<ExpressionId>, Vec<ExpressionId>, bool) {
    let mut subq_conjuncts = Vec::new();
    let mut other_conjuncts = Vec::new();
    let mut other_has_seeded = false;
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        if expr_contains_predicate_or_correlated_subquery(graph, c) {
            subq_conjuncts.push(c);
        } else {
            if contains_reproducible_seeded_random(graph, c) {
                other_has_seeded = true;
            }
            other_conjuncts.push(c);
        }
        i += 1;
    }
    (subq_conjuncts, other_conjuncts, other_has_seeded)
}

fn append_attrs_from(dest: &mut Vec<Attribute>, src: &[Attribute], start: usize) {
    let mut k = start;
    while k < src.len() {
        dest.push(src[k].clone());
        k += 1;
    }
}

fn build_orig_schema_projection_items(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut proj_items = Vec::with_capacity(attrs.len());
    let mut k = 0usize;
    while k < attrs.len() {
        let attr = &attrs[k];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        proj_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        k += 1;
    }
    Ok(proj_items)
}

impl StageSeededRandomRewriter {
    fn rewrite_project_items(
        builder: &mut SeededStageBuilder,
        graph: &mut PlanGraph,
        items: &[SelectItem],
    ) -> PlanResult<Vec<SelectItem>> {
        let mut new_items = Vec::with_capacity(items.len());
        let mut i = 0usize;
        while i < items.len() {
            match &items[i] {
                SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                } => {
                    let rewritten = builder.rewrite_expression_scope(graph, *expression)?;
                    new_items.push(SelectItem::Expression {
                        expression: rewritten,
                        alias: *alias,
                        metadata: metadata.clone(),
                    });
                }
                other => new_items.push(other.clone()),
            }
            i += 1;
        }
        Ok(new_items)
    }

    fn rewrite_sort_order_calls(
        builder: &mut SeededStageBuilder,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpression],
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut new_order = Vec::with_capacity(orders.len());
        let mut i = 0usize;
        while i < orders.len() {
            let ord = orders[i];
            let rewritten = builder.rewrite_call_scope(graph, ord.expression)?;
            new_order.push(SortOrderExpression {
                expression: rewritten,
                ..ord
            });
            i += 1;
        }
        Ok(new_order)
    }

    fn rewrite_expr_calls(
        builder: &mut SeededStageBuilder,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        let mut i = 0usize;
        while i < exprs.len() {
            out.push(builder.rewrite_call_scope(graph, exprs[i])?);
            i += 1;
        }
        Ok(out)
    }

    fn rewrite_window_item_calls(
        builder: &mut SeededStageBuilder,
        graph: &mut PlanGraph,
        items: &[WindowItem],
    ) -> PlanResult<Vec<WindowItem>> {
        let mut new_items = Vec::with_capacity(items.len());
        let mut i = 0usize;
        while i < items.len() {
            let rewritten = builder.rewrite_call_scope(graph, items[i].expression)?;
            new_items.push(WindowItem {
                expression: rewritten,
                alias: items[i].alias,
            });
            i += 1;
        }
        Ok(new_items)
    }
}

impl RelationRewriter for StageSeededRandomRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Filter(filter) => {
                let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let relation_schema = relation.schema;

                let mut conjuncts = Vec::new();
                split_and_conjuncts(graph, filter.predicate, &mut conjuncts);
                let (subq_conjuncts, other_conjuncts, other_has_seeded) =
                    split_filter_subquery_conjuncts(graph, conjuncts.as_slice());
                if !subq_conjuncts.is_empty() && !other_conjuncts.is_empty() && other_has_seeded {
                    let lower_filter = stage_filter_conjuncts_in_order(
                        graph,
                        mapped_input,
                        &child_schema,
                        other_conjuncts.as_slice(),
                        origin,
                        &mut self.changed,
                    )?;
                    let upper_pred = combine_and_conjuncts(graph, &subq_conjuncts, origin)?;
                    self.changed = true;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: lower_filter,
                            predicate: upper_pred,
                        }),
                        schema: relation_schema,
                        origin,
                    });
                }

                if other_has_seeded && other_conjuncts.len() > 1 && subq_conjuncts.is_empty() {
                    return stage_filter_conjuncts_in_order(
                        graph,
                        mapped_input,
                        &child_schema,
                        other_conjuncts.as_slice(),
                        origin,
                        &mut self.changed,
                    );
                }

                let (new_input, new_pred) = stage_filter_predicate(
                    graph,
                    mapped_input,
                    &child_schema,
                    filter.predicate,
                    origin,
                    &mut self.changed,
                )?;
                if new_input != mapped_input {
                    let staged_schema = graph.require_relation_schema(new_input, origin)?.clone();
                    let filtered = graph.add_relation_detached(Relation {
                        kind: RelationKind::Filter(Filter {
                            input: new_input,
                            predicate: new_pred,
                        }),
                        schema: Deferred::Ready(staged_schema),
                        origin,
                    })?;
                    return wrap_drop_staged_columns(
                        graph,
                        filtered,
                        &child_schema,
                        relation_schema,
                        origin,
                    );
                }
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: mapped_input,
                        predicate: new_pred,
                    }),
                    schema: relation_schema,
                    origin,
                })
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                if is_correlated_aggregate_input(graph, mapped_input) {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: mapped_input,
                            items: project.items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let mut builder = SeededStageBuilder::new(child_schema);
                let new_items =
                    Self::rewrite_project_items(&mut builder, graph, project.items.as_slice())?;
                let new_input = builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Project(Project {
                        input: new_input,
                        items: new_items,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Sort(sort) => {
                let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut builder = SeededStageBuilder::new(child_schema.clone());
                let new_order =
                    Self::rewrite_sort_order_calls(&mut builder, graph, sort.order.as_slice())?;
                if !builder.has_staged() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Sort(Sort {
                            input: mapped_input,
                            order: sort.order,
                            is_global: sort.is_global,
                            fetch: sort.fetch,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let staged_input =
                    builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                let staged_schema = graph.require_relation_schema(staged_input, origin)?.clone();
                let sorted = graph.add_relation_detached(Relation {
                    kind: RelationKind::Sort(Sort {
                        input: staged_input,
                        order: new_order,
                        is_global: sort.is_global,
                        fetch: sort.fetch,
                    }),
                    schema: Deferred::Ready(staged_schema),
                    origin,
                })?;
                wrap_drop_staged_columns(graph, sorted, &child_schema, relation.schema, origin)
            }
            RelationKind::Repartition(rep) => {
                let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut builder = SeededStageBuilder::new(child_schema.clone());
                let new_kind = match rep.kind {
                    RepartitionKind::Hash(exprs) => {
                        let out = Self::rewrite_expr_calls(&mut builder, graph, exprs.as_slice())?;
                        RepartitionKind::Hash(out)
                    }
                    RepartitionKind::Range { order } => {
                        let out =
                            Self::rewrite_sort_order_calls(&mut builder, graph, order.as_slice())?;
                        RepartitionKind::Range { order: out }
                    }
                    other => other,
                };
                if !builder.has_staged() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Repartition(Repartition {
                            input: mapped_input,
                            kind: new_kind,
                            num_partitions: rep.num_partitions,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let staged_input =
                    builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                let staged_schema = graph.require_relation_schema(staged_input, origin)?.clone();
                let repartitioned = graph.add_relation_detached(Relation {
                    kind: RelationKind::Repartition(Repartition {
                        input: staged_input,
                        kind: new_kind,
                        num_partitions: rep.num_partitions,
                    }),
                    schema: Deferred::Ready(staged_schema),
                    origin,
                })?;
                wrap_drop_staged_columns(
                    graph,
                    repartitioned,
                    &child_schema,
                    relation.schema,
                    origin,
                )
            }
            RelationKind::Aggregate(agg) => {
                let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut builder = SeededStageBuilder::new(child_schema);
                let new_grouping =
                    Self::rewrite_expr_calls(&mut builder, graph, agg.grouping.as_slice())?;
                let new_aggs =
                    Self::rewrite_expr_calls(&mut builder, graph, agg.aggregates.as_slice())?;
                let new_input = builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Aggregate(Aggregate {
                        input: new_input,
                        grouping: new_grouping,
                        aggregates: new_aggs,
                        having: agg.having,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        aggregate_aliases: agg.aggregate_aliases,
                        mode: agg.mode,
                        limit: agg.limit,
                        slot_mapping: agg.slot_mapping,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Window(win) => {
                let mapped_input = require_mapped_relation(mapped, win.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut builder = SeededStageBuilder::new(child_schema);
                let new_items =
                    Self::rewrite_window_item_calls(&mut builder, graph, win.items.as_slice())?;
                if !builder.has_staged() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Window(WindowRelation {
                            input: mapped_input,
                            items: win.items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let staged_input =
                    builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                let staged_schema = graph.require_relation_schema(staged_input, origin)?.clone();
                let win_out_schema =
                    build_window_out_schema(&relation.schema, &staged_schema, win.items.len());
                let windowed = graph.add_relation_detached(Relation {
                    kind: RelationKind::Window(WindowRelation {
                        input: staged_input,
                        items: new_items,
                    }),
                    schema: win_out_schema,
                    origin,
                })?;
                if let Deferred::Ready(orig_schema) = &relation.schema {
                    let proj_items = build_orig_schema_projection_items(
                        graph,
                        orig_schema.attributes.as_slice(),
                        origin,
                    )?;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: windowed,
                            items: proj_items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                Ok(windowed)
            }
            RelationKind::Generate(gen_rel) => {
                let mapped_input = require_mapped_relation(mapped, gen_rel.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                let mut builder = SeededStageBuilder::new(child_schema.clone());
                let new_gen = builder.rewrite_call_scope(graph, gen_rel.generator)?;
                if !builder.has_staged() {
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Generate(Generate {
                            input: mapped_input,
                            generator: gen_rel.generator,
                            outer: gen_rel.outer,
                            qualifier: gen_rel.qualifier,
                            column_names: gen_rel.column_names,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                let staged_input =
                    builder.finish(graph, mapped_input, origin, &mut self.changed)?;
                let staged_schema = graph.require_relation_schema(staged_input, origin)?.clone();
                let gen_out_schema = build_generate_out_schema(
                    &relation.schema,
                    &staged_schema,
                    child_schema.attributes.len(),
                );
                let generated = graph.add_relation_detached(Relation {
                    kind: RelationKind::Generate(Generate {
                        input: staged_input,
                        generator: new_gen,
                        outer: gen_rel.outer,
                        qualifier: gen_rel.qualifier,
                        column_names: gen_rel.column_names,
                    }),
                    schema: gen_out_schema,
                    origin,
                })?;
                if let Deferred::Ready(orig_schema) = &relation.schema {
                    let proj_items = build_orig_schema_projection_items(
                        graph,
                        orig_schema.attributes.as_slice(),
                        origin,
                    )?;
                    return graph.add_relation_detached(Relation {
                        kind: RelationKind::Project(Project {
                            input: generated,
                            items: proj_items,
                        }),
                        schema: relation.schema,
                        origin,
                    });
                }
                Ok(generated)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

fn wrap_drop_staged_columns(
    graph: &mut PlanGraph,
    child: RelationId,
    orig_input_schema: &RelationSchema,
    out_schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(orig_input_schema.attributes.len());
    let mut i = 0usize;
    while i < orig_input_schema.attributes.len() {
        let attr = &orig_input_schema.attributes[i];
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        i += 1;
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project {
            input: child,
            items,
        }),
        schema: out_schema,
        origin,
    })
}

fn stage_filter_conjuncts_in_order(
    graph: &mut PlanGraph,
    mut current: RelationId,
    child_schema: &RelationSchema,
    conjuncts: &[ExpressionId],
    origin: Origin,
    changed: &mut bool,
) -> PlanResult<RelationId> {
    let mut pending_plain: Vec<ExpressionId> = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        if contains_reproducible_seeded_random(graph, c) {
            if !pending_plain.is_empty() {
                let plain_pred = combine_and_conjuncts(graph, pending_plain.as_slice(), origin)?;
                current = graph.add_relation_detached(Relation {
                    kind: RelationKind::Filter(Filter {
                        input: current,
                        predicate: plain_pred,
                    }),
                    schema: Deferred::Ready(child_schema.clone()),
                    origin,
                })?;
                pending_plain.clear();
                *changed = true;
            }
            let (staged_input, staged_pred) =
                stage_filter_predicate(graph, current, child_schema, c, origin, changed)?;
            let staged_schema = graph.require_relation_schema(staged_input, origin)?.clone();
            let filtered = graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: staged_input,
                    predicate: staged_pred,
                }),
                schema: Deferred::Ready(staged_schema),
                origin,
            })?;
            current = if staged_input != current {
                wrap_drop_staged_columns(
                    graph,
                    filtered,
                    child_schema,
                    Deferred::Ready(child_schema.clone()),
                    origin,
                )?
            } else {
                filtered
            };
        } else {
            pending_plain.push(c);
        }
        i += 1;
    }
    if !pending_plain.is_empty() {
        let plain_pred = combine_and_conjuncts(graph, pending_plain.as_slice(), origin)?;
        current = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: current,
                predicate: plain_pred,
            }),
            schema: Deferred::Ready(child_schema.clone()),
            origin,
        })?;
    }
    Ok(current)
}

fn stage_filter_predicate(
    graph: &mut PlanGraph,
    input: RelationId,
    child_schema: &RelationSchema,
    predicate: ExpressionId,
    origin: Origin,
    changed: &mut bool,
) -> PlanResult<(RelationId, ExpressionId)> {
    if is_correlated_aggregate_input(graph, input) {
        return Ok((input, predicate));
    }
    let mut builder = SeededStageBuilder::new(child_schema.clone());
    let rewritten = builder.rewrite_expression_scope(graph, predicate)?;
    if !builder.has_staged() {
        return Ok((input, predicate));
    }
    let staged_input = builder.finish(graph, input, origin, changed)?;
    Ok((staged_input, rewritten))
}

struct SeededStageBuilder {
    child_schema: RelationSchema,
    columns: Vec<SeededRandomColumn>,
    attrs: Vec<Attribute>,
    reusable: Vec<bool>,
}

impl SeededStageBuilder {
    fn new(child_schema: RelationSchema) -> Self {
        Self {
            child_schema,
            columns: Vec::new(),
            attrs: Vec::new(),
            reusable: Vec::new(),
        }
    }

    fn has_staged(&self) -> bool {
        !self.columns.is_empty()
    }

    fn finish(
        self,
        graph: &mut PlanGraph,
        input: RelationId,
        origin: Origin,
        changed: &mut bool,
    ) -> PlanResult<RelationId> {
        if self.columns.is_empty() {
            return Ok(input);
        }
        *changed = true;
        let mut schema = self.child_schema;
        let mut i = 0usize;
        while i < self.attrs.len() {
            schema.attributes.push(self.attrs[i].clone());
            i += 1;
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::SeededRandom(SeededRandom {
                input,
                columns: self.columns,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn find_reusable_column(&self, graph: &PlanGraph, expr_id: ExpressionId) -> Option<usize> {
        let mut i = 0usize;
        while i < self.columns.len() {
            if self.reusable[i]
                && expressions_equal(
                    graph,
                    self.columns[i].expression,
                    expr_id,
                    ExpressionComparePolicy::BoundStructure,
                )
            {
                return Some(i);
            }
            i += 1;
        }
        None
    }

    fn materialize(
        &mut self,
        graph: &mut PlanGraph,
        expr_id: ExpressionId,
    ) -> PlanResult<ExpressionId> {
        let can_reuse = !contains_non_seeded_volatile(graph, expr_id);
        if can_reuse && let Some(idx) = self.find_reusable_column(graph, expr_id) {
            let attr = self.attrs[idx].clone();
            let origin = expr_origin_or_none(graph, expr_id);
            return graph.add_expression(Expression {
                kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
                field: Deferred::Ready(attr.field),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            });
        }
        let Some(expr) = graph.expression(expr_id) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let origin = expr.origin;
        let field = match &expr.field {
            Deferred::Ready(f) => f.clone(),
            Deferred::Pending(()) => return Ok(expr_id),
        };
        let col_sym = graph.intern_symbol("__sail_seeded_rand")?;
        let staged_field = Field {
            name: col_sym,
            data_type: field.data_type,
            nullable: field.nullable,
            metadata: field.metadata.clone(),
        };
        let attr_id = graph.allocate_attribute_id()?;
        let attr = Attribute {
            id: attr_id,
            field: staged_field,
        };
        self.columns.push(SeededRandomColumn {
            name: col_sym,
            expression: expr_id,
        });
        self.attrs.push(attr);
        self.reusable.push(can_reuse);
        graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
            field: Deferred::Ready(field),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    }

    fn rewrite_expression_scope(
        &mut self,
        graph: &mut PlanGraph,
        root_id: ExpressionId,
    ) -> PlanResult<ExpressionId> {
        self.run_seeded_rewrite(graph, SeededRewriteTask::VisitExpr(root_id), root_id)
    }

    fn rewrite_call_scope(
        &mut self,
        graph: &mut PlanGraph,
        root_id: ExpressionId,
    ) -> PlanResult<ExpressionId> {
        self.run_seeded_rewrite(graph, SeededRewriteTask::VisitCall(root_id), root_id)
    }

    fn run_seeded_rewrite(
        &mut self,
        graph: &mut PlanGraph,
        initial: SeededRewriteTask,
        fallback: ExpressionId,
    ) -> PlanResult<ExpressionId> {
        let mut tasks = vec![initial];
        let mut results: Vec<ExpressionId> = Vec::new();
        while let Some(task) = tasks.pop() {
            self.step_seeded_rewrite_task(graph, task, &mut tasks, &mut results)?;
        }
        match results.pop() {
            Some(id) => Ok(id),
            None => Ok(fallback),
        }
    }

    fn step_seeded_rewrite_task(
        &mut self,
        graph: &mut PlanGraph,
        task: SeededRewriteTask,
        tasks: &mut Vec<SeededRewriteTask>,
        results: &mut Vec<ExpressionId>,
    ) -> PlanResult<()> {
        match task {
            SeededRewriteTask::VisitExpr(expr_id) => {
                self.visit_expr_scope_task(graph, expr_id, tasks, results)
            }
            SeededRewriteTask::VisitCall(expr_id) => {
                self.visit_call_scope_task(graph, expr_id, tasks, results)
            }
            SeededRewriteTask::RebuildBinary {
                orig_id,
                operator,
                orig_left,
                orig_right,
                rewrite_right,
                meta,
            } => rebuild_binary_task(
                graph,
                orig_id,
                operator,
                orig_left,
                orig_right,
                rewrite_right,
                meta,
                results,
            ),
            SeededRewriteTask::RebuildUnary {
                orig_id,
                operator,
                orig_child,
                meta,
            } => rebuild_unary_task(graph, orig_id, operator, orig_child, meta, results),
            SeededRewriteTask::RebuildCast {
                orig_id,
                cast,
                meta,
            } => rebuild_cast_task(graph, orig_id, cast, meta, results),
            SeededRewriteTask::RebuildCaseExpr {
                orig_id,
                case_expr,
                replace_operand,
                meta,
            } => rebuild_case_expr_task(graph, orig_id, case_expr, replace_operand, meta, results),
            SeededRewriteTask::RebuildCaseCall {
                orig_id,
                case_expr,
                meta,
            } => rebuild_case_call_task(graph, orig_id, case_expr, meta, results),
            SeededRewriteTask::RebuildCallExpr {
                orig_id,
                call,
                prefix_len,
                meta,
            } => rebuild_call_expr_task(graph, orig_id, call, prefix_len, meta, results),
            SeededRewriteTask::RebuildCallCall {
                orig_id,
                call,
                meta,
            } => rebuild_call_call_task(graph, orig_id, call, meta, results),
            SeededRewriteTask::RebuildWindow { orig_id, win, meta } => {
                rebuild_window_task(graph, orig_id, win, meta, results)
            }
            SeededRewriteTask::RebuildInList {
                orig_id,
                in_list,
                meta,
            } => rebuild_in_list_task(graph, orig_id, in_list, meta, results),
            SeededRewriteTask::RebuildLike {
                orig_id,
                like,
                meta,
            } => rebuild_like_task(graph, orig_id, like, meta, results),
            SeededRewriteTask::RebuildGetStructField { orig_id, get, meta } => {
                rebuild_get_struct_field_task(graph, orig_id, get, meta, results)
            }
            SeededRewriteTask::RebuildGroupingSet { orig_id, gs, meta } => {
                rebuild_grouping_set_task(graph, orig_id, gs, meta, results)
            }
        }
    }

    fn visit_expr_scope_task(
        &mut self,
        graph: &mut PlanGraph,
        expr_id: ExpressionId,
        tasks: &mut Vec<SeededRewriteTask>,
        results: &mut Vec<ExpressionId>,
    ) -> PlanResult<()> {
        if !contains_reproducible_seeded_random(graph, expr_id) {
            results.push(expr_id);
            return Ok(());
        }
        let refs = collect_referenced_attributes(graph, expr_id)?;
        if !all_attrs_in_schema(refs.as_slice(), &self.child_schema) {
            results.push(expr_id);
            return Ok(());
        }
        if can_evaluate_in_seeded_random(graph, expr_id) {
            let mat = self.materialize(graph, expr_id)?;
            results.push(mat);
            return Ok(());
        }
        let Some(expr) = graph.expression(expr_id).cloned() else {
            results.push(expr_id);
            return Ok(());
        };
        let meta = ExprMeta {
            field: expr.field,
            properties: expr.properties,
            origin: expr.origin,
        };
        enqueue_expr_scope_children(graph, expr_id, expr.kind, meta, tasks, results);
        Ok(())
    }

    fn visit_call_scope_task(
        &mut self,
        graph: &mut PlanGraph,
        expr_id: ExpressionId,
        tasks: &mut Vec<SeededRewriteTask>,
        results: &mut Vec<ExpressionId>,
    ) -> PlanResult<()> {
        if !contains_reproducible_seeded_random(graph, expr_id) {
            results.push(expr_id);
            return Ok(());
        }
        if is_reproducible_seeded_random_call(graph, expr_id)
            && can_evaluate_in_seeded_random(graph, expr_id)
        {
            let refs = collect_referenced_attributes(graph, expr_id)?;
            if all_attrs_in_schema(refs.as_slice(), &self.child_schema) {
                let mat = self.materialize(graph, expr_id)?;
                results.push(mat);
                return Ok(());
            }
            results.push(expr_id);
            return Ok(());
        }
        let Some(expr) = graph.expression(expr_id).cloned() else {
            results.push(expr_id);
            return Ok(());
        };
        let meta = ExprMeta {
            field: expr.field,
            properties: expr.properties,
            origin: expr.origin,
        };
        enqueue_call_scope_children(expr_id, expr.kind, meta, tasks, results);
        Ok(())
    }
}

struct ExprMeta {
    field: Deferred<Field>,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
}

enum SeededRewriteTask {
    VisitExpr(ExpressionId),
    VisitCall(ExpressionId),
    RebuildBinary {
        orig_id: ExpressionId,
        operator: BinaryOperator,
        orig_left: ExpressionId,
        orig_right: ExpressionId,
        rewrite_right: bool,
        meta: ExprMeta,
    },
    RebuildUnary {
        orig_id: ExpressionId,
        operator: UnaryOperator,
        orig_child: ExpressionId,
        meta: ExprMeta,
    },
    RebuildCast {
        orig_id: ExpressionId,
        cast: CastExpression,
        meta: ExprMeta,
    },
    RebuildCaseExpr {
        orig_id: ExpressionId,
        case_expr: CaseExpression,
        replace_operand: bool,
        meta: ExprMeta,
    },
    RebuildCaseCall {
        orig_id: ExpressionId,
        case_expr: CaseExpression,
        meta: ExprMeta,
    },
    RebuildCallExpr {
        orig_id: ExpressionId,
        call: FunctionCall,
        prefix_len: usize,
        meta: ExprMeta,
    },
    RebuildCallCall {
        orig_id: ExpressionId,
        call: FunctionCall,
        meta: ExprMeta,
    },
    RebuildWindow {
        orig_id: ExpressionId,
        win: WindowExpression,
        meta: ExprMeta,
    },
    RebuildInList {
        orig_id: ExpressionId,
        in_list: InListExpression,
        meta: ExprMeta,
    },
    RebuildLike {
        orig_id: ExpressionId,
        like: LikeExpression,
        meta: ExprMeta,
    },
    RebuildGetStructField {
        orig_id: ExpressionId,
        get: GetStructField,
        meta: ExprMeta,
    },
    RebuildGroupingSet {
        orig_id: ExpressionId,
        gs: GroupingSetExpression,
        meta: ExprMeta,
    },
}

fn push_visit_expr_vec_rev(exprs: &[ExpressionId], tasks: &mut Vec<SeededRewriteTask>) {
    let mut i = exprs.len();
    while i > 0 {
        i -= 1;
        tasks.push(SeededRewriteTask::VisitExpr(exprs[i]));
    }
}

fn push_visit_expr_sort_rev(orders: &[SortOrderExpression], tasks: &mut Vec<SeededRewriteTask>) {
    let mut i = orders.len();
    while i > 0 {
        i -= 1;
        tasks.push(SeededRewriteTask::VisitExpr(orders[i].expression));
    }
}

fn push_visit_call_vec_rev(exprs: &[ExpressionId], tasks: &mut Vec<SeededRewriteTask>) {
    let mut i = exprs.len();
    while i > 0 {
        i -= 1;
        tasks.push(SeededRewriteTask::VisitCall(exprs[i]));
    }
}

fn push_visit_call_args_rev(
    args: &[sail_plan_core::graph::CallArgument],
    prefix_len: usize,
    use_expr_scope: bool,
    tasks: &mut Vec<SeededRewriteTask>,
) {
    let mut i = prefix_len;
    while i > 0 {
        i -= 1;
        if use_expr_scope {
            tasks.push(SeededRewriteTask::VisitExpr(args[i].expression));
        } else {
            tasks.push(SeededRewriteTask::VisitCall(args[i].expression));
        }
    }
}

fn push_visit_call_sort_rev(orders: &[SortOrderExpression], tasks: &mut Vec<SeededRewriteTask>) {
    let mut i = orders.len();
    while i > 0 {
        i -= 1;
        tasks.push(SeededRewriteTask::VisitCall(orders[i].expression));
    }
}

fn push_visit_call_when_then_rev(
    when_then: &[(ExpressionId, ExpressionId)],
    tasks: &mut Vec<SeededRewriteTask>,
) {
    let mut i = when_then.len();
    while i > 0 {
        i -= 1;
        let (w, t) = when_then[i];
        tasks.push(SeededRewriteTask::VisitCall(t));
        tasks.push(SeededRewriteTask::VisitCall(w));
    }
}

fn push_visit_call_grouping_sets_rev(
    sets: &[Vec<ExpressionId>],
    tasks: &mut Vec<SeededRewriteTask>,
) {
    let mut i = sets.len();
    while i > 0 {
        i -= 1;
        push_visit_call_vec_rev(sets[i].as_slice(), tasks);
    }
}

fn compute_lazy_call_arg_prefix(
    graph: &PlanGraph,
    arguments: &[sail_plan_core::graph::CallArgument],
) -> usize {
    let mut i = 0usize;
    while i < arguments.len() {
        let old_arg = arguments[i].expression;
        i += 1;
        let old_arg_nullable = is_expr_field_nullable(graph, old_arg);
        if expr_contains_subquery_node(graph, old_arg) && old_arg_nullable {
            return i;
        }
    }
    i
}

fn enqueue_window_tasks(
    orig_id: ExpressionId,
    win: WindowExpression,
    meta: ExprMeta,
    func_use_call_scope: bool,
    tasks: &mut Vec<SeededRewriteTask>,
) {
    let func_id = win.function;
    let spec_clone = win.spec.clone();
    tasks.push(SeededRewriteTask::RebuildWindow { orig_id, win, meta });
    if let WindowSpec::Inline {
        partition_by,
        order_by,
        ..
    } = spec_clone
    {
        push_visit_expr_sort_rev(order_by.as_slice(), tasks);
        push_visit_expr_vec_rev(partition_by.as_slice(), tasks);
    }
    if func_use_call_scope {
        tasks.push(SeededRewriteTask::VisitCall(func_id));
    } else {
        tasks.push(SeededRewriteTask::VisitExpr(func_id));
    }
}

fn enqueue_expr_scope_children(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    kind: ExpressionKind,
    meta: ExprMeta,
    tasks: &mut Vec<SeededRewriteTask>,
    results: &mut Vec<ExpressionId>,
) {
    match kind {
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            let rewrite_right = !is_spark_lazy_binary_op(operator);
            tasks.push(SeededRewriteTask::RebuildBinary {
                orig_id: expr_id,
                operator,
                orig_left: left,
                orig_right: right,
                rewrite_right,
                meta,
            });
            if rewrite_right {
                tasks.push(SeededRewriteTask::VisitExpr(right));
            }
            tasks.push(SeededRewriteTask::VisitExpr(left));
        }
        ExpressionKind::Unary {
            operator,
            expression,
        } => {
            tasks.push(SeededRewriteTask::RebuildUnary {
                orig_id: expr_id,
                operator,
                orig_child: expression,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitExpr(expression));
        }
        ExpressionKind::Cast(cast) => {
            let inner = cast.expression;
            tasks.push(SeededRewriteTask::RebuildCast {
                orig_id: expr_id,
                cast,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitExpr(inner));
        }
        ExpressionKind::Case(case_expr) => {
            if let Some(op) = case_expr.operand {
                tasks.push(SeededRewriteTask::RebuildCaseExpr {
                    orig_id: expr_id,
                    case_expr,
                    replace_operand: true,
                    meta,
                });
                tasks.push(SeededRewriteTask::VisitExpr(op));
            } else if !case_expr.when_then.is_empty() {
                let w = case_expr.when_then[0].0;
                tasks.push(SeededRewriteTask::RebuildCaseExpr {
                    orig_id: expr_id,
                    case_expr,
                    replace_operand: false,
                    meta,
                });
                tasks.push(SeededRewriteTask::VisitExpr(w));
            } else {
                results.push(expr_id);
            }
        }
        ExpressionKind::FunctionCall(call) => {
            if is_conditional_function_call(graph, &call) {
                results.push(expr_id);
                return;
            }
            let prefix_len = compute_lazy_call_arg_prefix(graph, call.arguments.as_slice());
            let args_clone = call.arguments.clone();
            tasks.push(SeededRewriteTask::RebuildCallExpr {
                orig_id: expr_id,
                call,
                prefix_len,
                meta,
            });
            push_visit_call_args_rev(args_clone.as_slice(), prefix_len, true, tasks);
        }
        ExpressionKind::Window(win) => {
            enqueue_window_tasks(expr_id, win, meta, false, tasks);
        }
        _ => results.push(expr_id),
    }
}

fn enqueue_call_scope_children(
    expr_id: ExpressionId,
    kind: ExpressionKind,
    meta: ExprMeta,
    tasks: &mut Vec<SeededRewriteTask>,
    results: &mut Vec<ExpressionId>,
) {
    match kind {
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            tasks.push(SeededRewriteTask::RebuildBinary {
                orig_id: expr_id,
                operator,
                orig_left: left,
                orig_right: right,
                rewrite_right: true,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitCall(right));
            tasks.push(SeededRewriteTask::VisitCall(left));
        }
        ExpressionKind::Unary {
            operator,
            expression,
        } => {
            tasks.push(SeededRewriteTask::RebuildUnary {
                orig_id: expr_id,
                operator,
                orig_child: expression,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitCall(expression));
        }
        ExpressionKind::Cast(cast) => {
            let inner = cast.expression;
            tasks.push(SeededRewriteTask::RebuildCast {
                orig_id: expr_id,
                cast,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitCall(inner));
        }
        ExpressionKind::Case(case_expr) => {
            let op_opt = case_expr.operand;
            let wt_clone = case_expr.when_then.clone();
            let else_opt = case_expr.else_expression;
            tasks.push(SeededRewriteTask::RebuildCaseCall {
                orig_id: expr_id,
                case_expr,
                meta,
            });
            if let Some(el) = else_opt {
                tasks.push(SeededRewriteTask::VisitCall(el));
            }
            push_visit_call_when_then_rev(wt_clone.as_slice(), tasks);
            if let Some(op) = op_opt {
                tasks.push(SeededRewriteTask::VisitCall(op));
            }
        }
        ExpressionKind::FunctionCall(call) => {
            let args_clone = call.arguments.clone();
            let filter_opt = call.filter;
            let order_clone = call.order_by.clone();
            tasks.push(SeededRewriteTask::RebuildCallCall {
                orig_id: expr_id,
                call,
                meta,
            });
            push_visit_call_sort_rev(order_clone.as_slice(), tasks);
            if let Some(f) = filter_opt {
                tasks.push(SeededRewriteTask::VisitCall(f));
            }
            push_visit_call_args_rev(args_clone.as_slice(), args_clone.len(), false, tasks);
        }
        ExpressionKind::Window(win) => {
            enqueue_window_tasks(expr_id, win, meta, true, tasks);
        }
        ExpressionKind::InList(in_list) => {
            let expr_child = in_list.expression;
            let list_clone = in_list.list.clone();
            tasks.push(SeededRewriteTask::RebuildInList {
                orig_id: expr_id,
                in_list,
                meta,
            });
            push_visit_call_vec_rev(list_clone.as_slice(), tasks);
            tasks.push(SeededRewriteTask::VisitCall(expr_child));
        }
        ExpressionKind::Like(like) => {
            let e_child = like.expression;
            let p_child = like.pattern;
            tasks.push(SeededRewriteTask::RebuildLike {
                orig_id: expr_id,
                like,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitCall(p_child));
            tasks.push(SeededRewriteTask::VisitCall(e_child));
        }
        ExpressionKind::GetStructField(get) => {
            let e_child = get.expression;
            tasks.push(SeededRewriteTask::RebuildGetStructField {
                orig_id: expr_id,
                get,
                meta,
            });
            tasks.push(SeededRewriteTask::VisitCall(e_child));
        }
        ExpressionKind::GroupingSet(gs) => {
            let gs_clone = gs.clone();
            tasks.push(SeededRewriteTask::RebuildGroupingSet {
                orig_id: expr_id,
                gs,
                meta,
            });
            match gs_clone {
                GroupingSetExpression::Rollup(exprs) | GroupingSetExpression::Cube(exprs) => {
                    push_visit_call_vec_rev(exprs.as_slice(), tasks);
                }
                GroupingSetExpression::GroupingSets(sets) => {
                    push_visit_call_grouping_sets_rev(sets.as_slice(), tasks);
                }
            }
        }
        _ => results.push(expr_id),
    }
}

fn pop_result_id(results: &mut Vec<ExpressionId>, origin: Origin) -> PlanResult<ExpressionId> {
    match results.pop() {
        Some(id) => Ok(id),
        None => Err(PlanError::InvalidIndex { origin }),
    }
}

fn pop_result_slice(
    results: &mut Vec<ExpressionId>,
    count: usize,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    if results.len() < count {
        return Err(PlanError::InvalidIndex { origin });
    }
    let base = results.len() - count;
    let mut out = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count {
        out.push(results[base + i]);
        i += 1;
    }
    results.truncate(base);
    Ok(out)
}

fn rebuild_binary_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    operator: BinaryOperator,
    orig_left: ExpressionId,
    orig_right: ExpressionId,
    rewrite_right: bool,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let new_right = if rewrite_right {
        pop_result_id(results, meta.origin)?
    } else {
        orig_right
    };
    let new_left = pop_result_id(results, meta.origin)?;
    if new_left == orig_left && new_right == orig_right {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Binary {
            operator,
            left: new_left,
            right: new_right,
        },
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_unary_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    operator: UnaryOperator,
    orig_child: ExpressionId,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let new_op = pop_result_id(results, meta.origin)?;
    if new_op == orig_child {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Unary {
            operator,
            expression: new_op,
        },
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_cast_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut cast: CastExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let new_inner = pop_result_id(results, meta.origin)?;
    if new_inner == cast.expression {
        results.push(orig_id);
        return Ok(());
    }
    cast.expression = new_inner;
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Cast(cast),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_case_expr_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut case_expr: CaseExpression,
    replace_operand: bool,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let new_id = pop_result_id(results, meta.origin)?;
    let changed = if replace_operand {
        let orig = case_expr.operand;
        case_expr.operand = Some(new_id);
        orig != Some(new_id)
    } else if !case_expr.when_then.is_empty() {
        let (w, t) = case_expr.when_then[0];
        case_expr.when_then[0] = (new_id, t);
        new_id != w
    } else {
        false
    };
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Case(case_expr),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_case_call_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut case_expr: CaseExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let mut changed = false;
    if let Some(el) = case_expr.else_expression {
        let ne = pop_result_id(results, meta.origin)?;
        if ne != el {
            case_expr.else_expression = Some(ne);
            changed = true;
        }
    }
    let wt_len = case_expr.when_then.len();
    let wt_vals = pop_result_slice(results, wt_len * 2, meta.origin)?;
    let mut i = 0usize;
    while i < wt_len {
        let (w, t) = case_expr.when_then[i];
        let nw = wt_vals[i * 2];
        let nt = wt_vals[i * 2 + 1];
        if nw != w || nt != t {
            case_expr.when_then[i] = (nw, nt);
            changed = true;
        }
        i += 1;
    }
    if let Some(op) = case_expr.operand {
        let no = pop_result_id(results, meta.origin)?;
        if no != op {
            case_expr.operand = Some(no);
            changed = true;
        }
    }
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Case(case_expr),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn apply_rewritten_call_args(
    args: &mut [sail_plan_core::graph::CallArgument],
    rewritten: &[ExpressionId],
) -> bool {
    let mut changed = false;
    let mut i = 0usize;
    while i < rewritten.len() && i < args.len() {
        if rewritten[i] != args[i].expression {
            args[i].expression = rewritten[i];
            changed = true;
        }
        i += 1;
    }
    changed
}

fn apply_rewritten_sort_orders(
    orders: &mut [SortOrderExpression],
    rewritten: &[ExpressionId],
) -> bool {
    let mut changed = false;
    let mut i = 0usize;
    while i < rewritten.len() && i < orders.len() {
        if rewritten[i] != orders[i].expression {
            orders[i].expression = rewritten[i];
            changed = true;
        }
        i += 1;
    }
    changed
}

fn apply_rewritten_expr_vec(orig: &mut [ExpressionId], rewritten: &[ExpressionId]) -> bool {
    let mut changed = false;
    let mut i = 0usize;
    while i < rewritten.len() && i < orig.len() {
        if rewritten[i] != orig[i] {
            orig[i] = rewritten[i];
            changed = true;
        }
        i += 1;
    }
    changed
}

fn rebuild_call_expr_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut call: FunctionCall,
    prefix_len: usize,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let rewritten = pop_result_slice(results, prefix_len, meta.origin)?;
    if !apply_rewritten_call_args(call.arguments.as_mut_slice(), rewritten.as_slice()) {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(call),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_call_call_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut call: FunctionCall,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let order_vals = pop_result_slice(results, call.order_by.len(), meta.origin)?;
    let mut changed =
        apply_rewritten_sort_orders(call.order_by.as_mut_slice(), order_vals.as_slice());
    if let Some(f) = call.filter {
        let nf = pop_result_id(results, meta.origin)?;
        if nf != f {
            call.filter = Some(nf);
            changed = true;
        }
    }
    let arg_vals = pop_result_slice(results, call.arguments.len(), meta.origin)?;
    if apply_rewritten_call_args(call.arguments.as_mut_slice(), arg_vals.as_slice()) {
        changed = true;
    }
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::FunctionCall(call),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_window_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut win: WindowExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let mut changed = false;
    if let WindowSpec::Inline {
        ref mut partition_by,
        ref mut order_by,
        ..
    } = win.spec
    {
        let order_vals = pop_result_slice(results, order_by.len(), meta.origin)?;
        if apply_rewritten_sort_orders(order_by.as_mut_slice(), order_vals.as_slice()) {
            changed = true;
        }
        let part_vals = pop_result_slice(results, partition_by.len(), meta.origin)?;
        if apply_rewritten_expr_vec(partition_by.as_mut_slice(), part_vals.as_slice()) {
            changed = true;
        }
    }
    let new_func = pop_result_id(results, meta.origin)?;
    if new_func != win.function {
        win.function = new_func;
        changed = true;
    }
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Window(win),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_in_list_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut in_list: InListExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let list_vals = pop_result_slice(results, in_list.list.len(), meta.origin)?;
    let mut changed = apply_rewritten_expr_vec(in_list.list.as_mut_slice(), list_vals.as_slice());
    let ne = pop_result_id(results, meta.origin)?;
    if ne != in_list.expression {
        in_list.expression = ne;
        changed = true;
    }
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::InList(in_list),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_like_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut like: LikeExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let np = pop_result_id(results, meta.origin)?;
    let ne = pop_result_id(results, meta.origin)?;
    if ne == like.expression && np == like.pattern {
        results.push(orig_id);
        return Ok(());
    }
    like.expression = ne;
    like.pattern = np;
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::Like(like),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_get_struct_field_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut get: GetStructField,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let ne = pop_result_id(results, meta.origin)?;
    if ne == get.expression {
        results.push(orig_id);
        return Ok(());
    }
    get.expression = ne;
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::GetStructField(get),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn rebuild_grouping_sets_list(
    sets: &mut [Vec<ExpressionId>],
    results: &mut Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<bool> {
    let mut changed = false;
    let mut i = sets.len();
    while i > 0 {
        i -= 1;
        let vals = pop_result_slice(results, sets[i].len(), origin)?;
        if apply_rewritten_expr_vec(sets[i].as_mut_slice(), vals.as_slice()) {
            changed = true;
        }
    }
    Ok(changed)
}

fn rebuild_grouping_set_task(
    graph: &mut PlanGraph,
    orig_id: ExpressionId,
    mut gs: GroupingSetExpression,
    meta: ExprMeta,
    results: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let changed = match gs {
        GroupingSetExpression::Rollup(ref mut exprs)
        | GroupingSetExpression::Cube(ref mut exprs) => {
            let vals = pop_result_slice(results, exprs.len(), meta.origin)?;
            apply_rewritten_expr_vec(exprs.as_mut_slice(), vals.as_slice())
        }
        GroupingSetExpression::GroupingSets(ref mut sets) => {
            rebuild_grouping_sets_list(sets.as_mut_slice(), results, meta.origin)?
        }
    };
    if !changed {
        results.push(orig_id);
        return Ok(());
    }
    let id = graph.add_expression(Expression {
        kind: ExpressionKind::GroupingSet(gs),
        field: meta.field,
        properties: meta.properties,
        origin: meta.origin,
    })?;
    results.push(id);
    Ok(())
}

fn is_spark_lazy_binary_op(op: BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::And
            | BinaryOperator::Or
            | BinaryOperator::Add
            | BinaryOperator::Subtract
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo
            | BinaryOperator::Equal
            | BinaryOperator::NotEqual
            | BinaryOperator::LessThan
            | BinaryOperator::LessThanOrEqual
            | BinaryOperator::GreaterThan
            | BinaryOperator::GreaterThanOrEqual
    )
}

fn is_conditional_function_call(graph: &PlanGraph, call: &FunctionCall) -> bool {
    let Some(name) = resolved_function_primitive_name(graph, call) else {
        return false;
    };
    matches!(
        name,
        "spark.scalar.coalesce"
            | "spark.scalar.if"
            | "spark.scalar.nvl"
            | "spark.scalar.nvl2"
            | "spark.scalar.nullif"
            | "spark.scalar.ifnull"
    )
}

fn resolved_function_primitive_name<'a>(
    graph: &'a PlanGraph,
    call: &FunctionCall,
) -> Option<&'a str> {
    let Deferred::Ready(fn_id) = call.function else {
        return None;
    };
    let def = graph.resources().function(fn_id)?;
    graph.symbols().get(def.primitive.name)
}

fn seeded_random_call_spec(
    graph: &PlanGraph,
    call: &FunctionCall,
) -> Option<(usize, bool, Option<usize>)> {
    let prim = resolved_function_primitive_name(graph, call)?;
    match prim {
        "spark.scalar.rand" | "spark.scalar.random" | "spark.scalar.randn"
            if call.arguments.len() == 1 =>
        {
            Some((0, false, None))
        }
        "spark.scalar.uuid" if call.arguments.len() == 1 => Some((0, true, None)),
        "spark.scalar.shuffle" if call.arguments.len() == 2 => Some((1, true, Some(0))),
        _ => None,
    }
}

fn expr_origin_or_none(graph: &PlanGraph, expr_id: ExpressionId) -> Origin {
    let Some(e) = graph.expression(expr_id) else {
        return Origin::none();
    };
    e.origin
}

fn is_expr_field_nullable(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(f) = graph.expression_field(expr_id) else {
        return true;
    };
    f.nullable
}

fn expr_properties_or_default(graph: &PlanGraph, expr_id: ExpressionId) -> ExpressionProperties {
    let default_props = ExpressionProperties {
        volatile: false,
        fallible: false,
        constant: false,
    };
    let Some(e) = graph.expression(expr_id) else {
        return default_props;
    };
    match e.properties {
        Deferred::Ready(p) => p,
        Deferred::Pending(()) => default_props,
    }
}

fn is_reproducible_seeded_random_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Some((seed_idx, null_uses_entropy, row_arg_idx)) = seeded_random_call_spec(graph, call)
    else {
        return false;
    };
    let seed_expr = call.arguments[seed_idx].expression;
    if expr_has_column_or_volatile_or_lambda(graph, seed_expr) {
        return false;
    }
    if null_uses_entropy && is_expr_field_nullable(graph, seed_expr) {
        return false;
    }
    if let Some(row_idx) = row_arg_idx {
        let row_expr = call.arguments[row_idx].expression;
        if !can_evaluate_in_seeded_random(graph, row_expr) {
            return false;
        }
    }
    true
}

fn contains_reproducible_seeded_random(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if is_reproducible_seeded_random_call(graph, id) {
            return true;
        }
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::Lambda(_)) {
                continue;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

fn expr_has_column_or_volatile_or_lambda(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let Deferred::Ready(props) = expr.properties
            && props.volatile
        {
            return true;
        }
        match &expr.kind {
            ExpressionKind::Column(_)
            | ExpressionKind::Lambda(_)
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. } => return true,
            _ => expr.push_children(&mut stack),
        }
    }
    false
}

fn build_window_out_schema(
    orig: &Deferred<RelationSchema>,
    staged_schema: &RelationSchema,
    win_only_count: usize,
) -> Deferred<RelationSchema> {
    let Deferred::Ready(orig_schema) = orig else {
        return Deferred::Pending(());
    };
    let mut attrs = staged_schema.attributes.clone();
    let start = orig_schema.attributes.len().saturating_sub(win_only_count);
    append_attrs_from(&mut attrs, orig_schema.attributes.as_slice(), start);
    Deferred::Ready(RelationSchema {
        attributes: attrs,
        metadata: orig_schema.metadata.clone(),
    })
}

fn build_generate_out_schema(
    orig: &Deferred<RelationSchema>,
    staged_schema: &RelationSchema,
    orig_in_len: usize,
) -> Deferred<RelationSchema> {
    let Deferred::Ready(orig_schema) = orig else {
        return Deferred::Pending(());
    };
    let mut attrs = staged_schema.attributes.clone();
    append_attrs_from(&mut attrs, orig_schema.attributes.as_slice(), orig_in_len);
    Deferred::Ready(RelationSchema {
        attributes: attrs,
        metadata: orig_schema.metadata.clone(),
    })
}

fn is_excluded_seeded_random_primitive(prim: &str) -> bool {
    let bytes = prim.as_bytes();
    if bytes == b"spark.scalar.input_file_name" {
        return true;
    }
    if bytes == b"spark.scalar.input_file_block_start" {
        return true;
    }
    if bytes == b"spark.scalar.input_file_block_length" {
        return true;
    }
    if bytes == b"spark.scalar.monotonically_increasing_id" {
        return true;
    }
    if bytes == b"spark.scalar.spark_partition_id" {
        return true;
    }
    bytes == b"spark.scalar.multi_expr"
}

fn is_allowed_seeded_random_call(
    graph: &PlanGraph,
    call: &sail_plan_core::graph::FunctionCall,
) -> bool {
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    if def.kind != FunctionKind::Scalar {
        return false;
    }
    let prim_sym = def.primitive.name;
    let Some(prim) = graph.symbols().get(prim_sym) else {
        return false;
    };
    if is_excluded_seeded_random_primitive(prim) {
        return false;
    }
    prim.as_bytes().starts_with(b"spark.")
}

fn can_evaluate_in_seeded_random(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::Lambda(_)
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::GroupingSet(_)
            | ExpressionKind::Column(ColumnReference::Unresolved(_)) => return false,
            ExpressionKind::FunctionCall(call) => {
                if !is_allowed_seeded_random_call(graph, call) {
                    return false;
                }
                expr.push_children(&mut stack);
            }
            _ => expr.push_children(&mut stack),
        }
    }
    true
}

fn contains_non_seeded_volatile(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        if let Deferred::Ready(props) = expr.properties
            && props.volatile
            && let ExpressionKind::FunctionCall(_) = &expr.kind
            && !is_reproducible_seeded_random_call(graph, id)
        {
            return true;
        }
        expr.push_children(&mut stack);
    }
    false
}

fn split_and_conjuncts(graph: &PlanGraph, root: ExpressionId, out: &mut Vec<ExpressionId>) {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        if let Some(expr) = graph.expression(id)
            && let ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left,
                right,
            } = expr.kind
        {
            stack.push(right);
            stack.push(left);
            continue;
        }
        out.push(id);
    }
}

fn combine_and_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut acc = conjuncts[0];
    let mut i = 1usize;
    while i < conjuncts.len() {
        let rhs = conjuncts[i];
        let nullable = is_expr_field_nullable(graph, acc) || is_expr_field_nullable(graph, rhs);
        let bool_ty = graph.add_data_type(sail_plan_core::graph::DataType::Boolean)?;
        let sym = graph.intern_symbol("__and")?;
        let props = combine_binary_props(graph, acc, rhs);
        acc = graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: acc,
                right: rhs,
            },
            field: Deferred::Ready(Field::new(sym, bool_ty, nullable)),
            properties: Deferred::Ready(props),
            origin,
        })?;
        i += 1;
    }
    Ok(acc)
}

fn combine_binary_props(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
) -> ExpressionProperties {
    let lp = expr_properties_or_default(graph, left);
    let rp = expr_properties_or_default(graph, right);
    ExpressionProperties {
        volatile: lp.volatile || rp.volatile,
        fallible: lp.fallible || rp.fallible,
        constant: lp.constant && rp.constant,
    }
}

fn expr_contains_subquery_node(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::ScalarSubquery { .. } => return true,
            _ => expr.push_children(&mut stack),
        }
    }
    false
}

fn expr_contains_predicate_or_correlated_subquery(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Exists { .. } | ExpressionKind::InSubquery { .. } => return true,
            ExpressionKind::ScalarSubquery { subquery } => {
                if relation_subtree_has_outer_ref(graph, *subquery) {
                    return true;
                }
            }
            _ => expr.push_children(&mut stack),
        }
    }
    false
}

fn is_correlated_aggregate_input(graph: &PlanGraph, rel_id: RelationId) -> bool {
    let mut cur = rel_id;
    let mut steps = 0usize;
    while steps < 16 {
        steps += 1;
        let Some(rel) = graph.relation(cur) else {
            return false;
        };
        match &rel.kind {
            RelationKind::Project(p) => cur = p.input,
            RelationKind::SubqueryAlias(a) => cur = a.input,
            RelationKind::Filter(f) => cur = f.input,
            RelationKind::Aggregate(_) => {
                return relation_subtree_has_outer_ref(graph, rel_id);
            }
            _ => return false,
        }
    }
    false
}

fn relation_subtree_has_outer_ref(graph: &PlanGraph, root: RelationId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.relations().len()];
    let mut found = false;
    while !found {
        let Some(rel_id) = stack.pop() else {
            break;
        };
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(rel) = graph.relation(rel_id) else {
            continue;
        };
        if let RelationKind::Filter(f) = &rel.kind
            && let Some(child_schema) = graph.relation_schema(f.input)
            && let Ok(refs) = collect_referenced_attributes(graph, f.predicate)
            && !all_attrs_in_schema(refs.as_slice(), child_schema)
        {
            found = true;
        } else {
            rel.kind.push_inputs(&mut stack);
        }
    }
    found
}
