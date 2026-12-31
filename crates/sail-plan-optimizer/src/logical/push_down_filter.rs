// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/optimizer/src/push_down_filter.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AttributeId, BinaryOperator, ColumnReference, DataType, DataTypeId, Deferred,
    Distinct, ExpressionId, ExpressionKind, Filter, Join, JoinCondition, JoinKeyPair, JoinKind,
    Origin, PlanGraph, Project, Relation, RelationId, RelationKind, RelationSchema, Repartition,
    SelectItem, SetOperation, Sort, SymbolId, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    RelationRewriter, collect_referenced_attributes, combine_and, combine_conjuncts,
    is_pure_total_expression, require_mapped_relation, rewrite_relations, split_conjuncts,
};
use sail_plan_core::rule::TrackedRule;
use sail_plan_macro::rule;

use crate::logical::helpers::{
    align_expression_column_nullability, all_attrs_in_schema, expr_contains_input_file_metadata,
    expr_contains_lambda, expr_is_volatile, project_has_volatile_expression,
    remap_relation_children, substitute_attribute_expressions, substitute_attributes,
};

/// Combines adjacent filters and pushes pure, total filters down through `Project`, `Join`
/// (including `Join.condition.filter`), `Aggregate`, `Window`, `Distinct`, `SetOperation`,
/// `Sort` (without fetch), and `Repartition`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped, Decorrelated),
    preserves(EffectsPlanned, DomainsConsistent),
)]
pub struct PushDownFilter;

impl PushDownFilter {
    fn run(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        let (graph, _) = self.run_tracked(graph)?;
        Ok(graph)
    }

    fn run_tracked(&self, mut graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let default_name = graph.intern_symbol("and")?;
        let mut round = 0usize;
        let mut any_changed = false;
        while round < 8 {
            round += 1;
            let mut rewriter = PushDownFilterRelationRewriter {
                boolean_type,
                default_name,
                changed: false,
            };
            graph = rewrite_relations(graph, &mut rewriter)?;
            if !rewriter.changed {
                break;
            }
            any_changed = true;
        }
        Ok((graph, any_changed))
    }
}

impl TrackedRule for PushDownFilter {
    fn apply_tracked(&self, graph: PlanGraph) -> PlanResult<(PlanGraph, bool)> {
        self.run_tracked(graph)
    }
}

struct PushDownFilterRelationRewriter {
    boolean_type: DataTypeId,
    default_name: SymbolId,
    changed: bool,
}

fn rebuild_filter_relation(
    graph: &mut PlanGraph,
    input: RelationId,
    predicate: ExpressionId,
    schema: Deferred<RelationSchema>,
    origin: Origin,
) -> PlanResult<RelationId> {
    graph.add_relation_detached(Relation {
        kind: RelationKind::Filter(Filter { input, predicate }),
        schema,
        origin,
    })
}

impl RelationRewriter for PushDownFilterRelationRewriter {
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
                let Some(child) = graph.relation(mapped_input) else {
                    return Err(PlanError::InvalidIndex { origin });
                };
                let child = child.clone();
                match child.kind {
                    RelationKind::Filter(inner_filter) => {
                        self.changed = true;
                        let combined = combine_and(
                            graph,
                            inner_filter.predicate,
                            filter.predicate,
                            self.boolean_type,
                            self.default_name,
                            origin,
                        )?;
                        rebuild_filter_relation(
                            graph,
                            inner_filter.input,
                            combined,
                            child.schema,
                            origin,
                        )
                    }
                    RelationKind::Project(project) => self.push_filter_through_project(
                        graph,
                        project,
                        child.schema,
                        child.origin,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                    RelationKind::Join(join) if join.condition.is_ready() => self
                        .push_filter_into_join(
                            graph,
                            join,
                            child.schema,
                            child.origin,
                            filter.predicate,
                            origin,
                        ),
                    RelationKind::Aggregate(agg) => self.push_filter_through_aggregate(
                        graph,
                        agg,
                        child.schema,
                        child.origin,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                    RelationKind::Window(window) => self.push_filter_through_window(
                        graph,
                        window,
                        child.schema,
                        child.origin,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                    RelationKind::Distinct(distinct) => self.push_filter_through_distinct(
                        graph,
                        distinct,
                        child.schema,
                        child.origin,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                    RelationKind::SetOperation(op) => self.push_filter_through_set_op(
                        graph,
                        op,
                        child.schema,
                        child.origin,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                    RelationKind::Sort(sort) if sort.fetch.is_none() => {
                        if is_pure_total_expression(graph, filter.predicate)
                            && !expr_contains_input_file_metadata(graph, filter.predicate)
                        {
                            self.changed = true;
                            let child_schema =
                                graph.require_relation_schema(sort.input, origin)?.clone();
                            let pushed = rebuild_filter_relation(
                                graph,
                                sort.input,
                                filter.predicate,
                                Deferred::Ready(child_schema),
                                origin,
                            )?;
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Sort(Sort {
                                    input: pushed,
                                    order: sort.order,
                                    is_global: sort.is_global,
                                    fetch: None,
                                }),
                                schema: child.schema,
                                origin: child.origin,
                            })
                        } else {
                            rebuild_filter_relation(
                                graph,
                                mapped_input,
                                filter.predicate,
                                relation.schema,
                                origin,
                            )
                        }
                    }
                    RelationKind::Repartition(rep) => {
                        if is_pure_total_expression(graph, filter.predicate)
                            && !expr_contains_input_file_metadata(graph, filter.predicate)
                        {
                            self.changed = true;
                            let child_schema =
                                graph.require_relation_schema(rep.input, origin)?.clone();
                            let pushed = rebuild_filter_relation(
                                graph,
                                rep.input,
                                filter.predicate,
                                Deferred::Ready(child_schema),
                                origin,
                            )?;
                            graph.add_relation_detached(Relation {
                                kind: RelationKind::Repartition(Repartition {
                                    input: pushed,
                                    kind: rep.kind,
                                    num_partitions: rep.num_partitions,
                                }),
                                schema: child.schema,
                                origin: child.origin,
                            })
                        } else {
                            rebuild_filter_relation(
                                graph,
                                mapped_input,
                                filter.predicate,
                                relation.schema,
                                origin,
                            )
                        }
                    }
                    _ => rebuild_filter_relation(
                        graph,
                        mapped_input,
                        filter.predicate,
                        relation.schema,
                        origin,
                    ),
                }
            }
            RelationKind::Join(join) if join.condition.is_ready() => {
                let left = require_mapped_relation(mapped, join.left, origin)?;
                let right = require_mapped_relation(mapped, join.right, origin)?;
                let join = Join {
                    left,
                    right,
                    kind: join.kind,
                    condition: join.condition,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                };
                self.push_join_condition_filters(graph, join, relation.schema, origin)
            }
            _ => remap_relation_children(graph, id, relation, mapped),
        }
    }
}

impl PushDownFilterRelationRewriter {
    fn push_filter_through_project(
        &mut self,
        graph: &mut PlanGraph,
        project: Project,
        proj_schema: Deferred<RelationSchema>,
        proj_origin: Origin,
        predicate: ExpressionId,
        filter_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(schema) = proj_schema.as_ready() else {
            let proj_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(project),
                schema: proj_schema,
                origin: proj_origin,
            })?;
            return rebuild_filter_relation(
                graph,
                proj_id,
                predicate,
                filter_schema,
                filter_origin,
            );
        };

        let proj_volatile = project_has_volatile_expression(graph, &project);
        let conjuncts = split_conjuncts(graph, predicate)?;
        let (pushed_conjuncts, kept_conjuncts) = partition_project_conjuncts(
            graph,
            &project,
            schema,
            proj_volatile,
            conjuncts.as_slice(),
        )?;

        if pushed_conjuncts.is_empty() {
            let proj_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Project(project),
                schema: proj_schema,
                origin: proj_origin,
            })?;
            return rebuild_filter_relation(
                graph,
                proj_id,
                predicate,
                filter_schema,
                filter_origin,
            );
        }

        self.changed = true;
        let grandchild_schema = graph
            .require_relation_schema(project.input, filter_origin)?
            .clone();
        let pushed_pred = combine_conjuncts(
            graph,
            pushed_conjuncts.as_slice(),
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?;
        let proj_input = match pushed_pred {
            Some(pred) => rebuild_filter_relation(
                graph,
                project.input,
                pred,
                Deferred::Ready(grandchild_schema),
                filter_origin,
            )?,
            None => project.input,
        };
        let proj_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: proj_input,
                items: project.items,
            }),
            schema: proj_schema,
            origin: proj_origin,
        })?;
        self.maybe_wrap_top_filter(
            graph,
            proj_id,
            kept_conjuncts.as_slice(),
            filter_schema,
            filter_origin,
        )
    }

    fn push_filter_through_aggregate(
        &mut self,
        graph: &mut PlanGraph,
        agg: Aggregate,
        agg_schema: Deferred<RelationSchema>,
        agg_origin: Origin,
        predicate: ExpressionId,
        filter_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let mut has_grouping_sets = false;
        let mut g_idx = 0usize;
        while !has_grouping_sets && g_idx < agg.grouping.len() {
            if let Some(ex) = graph.expression(agg.grouping[g_idx])
                && matches!(ex.kind, ExpressionKind::GroupingSet(_))
            {
                has_grouping_sets = true;
            }
            g_idx += 1;
        }
        let Some(schema) = agg_schema.as_ready() else {
            let agg_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(agg),
                schema: agg_schema,
                origin: agg_origin,
            })?;
            return rebuild_filter_relation(graph, agg_id, predicate, filter_schema, filter_origin);
        };

        if !agg.with_grouping_expressions || has_grouping_sets || agg.grouping.is_empty() {
            let agg_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(agg),
                schema: agg_schema,
                origin: agg_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: agg_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }

        // Map each grouping output attribute to its grouping expression (when pure total).
        let mut group_map: Vec<(AttributeId, ExpressionId)> = Vec::new();
        let mut i = 0usize;
        while i < agg.grouping.len() && i < schema.attributes.len() {
            let g_expr = agg.grouping[i];
            let attr_id = schema.attributes[i].id;
            if is_pure_total_expression(graph, g_expr)
                && !expr_contains_input_file_metadata(graph, g_expr)
                && !expr_contains_lambda(graph, g_expr)
            {
                group_map.push((attr_id, g_expr));
            }
            i += 1;
        }

        let conjuncts = split_conjuncts(graph, predicate)?;
        let (pushed, kept) =
            partition_agg_conjuncts(graph, conjuncts.as_slice(), group_map.as_slice())?;

        if pushed.is_empty() {
            let agg_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Aggregate(agg),
                schema: agg_schema,
                origin: agg_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: agg_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }

        self.changed = true;
        let child_schema = graph
            .require_relation_schema(agg.input, filter_origin)?
            .clone();
        let new_input = self.maybe_wrap_side_filter(
            graph,
            agg.input,
            pushed.as_slice(),
            child_schema,
            filter_origin,
        )?;
        let agg_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: new_input,
                grouping: agg.grouping,
                aggregates: agg.aggregates,
                aggregate_aliases: agg.aggregate_aliases,
                having: agg.having,
                with_grouping_expressions: agg.with_grouping_expressions,
                mode: agg.mode,
                limit: agg.limit,
                slot_mapping: None,
            }),
            schema: agg_schema,
            origin: agg_origin,
        })?;
        self.maybe_wrap_top_filter(graph, agg_id, kept.as_slice(), filter_schema, filter_origin)
    }

    fn push_filter_through_window(
        &mut self,
        graph: &mut PlanGraph,
        window: WindowRelation,
        win_schema: Deferred<RelationSchema>,
        win_origin: Origin,
        predicate: ExpressionId,
        filter_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let common_part_attrs = common_window_partition_columns(graph, &window);
        if common_part_attrs.is_empty() {
            let win_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Window(window),
                schema: win_schema,
                origin: win_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: win_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }
        let conjuncts = split_conjuncts(graph, predicate)?;
        let (pushed, kept) =
            partition_window_conjuncts(graph, conjuncts.as_slice(), common_part_attrs.as_slice())?;
        if pushed.is_empty() {
            let win_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Window(window),
                schema: win_schema,
                origin: win_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: win_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }
        self.changed = true;
        let child_schema = graph
            .require_relation_schema(window.input, filter_origin)?
            .clone();
        let new_input = self.maybe_wrap_side_filter(
            graph,
            window.input,
            pushed.as_slice(),
            child_schema,
            filter_origin,
        )?;
        let win_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Window(WindowRelation {
                input: new_input,
                items: window.items,
            }),
            schema: win_schema,
            origin: win_origin,
        })?;
        self.maybe_wrap_top_filter(graph, win_id, kept.as_slice(), filter_schema, filter_origin)
    }

    fn push_filter_through_distinct(
        &mut self,
        graph: &mut PlanGraph,
        distinct: Distinct,
        dist_schema: Deferred<RelationSchema>,
        dist_origin: Origin,
        predicate: ExpressionId,
        filter_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        if distinct.on_expressions.is_some()
            || !is_pure_total_expression(graph, predicate)
            || expr_contains_input_file_metadata(graph, predicate)
        {
            let dist_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Distinct(distinct),
                schema: dist_schema,
                origin: dist_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: dist_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }
        let Some(child_schema) = graph.relation_schema(distinct.input).cloned() else {
            let dist_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Distinct(distinct),
                schema: dist_schema,
                origin: dist_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: dist_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        };
        let refs = collect_referenced_attributes(graph, predicate)?;
        if !all_attrs_in_schema(refs.as_slice(), &child_schema) {
            let dist_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Distinct(distinct),
                schema: dist_schema,
                origin: dist_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: dist_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }
        self.changed = true;
        let pushed = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: distinct.input,
                predicate,
            }),
            schema: Deferred::Ready(child_schema),
            origin: filter_origin,
        })?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Distinct(Distinct {
                input: pushed,
                on_expressions: None,
            }),
            schema: dist_schema,
            origin: dist_origin,
        })
    }

    fn push_filter_through_set_op(
        &mut self,
        graph: &mut PlanGraph,
        op: SetOperation,
        op_schema: Deferred<RelationSchema>,
        op_origin: Origin,
        predicate: ExpressionId,
        filter_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(schema) = op_schema.as_ready() else {
            let op_id = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(op),
                schema: op_schema,
                origin: op_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: op_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        };
        if !is_pure_total_expression(graph, predicate)
            || expr_contains_input_file_metadata(graph, predicate)
            || expr_contains_lambda(graph, predicate)
        {
            let op_id = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(op),
                schema: op_schema,
                origin: op_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: op_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        }
        let (Some(left_schema), Some(right_schema)) = (
            graph.relation_schema(op.left).cloned(),
            graph.relation_schema(op.right).cloned(),
        ) else {
            let op_id = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(op),
                schema: op_schema,
                origin: op_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: op_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        };
        let Some(left_subst) = build_positional_attr_map(schema, &left_schema) else {
            let op_id = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(op),
                schema: op_schema,
                origin: op_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: op_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        };
        let Some(right_subst) = build_positional_attr_map(schema, &right_schema) else {
            let op_id = graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(op),
                schema: op_schema,
                origin: op_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: op_id,
                    predicate,
                }),
                schema: filter_schema,
                origin: filter_origin,
            });
        };
        self.changed = true;
        let left_pred = substitute_attributes(graph, predicate, left_subst.as_slice())?;
        let left_pred = align_expression_column_nullability(graph, left_pred, &left_schema, None)?;
        let right_pred = substitute_attributes(graph, predicate, right_subst.as_slice())?;
        let right_pred =
            align_expression_column_nullability(graph, right_pred, &right_schema, None)?;
        let new_left = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: op.left,
                predicate: left_pred,
            }),
            schema: Deferred::Ready(left_schema),
            origin: filter_origin,
        })?;
        let new_right = graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: op.right,
                predicate: right_pred,
            }),
            schema: Deferred::Ready(right_schema),
            origin: filter_origin,
        })?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SetOperation(SetOperation {
                left: new_left,
                right: new_right,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            }),
            schema: op_schema,
            origin: op_origin,
        })
    }

    fn maybe_wrap_side_filter(
        &mut self,
        graph: &mut PlanGraph,
        input: RelationId,
        side_only: &[ExpressionId],
        side_schema: RelationSchema,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(pred) = combine_conjuncts(
            graph,
            side_only,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(input);
        };
        let pred = align_expression_column_nullability(graph, pred, &side_schema, None)?;
        self.changed = true;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input,
                predicate: pred,
            }),
            schema: Deferred::Ready(side_schema),
            origin: filter_origin,
        })
    }

    fn maybe_apply_equi_keys(
        &mut self,
        graph: &mut PlanGraph,
        cond: &mut JoinCondition,
        kind: &mut JoinKind,
        extracted_equi_keys: Vec<JoinKeyPair>,
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
    ) -> PlanResult<()> {
        if !extracted_equi_keys.is_empty() {
            self.changed = true;
            for pair in extracted_equi_keys {
                let left =
                    align_expression_column_nullability(graph, pair.left, left_schema, None)?;
                let right =
                    align_expression_column_nullability(graph, pair.right, right_schema, None)?;
                cond.equi_keys.push(JoinKeyPair {
                    left,
                    right,
                    null_safe: pair.null_safe,
                });
            }
            if *kind == JoinKind::Cross {
                *kind = JoinKind::Inner;
            }
        }
        Ok(())
    }

    fn maybe_merge_join_residuals(
        &mut self,
        graph: &mut PlanGraph,
        cond: &mut JoinCondition,
        kind: &mut JoinKind,
        join_residuals: &[ExpressionId],
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
        filter_origin: Origin,
    ) -> PlanResult<()> {
        let Some(res_pred) = combine_conjuncts(
            graph,
            join_residuals,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(());
        };
        let res_pred =
            align_expression_column_nullability(graph, res_pred, left_schema, Some(right_schema))?;
        self.changed = true;
        cond.filter = match cond.filter {
            Some(existing) => Some(combine_and(
                graph,
                existing,
                res_pred,
                self.boolean_type,
                self.default_name,
                filter_origin,
            )?),
            None => Some(res_pred),
        };
        if *kind == JoinKind::Cross {
            *kind = JoinKind::Inner;
        }
        Ok(())
    }

    fn maybe_wrap_top_filter(
        &self,
        graph: &mut PlanGraph,
        join_id: RelationId,
        top_residuals: &[ExpressionId],
        join_schema: Deferred<RelationSchema>,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(top_pred) = combine_conjuncts(
            graph,
            top_residuals,
            self.boolean_type,
            self.default_name,
            filter_origin,
        )?
        else {
            return Ok(join_id);
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: join_id,
                predicate: top_pred,
            }),
            schema: join_schema,
            origin: filter_origin,
        })
    }

    fn push_join_condition_filters(
        &mut self,
        graph: &mut PlanGraph,
        join: Join,
        join_schema: Deferred<RelationSchema>,
        join_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(mut cond) = join.condition else {
            return Err(PlanError::ConstraintViolation {
                origin: join_origin,
            });
        };
        let Some(cond_filter) = cond.filter else {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: join.left,
                    right: join.right,
                    kind: join.kind,
                    condition: Deferred::Ready(cond),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: join_schema,
                origin: join_origin,
            });
        };
        if cond.null_aware {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: join.left,
                    right: join.right,
                    kind: join.kind,
                    condition: Deferred::Ready(cond),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: join_schema,
                origin: join_origin,
            });
        }
        // Determine which sides' single-side ON predicates can be pushed into child inputs.
        let (push_on_left, push_on_right) = match join.kind {
            JoinKind::Inner | JoinKind::Cross => (true, true),
            JoinKind::LeftOuter | JoinKind::LeftAnti | JoinKind::LeftMark => (false, true),
            JoinKind::RightOuter | JoinKind::RightAnti | JoinKind::RightMark => (true, false),
            JoinKind::LeftSemi => (true, true),
            JoinKind::RightSemi => (true, true),
            JoinKind::FullOuter => (false, false),
        };
        if !push_on_left && !push_on_right {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: join.left,
                    right: join.right,
                    kind: join.kind,
                    condition: Deferred::Ready(cond),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: join_schema,
                origin: join_origin,
            });
        }

        let left_schema = graph
            .require_relation_schema(join.left, join_origin)?
            .clone();
        let right_schema = graph
            .require_relation_schema(join.right, join_origin)?
            .clone();
        let conjuncts = split_conjuncts(graph, cond_filter)?;
        let (left_only, right_only, kept) = partition_join_cond_conjuncts(
            graph,
            conjuncts.as_slice(),
            &left_schema,
            &right_schema,
            push_on_left,
            push_on_right,
        )?;

        if left_only.is_empty() && right_only.is_empty() {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: join.left,
                    right: join.right,
                    kind: join.kind,
                    condition: Deferred::Ready(cond),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: join_schema,
                origin: join_origin,
            });
        }

        let new_left = self.maybe_wrap_side_filter(
            graph,
            join.left,
            left_only.as_slice(),
            left_schema,
            join_origin,
        )?;
        let new_right = self.maybe_wrap_side_filter(
            graph,
            join.right,
            right_only.as_slice(),
            right_schema,
            join_origin,
        )?;
        cond.filter = combine_conjuncts(
            graph,
            kept.as_slice(),
            self.boolean_type,
            self.default_name,
            join_origin,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: new_left,
                right: new_right,
                kind: join.kind,
                condition: Deferred::Ready(cond),
                join_data_type: join.join_data_type,
                strategy: Deferred::pending(),
            }),
            schema: join_schema,
            origin: join_origin,
        })
    }

    fn push_filter_into_join(
        &mut self,
        graph: &mut PlanGraph,
        join: Join,
        join_schema: Deferred<RelationSchema>,
        join_origin: Origin,
        predicate: ExpressionId,
        filter_origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(mut cond) = join.condition else {
            return Err(PlanError::ConstraintViolation {
                origin: join_origin,
            });
        };
        let (push_left, push_right, push_into_join) = match join.kind {
            JoinKind::Inner | JoinKind::Cross => (true, true, true),
            JoinKind::LeftOuter | JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => {
                (true, false, false)
            }
            JoinKind::RightOuter
            | JoinKind::RightSemi
            | JoinKind::RightAnti
            | JoinKind::RightMark => (false, true, false),
            JoinKind::FullOuter => (false, false, false),
        };
        if !push_left && !push_right {
            let join_id = graph.add_relation_detached(Relation {
                kind: RelationKind::Join(Join {
                    left: join.left,
                    right: join.right,
                    kind: join.kind,
                    condition: Deferred::Ready(cond),
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                }),
                schema: join_schema.clone(),
                origin: join_origin,
            })?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::Filter(Filter {
                    input: join_id,
                    predicate,
                }),
                schema: join_schema,
                origin: filter_origin,
            });
        }

        let left_schema = graph
            .require_relation_schema(join.left, join_origin)?
            .clone();
        let right_schema = graph
            .require_relation_schema(join.right, join_origin)?
            .clone();
        let conjuncts = split_conjuncts(graph, predicate)?;
        let existing_null_safe = first_equi_key_null_safe(cond.equi_keys.as_slice());
        let not_null_aware = !cond.null_aware;
        let can_push_into_join = push_into_join & not_null_aware;
        let classified = classify_join_filter_conjuncts(
            graph,
            conjuncts.as_slice(),
            &left_schema,
            &right_schema,
            push_left,
            push_right,
            can_push_into_join,
            existing_null_safe,
        )?;
        let is_inner = is_inner_join_kind(join.kind);
        let can_propagate = push_left & push_right & is_inner;
        let (left_only, right_only) = maybe_propagate_equi_join_side_predicates(
            graph,
            can_propagate,
            cond.equi_keys.as_slice(),
            classified.left_only,
            classified.right_only,
            &left_schema,
            &right_schema,
        )?;
        let changed_before = self.changed;
        let filtered_left = self.maybe_wrap_side_filter(
            graph,
            join.left,
            left_only.as_slice(),
            left_schema.clone(),
            filter_origin,
        )?;
        let filtered_right = self.maybe_wrap_side_filter(
            graph,
            join.right,
            right_only.as_slice(),
            right_schema.clone(),
            filter_origin,
        )?;
        let mut kind = join.kind;
        self.maybe_apply_equi_keys(
            graph,
            &mut cond,
            &mut kind,
            classified.equi_keys,
            &left_schema,
            &right_schema,
        )?;
        self.maybe_merge_join_residuals(
            graph,
            &mut cond,
            &mut kind,
            classified.join_residuals.as_slice(),
            &left_schema,
            &right_schema,
            filter_origin,
        )?;
        let strategy = if self.changed != changed_before {
            Deferred::pending()
        } else {
            join.strategy
        };
        let join_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: filtered_left,
                right: filtered_right,
                kind,
                condition: Deferred::Ready(cond),
                join_data_type: join.join_data_type,
                strategy,
            }),
            schema: join_schema.clone(),
            origin: join_origin,
        })?;
        self.maybe_wrap_top_filter(
            graph,
            join_id,
            classified.top_residuals.as_slice(),
            join_schema,
            filter_origin,
        )
    }
}

fn first_equi_key_null_safe(equi_keys: &[JoinKeyPair]) -> Option<bool> {
    if equi_keys.is_empty() {
        None
    } else {
        Some(equi_keys[0].null_safe)
    }
}

fn project_all_items_total(graph: &PlanGraph, project: &Project) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < project.items.len() {
        if let SelectItem::Expression { expression, .. } = &project.items[i]
            && !is_pure_total_expression(graph, *expression)
        {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn is_inner_join_kind(kind: JoinKind) -> bool {
    matches!(kind, JoinKind::Inner)
}

fn is_resolved_column_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    matches!(
        expr.kind,
        ExpressionKind::Column(ColumnReference::Resolved(_))
    )
}

fn substitution_is_column_passthrough(
    graph: &PlanGraph,
    subst: &[(AttributeId, ExpressionId)],
) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < subst.len() {
        if !is_resolved_column_expr(graph, subst[i].1) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn resolved_column_attr_with_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(AttributeId, DataTypeId)> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind else {
        return None;
    };
    let field = expr.field.as_ready()?;
    Some((attr_id, field.data_type))
}

type AttrPairs = Vec<(AttributeId, AttributeId)>;

fn build_equi_attr_maps(graph: &PlanGraph, equi_keys: &[JoinKeyPair]) -> (AttrPairs, AttrPairs) {
    let mut l_to_r: Vec<(AttributeId, AttributeId)> = Vec::new();
    let mut r_to_l: Vec<(AttributeId, AttributeId)> = Vec::new();
    let mut k = 0usize;
    while k < equi_keys.len() {
        if !equi_keys[k].null_safe
            && let Some((l_attr, l_dt)) = resolved_column_attr_with_type(graph, equi_keys[k].left)
            && let Some((r_attr, r_dt)) = resolved_column_attr_with_type(graph, equi_keys[k].right)
            && l_dt.0 == r_dt.0
        {
            l_to_r.push((l_attr, r_attr));
            r_to_l.push((r_attr, l_attr));
        }
        k += 1;
    }
    (l_to_r, r_to_l)
}

fn derive_mapped_side_predicates(
    graph: &mut PlanGraph,
    src_preds: &[ExpressionId],
    attr_map: &[(AttributeId, AttributeId)],
    target_schema: &RelationSchema,
) -> PlanResult<Vec<ExpressionId>> {
    let mut derived_list = Vec::new();
    let mut i = 0usize;
    while i < src_preds.len() {
        let pred = src_preds[i];
        let refs = collect_referenced_attributes(graph, pred)?;
        if !refs.is_empty() && all_attrs_mapped(refs.as_slice(), attr_map) {
            let derived = substitute_attributes(graph, pred, attr_map)?;
            let aligned = align_expression_column_nullability(graph, derived, target_schema, None)?;
            derived_list.push(aligned);
        }
        i += 1;
    }
    Ok(derived_list)
}

fn append_expr_ids(dst: &mut Vec<ExpressionId>, extra: &[ExpressionId]) {
    let mut i = 0usize;
    while i < extra.len() {
        dst.push(extra[i]);
        i += 1;
    }
}

fn maybe_propagate_equi_join_side_predicates(
    graph: &mut PlanGraph,
    can_propagate: bool,
    equi_keys: &[JoinKeyPair],
    left_only: Vec<ExpressionId>,
    right_only: Vec<ExpressionId>,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    if !can_propagate {
        return Ok((left_only, right_only));
    }
    propagate_equi_join_side_predicates(
        graph,
        equi_keys,
        left_only,
        right_only,
        left_schema,
        right_schema,
    )
}

fn propagate_equi_join_side_predicates(
    graph: &mut PlanGraph,
    equi_keys: &[JoinKeyPair],
    mut left_only: Vec<ExpressionId>,
    mut right_only: Vec<ExpressionId>,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    let (l_to_r, r_to_l) = build_equi_attr_maps(graph, equi_keys);
    if l_to_r.is_empty() {
        return Ok((left_only, right_only));
    }
    let extra_right = derive_mapped_side_predicates(
        graph,
        left_only.as_slice(),
        l_to_r.as_slice(),
        right_schema,
    )?;
    let extra_left = derive_mapped_side_predicates(
        graph,
        right_only.as_slice(),
        r_to_l.as_slice(),
        left_schema,
    )?;
    append_expr_ids(&mut right_only, extra_right.as_slice());
    append_expr_ids(&mut left_only, extra_left.as_slice());
    Ok((left_only, right_only))
}

fn attr_is_in_map(target: u32, map: &[(AttributeId, AttributeId)]) -> bool {
    let mut found = false;
    let mut m = 0usize;
    while !found && m < map.len() {
        if map[m].0.0 == target {
            found = true;
        }
        m += 1;
    }
    found
}

fn all_attrs_mapped(attrs: &[AttributeId], map: &[(AttributeId, AttributeId)]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < attrs.len() {
        if !attr_is_in_map(attrs[i].0, map) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn partition_project_conjuncts(
    graph: &mut PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    proj_volatile: bool,
    conjuncts: &[ExpressionId],
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    let single_conjunct = conjuncts.len() == 1;
    let proj_total = !proj_volatile && project_all_items_total(graph, project);
    let mut pushed = Vec::new();
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let conjunct = conjuncts[i];
        let mut did_push = false;
        let pure_total = is_pure_total_expression(graph, conjunct);
        let safe_fallible_single =
            single_conjunct && proj_total && !expr_is_volatile(graph, conjunct);
        if !proj_volatile
            && (pure_total || safe_fallible_single)
            && !expr_contains_input_file_metadata(graph, conjunct)
            && !expr_contains_lambda(graph, conjunct)
            && let Some(subst) = build_project_expr_substitution(graph, project, schema, conjunct)?
            && (pure_total || substitution_is_column_passthrough(graph, subst.as_slice()))
        {
            let rewritten = substitute_attribute_expressions(graph, conjunct, subst.as_slice())?;
            pushed.push(rewritten);
            did_push = true;
        }
        if !did_push {
            kept.push(conjunct);
        }
        i += 1;
    }
    Ok((pushed, kept))
}

fn partition_agg_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
    group_map: &[(AttributeId, ExpressionId)],
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    let mut pushed = Vec::new();
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        let mut did_push = false;
        if is_pure_total_expression(graph, c)
            && !expr_contains_input_file_metadata(graph, c)
            && !expr_contains_lambda(graph, c)
        {
            let refs = collect_referenced_attributes(graph, c)?;
            if !refs.is_empty() && all_attrs_in_map(refs.as_slice(), group_map) {
                let rewritten = substitute_attribute_expressions(graph, c, group_map)?;
                pushed.push(rewritten);
                did_push = true;
            }
        }
        if !did_push {
            kept.push(c);
        }
        i += 1;
    }
    Ok((pushed, kept))
}

fn partition_window_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    common_part_attrs: &[AttributeId],
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>)> {
    let mut pushed = Vec::new();
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        let mut did_push = false;
        if is_pure_total_expression(graph, c)
            && !expr_contains_input_file_metadata(graph, c)
            && !expr_contains_lambda(graph, c)
        {
            let refs = collect_referenced_attributes(graph, c)?;
            if !refs.is_empty() && all_attrs_in_slice(refs.as_slice(), common_part_attrs) {
                pushed.push(c);
                did_push = true;
            }
        }
        if !did_push {
            kept.push(c);
        }
        i += 1;
    }
    Ok((pushed, kept))
}

fn all_attrs_in_slice(attrs: &[AttributeId], allowed: &[AttributeId]) -> bool {
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < attrs.len() {
        if !allowed.contains(&attrs[i]) {
            ok = false;
        }
        i += 1;
    }
    ok
}

fn partition_join_cond_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    push_on_left: bool,
    push_on_right: bool,
) -> PlanResult<(Vec<ExpressionId>, Vec<ExpressionId>, Vec<ExpressionId>)> {
    let mut left_only = Vec::new();
    let mut right_only = Vec::new();
    let mut kept = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        let mut pushed = false;
        if is_pure_total_expression(graph, c) && !expr_contains_input_file_metadata(graph, c) {
            let refs = collect_referenced_attributes(graph, c)?;
            let all_left = !refs.is_empty() && all_attrs_in_schema(refs.as_slice(), left_schema);
            let all_right = !refs.is_empty() && all_attrs_in_schema(refs.as_slice(), right_schema);
            if push_on_left && all_left && !all_right {
                left_only.push(c);
                pushed = true;
            } else if push_on_right && all_right && !all_left {
                right_only.push(c);
                pushed = true;
            }
        }
        if !pushed {
            kept.push(c);
        }
        i += 1;
    }
    Ok((left_only, right_only, kept))
}

fn is_pushable_project_def_expr(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = alloc::vec![root];
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        if let Deferred::Ready(props) = expr.properties
            && props.volatile
        {
            return false;
        }
        match &expr.kind {
            ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::GroupingSet(_)
            | ExpressionKind::Lambda(_) => return false,
            _ => expr.push_children(&mut stack),
        }
    }
    !expr_contains_input_file_metadata(graph, root)
}

fn build_project_expr_substitution(
    graph: &PlanGraph,
    project: &Project,
    schema: &RelationSchema,
    predicate: ExpressionId,
) -> PlanResult<Option<Vec<(AttributeId, ExpressionId)>>> {
    let needed = collect_referenced_attributes(graph, predicate)?;
    let mut substitution = Vec::with_capacity(needed.len());
    let mut ok = true;
    let mut i = 0usize;
    while ok && i < needed.len() {
        let attribute_id = needed[i];
        match schema.find_position(attribute_id) {
            Some(pos) => match project.items.get(pos as usize) {
                Some(SelectItem::Expression { expression, .. }) => {
                    if !is_pushable_project_def_expr(graph, *expression)
                        || expr_contains_lambda(graph, *expression)
                    {
                        ok = false;
                    } else {
                        substitution.push((attribute_id, *expression));
                    }
                }
                _ => {
                    ok = false;
                }
            },
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    if ok { Ok(Some(substitution)) } else { Ok(None) }
}

fn all_attrs_in_map(attrs: &[AttributeId], map: &[(AttributeId, ExpressionId)]) -> bool {
    let mut i = 0usize;
    while i < attrs.len() {
        let mut found = false;
        let mut j = 0usize;
        while j < map.len() {
            if map[j].0 == attrs[i] {
                found = true;
                break;
            }
            j += 1;
        }
        if !found {
            return false;
        }
        i += 1;
    }
    true
}

fn collect_window_partition_col_attrs(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    out: &mut Vec<AttributeId>,
) {
    let mut i = 0usize;
    while i < exprs.len() {
        if let Some(p_expr) = graph.expression(exprs[i])
            && let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = p_expr.kind
            && !attr_slice_contains(out.as_slice(), attr_id)
        {
            out.push(attr_id);
        }
        i += 1;
    }
}

fn attr_slice_contains(slice: &[AttributeId], target: AttributeId) -> bool {
    let mut i = 0usize;
    while i < slice.len() {
        if slice[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

fn intersect_attr_lists(prev: &[AttributeId], part_cols: &[AttributeId]) -> Vec<AttributeId> {
    let mut next = Vec::new();
    let mut i = 0usize;
    while i < prev.len() {
        if attr_slice_contains(part_cols, prev[i]) {
            next.push(prev[i]);
        }
        i += 1;
    }
    next
}

fn window_item_partition_cols(graph: &PlanGraph, item_expr: ExpressionId) -> Vec<AttributeId> {
    let Some(expr) = graph.expression(item_expr) else {
        return Vec::new();
    };
    let ExpressionKind::Window(win_expr) = &expr.kind else {
        return Vec::new();
    };
    let WindowSpec::Inline {
        cluster_by,
        partition_by,
        ..
    } = &win_expr.spec
    else {
        return Vec::new();
    };
    let mut part_cols = Vec::new();
    collect_window_partition_col_attrs(graph, cluster_by.as_slice(), &mut part_cols);
    collect_window_partition_col_attrs(graph, partition_by.as_slice(), &mut part_cols);
    part_cols
}

fn common_window_partition_columns(graph: &PlanGraph, window: &WindowRelation) -> Vec<AttributeId> {
    if window.items.is_empty() {
        return Vec::new();
    }
    let mut common = window_item_partition_cols(graph, window.items[0].expression);
    if common.is_empty() {
        return Vec::new();
    }
    let mut i = 1usize;
    while i < window.items.len() {
        let part_cols = window_item_partition_cols(graph, window.items[i].expression);
        if part_cols.is_empty() {
            return Vec::new();
        }
        common = intersect_attr_lists(common.as_slice(), part_cols.as_slice());
        i += 1;
    }
    common
}

fn build_positional_attr_map(
    from: &RelationSchema,
    to: &RelationSchema,
) -> Option<Vec<(AttributeId, AttributeId)>> {
    if from.attributes.len() != to.attributes.len() {
        return None;
    }
    let mut map = Vec::with_capacity(from.attributes.len());
    let mut i = 0usize;
    while i < from.attributes.len() {
        if from.attributes[i].field.data_type != to.attributes[i].field.data_type
            || from.attributes[i].field.nullable != to.attributes[i].field.nullable
        {
            return None;
        }
        map.push((from.attributes[i].id, to.attributes[i].id));
        i += 1;
    }
    Some(map)
}

fn try_extract_join_equi_pair(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let (null_safe, left_expr, right_expr) = match expr.kind {
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left,
            right,
        } => (false, left, right),
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        } => (true, left, right),
        _ => return None,
    };
    let left_refs = collect_referenced_attributes(graph, left_expr).ok()?;
    let right_refs = collect_referenced_attributes(graph, right_expr).ok()?;
    if left_refs.is_empty() || right_refs.is_empty() {
        return None;
    }
    if all_attrs_in_schema(left_refs.as_slice(), left_schema)
        && all_attrs_in_schema(right_refs.as_slice(), right_schema)
        && !all_attrs_in_schema(left_refs.as_slice(), right_schema)
        && !all_attrs_in_schema(right_refs.as_slice(), left_schema)
    {
        return Some(JoinKeyPair {
            left: left_expr,
            right: right_expr,
            null_safe,
        });
    }
    if all_attrs_in_schema(left_refs.as_slice(), right_schema)
        && all_attrs_in_schema(right_refs.as_slice(), left_schema)
        && !all_attrs_in_schema(left_refs.as_slice(), left_schema)
        && !all_attrs_in_schema(right_refs.as_slice(), right_schema)
    {
        return Some(JoinKeyPair {
            left: right_expr,
            right: left_expr,
            null_safe,
        });
    }
    None
}

struct ClassifiedJoinConjuncts {
    left_only: Vec<ExpressionId>,
    right_only: Vec<ExpressionId>,
    equi_keys: Vec<JoinKeyPair>,
    join_residuals: Vec<ExpressionId>,
    top_residuals: Vec<ExpressionId>,
}

enum JoinConjunctDest {
    Left,
    Right,
    Equi(JoinKeyPair),
    JoinResidual,
    TopResidual,
}

fn classify_one_join_conjunct(
    graph: &PlanGraph,
    c: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    push_left: bool,
    push_right: bool,
    push_into_join: bool,
    target_null_safe: Option<bool>,
) -> PlanResult<(JoinConjunctDest, Option<bool>)> {
    if !is_pure_total_expression(graph, c) || expr_contains_input_file_metadata(graph, c) {
        let dest = if push_into_join {
            JoinConjunctDest::JoinResidual
        } else {
            JoinConjunctDest::TopResidual
        };
        return Ok((dest, target_null_safe));
    }
    let refs = collect_referenced_attributes(graph, c)?;
    if refs.is_empty() {
        let dest = if push_left {
            JoinConjunctDest::Left
        } else if push_right {
            JoinConjunctDest::Right
        } else {
            JoinConjunctDest::TopResidual
        };
        return Ok((dest, target_null_safe));
    }
    let all_left = all_attrs_in_schema(refs.as_slice(), left_schema);
    let all_right = all_attrs_in_schema(refs.as_slice(), right_schema);
    if push_left && all_left && !all_right {
        return Ok((JoinConjunctDest::Left, target_null_safe));
    }
    if push_right && all_right && !all_left {
        return Ok((JoinConjunctDest::Right, target_null_safe));
    }
    if push_into_join
        && let Some(pair) = try_extract_join_equi_pair(graph, c, left_schema, right_schema)
    {
        match target_null_safe {
            Some(ns) => {
                if ns == pair.null_safe {
                    return Ok((JoinConjunctDest::Equi(pair), target_null_safe));
                }
                return Ok((JoinConjunctDest::JoinResidual, target_null_safe));
            }
            None => {
                let next_ns = Some(pair.null_safe);
                return Ok((JoinConjunctDest::Equi(pair), next_ns));
            }
        }
    }
    let dest = if push_into_join {
        JoinConjunctDest::JoinResidual
    } else {
        JoinConjunctDest::TopResidual
    };
    Ok((dest, target_null_safe))
}

fn classify_join_filter_conjuncts(
    graph: &PlanGraph,
    conjuncts: &[ExpressionId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    push_left: bool,
    push_right: bool,
    push_into_join: bool,
    mut target_null_safe: Option<bool>,
) -> PlanResult<ClassifiedJoinConjuncts> {
    let mut left_only = Vec::new();
    let mut right_only = Vec::new();
    let mut equi_keys = Vec::new();
    let mut join_residuals = Vec::new();
    let mut top_residuals = Vec::new();
    let mut i = 0usize;
    while i < conjuncts.len() {
        let c = conjuncts[i];
        let (dest, next_ns) = classify_one_join_conjunct(
            graph,
            c,
            left_schema,
            right_schema,
            push_left,
            push_right,
            push_into_join,
            target_null_safe,
        )?;
        target_null_safe = next_ns;
        match dest {
            JoinConjunctDest::Left => left_only.push(c),
            JoinConjunctDest::Right => right_only.push(c),
            JoinConjunctDest::Equi(pair) => equi_keys.push(pair),
            JoinConjunctDest::JoinResidual => join_residuals.push(c),
            JoinConjunctDest::TopResidual => top_residuals.push(c),
        }
        i += 1;
    }
    Ok(ClassifiedJoinConjuncts {
        left_only,
        right_only,
        equi_keys,
        join_residuals,
        top_residuals,
    })
}
