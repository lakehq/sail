// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, CallArgument, ColumnReference, DataTypeId,
    Deferred, Distinct, Expression, ExpressionComparePolicy, ExpressionId, ExpressionKind, Field,
    Filter, Generate, Hint, Join, JoinCondition, JoinCriteriaSyntax, JoinDataType, JoinKeyPair,
    JoinKind, JoinStrategy, LateralJoin, Limit, Metadata, MonotonicId, Origin, PlanGraph,
    PlanIdScope, Project, Relation, RelationExtension, RelationId, RelationKind, RelationSchema,
    Repartition, RepartitionKind, Sample, Scan, SchemaPivot, SeededRandom, SeededRandomColumn,
    SelectItem, SetOperation, SharedCteRef, Sort, SortOrderExpression, SparkPartitionId,
    SubqueryAlias, SymbolId, Tail, TypedValue, Value, Values, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{
    ExpressionVisitor, RelationRewriter, WalkControl, require_mapped_relation, split_conjuncts,
    walk_expression_unique,
};

use crate::analysis::helpers::{flatten_grouping_expressions, relation_inputs_unchanged};
use crate::analysis::resolve_columns::ResolveColumnsRelationRewriter;
use crate::analysis::resolve_columns::display::{
    derive_spark_expression_name, extract_qualified_unresolved_leaf, is_extract_value_expression,
    push_decimal,
};
use crate::analysis::resolve_columns::expression::{
    find_column, find_column_optional, find_lateral_alias, is_hidden_metadata_field,
    resolved_column_attribute, schema_has_visible_name, upgrade_bound_project_metadata_in_schema,
};
use crate::analysis::resolve_columns::scope::{
    OuterBindContext, bind_outer_refs_in_expr_list, bind_outer_refs_in_expression_subqueries,
    bind_outer_refs_in_project_items, bind_outer_refs_in_relation_tree,
    bind_outer_refs_in_sort_orders, bind_outer_refs_in_window_items,
};

type ResolvedProjectItem = (SelectItem, Attribute, bool, Option<(SymbolId, AttributeId)>);

type ResolvedProjectItems = (
    RelationId,
    RelationSchema,
    Vec<SelectItem>,
    Vec<Attribute>,
    bool,
);

struct UsingJoinContext<'a> {
    left: RelationId,
    right: RelationId,
    kind: JoinKind,
    left_schema: &'a RelationSchema,
    right_schema: &'a RelationSchema,
    join_data_type: Option<JoinDataType>,
    strategy: Deferred<JoinStrategy>,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct UsingKeyProjectionContext<'a> {
    kind: JoinKind,
    coalesce_symbol: SymbolId,
    right_schema: &'a RelationSchema,
    join_schema: &'a RelationSchema,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct ProjectItemContext<'a> {
    child_schema: &'a RelationSchema,
    current_schema: &'a RelationSchema,
    lateral_aliases: &'a [(SymbolId, AttributeId)],
    position: usize,
    origin: Origin,
}

impl RelationRewriter for ResolveColumnsRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let rewritten = self.rewrite_relation(graph, id, relation, mapped)?;
        let idx = id.0 as usize;
        if idx < self.mapped_relations.len() {
            self.mapped_relations[idx] = Some(rewritten);
        }
        Ok(rewritten)
    }
}

impl ResolveColumnsRelationRewriter {
    fn outer_bind_context<'a>(&self, outer_schema: &'a RelationSchema) -> OuterBindContext<'a> {
        OuterBindContext {
            outer_schema,
            case_sensitive: self.case_sensitive,
            placeholder_null_type: self.placeholder_null_type,
        }
    }

    fn can_reuse_resolved_relation(relation: &Relation, mapped: &[Option<RelationId>]) -> bool {
        let is_wrapper = matches!(
            relation.kind,
            RelationKind::SubqueryAlias(_) | RelationKind::PlanIdScope(_) | RelationKind::Hint(_)
        );
        !is_wrapper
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
        let origin = relation.origin;
        if Self::can_reuse_resolved_relation(&relation, mapped) {
            return Ok(id);
        }
        match relation.kind {
            RelationKind::Scan(scan) => self.resolve_scan(graph, id, scan, relation.schema, origin),
            RelationKind::Empty(_) => {
                let schema = RelationSchema::new(Vec::new());
                if let Some(slot) = graph.relation_mut(id) {
                    slot.schema = Deferred::Ready(schema);
                }
                Ok(id)
            }
            RelationKind::Range(_) => self.resolve_range(graph, id),
            RelationKind::LocalRelation(_) | RelationKind::FragmentInput(_) => {
                let Deferred::Ready(_) = relation.schema else {
                    return Err(PlanError::UnresolvedSource { origin });
                };
                Ok(id)
            }
            RelationKind::Values(values) => self.resolve_values(graph, values, origin),
            RelationKind::Filter(filter) => self.resolve_filter(graph, filter, mapped, origin),
            RelationKind::Project(project) => self.resolve_project(graph, project, mapped, origin),
            RelationKind::Join(join) => self.resolve_join(graph, join, mapped, origin),
            RelationKind::LateralJoin(join) => {
                self.resolve_lateral_join(graph, join, mapped, origin)
            }
            RelationKind::Aggregate(aggregate) => {
                self.resolve_aggregate(graph, aggregate, mapped, origin)
            }
            RelationKind::Window(window) => {
                self.resolve_window_relation(graph, window, mapped, origin)
            }
            RelationKind::Sort(sort) => self.resolve_sort(graph, sort, mapped, origin),
            RelationKind::Limit(limit) => self.resolve_limit(graph, limit, mapped, origin),
            RelationKind::Distinct(distinct) => {
                self.resolve_distinct(graph, distinct, mapped, origin)
            }
            RelationKind::SetOperation(operation) => {
                self.resolve_set_op(graph, operation, mapped, origin)
            }
            RelationKind::Generate(generate) => {
                self.resolve_generate(graph, generate, mapped, origin)
            }
            RelationKind::Repartition(repartition) => {
                self.resolve_repartition(graph, repartition, mapped, origin)
            }
            RelationKind::Sample(sample) => self.resolve_sample(graph, sample, mapped, origin),
            RelationKind::Tail(tail) => self.resolve_tail(graph, tail, mapped, origin),
            RelationKind::MonotonicId(node) => {
                self.resolve_monotonic_id(graph, node, mapped, origin)
            }
            RelationKind::SparkPartitionId(node) => {
                self.resolve_spark_partition_id(graph, node, mapped, origin)
            }
            RelationKind::SeededRandom(node) => {
                self.resolve_seeded_random(graph, node, mapped, origin)
            }
            RelationKind::SchemaPivot(node) => {
                self.resolve_schema_pivot(graph, node, mapped, origin)
            }
            RelationKind::Extension(extension) => {
                self.resolve_extension(graph, extension, relation.schema, mapped, origin)
            }
            RelationKind::SharedCteRef(cte) => {
                self.resolve_shared_cte_ref(graph, cte, mapped, origin)
            }
            RelationKind::SubqueryAlias(alias) => {
                let mapped_input = require_mapped_relation(mapped, alias.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                graph.add_relation_detached(Relation {
                    kind: RelationKind::SubqueryAlias(SubqueryAlias {
                        input: mapped_input,
                        alias: alias.alias,
                        qualifier: alias.qualifier,
                        columns: alias.columns,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin,
                })
            }
            RelationKind::PlanIdScope(plan_scope) => {
                let mapped_input = require_mapped_relation(mapped, plan_scope.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                graph.add_relation_detached(Relation {
                    kind: RelationKind::PlanIdScope(PlanIdScope {
                        input: mapped_input,
                        plan_id: plan_scope.plan_id,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin,
                })
            }
            RelationKind::Hint(hint) => {
                let mapped_input = require_mapped_relation(mapped, hint.input, origin)?;
                let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Hint(Hint {
                        input: mapped_input,
                        name: hint.name,
                        parameters: hint.parameters,
                    }),
                    schema: Deferred::Ready(child_schema),
                    origin,
                })
            }
            _ => Err(PlanError::ConstraintViolation { origin }),
        }
    }

    fn resolve_shared_cte_ref(
        &self,
        graph: &mut PlanGraph,
        cte: SharedCteRef,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_body = require_mapped_relation(mapped, cte.body, origin)?;
        let body_schema = graph.require_relation_schema(mapped_body, origin)?.clone();
        let mut attrs = Vec::with_capacity(body_schema.attributes.len());
        let mut i = 0usize;
        while i < body_schema.attributes.len() {
            let attr_id = graph.allocate_attribute_id()?;
            attrs.push(Attribute {
                id: attr_id,
                field: body_schema.attributes[i].field.clone(),
            });
            i += 1;
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::SharedCteRef(SharedCteRef {
                id: cte.id,
                name: cte.name,
                body: mapped_body,
                renewed: cte.renewed,
                nested: cte.nested,
                from_view: cte.from_view,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes: attrs,
                metadata: body_schema.metadata,
            }),
            origin,
        })
    }

    fn resolve_scan(
        &self,
        graph: &mut PlanGraph,
        id: RelationId,
        scan: Scan,
        schema: Deferred<RelationSchema>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let Deferred::Ready(source_id) = scan.source else {
            return Err(PlanError::UnresolvedSource { origin });
        };
        let schema = match schema {
            Deferred::Ready(existing) => existing,
            Deferred::Pending(_) => {
                let source = graph.require_source(source_id, origin)?.clone();
                let attributes = graph.allocate_attributes(source.schema.fields.as_slice())?;
                RelationSchema {
                    attributes,
                    metadata: source.schema.metadata,
                }
            }
        };
        if let Some(slot) = graph.relation_mut(id) {
            slot.schema = Deferred::Ready(schema);
        }
        Ok(id)
    }

    fn resolve_range(&self, graph: &mut PlanGraph, id: RelationId) -> PlanResult<RelationId> {
        let id_symbol = graph.intern_symbol("id")?;
        let attribute_id = graph.allocate_attribute_id()?;
        let schema = RelationSchema::new(vec![Attribute {
            id: attribute_id,
            field: Field::new(id_symbol, self.int64_type, false),
        }]);
        if let Some(slot) = graph.relation_mut(id) {
            slot.schema = Deferred::Ready(schema);
        }
        Ok(id)
    }

    fn resolve_values(
        &self,
        graph: &mut PlanGraph,
        values: Values,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let empty_schema = RelationSchema::new(Vec::new());
        let resolved_rows =
            self.resolve_value_rows(graph, values.rows.as_slice(), &empty_schema)?;
        let column_count = if resolved_rows.is_empty() {
            0
        } else {
            resolved_rows[0].len()
        };
        let attributes = self.allocate_placeholder_columns(graph, column_count, "col", 1)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Values(Values {
                rows: resolved_rows,
            }),
            schema: Deferred::Ready(RelationSchema::new(attributes)),
            origin,
        })
    }

    fn resolve_filter(
        &self,
        graph: &mut PlanGraph,
        filter: Filter,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let predicate = self.resolve_expression(graph, filter.predicate, &child_schema, None)?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&child_schema);
            bind_outer_refs_in_expression_subqueries(graph, predicate, bind_context)?;
        }
        let mut out_schema = child_schema;
        upgrade_bound_project_metadata_in_schema(graph, &mut out_schema, &[predicate])?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: mapped_input,
                predicate,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }

    fn resolve_project(
        &self,
        graph: &mut PlanGraph,
        project: Project,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let (final_input, final_input_schema, items, attributes, all_passthrough) = self
            .resolve_project_items(
                graph,
                mapped_input,
                project.items.as_slice(),
                &child_schema,
                origin,
            )?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&final_input_schema);
            bind_outer_refs_in_project_items(graph, items.as_slice(), bind_context)?;
        }
        let metadata = if all_passthrough {
            child_schema.metadata
        } else {
            Metadata::empty()
        };
        let mut out_schema = RelationSchema {
            attributes,
            metadata,
        };
        let mut visible_exprs = Vec::new();
        let mut pi = 0usize;
        while pi < items.len() && pi < out_schema.attributes.len() {
            if !is_hidden_metadata_field(graph, &out_schema.attributes[pi].field)
                && let SelectItem::Expression { expression, .. } = items[pi]
            {
                visible_exprs.push(expression);
            }
            pi += 1;
        }
        upgrade_bound_project_metadata_in_schema(graph, &mut out_schema, visible_exprs.as_slice())?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: final_input,
                items,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }

    fn resolve_join(
        &self,
        graph: &mut PlanGraph,
        join: Join,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let combined_schema = concat_relation_schemas(&left_schema, &right_schema);

        match join.condition {
            Deferred::Pending(JoinCriteriaSyntax::None) => {
                let out_schema = build_join_output_schema(join.kind, &left_schema, &right_schema);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys: Vec::new(),
                            filter: None,
                            null_aware: false,
                        }),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
            Deferred::Pending(JoinCriteriaSyntax::On(expression)) => {
                let resolved_expr =
                    self.resolve_expression(graph, expression, &combined_schema, None)?;
                if self.allow_deferred_outer {
                    let bind_context = self.outer_bind_context(&combined_schema);
                    bind_outer_refs_in_expression_subqueries(graph, resolved_expr, bind_context)?;
                }
                let condition =
                    extract_join_condition(graph, resolved_expr, &left_schema, &right_schema)?;
                let out_schema = build_join_output_schema(join.kind, &left_schema, &right_schema);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(condition),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
            Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                let context = UsingJoinContext {
                    left,
                    right,
                    kind: join.kind,
                    left_schema: &left_schema,
                    right_schema: &right_schema,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                    origin,
                };
                self.resolve_using_join(graph, names.as_slice(), context)
            }
            Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                let names = find_natural_join_columns(
                    graph,
                    &left_schema,
                    &right_schema,
                    self.case_sensitive,
                );
                let context = UsingJoinContext {
                    left,
                    right,
                    kind: join.kind,
                    left_schema: &left_schema,
                    right_schema: &right_schema,
                    join_data_type: join.join_data_type,
                    strategy: join.strategy,
                    origin,
                };
                self.resolve_using_join(graph, names.as_slice(), context)
            }
            Deferred::Ready(condition) => {
                let equi_keys = self.resolve_join_keys(
                    graph,
                    condition.equi_keys.as_slice(),
                    &left_schema,
                    &right_schema,
                )?;
                let filter = match condition.filter {
                    Some(filter_expr) => {
                        Some(self.resolve_expression(graph, filter_expr, &combined_schema, None)?)
                    }
                    None => None,
                };
                let out_schema = build_join_output_schema(join.kind, &left_schema, &right_schema);
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Join(Join {
                        left,
                        right,
                        kind: join.kind,
                        condition: Deferred::Ready(JoinCondition {
                            equi_keys,
                            filter,
                            null_aware: condition.null_aware,
                        }),
                        join_data_type: join.join_data_type,
                        strategy: join.strategy,
                    }),
                    schema: Deferred::Ready(out_schema),
                    origin,
                })
            }
        }
    }

    fn resolve_using_join(
        &self,
        graph: &mut PlanGraph,
        using_names: &[SymbolId],
        context: UsingJoinContext<'_>,
    ) -> PlanResult<RelationId> {
        let (equi_keys, left_key_ids, right_key_ids) = build_using_join_keys(
            graph,
            using_names,
            context.left_schema,
            context.right_schema,
            self.case_sensitive,
            context.origin,
        )?;
        let join_schema =
            build_join_output_schema(context.kind, context.left_schema, context.right_schema);
        let join_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left: context.left,
                right: context.right,
                kind: context.kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type: context.join_data_type,
                strategy: context.strategy,
            }),
            schema: Deferred::Ready(join_schema.clone()),
            origin: context.origin,
        })?;
        if matches!(
            context.kind,
            JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::RightSemi
                | JoinKind::RightAnti
                | JoinKind::LeftMark
                | JoinKind::RightMark
        ) {
            return Ok(join_id);
        }
        let coalesce_symbol = graph.intern_symbol("coalesce")?;
        let key_projection_context = UsingKeyProjectionContext {
            kind: context.kind,
            coalesce_symbol,
            right_schema: context.right_schema,
            join_schema: &join_schema,
            origin: context.origin,
        };
        let (mut projection_items, mut projection_attributes) = build_using_key_projections(
            graph,
            key_projection_context,
            using_names,
            left_key_ids.as_slice(),
            right_key_ids.as_slice(),
        )?;
        append_non_key_join_projections(
            graph,
            join_schema.attributes.as_slice(),
            left_key_ids.as_slice(),
            right_key_ids.as_slice(),
            context.origin,
            &mut projection_items,
            &mut projection_attributes,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: join_id,
                items: projection_items,
            }),
            schema: Deferred::Ready(RelationSchema::new(projection_attributes)),
            origin: context.origin,
        })
    }

    fn resolve_lateral_join(
        &self,
        graph: &mut PlanGraph,
        join: LateralJoin,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&left_schema);
            bind_outer_refs_in_relation_tree(graph, right, bind_context)?;
        }
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let combined_schema = concat_relation_schemas(&left_schema, &right_schema);
        let condition = match join.condition {
            Some(condition_expr) => {
                Some(self.resolve_expression(graph, condition_expr, &combined_schema, None)?)
            }
            None => None,
        };
        let out_schema = build_join_output_schema(join.kind, &left_schema, &right_schema);
        graph.add_relation_detached(Relation {
            kind: RelationKind::LateralJoin(LateralJoin {
                left,
                right,
                kind: join.kind,
                condition,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }

    fn resolve_aggregate(
        &self,
        graph: &mut PlanGraph,
        aggregate: Aggregate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, aggregate.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let resolved_aggregates =
            self.resolve_expr_list(graph, aggregate.aggregates.as_slice(), &child_schema)?;
        let resolved_grouping = self.resolve_grouping_exprs(
            graph,
            aggregate.grouping.as_slice(),
            resolved_aggregates.as_slice(),
            &child_schema,
            aggregate.with_grouping_expressions,
            origin,
        )?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&child_schema);
            bind_outer_refs_in_expr_list(graph, resolved_grouping.as_slice(), bind_context)?;
            bind_outer_refs_in_expr_list(graph, resolved_aggregates.as_slice(), bind_context)?;
        }
        let mut attributes = Vec::new();
        if aggregate.with_grouping_expressions {
            let flat_grouping = flatten_resolved_grouping(graph, resolved_grouping.as_slice());
            self.append_grouping_output_attributes(
                graph,
                flat_grouping.as_slice(),
                &child_schema,
                &mut attributes,
            )?;
        }
        let base = attributes.len();
        self.append_aggregate_output_attributes(
            graph,
            resolved_aggregates.as_slice(),
            aggregate.aggregate_aliases.as_slice(),
            &child_schema,
            base,
            &mut attributes,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: mapped_input,
                grouping: resolved_grouping,
                aggregates: resolved_aggregates,
                aggregate_aliases: aggregate.aggregate_aliases,
                having: None,
                with_grouping_expressions: aggregate.with_grouping_expressions,
                mode: aggregate.mode,
                limit: aggregate.limit,
                slot_mapping: None,
            }),
            schema: Deferred::Ready(RelationSchema::new(attributes)),
            origin,
        })
    }

    fn resolve_window_relation(
        &self,
        graph: &mut PlanGraph,
        window: WindowRelation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let (items, out_schema) =
            self.resolve_window_items(graph, window.items.as_slice(), &child_schema)?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&child_schema);
            bind_outer_refs_in_window_items(graph, items.as_slice(), bind_context)?;
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Window(WindowRelation {
                input: mapped_input,
                items,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }

    fn resolve_sort(
        &self,
        graph: &mut PlanGraph,
        sort: Sort,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let order =
            self.resolve_sort_orders(graph, sort.order.as_slice(), &child_schema, origin)?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(&child_schema);
            bind_outer_refs_in_sort_orders(graph, order.as_slice(), bind_context)?;
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Sort(Sort {
                input: mapped_input,
                order,
                is_global: sort.is_global,
                fetch: sort.fetch,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_limit(
        &self,
        graph: &mut PlanGraph,
        limit: Limit,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, limit.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let resolved_skip = resolve_limit_bound(graph, limit.resolved_skip, limit.skip);
        let resolved_fetch = resolve_limit_bound(graph, limit.resolved_fetch, limit.fetch);
        graph.add_relation_detached(Relation {
            kind: RelationKind::Limit(Limit {
                input: mapped_input,
                skip: None,
                fetch: None,
                resolved_skip,
                resolved_fetch,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_distinct(
        &self,
        graph: &mut PlanGraph,
        distinct: Distinct,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, distinct.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let on_expressions = match distinct.on_expressions {
            Some(expressions) => {
                Some(self.resolve_expr_list(graph, expressions.as_slice(), &child_schema)?)
            }
            None => None,
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Distinct(Distinct {
                input: mapped_input,
                on_expressions,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_set_op(
        &self,
        graph: &mut PlanGraph,
        operation: SetOperation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, operation.left, origin)?;
        let right = require_mapped_relation(mapped, operation.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();

        if !operation.by_name {
            if left_schema.attributes.len() != right_schema.attributes.len() {
                return Err(PlanError::InvalidProjection { origin });
            }
            let out_attributes =
                allocate_fresh_attributes_like(graph, left_schema.attributes.as_slice())?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left,
                    right,
                    kind: operation.kind,
                    is_all: operation.is_all,
                    by_name: false,
                    allow_missing_columns: false,
                }),
                schema: Deferred::Ready(RelationSchema::new(out_attributes)),
                origin,
            });
        }

        // `UNION BY NAME` (with optional `ALLOW MISSING COLUMNS`): align both sides via `Project`.
        let target_names = collect_set_op_target_names(
            graph,
            &left_schema,
            &right_schema,
            operation.allow_missing_columns,
            self.case_sensitive,
            origin,
        )?;

        let aligned_left = self.align_set_op_side(
            graph,
            left,
            &left_schema,
            target_names.as_slice(),
            operation.allow_missing_columns,
            origin,
        )?;
        let aligned_right = self.align_set_op_side(
            graph,
            right,
            &right_schema,
            target_names.as_slice(),
            operation.allow_missing_columns,
            origin,
        )?;
        let aligned_left_schema = graph.require_relation_schema(aligned_left, origin)?.clone();
        let out_attributes =
            allocate_fresh_attributes_like(graph, aligned_left_schema.attributes.as_slice())?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SetOperation(SetOperation {
                left: aligned_left,
                right: aligned_right,
                kind: operation.kind,
                is_all: operation.is_all,
                by_name: false,
                allow_missing_columns: operation.allow_missing_columns,
            }),
            schema: Deferred::Ready(RelationSchema::new(out_attributes)),
            origin,
        })
    }

    fn resolve_generate(
        &self,
        graph: &mut PlanGraph,
        generate: Generate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, generate.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let generator = self.resolve_expression(graph, generate.generator, &child_schema, None)?;
        let mut attributes = child_schema.attributes.clone();
        for &column_name in &generate.column_names {
            let attribute_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attribute_id,
                field: Field::new(column_name, self.placeholder_null_type, true),
            });
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Generate(Generate {
                input: mapped_input,
                generator,
                outer: generate.outer,
                qualifier: generate.qualifier,
                column_names: generate.column_names,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata: child_schema.metadata,
            }),
            origin,
        })
    }

    fn resolve_repartition(
        &self,
        graph: &mut PlanGraph,
        repartition: Repartition,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, repartition.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let kind = match repartition.kind {
            RepartitionKind::RoundRobin => RepartitionKind::RoundRobin,
            RepartitionKind::Coalesce => RepartitionKind::Coalesce,
            RepartitionKind::Hash(expressions) => RepartitionKind::Hash(self.resolve_expr_list(
                graph,
                expressions.as_slice(),
                &child_schema,
            )?),
            RepartitionKind::Range { order } => RepartitionKind::Range {
                order: self.resolve_sort_orders(graph, order.as_slice(), &child_schema, origin)?,
            },
            other => other,
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Repartition(Repartition {
                input: mapped_input,
                kind,
                num_partitions: repartition.num_partitions,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_sample(
        &self,
        graph: &mut PlanGraph,
        sample: Sample,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, sample.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        graph.add_relation_detached(Relation {
            kind: RelationKind::Sample(Sample {
                input: mapped_input,
                lower_bound_bits: sample.lower_bound_bits,
                upper_bound_bits: sample.upper_bound_bits,
                with_replacement: sample.with_replacement,
                seed: sample.seed,
                deterministic_order: sample.deterministic_order,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_tail(
        &self,
        graph: &mut PlanGraph,
        tail: Tail,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, tail.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let resolved_limit = resolve_tail_limit(graph, tail.resolved_limit, tail.limit);
        let limit_expr = self.resolve_expression(graph, tail.limit, &child_schema, None)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Tail(Tail {
                input: mapped_input,
                limit: limit_expr,
                resolved_limit,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_monotonic_id(
        &self,
        graph: &mut PlanGraph,
        node: MonotonicId,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let mut schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let attribute_id = graph.allocate_attribute_id()?;
        schema.attributes.push(Attribute {
            id: attribute_id,
            field: Field::new(node.column_name, self.int64_type, false),
        });
        graph.add_relation_detached(Relation {
            kind: RelationKind::MonotonicId(MonotonicId {
                input: mapped_input,
                column_name: node.column_name,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn resolve_spark_partition_id(
        &self,
        graph: &mut PlanGraph,
        node: SparkPartitionId,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let mut schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let attribute_id = graph.allocate_attribute_id()?;
        schema.attributes.push(Attribute {
            id: attribute_id,
            field: Field::new(node.column_name, self.int32_type, false),
        });
        graph.add_relation_detached(Relation {
            kind: RelationKind::SparkPartitionId(SparkPartitionId {
                input: mapped_input,
                column_name: node.column_name,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn resolve_seeded_random_columns(
        &self,
        graph: &mut PlanGraph,
        columns: &[SeededRandomColumn],
        input_schema: &RelationSchema,
        schema: &mut RelationSchema,
    ) -> PlanResult<Vec<SeededRandomColumn>> {
        let mut resolved_columns = Vec::with_capacity(columns.len());
        let mut i = 0usize;
        while i < columns.len() {
            let col = &columns[i];
            let resolved_expr =
                self.resolve_expression(graph, col.expression, input_schema, None)?;
            let attr_id = graph.allocate_attribute_id()?;
            let field = resolve_seeded_random_column_field(
                graph,
                resolved_expr,
                col.name,
                self.float64_type,
            );
            schema.attributes.push(Attribute { id: attr_id, field });
            resolved_columns.push(SeededRandomColumn {
                name: col.name,
                expression: resolved_expr,
            });
            i += 1;
        }
        Ok(resolved_columns)
    }

    fn resolve_seeded_random(
        &self,
        graph: &mut PlanGraph,
        node: SeededRandom,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let input_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let mut schema = input_schema.clone();
        let resolved_columns = self.resolve_seeded_random_columns(
            graph,
            node.columns.as_slice(),
            &input_schema,
            &mut schema,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SeededRandom(SeededRandom {
                input: mapped_input,
                columns: resolved_columns,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn resolve_schema_pivot(
        &self,
        graph: &mut PlanGraph,
        node: SchemaPivot,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let mut attributes = Vec::with_capacity(node.names.len());
        for &name in &node.names {
            let attribute_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attribute_id,
                field: Field::new(name, self.utf8_type, true),
            });
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::SchemaPivot(SchemaPivot {
                input: mapped_input,
                names: node.names,
                values: node.values,
            }),
            schema: Deferred::Ready(RelationSchema::new(attributes)),
            origin,
        })
    }

    fn resolve_extension(
        &self,
        graph: &mut PlanGraph,
        extension: RelationExtension,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let inputs = remap_relation_ids(mapped, extension.inputs.as_slice(), origin)?;
        let schema = match schema {
            Deferred::Ready(schema) => schema,
            Deferred::Pending(_) => RelationSchema::new(Vec::new()),
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Extension(RelationExtension {
                site: extension.site,
                kind: extension.kind,
                payload_id: extension.payload_id,
                inputs,
                effect: extension.effect,
                volatile: extension.volatile,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn append_grouping_output_attributes(
        &self,
        graph: &mut PlanGraph,
        flat_grouping: &[(ExpressionId, bool)],
        child_schema: &RelationSchema,
        attributes: &mut Vec<Attribute>,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i < flat_grouping.len() {
            let (expression, from_grouping_set) = flat_grouping[i];
            let mut attribute =
                self.make_output_attribute(graph, expression, child_schema, i, None)?;
            if from_grouping_set {
                attribute.field.nullable = true;
            }
            attributes.push(attribute);
            i += 1;
        }
        Ok(())
    }

    fn append_aggregate_output_attributes(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        aliases: &[Option<SymbolId>],
        child_schema: &RelationSchema,
        base_position: usize,
        attributes: &mut Vec<Attribute>,
    ) -> PlanResult<()> {
        for (i, &expression) in expressions.iter().enumerate() {
            let alias = if i < aliases.len() { aliases[i] } else { None };
            let attribute = self.make_output_attribute(
                graph,
                expression,
                child_schema,
                base_position + i,
                alias,
            )?;
            attributes.push(attribute);
        }
        Ok(())
    }

    fn resolve_grouping_exprs(
        &self,
        graph: &mut PlanGraph,
        grouping: &[ExpressionId],
        resolved_aggregates: &[ExpressionId],
        child_schema: &RelationSchema,
        with_grouping_expressions: bool,
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        let group_by_ordinal =
            !with_grouping_expressions && graph.context().semantic.group_by_ordinal;
        let mut out = Vec::with_capacity(grouping.len());
        for &group_expr in grouping {
            if group_by_ordinal && let Some(ordinal) = extract_positive_ordinal(graph, group_expr) {
                let idx = ordinal - 1;
                if idx < resolved_aggregates.len() {
                    out.push(resolved_aggregates[idx]);
                    continue;
                }
            }
            out.push(self.resolve_expression(graph, group_expr, child_schema, None)?);
        }
        let _ = origin;
        Ok(out)
    }

    fn align_set_op_side(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        schema: &RelationSchema,
        target_names: &[SymbolId],
        allow_missing: bool,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mut items = Vec::with_capacity(target_names.len());
        let mut attributes = Vec::with_capacity(target_names.len());
        for &name in target_names {
            match find_column_optional(graph, schema, name, self.case_sensitive, origin)? {
                Some(attribute_id) => {
                    let attribute = schema
                        .find_attribute(attribute_id)
                        .cloned()
                        .ok_or(PlanError::UnresolvedColumn { origin })?;
                    let expression = graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        origin,
                    ))?;
                    let out_id = graph.allocate_attribute_id()?;
                    items.push(SelectItem::Expression {
                        expression,
                        alias: Some(name),
                        metadata: None,
                    });
                    attributes.push(Attribute {
                        id: out_id,
                        field: Field {
                            name,
                            data_type: attribute.field.data_type,
                            nullable: attribute.field.nullable,
                            metadata: attribute.field.metadata,
                        },
                    });
                }
                None if allow_missing => {
                    let null_expr = graph.add_expression(Expression::new(
                        ExpressionKind::Literal(TypedValue {
                            data_type: self.placeholder_null_type,
                            value: None,
                        }),
                        origin,
                    ))?;
                    let out_id = graph.allocate_attribute_id()?;
                    items.push(SelectItem::Expression {
                        expression: null_expr,
                        alias: Some(name),
                        metadata: None,
                    });
                    attributes.push(Attribute {
                        id: out_id,
                        field: Field::new(name, self.placeholder_null_type, true),
                    });
                }
                None => return Err(PlanError::UnresolvedColumn { origin }),
            }
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project { input, items }),
            schema: Deferred::Ready(RelationSchema::new(attributes)),
            origin,
        })
    }

    fn resolve_window_items(
        &self,
        graph: &mut PlanGraph,
        items: &[WindowItem],
        child_schema: &RelationSchema,
    ) -> PlanResult<(Vec<WindowItem>, RelationSchema)> {
        let mut resolved = Vec::with_capacity(items.len());
        let mut attributes = child_schema.attributes.clone();
        for item in items {
            let expression = self.resolve_expression(graph, item.expression, child_schema, None)?;
            let attribute_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attribute_id,
                field: Field::new(item.alias, self.placeholder_null_type, true),
            });
            resolved.push(WindowItem {
                expression,
                alias: item.alias,
            });
        }
        Ok((
            resolved,
            RelationSchema {
                attributes,
                metadata: child_schema.metadata.clone(),
            },
        ))
    }

    fn resolve_sort_orders(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpression],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<Vec<SortOrderExpression>> {
        if orders.len() == 1
            && is_unresolved_all_keyword(
                graph,
                orders[0].expression,
                child_schema,
                self.case_sensitive,
                origin,
            )?
        {
            let mut expanded = Vec::with_capacity(child_schema.attributes.len());
            for attribute in &child_schema.attributes {
                let expression = graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
                    origin,
                ))?;
                expanded.push(SortOrderExpression {
                    expression,
                    ascending: orders[0].ascending,
                    nulls_first: orders[0].nulls_first,
                    explicit_direction: orders[0].explicit_direction,
                    explicit_nulls: orders[0].explicit_nulls,
                });
            }
            return Ok(expanded);
        }
        let order_by_ordinal = graph.context().semantic.order_by_ordinal;
        let mut resolved = Vec::with_capacity(orders.len());
        for order in orders {
            let expression = if order_by_ordinal
                && let Some(ordinal) = extract_positive_ordinal(graph, order.expression)
            {
                let idx = ordinal - 1;
                let Some(attribute) = child_schema.attributes.get(idx) else {
                    return Err(PlanError::UnresolvedColumn { origin });
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
                    origin,
                ))?
            } else {
                self.resolve_expression(graph, order.expression, child_schema, None)?
            };
            resolved.push(SortOrderExpression {
                expression,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        }
        Ok(resolved)
    }

    fn resolve_project_items(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        items: &[SelectItem],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<ResolvedProjectItems> {
        let mut current_input = mapped_input;
        let mut current_schema = child_schema.clone();
        let mut resolved_items = Vec::with_capacity(items.len());
        let mut output_attributes = Vec::with_capacity(items.len());
        let mut used_ids = Vec::new();
        let mut committed_laterals = Vec::new();
        let mut pending_items = Vec::new();
        let mut pending_laterals = Vec::new();
        let mut all_passthrough = true;
        for (i, item) in items.iter().enumerate() {
            if !pending_laterals.is_empty()
                && select_item_references_pending_lateral(
                    graph,
                    item,
                    child_schema,
                    pending_laterals.as_slice(),
                    self.case_sensitive,
                )
            {
                let (flushed_relation, flushed_schema) = self.flush_lateral_project_layer(
                    graph,
                    current_input,
                    &current_schema,
                    pending_items.as_slice(),
                    &mut resolved_items,
                    origin,
                )?;
                current_input = flushed_relation;
                current_schema = flushed_schema;
                for &entry in &pending_laterals {
                    committed_laterals.push(entry);
                }
                pending_laterals.clear();
                pending_items.clear();
                all_passthrough = false;
            }
            let item_context = ProjectItemContext {
                child_schema,
                current_schema: &current_schema,
                lateral_aliases: committed_laterals.as_slice(),
                position: i,
                origin,
            };
            let (resolved_item, attribute, passthrough, lateral_entry) =
                self.resolve_project_item(graph, item, item_context, &mut used_ids)?;
            if !passthrough {
                all_passthrough = false;
            }
            if let Some(entry) = lateral_entry {
                pending_laterals.push(entry);
            }
            pending_items.push((i, resolved_item.clone(), attribute.clone()));
            resolved_items.push(resolved_item);
            output_attributes.push(attribute);
        }
        Ok((
            current_input,
            current_schema,
            resolved_items,
            output_attributes,
            all_passthrough,
        ))
    }

    fn flush_lateral_project_layer(
        &self,
        graph: &mut PlanGraph,
        current_input: RelationId,
        current_schema: &RelationSchema,
        pending_items: &[(usize, SelectItem, Attribute)],
        resolved_items: &mut [SelectItem],
        origin: Origin,
    ) -> PlanResult<(RelationId, RelationSchema)> {
        let mut layer_items =
            Vec::with_capacity(current_schema.attributes.len() + pending_items.len());
        let mut layer_attributes =
            Vec::with_capacity(current_schema.attributes.len() + pending_items.len());
        append_layer_passthrough_attrs(
            graph,
            current_schema.attributes.as_slice(),
            &mut layer_items,
            &mut layer_attributes,
            origin,
        )?;
        append_layer_pending_items(
            graph,
            pending_items,
            &mut layer_items,
            &mut layer_attributes,
            resolved_items,
            origin,
        )?;
        if self.allow_deferred_outer {
            let bind_context = self.outer_bind_context(current_schema);
            bind_outer_refs_in_project_items(graph, layer_items.as_slice(), bind_context)?;
        }
        let layer_schema = RelationSchema::new(layer_attributes);
        let relation_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: current_input,
                items: layer_items,
            }),
            schema: Deferred::Ready(layer_schema.clone()),
            origin,
        })?;
        Ok((relation_id, layer_schema))
    }

    fn resolve_project_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        context: ProjectItemContext<'_>,
        used_ids: &mut Vec<AttributeId>,
    ) -> PlanResult<ResolvedProjectItem> {
        let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = item
        else {
            return Err(PlanError::InvalidProjection {
                origin: context.origin,
            });
        };
        let dotted_unresolved_leaf = if alias.is_none() {
            extract_qualified_unresolved_leaf(graph, *expression)
        } else {
            None
        };
        let expression = self.resolve_expression(
            graph,
            *expression,
            context.child_schema,
            Some(context.lateral_aliases),
        )?;
        let resolved_attribute =
            resolved_column_attribute(graph, expression, context.current_schema);

        let (attribute, is_passthrough) = if let Some(input_attribute) = resolved_attribute {
            let output_id =
                if alias.is_none() && metadata.is_none() && !used_ids.contains(&input_attribute.id)
                {
                    input_attribute.id
                } else {
                    graph.allocate_attribute_id()?
                };
            used_ids.push(output_id);
            let name = alias.unwrap_or(input_attribute.field.name);
            let field_metadata = match metadata {
                Some(metadata) => metadata.clone(),
                None => input_attribute.field.metadata.clone(),
            };
            (
                Attribute {
                    id: output_id,
                    field: Field {
                        name,
                        data_type: input_attribute.field.data_type,
                        nullable: input_attribute.field.nullable,
                        metadata: field_metadata,
                    },
                },
                true,
            )
        } else {
            let output_id = graph.allocate_attribute_id()?;
            used_ids.push(output_id);
            let name = match alias {
                Some(alias) => *alias,
                None => {
                    if let Some(leaf) = dotted_unresolved_leaf
                        && is_extract_value_expression(graph, expression)
                    {
                        leaf
                    } else {
                        derive_spark_expression_name(
                            graph,
                            expression,
                            context.current_schema,
                            context.position,
                        )?
                    }
                }
            };
            let field_metadata = match metadata {
                Some(metadata) => metadata.clone(),
                None => Metadata::empty(),
            };
            (
                Attribute {
                    id: output_id,
                    field: Field {
                        name,
                        data_type: self.placeholder_null_type,
                        nullable: true,
                        metadata: field_metadata,
                    },
                },
                false,
            )
        };
        let lateral_entry = alias.map(|name| (name, attribute.id));
        Ok((
            SelectItem::Expression {
                expression,
                alias: *alias,
                metadata: metadata.clone(),
            },
            attribute,
            is_passthrough,
            lateral_entry,
        ))
    }

    fn make_output_attribute(
        &self,
        graph: &mut PlanGraph,
        expression: ExpressionId,
        child_schema: &RelationSchema,
        position: usize,
        alias: Option<SymbolId>,
    ) -> PlanResult<Attribute> {
        if let Some(input_attribute) = resolved_column_attribute(graph, expression, child_schema) {
            let id = graph.allocate_attribute_id()?;
            return Ok(Attribute {
                id,
                field: Field {
                    name: alias.unwrap_or(input_attribute.field.name),
                    data_type: input_attribute.field.data_type,
                    nullable: input_attribute.field.nullable,
                    metadata: input_attribute.field.metadata,
                },
            });
        }
        let id = graph.allocate_attribute_id()?;
        let name = match alias {
            Some(alias_symbol) => alias_symbol,
            None => derive_spark_expression_name(graph, expression, child_schema, position)?,
        };
        Ok(Attribute {
            id,
            field: Field::new(name, self.placeholder_null_type, true),
        })
    }

    fn allocate_placeholder_columns(
        &self,
        graph: &mut PlanGraph,
        count: usize,
        prefix: &str,
        start_index: usize,
    ) -> PlanResult<Vec<Attribute>> {
        let mut attributes = Vec::with_capacity(count);
        for i in 0..count {
            let mut name = String::from(prefix);
            push_decimal(&mut name, start_index + i);
            let symbol = graph.intern_symbol_owned(name)?;
            let id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id,
                field: Field::new(symbol, self.placeholder_null_type, true),
            });
        }
        Ok(attributes)
    }

    fn resolve_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: &[Vec<ExpressionId>],
        schema: &RelationSchema,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(self.resolve_expr_list(graph, row.as_slice(), schema)?);
        }
        Ok(out)
    }

    fn resolve_join_keys(
        &self,
        graph: &mut PlanGraph,
        keys: &[JoinKeyPair],
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
    ) -> PlanResult<Vec<JoinKeyPair>> {
        let mut out = Vec::with_capacity(keys.len());
        for pair in keys {
            out.push(JoinKeyPair {
                left: self.resolve_expression(graph, pair.left, left_schema, None)?,
                right: self.resolve_expression(graph, pair.right, right_schema, None)?,
                null_safe: pair.null_safe,
            });
        }
        Ok(out)
    }

    fn resolve_expr_list(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        schema: &RelationSchema,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(expressions.len());
        for &expression_id in expressions {
            out.push(self.resolve_expression(graph, expression_id, schema, None)?);
        }
        Ok(out)
    }
}

fn build_using_join_keys(
    graph: &mut PlanGraph,
    using_names: &[SymbolId],
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<JoinKeyPair>, Vec<AttributeId>, Vec<AttributeId>)> {
    let mut equi_keys = Vec::with_capacity(using_names.len());
    let mut left_key_ids = Vec::with_capacity(using_names.len());
    let mut right_key_ids = Vec::with_capacity(using_names.len());
    for &name in using_names {
        let (pair, left_id, right_id) = build_single_using_join_key(
            graph,
            name,
            left_schema,
            right_schema,
            case_sensitive,
            origin,
        )?;
        equi_keys.push(pair);
        left_key_ids.push(left_id);
        right_key_ids.push(right_id);
    }
    Ok((equi_keys, left_key_ids, right_key_ids))
}

fn build_single_using_join_key(
    graph: &mut PlanGraph,
    name: SymbolId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(JoinKeyPair, AttributeId, AttributeId)> {
    let left_id = find_column(graph, left_schema, name, case_sensitive, origin)?;
    let right_id = find_column(graph, right_schema, name, case_sensitive, origin)?;
    let left_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(left_id)),
        origin,
    ))?;
    let right_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(right_id)),
        origin,
    ))?;
    Ok((
        JoinKeyPair {
            left: left_expr,
            right: right_expr,
            null_safe: false,
        },
        left_id,
        right_id,
    ))
}

fn build_using_key_projections(
    graph: &mut PlanGraph,
    context: UsingKeyProjectionContext<'_>,
    using_names: &[SymbolId],
    left_key_ids: &[AttributeId],
    right_key_ids: &[AttributeId],
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let mut projection_items = Vec::with_capacity(using_names.len());
    let mut projection_attributes = Vec::with_capacity(using_names.len());
    for (i, &name) in using_names.iter().enumerate() {
        let (expression, attribute) = build_single_using_key_projection(
            graph,
            context,
            name,
            left_key_ids[i],
            right_key_ids[i],
        )?;
        projection_items.push(SelectItem::Expression {
            expression,
            alias: Some(name),
            metadata: None,
        });
        projection_attributes.push(attribute);
    }
    Ok((projection_items, projection_attributes))
}

fn build_single_using_key_projection(
    graph: &mut PlanGraph,
    context: UsingKeyProjectionContext<'_>,
    name: SymbolId,
    left_id: AttributeId,
    right_id: AttributeId,
) -> PlanResult<(ExpressionId, Attribute)> {
    let origin = context.origin;
    match context.kind {
        JoinKind::RightOuter => {
            let attribute = context
                .right_schema
                .find_attribute(right_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let expression = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(right_id)),
                origin,
            ))?;
            Ok((expression, attribute))
        }
        JoinKind::FullOuter => {
            let left_attribute = context
                .join_schema
                .find_attribute(left_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let left_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(left_id)),
                origin,
            ))?;
            let right_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(right_id)),
                origin,
            ))?;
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
                origin,
            )?;
            let out_id = graph.allocate_attribute_id()?;
            let attribute = Attribute {
                id: out_id,
                field: Field::new(name, left_attribute.field.data_type, true),
            };
            Ok((coalesced, attribute))
        }
        _ => {
            let attribute = context
                .join_schema
                .find_attribute(left_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let expression = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(left_id)),
                origin,
            ))?;
            Ok((expression, attribute))
        }
    }
}

fn resolve_seeded_random_column_field(
    graph: &PlanGraph,
    resolved_expr: ExpressionId,
    col_name: SymbolId,
    float64_type: DataTypeId,
) -> Field {
    let Some(f) = graph.expression_field(resolved_expr) else {
        return Field::new(col_name, float64_type, false);
    };
    Field {
        name: col_name,
        data_type: f.data_type,
        nullable: f.nullable,
        metadata: f.metadata.clone(),
    }
}

fn append_non_key_join_projections(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    left_key_ids: &[AttributeId],
    right_key_ids: &[AttributeId],
    origin: Origin,
    projection_items: &mut Vec<SelectItem>,
    projection_attributes: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for attribute in attributes {
        if !is_hidden_metadata_field(graph, &attribute.field)
            && !contains_attr_id(left_key_ids, attribute.id)
            && !contains_attr_id(right_key_ids, attribute.id)
        {
            let expression = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
                origin,
            ))?;
            projection_items.push(SelectItem::Expression {
                expression,
                alias: None,
                metadata: None,
            });
            projection_attributes.push(attribute.clone());
        }
    }
    Ok(())
}

fn contains_attr_id(ids: &[AttributeId], target: AttributeId) -> bool {
    sail_plan_core::graph::remap::slice_contains(ids, &target)
}

fn extract_unqualified_unresolved_name(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> Option<SymbolId> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expression.kind else {
        return None;
    };
    if !unresolved.qualifier.is_empty()
        || unresolved.resolved_index.is_some()
        || unresolved.plan_id.is_some()
    {
        return None;
    }
    Some(unresolved.name)
}

fn is_unresolved_all_keyword(
    graph: &mut PlanGraph,
    expression_id: ExpressionId,
    child_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<bool> {
    let Some(name) = extract_unqualified_unresolved_name(graph, expression_id) else {
        return Ok(false);
    };
    let all_symbol = graph.intern_symbol("all")?;
    if !graph.symbols().matches(name, all_symbol, false) {
        return Ok(false);
    }
    let matched = find_column_optional(graph, child_schema, name, case_sensitive, origin)?;
    Ok(matched.is_none())
}

fn resolve_limit_bound(
    graph: &PlanGraph,
    resolved: Option<u64>,
    expression: Option<ExpressionId>,
) -> Option<u64> {
    match resolved {
        Some(value) => Some(value),
        None => match expression {
            Some(expr_id) => extract_non_negative_u64(graph, expr_id),
            None => None,
        },
    }
}

fn resolve_tail_limit(
    graph: &PlanGraph,
    existing: Option<u64>,
    expression_id: ExpressionId,
) -> Option<u64> {
    match existing {
        Some(value) => Some(value),
        None => extract_non_negative_u64(graph, expression_id),
    }
}

fn collect_set_op_target_names(
    graph: &PlanGraph,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
    allow_missing_columns: bool,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Vec<SymbolId>> {
    let mut target_names = Vec::with_capacity(left_schema.attributes.len());
    for attribute in &left_schema.attributes {
        target_names.push(attribute.field.name);
    }
    if allow_missing_columns {
        append_missing_target_names(
            graph,
            right_schema.attributes.as_slice(),
            case_sensitive,
            &mut target_names,
        );
    } else if left_schema.attributes.len() != right_schema.attributes.len() {
        return Err(PlanError::InvalidProjection { origin });
    }
    Ok(target_names)
}

fn append_missing_target_names(
    graph: &PlanGraph,
    right_attributes: &[Attribute],
    case_sensitive: bool,
    target_names: &mut Vec<SymbolId>,
) {
    for attribute in right_attributes {
        if !contains_name(
            graph,
            target_names.as_slice(),
            attribute.field.name,
            case_sensitive,
        ) {
            target_names.push(attribute.field.name);
        }
    }
}

fn append_layer_passthrough_attrs(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    layer_items: &mut Vec<SelectItem>,
    layer_attributes: &mut Vec<Attribute>,
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < attributes.len() {
        let attribute = &attributes[i];
        let column = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
            origin,
        ))?;
        layer_items.push(SelectItem::Expression {
            expression: column,
            alias: None,
            metadata: None,
        });
        layer_attributes.push(attribute.clone());
        i += 1;
    }
    Ok(())
}

fn append_layer_pending_items(
    graph: &mut PlanGraph,
    pending_items: &[(usize, SelectItem, Attribute)],
    layer_items: &mut Vec<SelectItem>,
    layer_attributes: &mut Vec<Attribute>,
    resolved_items: &mut [SelectItem],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < pending_items.len() {
        let (item_idx, pending_item, pending_attribute) = &pending_items[i];
        if !attrs_contain_id(layer_attributes.as_slice(), pending_attribute.id) {
            layer_items.push(pending_item.clone());
            layer_attributes.push(pending_attribute.clone());
            let passthrough_column = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(pending_attribute.id)),
                origin,
            ))?;
            if *item_idx < resolved_items.len() {
                resolved_items[*item_idx] = SelectItem::Expression {
                    expression: passthrough_column,
                    alias: None,
                    metadata: None,
                };
            }
        }
        i += 1;
    }
    Ok(())
}

fn attrs_contain_id(attributes: &[Attribute], target: AttributeId) -> bool {
    for attribute in attributes {
        if attribute.id == target {
            return true;
        }
    }
    false
}

fn select_item_references_pending_lateral(
    graph: &PlanGraph,
    item: &SelectItem,
    input_schema: &RelationSchema,
    pending_laterals: &[(SymbolId, AttributeId)],
    case_sensitive: bool,
) -> bool {
    let SelectItem::Expression { expression, .. } = item else {
        return false;
    };
    let mut stack = Vec::new();
    let mut visited = vec![false; graph.expressions().len()];
    stack.push(*expression);
    while let Some(expression_id) = stack.pop() {
        let idx = expression_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expression) = graph.expression(expression_id) else {
            continue;
        };
        if expr_references_pending_lateral(
            graph,
            expression,
            input_schema,
            pending_laterals,
            case_sensitive,
        ) {
            return true;
        }
        expression.push_children(&mut stack);
    }
    false
}

fn first_qualifier_or_name(qualifier: &[SymbolId], name: SymbolId) -> SymbolId {
    if qualifier.is_empty() {
        name
    } else {
        qualifier[0]
    }
}

fn expr_references_pending_lateral(
    graph: &PlanGraph,
    expression: &Expression,
    input_schema: &RelationSchema,
    pending_laterals: &[(SymbolId, AttributeId)],
    case_sensitive: bool,
) -> bool {
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expression.kind else {
        return false;
    };
    if unresolved.is_metadata_column || unresolved.resolved_index.is_some() {
        return false;
    }
    let symbol = first_qualifier_or_name(unresolved.qualifier.as_slice(), unresolved.name);
    !schema_has_visible_name(graph, input_schema, symbol, case_sensitive)
        && find_lateral_alias(graph, pending_laterals, symbol, case_sensitive).is_some()
}

fn extract_join_condition(
    graph: &mut PlanGraph,
    predicate: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> PlanResult<JoinCondition> {
    let conjuncts = split_conjuncts(graph, predicate)?;
    let mut equi_keys = Vec::new();
    let mut residuals = Vec::new();
    for conjunct in conjuncts {
        if let Some(pair) = try_extract_equi_key(graph, conjunct, left_schema, right_schema) {
            equi_keys.push(pair);
        } else {
            residuals.push(conjunct);
        }
    }
    let filter = combine_raw_conjuncts(graph, residuals.as_slice())?;
    Ok(JoinCondition {
        equi_keys,
        filter,
        null_aware: false,
    })
}

fn try_extract_equi_key(
    graph: &PlanGraph,
    expression_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expression = graph.expression(expression_id)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expression.kind
    else {
        return None;
    };
    let null_safe = match operator {
        BinaryOperator::Equal => false,
        BinaryOperator::IsNotDistinctFrom => true,
        _ => return None,
    };
    let (left_uses_left, left_uses_right) = expr_side_usage(graph, left, left_schema, right_schema);
    let (right_uses_left, right_uses_right) =
        expr_side_usage(graph, right, left_schema, right_schema);
    if left_uses_left && !left_uses_right && !right_uses_left && right_uses_right {
        Some(JoinKeyPair {
            left,
            right,
            null_safe,
        })
    } else if !left_uses_left && left_uses_right && right_uses_left && !right_uses_right {
        Some(JoinKeyPair {
            left: right,
            right: left,
            null_safe,
        })
    } else {
        None
    }
}

fn expr_side_usage(
    graph: &PlanGraph,
    root: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> (bool, bool) {
    let mut visitor = JoinSidesVisitor {
        left_schema,
        right_schema,
        has_left: false,
        has_right: false,
    };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    (visitor.has_left, visitor.has_right)
}

struct JoinSidesVisitor<'a> {
    left_schema: &'a RelationSchema,
    right_schema: &'a RelationSchema,
    has_left: bool,
    has_right: bool,
}

impl ExpressionVisitor for JoinSidesVisitor<'_> {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expression: &Expression,
    ) -> PlanResult<WalkControl> {
        if let ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) = expression.kind {
            if self.left_schema.find_attribute(attribute_id).is_some() {
                self.has_left = true;
            }
            if self.right_schema.find_attribute(attribute_id).is_some() {
                self.has_right = true;
            }
            if self.has_left && self.has_right {
                return Ok(WalkControl::Stop);
            }
            return Ok(WalkControl::SkipChildren);
        }
        Ok(WalkControl::Continue)
    }
}

fn combine_raw_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
) -> PlanResult<Option<ExpressionId>> {
    if conjuncts.is_empty() {
        return Ok(None);
    }
    let mut accumulator = conjuncts[0];
    for &conjunct in &conjuncts[1..] {
        accumulator = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: accumulator,
                right: conjunct,
            },
            Origin::none(),
        ))?;
    }
    Ok(Some(accumulator))
}

fn concat_relation_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    for attribute in &left.attributes {
        attributes.push(attribute.clone());
    }
    for attribute in &right.attributes {
        attributes.push(attribute.clone());
    }
    RelationSchema::new(attributes)
}

fn make_nullable_attributes(attributes: &[Attribute]) -> Vec<Attribute> {
    let mut out = Vec::with_capacity(attributes.len());
    for attribute in attributes {
        out.push(Attribute {
            id: attribute.id,
            field: Field {
                name: attribute.field.name,
                data_type: attribute.field.data_type,
                nullable: true,
                metadata: attribute.field.metadata.clone(),
            },
        });
    }
    out
}

fn build_join_output_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right.clone(),
        JoinKind::Inner | JoinKind::Cross => concat_relation_schemas(left, right),
        JoinKind::LeftOuter => {
            let right_null =
                RelationSchema::new(make_nullable_attributes(right.attributes.as_slice()));
            concat_relation_schemas(left, &right_null)
        }
        JoinKind::RightOuter => {
            let left_null =
                RelationSchema::new(make_nullable_attributes(left.attributes.as_slice()));
            concat_relation_schemas(&left_null, right)
        }
        JoinKind::FullOuter => {
            let left_null =
                RelationSchema::new(make_nullable_attributes(left.attributes.as_slice()));
            let right_null =
                RelationSchema::new(make_nullable_attributes(right.attributes.as_slice()));
            concat_relation_schemas(&left_null, &right_null)
        }
    }
}

fn find_natural_join_columns(
    graph: &PlanGraph,
    left: &RelationSchema,
    right: &RelationSchema,
    case_sensitive: bool,
) -> Vec<SymbolId> {
    let mut common = Vec::new();
    for attribute in &left.attributes {
        if schema_has_name(graph, right, attribute.field.name, case_sensitive) {
            common.push(attribute.field.name);
        }
    }
    common
}

fn schema_has_name(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for attribute in &schema.attributes {
        if graph
            .symbols()
            .matches(attribute.field.name, name, case_sensitive)
        {
            return true;
        }
    }
    false
}

fn contains_name(
    graph: &PlanGraph,
    names: &[SymbolId],
    target: SymbolId,
    case_sensitive: bool,
) -> bool {
    for &name in names {
        if graph.symbols().matches(name, target, case_sensitive) {
            return true;
        }
    }
    false
}

fn allocate_fresh_attributes_like(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
) -> PlanResult<Vec<Attribute>> {
    let mut out = Vec::with_capacity(attributes.len());
    for attribute in attributes {
        let id = graph.allocate_attribute_id()?;
        out.push(Attribute {
            id,
            field: attribute.field.clone(),
        });
    }
    Ok(out)
}

fn remap_relation_ids(
    mapped: &[Option<RelationId>],
    inputs: &[RelationId],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(inputs.len());
    for &id in inputs {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

fn extract_positive_ordinal(graph: &PlanGraph, id: ExpressionId) -> Option<usize> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value = graph.value(typed_value.value?)?;
    match *value {
        Value::Int32(number) if number > 0 => Some(number as usize),
        Value::Int64(number) if number > 0 => Some(number as usize),
        _ => None,
    }
}

fn extract_non_negative_u64(graph: &PlanGraph, id: ExpressionId) -> Option<u64> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Literal(typed_value) = expression.kind else {
        return None;
    };
    let value = graph.value(typed_value.value?)?;
    match *value {
        Value::Int32(number) if number >= 0 => Some(number as u64),
        Value::Int64(number) if number >= 0 => Some(number as u64),
        Value::UInt32(number) => Some(number as u64),
        Value::UInt64(number) => Some(number),
        _ => None,
    }
}

fn flatten_resolved_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<(ExpressionId, bool)> {
    flatten_grouping_expressions(graph, grouping, ExpressionComparePolicy::BoundStructure)
}
