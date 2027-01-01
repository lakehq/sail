// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, CastNaming, ColumnReference, DataType, DataTypeId, Deferred, Distinct,
    Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field, Filter, FunctionCall,
    FunctionKind, Generate, Hint, Join, JoinCondition, JoinKeyPair, LateralJoin, Limit, Metadata,
    MonotonicId, Origin, PlanGraph, PlanIdScope, Project, Relation, RelationExtension, RelationId,
    RelationKind, RelationSchema, Repartition, RepartitionKind, Sample, SchemaPivot, SeededRandom,
    SeededRandomColumn, SelectItem, SetOperation, SharedCteRef, Sort, SortOrderExpression,
    SparkPartitionId, SubqueryAlias, SymbolId, Tail, Values, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{RelationRewriter, require_mapped_relation};

use crate::analysis::type_check::coercion::{
    find_comparison_type, wrap_cast, wrap_cast_with_naming,
};
use crate::analysis::type_check::schema::{
    build_value_row_attributes, compute_join_schema, compute_set_op_columns,
    compute_value_row_column_types, concat_schemas, update_aggregate_schema,
    update_generate_schema,
};
use crate::analysis::type_check::{
    TypeCheckRelationRewriter, clone_expression_field, record_relation_attributes,
    strip_column_metadata,
};

impl RelationRewriter for TypeCheckRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let input_has_pending = !self.strict
            && relation_inputs_have_pending(&relation.kind, self.relation_has_pending.as_slice());
        self.defer_current_relation = input_has_pending;
        let rewritten = self.rewrite_relation(graph, id, relation, mapped)?;
        self.defer_current_relation = false;
        let has_pending = !self.strict
            && (input_has_pending || relation_direct_has_pending_function(graph, rewritten));
        if !has_pending {
            record_relation_attributes(graph, rewritten, &mut self.known_attributes);
        }
        let idx = id.0 as usize;
        if idx < self.mapped_relations.len() {
            self.mapped_relations[idx] = Some(rewritten);
        }
        if idx < self.relation_has_pending.len() {
            self.relation_has_pending[idx] = has_pending;
        }
        Ok(rewritten)
    }
}

impl TypeCheckRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        match relation.kind {
            RelationKind::Scan(_)
            | RelationKind::Empty(_)
            | RelationKind::Range(_)
            | RelationKind::LocalRelation(_)
            | RelationKind::FragmentInput(_) => Ok(id),
            RelationKind::Values(values) => {
                self.type_check_values(graph, values, relation.schema, origin)
            }
            RelationKind::Filter(filter) => self.type_check_filter(graph, filter, mapped, origin),
            RelationKind::Project(project) => {
                self.type_check_project(graph, project, relation.schema, mapped, origin)
            }
            RelationKind::Join(join) => self.type_check_join(graph, join, mapped, origin),
            RelationKind::LateralJoin(join) => {
                self.type_check_lateral_join(graph, join, mapped, origin)
            }
            RelationKind::Aggregate(aggregate) => {
                self.type_check_aggregate(graph, aggregate, relation.schema, mapped, origin)
            }
            RelationKind::Window(window) => {
                self.type_check_window_relation(graph, window, relation.schema, mapped, origin)
            }
            RelationKind::Sort(sort) => self.type_check_sort(graph, sort, mapped, origin),
            RelationKind::Limit(limit) => self.type_check_limit(graph, limit, mapped, origin),
            RelationKind::Distinct(distinct) => {
                self.type_check_distinct(graph, distinct, mapped, origin)
            }
            RelationKind::SetOperation(operation) => {
                self.type_check_set_op(graph, operation, relation.schema, mapped, origin)
            }
            RelationKind::Generate(generate) => {
                self.type_check_generate(graph, generate, relation.schema, mapped, origin)
            }
            RelationKind::Repartition(repartition) => {
                self.type_check_repartition(graph, repartition, mapped, origin)
            }
            RelationKind::Sample(sample) => self.type_check_sample(graph, sample, mapped, origin),
            RelationKind::Tail(tail) => self.type_check_tail(graph, tail, mapped, origin),
            RelationKind::MonotonicId(node) => {
                self.type_check_monotonic_id(graph, node, relation.schema, mapped, origin)
            }
            RelationKind::SparkPartitionId(node) => {
                self.type_check_spark_partition_id(graph, node, relation.schema, mapped, origin)
            }
            RelationKind::SeededRandom(node) => {
                self.type_check_seeded_random(graph, node, relation.schema, mapped, origin)
            }
            RelationKind::SchemaPivot(node) => {
                self.type_check_schema_pivot(graph, node, relation.schema, mapped, origin)
            }
            RelationKind::Extension(extension) => {
                self.type_check_extension(graph, extension, relation.schema, mapped, origin)
            }
            RelationKind::SharedCteRef(cte) => {
                self.type_check_shared_cte_ref(graph, cte, relation.schema, mapped, origin)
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

    fn type_check_shared_cte_ref(
        &mut self,
        graph: &mut PlanGraph,
        cte: SharedCteRef,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_body = require_mapped_relation(mapped, cte.body, origin)?;
        let body_schema = graph.require_relation_schema(mapped_body, origin)?.clone();
        let out_schema = merge_shared_cte_schema(schema, body_schema);
        graph.add_relation_detached(Relation {
            kind: RelationKind::SharedCteRef(SharedCteRef {
                id: cte.id,
                name: cte.name,
                body: mapped_body,
                renewed: cte.renewed,
                nested: cte.nested,
                from_view: cte.from_view,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
    }

    fn type_check_values(
        &mut self,
        graph: &mut PlanGraph,
        values: Values,
        schema: Deferred<RelationSchema>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let empty_schema = RelationSchema::new(Vec::new());
        let typed_rows =
            self.type_check_value_rows(graph, values.rows.as_slice(), &empty_schema)?;
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let (coerced_rows, attributes) = self.coerce_value_rows(
            graph,
            typed_rows,
            existing_schema.attributes.as_slice(),
            origin,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Values(Values { rows: coerced_rows }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_filter(
        &mut self,
        graph: &mut PlanGraph,
        filter: Filter,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let predicate = self.type_check_expression(graph, filter.predicate, &child_schema)?;
        let predicate = self.ensure_boolean_predicate(graph, predicate, origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: mapped_input,
                predicate,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn type_check_project(
        &mut self,
        graph: &mut PlanGraph,
        project: Project,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let (items, attributes) = self.type_check_project_items(
            graph,
            project.items.as_slice(),
            existing_schema.attributes.as_slice(),
            &child_schema,
            origin,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_join(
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
        let combined = concat_schemas(&left_schema, &right_schema);
        let Deferred::Ready(condition) = join.condition else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        let equi_keys = self.type_check_join_keys(
            graph,
            condition.equi_keys.as_slice(),
            &left_schema,
            &right_schema,
            origin,
        )?;
        let filter = match condition.filter {
            Some(filter_expr) => {
                let checked = self.type_check_expression(graph, filter_expr, &combined)?;
                Some(self.ensure_boolean_predicate(graph, checked, origin)?)
            }
            None => None,
        };
        let out_schema = compute_join_schema(join.kind, &left_schema, &right_schema);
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

    fn type_check_lateral_join(
        &mut self,
        graph: &mut PlanGraph,
        join: LateralJoin,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let combined = concat_schemas(&left_schema, &right_schema);
        let condition = match join.condition {
            Some(condition_expr) => {
                let checked = self.type_check_expression(graph, condition_expr, &combined)?;
                Some(self.ensure_boolean_predicate(graph, checked, origin)?)
            }
            None => None,
        };
        let out_schema = compute_join_schema(join.kind, &left_schema, &right_schema);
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

    fn type_check_aggregate(
        &mut self,
        graph: &mut PlanGraph,
        aggregate: Aggregate,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, aggregate.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let grouping =
            self.type_check_expr_list(graph, aggregate.grouping.as_slice(), &child_schema)?;
        let aggregates =
            self.type_check_expr_list(graph, aggregate.aggregates.as_slice(), &child_schema)?;
        check_no_disallowed_volatile_in_aggregates(
            graph,
            aggregates.as_slice(),
            grouping.as_slice(),
        )?;
        let attributes = update_aggregate_schema(
            graph,
            grouping.as_slice(),
            aggregates.as_slice(),
            aggregate.with_grouping_expressions,
            existing_schema.attributes.as_slice(),
        );
        graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: mapped_input,
                grouping,
                aggregates,
                aggregate_aliases: aggregate.aggregate_aliases,
                having: None,
                with_grouping_expressions: aggregate.with_grouping_expressions,
                mode: aggregate.mode,
                limit: aggregate.limit,
                slot_mapping: None,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_window_relation(
        &mut self,
        graph: &mut PlanGraph,
        window: WindowRelation,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, window.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let (items, attributes) = self.type_check_window_items(
            graph,
            window.items.as_slice(),
            &child_schema,
            existing_schema.attributes.as_slice(),
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Window(WindowRelation {
                input: mapped_input,
                items,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_sort(
        &mut self,
        graph: &mut PlanGraph,
        sort: Sort,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let order = self.type_check_sort_orders(graph, sort.order.as_slice(), &child_schema)?;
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

    fn type_check_limit(
        &mut self,
        graph: &mut PlanGraph,
        limit: Limit,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, limit.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        graph.add_relation_detached(Relation {
            kind: RelationKind::Limit(Limit {
                input: mapped_input,
                skip: limit.skip,
                fetch: limit.fetch,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn type_check_distinct(
        &mut self,
        graph: &mut PlanGraph,
        distinct: Distinct,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, distinct.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let on_expressions = match distinct.on_expressions {
            Some(expressions) => {
                Some(self.type_check_expr_list(graph, expressions.as_slice(), &child_schema)?)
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

    fn type_check_set_op(
        &self,
        graph: &mut PlanGraph,
        operation: SetOperation,
        existing_schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, operation.left, origin)?;
        let right = require_mapped_relation(mapped, operation.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let Deferred::Ready(existing) = existing_schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        if self.defer_current_relation {
            return graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left,
                    right,
                    kind: operation.kind,
                    is_all: operation.is_all,
                    by_name: operation.by_name,
                    allow_missing_columns: operation.allow_missing_columns,
                }),
                schema: Deferred::Ready(existing),
                origin,
            });
        }
        if left_schema.attributes.len() != right_schema.attributes.len() {
            return Err(PlanError::InvalidProjection { origin });
        }
        let (common_types, out_attributes, need_left_cast, need_right_cast) =
            compute_set_op_columns(
                graph,
                left_schema.attributes.as_slice(),
                right_schema.attributes.as_slice(),
                existing.attributes.as_slice(),
                operation.allow_missing_columns,
                origin,
            )?;
        let cast_naming = if operation.allow_missing_columns {
            CastNaming::ByName
        } else {
            CastNaming::Cast
        };
        let left = if need_left_cast {
            wrap_cast_projection_with_naming(
                graph,
                left,
                &left_schema,
                common_types.as_slice(),
                cast_naming,
                origin,
            )?
        } else {
            left
        };
        let right = if need_right_cast {
            wrap_cast_projection_with_naming(
                graph,
                right,
                &right_schema,
                common_types.as_slice(),
                cast_naming,
                origin,
            )?
        } else {
            right
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::SetOperation(SetOperation {
                left,
                right,
                kind: operation.kind,
                is_all: operation.is_all,
                by_name: operation.by_name,
                allow_missing_columns: false,
            }),
            schema: Deferred::Ready(RelationSchema::new(out_attributes)),
            origin,
        })
    }

    fn type_check_generate(
        &mut self,
        graph: &mut PlanGraph,
        generate: Generate,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, generate.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let generator = self.type_check_expression(graph, generate.generator, &child_schema)?;
        let attributes = update_generate_schema(
            graph,
            generator,
            generate.outer,
            &child_schema,
            existing_schema.attributes.as_slice(),
        )?;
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
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_repartition(
        &mut self,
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
            RepartitionKind::Hash(expressions) => RepartitionKind::Hash(
                self.type_check_expr_list(graph, expressions.as_slice(), &child_schema)?,
            ),
            RepartitionKind::Range { order } => RepartitionKind::Range {
                order: self.type_check_sort_orders(graph, order.as_slice(), &child_schema)?,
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

    fn type_check_sample(
        &mut self,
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

    fn type_check_tail(
        &mut self,
        graph: &mut PlanGraph,
        tail: Tail,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, tail.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let limit = self.type_check_expression(graph, tail.limit, &child_schema)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Tail(Tail {
                input: mapped_input,
                limit,
                resolved_limit: tail.resolved_limit,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn type_check_monotonic_id(
        &mut self,
        graph: &mut PlanGraph,
        node: MonotonicId,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let schema = refresh_appended_column_schema(child_schema, existing, origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::MonotonicId(MonotonicId {
                input: mapped_input,
                column_name: node.column_name,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn type_check_spark_partition_id(
        &mut self,
        graph: &mut PlanGraph,
        node: SparkPartitionId,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let schema = refresh_appended_column_schema(child_schema, existing, origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SparkPartitionId(SparkPartitionId {
                input: mapped_input,
                column_name: node.column_name,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }

    fn type_check_seeded_random_columns(
        &self,
        graph: &mut PlanGraph,
        columns: &[SeededRandomColumn],
        input_schema: &RelationSchema,
        existing: &RelationSchema,
        start: usize,
        child_schema: &mut RelationSchema,
    ) -> PlanResult<Vec<SeededRandomColumn>> {
        let keep = columns.len();
        let mut checked_columns = Vec::with_capacity(keep);
        let mut i = 0usize;
        while i < keep {
            let col = &columns[i];
            let checked_expr = self.type_check_expression(graph, col.expression, input_schema)?;
            let attr_id = if start + i < existing.attributes.len() {
                existing.attributes[start + i].id
            } else {
                graph.allocate_attribute_id()?
            };
            let field =
                resolve_seeded_random_field(graph, checked_expr, col.name, existing, start + i)?;
            child_schema
                .attributes
                .push(Attribute { id: attr_id, field });
            checked_columns.push(SeededRandomColumn {
                name: col.name,
                expression: checked_expr,
            });
            i += 1;
        }
        Ok(checked_columns)
    }

    fn type_check_seeded_random(
        &mut self,
        graph: &mut PlanGraph,
        node: SeededRandom,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let input_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let mut child_schema = input_schema.clone();
        let Deferred::Ready(existing) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let keep = node.columns.len();
        let start = existing.attributes.len().saturating_sub(keep);
        let checked_columns = self.type_check_seeded_random_columns(
            graph,
            node.columns.as_slice(),
            &input_schema,
            &existing,
            start,
            &mut child_schema,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SeededRandom(SeededRandom {
                input: mapped_input,
                columns: checked_columns,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn type_check_schema_pivot(
        &mut self,
        graph: &mut PlanGraph,
        node: SchemaPivot,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let Deferred::Ready(existing) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::SchemaPivot(SchemaPivot {
                input: mapped_input,
                names: node.names,
                values: node.values,
            }),
            schema: Deferred::Ready(existing),
            origin,
        })
    }

    fn type_check_extension(
        &mut self,
        graph: &mut PlanGraph,
        extension: RelationExtension,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let inputs = remap_relation_list(mapped, extension.inputs.as_slice(), origin)?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Extension(RelationExtension {
                site: extension.site,
                kind: extension.kind,
                payload_id: extension.payload_id,
                inputs,
                effect: extension.effect,
                volatile: extension.volatile,
            }),
            schema,
            origin,
        })
    }

    fn ensure_boolean_predicate(
        &self,
        graph: &mut PlanGraph,
        predicate: ExpressionId,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let Some(field) = graph.expression_field(predicate) else {
            if self.strict {
                return Err(PlanError::InvalidPredicate { origin });
            }
            return Ok(predicate);
        };
        let Some(data_type) = graph.data_type(field.data_type) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        if *data_type == DataType::Null {
            wrap_cast(
                graph,
                predicate,
                self.boolean_type,
                self.default_name,
                origin,
            )
        } else if *data_type == DataType::Boolean {
            Ok(predicate)
        } else {
            Err(PlanError::InvalidPredicate { origin })
        }
    }

    fn type_check_join_keys(
        &self,
        graph: &mut PlanGraph,
        keys: &[JoinKeyPair],
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<Vec<JoinKeyPair>> {
        let mut equi_keys = Vec::with_capacity(keys.len());
        for pair in keys {
            let checked =
                self.type_check_single_join_key(graph, pair, left_schema, right_schema, origin)?;
            equi_keys.push(checked);
        }
        Ok(equi_keys)
    }

    fn type_check_single_join_key(
        &self,
        graph: &mut PlanGraph,
        pair: &JoinKeyPair,
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<JoinKeyPair> {
        let left = self.type_check_expression(graph, pair.left, left_schema)?;
        let right = self.type_check_expression(graph, pair.right, right_schema)?;
        let (left, right) = self.coerce_join_key_pair(graph, left, right, origin)?;
        Ok(JoinKeyPair {
            left,
            right,
            null_safe: pair.null_safe,
        })
    }

    fn coerce_join_key_pair(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId)> {
        let Some(left_field) = graph.expression_field(left) else {
            return Ok((left, right));
        };
        let left_data_type = left_field.data_type;
        let Some(right_field) = graph.expression_field(right) else {
            return Ok((left, right));
        };
        let right_data_type = right_field.data_type;
        if left_data_type == right_data_type {
            return Ok((left, right));
        }
        let Some(common) = find_comparison_type(graph, left_data_type, right_data_type)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
        Ok((left, right))
    }

    fn coerce_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: Vec<Vec<ExpressionId>>,
        existing_attributes: &[Attribute],
        origin: Origin,
    ) -> PlanResult<(Vec<Vec<ExpressionId>>, Vec<Attribute>)> {
        let (column_types, column_nullable) =
            compute_value_row_column_types(graph, rows.as_slice(), existing_attributes)?;
        let attributes = build_value_row_attributes(
            graph,
            rows.as_slice(),
            existing_attributes,
            column_types.as_slice(),
            column_nullable.as_slice(),
        )?;
        let coerced_rows =
            self.coerce_all_value_rows(graph, rows, column_types.as_slice(), origin)?;
        Ok((coerced_rows, attributes))
    }

    fn coerce_all_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: Vec<Vec<ExpressionId>>,
        column_types: &[DataTypeId],
        origin: Origin,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut coerced_rows = Vec::with_capacity(rows.len());
        for row in rows {
            coerced_rows.push(self.coerce_single_value_row(
                graph,
                row.as_slice(),
                column_types,
                origin,
            )?);
        }
        Ok(coerced_rows)
    }

    fn coerce_single_value_row(
        &self,
        graph: &mut PlanGraph,
        row: &[ExpressionId],
        column_types: &[DataTypeId],
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(row.len());
        for (column_index, &expression_id) in row.iter().enumerate() {
            if column_index < column_types.len() && graph.expression_field(expression_id).is_some()
            {
                out.push(wrap_cast(
                    graph,
                    expression_id,
                    column_types[column_index],
                    self.default_name,
                    origin,
                )?);
            } else {
                out.push(expression_id);
            }
        }
        Ok(out)
    }

    fn type_check_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: &[Vec<ExpressionId>],
        schema: &RelationSchema,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(self.type_check_expr_list(graph, row.as_slice(), schema)?);
        }
        Ok(out)
    }

    fn type_check_window_items(
        &self,
        graph: &mut PlanGraph,
        items: &[WindowItem],
        child_schema: &RelationSchema,
        existing_attributes: &[Attribute],
    ) -> PlanResult<(Vec<WindowItem>, Vec<Attribute>)> {
        let mut typed = Vec::with_capacity(items.len());
        let mut attributes = child_schema.attributes.clone();
        let offset = child_schema.attributes.len();
        for (i, item) in items.iter().enumerate() {
            let (window_item, attribute) = self.type_check_single_window_item(
                graph,
                item,
                child_schema,
                existing_attributes.get(offset + i),
            )?;
            attributes.push(attribute);
            typed.push(window_item);
        }
        Ok((typed, attributes))
    }

    fn type_check_single_window_item(
        &self,
        graph: &mut PlanGraph,
        item: &WindowItem,
        child_schema: &RelationSchema,
        existing: Option<&Attribute>,
    ) -> PlanResult<(WindowItem, Attribute)> {
        let expression = self.type_check_expression(graph, item.expression, child_schema)?;
        let id = match existing {
            Some(attribute) => attribute.id,
            None => graph.allocate_attribute_id()?,
        };
        let (data_type, nullable, metadata) =
            window_item_type(graph, expression, existing, self.int64_type);
        Ok((
            WindowItem {
                expression,
                alias: item.alias,
            },
            Attribute {
                id,
                field: Field::new(item.alias, data_type, nullable).with_metadata(metadata),
            },
        ))
    }

    fn type_check_sort_orders(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpression],
        child_schema: &RelationSchema,
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut out = Vec::with_capacity(orders.len());
        for order in orders {
            out.push(SortOrderExpression {
                expression: self.type_check_expression(graph, order.expression, child_schema)?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        }
        Ok(out)
    }

    fn type_check_expr_list(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        child_schema: &RelationSchema,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(expressions.len());
        for &expression_id in expressions {
            out.push(self.type_check_expression(graph, expression_id, child_schema)?);
        }
        Ok(out)
    }

    fn type_check_project_items(
        &self,
        graph: &mut PlanGraph,
        items: &[SelectItem],
        existing_attributes: &[Attribute],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
        if existing_attributes.len() != items.len() {
            return Err(PlanError::InvalidProjection { origin });
        }
        let mut typed_items = Vec::with_capacity(items.len());
        let mut typed_attributes = Vec::with_capacity(items.len());
        for (i, item) in items.iter().enumerate() {
            let (typed_item, attribute) = self.type_check_project_item(
                graph,
                item,
                &existing_attributes[i],
                child_schema,
                origin,
            )?;
            typed_items.push(typed_item);
            typed_attributes.push(attribute);
        }
        Ok((typed_items, typed_attributes))
    }

    fn type_check_project_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        existing_attribute: &Attribute,
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<(SelectItem, Attribute)> {
        let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = item
        else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let expression = self.type_check_expression(graph, *expression, child_schema)?;
        let attribute = match graph.expression_field(expression) {
            Some(field) => {
                let out_metadata = if let Some(explicit_meta) = metadata {
                    explicit_meta.clone()
                } else if existing_attribute.field.metadata.entries.is_empty() {
                    field.metadata.clone()
                } else {
                    existing_attribute.field.metadata.clone()
                };
                Attribute {
                    id: existing_attribute.id,
                    field: Field {
                        name: existing_attribute.field.name,
                        data_type: field.data_type,
                        nullable: field.nullable,
                        metadata: out_metadata,
                    },
                }
            }
            None if !self.strict => existing_attribute.clone(),
            None => return Err(PlanError::InvalidStorage { origin }),
        };
        let item = SelectItem::Expression {
            expression,
            alias: *alias,
            metadata: metadata.clone(),
        };
        Ok((item, attribute))
    }
}

fn relation_inputs_have_pending(kind: &RelationKind, relation_has_pending: &[bool]) -> bool {
    let mut inputs = Vec::new();
    kind.push_inputs(&mut inputs);
    let mut i = 0usize;
    let mut found = false;
    while i < inputs.len() && !found {
        let idx = inputs[i].0 as usize;
        if idx < relation_has_pending.len() && relation_has_pending[idx] {
            found = true;
        }
        i += 1;
    }
    found
}

fn relation_direct_has_pending_function(graph: &PlanGraph, relation_id: RelationId) -> bool {
    let Some(relation) = graph.relation(relation_id) else {
        return false;
    };
    let mut expression_stack = Vec::new();
    relation.kind.push_root_expressions(&mut expression_stack);
    if expression_stack.is_empty() {
        return false;
    }
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(expression_id) = expression_stack.pop() {
        let idx = expression_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expression) = graph.expression(expression_id) else {
            continue;
        };
        if let ExpressionKind::FunctionCall(call) = &expression.kind
            && call.function.is_pending()
        {
            return true;
        }
        expression.push_children(&mut expression_stack);
    }
    false
}

fn remap_relation_list(
    mapped: &[Option<RelationId>],
    ids: &[RelationId],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

fn wrap_cast_projection_with_naming(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    target_types: &[DataTypeId],
    naming: CastNaming,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(input_schema.attributes.len());
    let mut attributes = Vec::with_capacity(input_schema.attributes.len());
    for (i, attribute) in input_schema.attributes.iter().enumerate() {
        let column_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attribute.id)),
            field: Deferred::Ready(attribute.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let target = target_types[i];
        let expression = if target == attribute.field.data_type {
            column_expr
        } else {
            wrap_cast_with_naming(
                graph,
                column_expr,
                target,
                attribute.field.name,
                naming,
                origin,
            )?
        };
        let out_id = graph.allocate_attribute_id()?;
        items.push(SelectItem::Expression {
            expression,
            alias: Some(attribute.field.name),
            metadata: None,
        });
        attributes.push(Attribute {
            id: out_id,
            field: Field {
                name: attribute.field.name,
                data_type: target,
                nullable: attribute.field.nullable,
                metadata: attribute.field.metadata.clone(),
            },
        });
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(RelationSchema::new(attributes)),
        origin,
    })
}

fn window_item_type(
    graph: &PlanGraph,
    expression: ExpressionId,
    existing: Option<&Attribute>,
    fallback: DataTypeId,
) -> (DataTypeId, bool, Metadata) {
    if let Some(field) = graph.expression_field(expression) {
        let metadata = strip_column_metadata(graph, &field.metadata);
        return (field.data_type, field.nullable, metadata);
    }
    if let Some(attribute) = existing {
        return (
            attribute.field.data_type,
            attribute.field.nullable,
            attribute.field.metadata.clone(),
        );
    }
    (fallback, true, Metadata::empty())
}

fn refresh_appended_column_schema(
    mut child_schema: RelationSchema,
    existing: RelationSchema,
    origin: Origin,
) -> PlanResult<RelationSchema> {
    let Some(last) = existing.attributes.last().cloned() else {
        return Err(PlanError::InvalidStorage { origin });
    };
    child_schema.attributes.push(last);
    Ok(child_schema)
}

fn resolve_seeded_random_field(
    graph: &mut PlanGraph,
    checked_expr: ExpressionId,
    col_name: SymbolId,
    existing: &RelationSchema,
    existing_idx: usize,
) -> PlanResult<Field> {
    if let Some(f) = clone_expression_field(graph, checked_expr) {
        return Ok(Field {
            name: col_name,
            data_type: f.data_type,
            nullable: f.nullable,
            metadata: f.metadata,
        });
    }
    if existing_idx < existing.attributes.len() {
        return Ok(existing.attributes[existing_idx].field.clone());
    }
    let dt = graph.add_data_type(DataType::Float64)?;
    Ok(Field::new(col_name, dt, false))
}

fn remap_shared_cte_attributes(existing: &[Attribute], body: &[Attribute]) -> Vec<Attribute> {
    let mut attrs = Vec::with_capacity(existing.len());
    let mut i = 0usize;
    while i < existing.len() && i < body.len() {
        attrs.push(Attribute {
            id: existing[i].id,
            field: body[i].field.clone(),
        });
        i += 1;
    }
    attrs
}

fn merge_shared_cte_schema(
    schema: Deferred<RelationSchema>,
    body_schema: RelationSchema,
) -> RelationSchema {
    match schema {
        Deferred::Ready(existing) => {
            if existing.attributes.len() == body_schema.attributes.len() {
                let attrs = remap_shared_cte_attributes(
                    existing.attributes.as_slice(),
                    body_schema.attributes.as_slice(),
                );
                RelationSchema {
                    attributes: attrs,
                    metadata: body_schema.metadata,
                }
            } else {
                body_schema
            }
        }
        Deferred::Pending(_) => body_schema,
    }
}

fn is_aggregate_volatile_exempt_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes == b"jev_choice" {
        return true;
    }
    if bytes == b"jev_models" {
        return true;
    }
    if bytes == b"jev_noul" {
        return true;
    }
    if bytes == b"jev_score" {
        return true;
    }
    if bytes == b"jev_system_one" {
        return true;
    }
    if bytes == b"raise_error" {
        return true;
    }
    if bytes == b"scalar_subquery_result" {
        return true;
    }
    bytes == b"assert_true"
}

fn is_input_file_metadata_fn_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes == b"input_file_name" {
        return true;
    }
    if bytes == b"input_file_block_start" {
        return true;
    }
    bytes == b"input_file_block_length"
}

fn expr_is_fn_call_named(graph: &PlanGraph, expr: &Expression, target_name: &str) -> bool {
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    let Some(sym) = graph.symbols().get(def.key.name) else {
        return false;
    };
    sym.as_bytes() == target_name.as_bytes()
}

fn grouping_contains_metadata_fn(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    target_name: &str,
) -> bool {
    let mut stack = grouping.to_vec();
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(64);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return false;
        }
        if let Some(expr) = graph.expression(id) {
            if expr_is_fn_call_named(graph, expr, target_name) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}

fn push_aggregate_call_arg_roots(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    stack: &mut Vec<ExpressionId>,
) {
    let Some(expr) = graph.expression(expr_id) else {
        return;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return;
    };
    let mut a = 0usize;
    while a < call.arguments.len() {
        stack.push(call.arguments[a].expression);
        a += 1;
    }
    if let Some(f) = call.filter {
        stack.push(f);
    }
}

fn collect_aggregate_arg_roots(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
) -> Vec<ExpressionId> {
    let mut stack = Vec::new();
    let mut i = 0usize;
    while i < aggregates.len() {
        push_aggregate_call_arg_roots(graph, aggregates[i], &mut stack);
        i += 1;
    }
    stack
}

fn is_disallowed_volatile_scalar_call(
    graph: &PlanGraph,
    expr: &Expression,
    call: &FunctionCall,
    grouping: &[ExpressionId],
) -> bool {
    let Deferred::Ready(fn_id) = call.function else {
        return false;
    };
    let Some(def) = graph.resources().function(fn_id) else {
        return false;
    };
    if !matches!(def.kind, FunctionKind::Scalar) {
        return false;
    }
    let Deferred::Ready(props) = expr.properties else {
        return false;
    };
    if !props.volatile {
        return false;
    }
    let name = graph.symbols().get(def.key.name).unwrap_or("");
    let prim = graph.symbols().get(def.primitive.name).unwrap_or("");
    let is_user_udf = !prim.as_bytes().starts_with(b"spark.");
    if is_user_udf || is_aggregate_volatile_exempt_name(name) {
        return false;
    }
    let grouped_metadata_exempt = is_input_file_metadata_fn_name(name)
        && grouping_contains_metadata_fn(graph, grouping, name);
    !grouped_metadata_exempt
}

fn push_call_arguments_only(call: &FunctionCall, stack: &mut Vec<ExpressionId>) {
    let mut a = 0usize;
    while a < call.arguments.len() {
        stack.push(call.arguments[a].expression);
        a += 1;
    }
}

fn inspect_volatile_expr_node(
    graph: &PlanGraph,
    id: ExpressionId,
    grouping: &[ExpressionId],
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let Some(expr) = graph.expression(id) else {
        return Ok(());
    };
    match &expr.kind {
        ExpressionKind::FunctionCall(call) => {
            if is_disallowed_volatile_scalar_call(graph, expr, call, grouping) {
                return Err(PlanError::InvalidProjection {
                    origin: expr.origin,
                });
            }
            push_call_arguments_only(call, stack);
        }
        ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. } => {}
        _ => expr.push_children(stack),
    }
    Ok(())
}

fn check_no_disallowed_volatile_in_aggregates(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
    grouping: &[ExpressionId],
) -> PlanResult<()> {
    let mut stack = collect_aggregate_arg_roots(graph, aggregates);
    let mut steps = 0usize;
    let limit = graph
        .expressions()
        .len()
        .saturating_mul(2)
        .saturating_add(64);
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > limit {
            return Ok(());
        }
        inspect_volatile_expr_node(graph, id, grouping, &mut stack)?;
    }
    Ok(())
}
