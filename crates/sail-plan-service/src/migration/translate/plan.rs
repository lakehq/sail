// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, Assignment, CallArgument, ColumnPath, CommandEffects, Deferred,
    Empty, Filter, Hint, Join, JoinCriteriaSyntax, JoinDataType, JoinKind, LateralJoin, Limit,
    LocalRelation, NamedWindows, Origin, PivotSyntax, PivotValueSyntax, PlanIdScope, Project,
    Range, Relation, RelationExtension, RelationId, RelationKind, Repartition, RepartitionKind,
    Sample, SampleFraction, Scan, SelectItem, SetOpKind, SetOperation, SnapshotSelector, Sort,
    SortOrderExpression, SourceSyntax, SubqueryAlias, SurfaceRelationOp, TableSampleMethod, Tail,
    UnpivotSyntax, UnpivotValueSyntax, ValueReplacement, Values, WildcardOptions,
    WildcardReplaceColumn, WithCtes, WithParameters, WithRelations,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;
use crate::migration::translate::helpers::{
    convert_host_extension, convert_host_local_relation, convert_inline_python_udf,
};
use crate::operation::HostExtension;

impl SpecTranslator<'_> {
    pub(crate) fn translate_query(
        &mut self,
        query: &spec::QueryPlan,
    ) -> PlanServiceResult<RelationId> {
        enum UnaryFrame<'a> {
            Project {
                expressions: &'a [spec::Expr],
                plan_id: Option<i64>,
            },
            Filter {
                condition: &'a spec::Expr,
                plan_id: Option<i64>,
            },
            SubqueryAlias {
                alias: &'a spec::Identifier,
                qualifier: &'a [spec::Identifier],
                plan_id: Option<i64>,
            },
        }

        let mut frames: Vec<UnaryFrame<'_>> = Vec::new();
        let mut current = query;
        loop {
            match &current.node {
                spec::QueryNode::Project {
                    input: Some(child),
                    expressions,
                } => {
                    frames.push(UnaryFrame::Project {
                        expressions,
                        plan_id: current.plan_id,
                    });
                    current = child;
                }
                spec::QueryNode::Filter { input, condition } => {
                    frames.push(UnaryFrame::Filter {
                        condition,
                        plan_id: current.plan_id,
                    });
                    current = input;
                }
                spec::QueryNode::SubqueryAlias {
                    input,
                    alias,
                    qualifier,
                } => {
                    frames.push(UnaryFrame::SubqueryAlias {
                        alias,
                        qualifier,
                        plan_id: current.plan_id,
                    });
                    current = input;
                }
                _ => break,
            }
        }

        let base_plan_id = current.plan_id;
        let mut relation_id = self.translate_query_node(&current.node, base_plan_id)?;
        if let Some(pid) = base_plan_id {
            let origin = self.origins.record("PlanIdScope", Some(pid));
            relation_id = self.add_relation(Relation::new(
                RelationKind::PlanIdScope(PlanIdScope {
                    input: relation_id,
                    plan_id: pid,
                }),
                origin,
            ))?;
        }

        while let Some(frame) = frames.pop() {
            let (next_relation, frame_plan_id) = match frame {
                UnaryFrame::Project {
                    expressions,
                    plan_id,
                } => {
                    let origin = self.origins.record("Project", plan_id);
                    let items = expressions
                        .iter()
                        .map(|expression| self.translate_select_item(expression, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    let relation = self.add_relation(Relation::new(
                        RelationKind::Project(Project {
                            input: relation_id,
                            items,
                        }),
                        origin,
                    ))?;
                    (relation, plan_id)
                }
                UnaryFrame::Filter { condition, plan_id } => {
                    let origin = self.origins.record("Filter", plan_id);
                    let predicate = self.translate_expression(condition, plan_id)?;
                    let relation = self.add_relation(Relation::new(
                        RelationKind::Filter(Filter {
                            input: relation_id,
                            predicate,
                        }),
                        origin,
                    ))?;
                    (relation, plan_id)
                }
                UnaryFrame::SubqueryAlias {
                    alias,
                    qualifier,
                    plan_id,
                } => {
                    let origin = self
                        .origins
                        .record(format!("SubqueryAlias({})", alias.as_ref()), plan_id);
                    let alias_symbol = self.intern(alias.as_ref())?;
                    let qualifier_syms = qualifier
                        .iter()
                        .map(|q| self.intern(q.as_ref()))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    let relation = self.add_relation(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: relation_id,
                            alias: alias_symbol,
                            qualifier: qualifier_syms,
                            columns: Vec::new(),
                        }),
                        origin,
                    ))?;
                    (relation, plan_id)
                }
            };
            relation_id = if let Some(pid) = frame_plan_id {
                let origin = self.origins.record("PlanIdScope", Some(pid));
                self.add_relation(Relation::new(
                    RelationKind::PlanIdScope(PlanIdScope {
                        input: next_relation,
                        plan_id: pid,
                    }),
                    origin,
                ))?
            } else {
                next_relation
            };
        }
        Ok(relation_id)
    }

    pub(crate) fn translate_write_named_table(
        &mut self,
        table: &spec::ObjectName,
        alias: Option<&spec::Identifier>,
        origin: Origin,
    ) -> PlanServiceResult<RelationId> {
        let read_plan = spec::QueryPlan::new(spec::QueryNode::Read {
            read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                name: table.clone(),
                temporal: None,
                sample: None,
                options: Vec::new(),
            })),
            is_streaming: false,
        });
        let relation = self.translate_query(&read_plan)?;
        if let Some(alias_id) = alias {
            let alias_sym = self.intern(alias_id.as_ref())?;
            self.add_relation(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: relation,
                    alias: alias_sym,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                origin,
            ))
        } else {
            Ok(relation)
        }
    }

    pub(crate) fn translate_assignments(
        &mut self,
        assignments: &[(spec::ObjectName, spec::Expr)],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<Vec<Assignment>> {
        let mut out = Vec::with_capacity(assignments.len());
        for (col, expr) in assignments {
            let mut column = Vec::with_capacity(col.parts().len());
            for part in col.parts() {
                column.push(self.intern(part.as_ref())?);
            }
            let value = self.translate_expression(expr, plan_id)?;
            out.push(Assignment {
                column: ColumnPath::new(column),
                value,
            });
        }
        Ok(out)
    }

    fn translate_query_node(
        &mut self,
        node: &spec::QueryNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<RelationId> {
        match node {
            spec::QueryNode::Read {
                read_type,
                is_streaming,
            } => {
                let origin = self.origins.record("Read", plan_id);
                let mut sample_opt: Option<&spec::TableSample> = None;
                let (syntax, selector) = match read_type {
                    spec::ReadType::NamedTable(table) => {
                        sample_opt = table.sample.as_ref();
                        let name = self.intern_object_name(&table.name)?;
                        let options = self.translate_source_options(&table.options)?;
                        let selector = match &table.temporal {
                            None => SnapshotSelector::Latest,
                            Some(spec::TableTemporal::Version { value }) => match value {
                                spec::Expr::Literal(spec::Literal::Int64 { value: Some(v) }) => {
                                    SnapshotSelector::Version(*v)
                                }
                                spec::Expr::Literal(spec::Literal::Int32 { value: Some(v) }) => {
                                    SnapshotSelector::Version(i64::from(*v))
                                }
                                spec::Expr::Literal(spec::Literal::Int16 { value: Some(v) }) => {
                                    SnapshotSelector::Version(i64::from(*v))
                                }
                                spec::Expr::Literal(spec::Literal::Int8 { value: Some(v) }) => {
                                    SnapshotSelector::Version(i64::from(*v))
                                }
                                spec::Expr::Literal(spec::Literal::Utf8 { value: Some(s) }) => {
                                    SnapshotSelector::BranchOrTag(self.intern(s)?)
                                }
                                _ => {
                                    let expr = self.translate_expression(value, plan_id)?;
                                    SnapshotSelector::VersionExpression(expr)
                                }
                            },
                            Some(spec::TableTemporal::Timestamp { value }) => {
                                let expr = self.translate_expression(value, plan_id)?;
                                SnapshotSelector::TimestampExpression(expr)
                            }
                        };
                        (SourceSyntax::NamedTable { name, options }, selector)
                    }
                    spec::ReadType::DataSource(source) => {
                        let format = source
                            .format
                            .as_deref()
                            .map(|f| self.intern(f))
                            .transpose()?;
                        let schema = source
                            .schema
                            .as_ref()
                            .map(|s| self.translate_schema(s))
                            .transpose()?;
                        let paths = source
                            .paths
                            .iter()
                            .map(|p| self.intern(p))
                            .collect::<PlanServiceResult<Vec<_>>>()?;
                        let options = self.translate_source_options(&source.options)?;
                        if !source.predicates.is_empty() {
                            return Err(PlanServiceError::Unsupported(
                                "data source predicates".to_string(),
                            ));
                        }
                        let predicates = source
                            .predicates
                            .iter()
                            .map(|e| self.translate_expression(e, plan_id))
                            .collect::<PlanServiceResult<Vec<_>>>()?;
                        (
                            SourceSyntax::DataSource {
                                format,
                                schema,
                                paths,
                                options,
                                predicates,
                                is_streaming: *is_streaming,
                            },
                            SnapshotSelector::Latest,
                        )
                    }
                    spec::ReadType::Udtf(udtf) => {
                        let name = self.intern_object_name(&udtf.name)?;
                        let mut arguments =
                            Vec::with_capacity(udtf.arguments.len() + udtf.named_arguments.len());
                        for arg in &udtf.arguments {
                            arguments.push(CallArgument {
                                name: None,
                                expression: self.translate_expression(arg, plan_id)?,
                            });
                        }
                        for (arg_name, arg_expr) in &udtf.named_arguments {
                            arguments.push(CallArgument {
                                name: Some(self.intern(arg_name.as_ref())?),
                                expression: self.translate_expression(arg_expr, plan_id)?,
                            });
                        }
                        let options = self.translate_source_options(&udtf.options)?;
                        (
                            SourceSyntax::TableFunction {
                                name,
                                arguments,
                                options,
                            },
                            SnapshotSelector::Latest,
                        )
                    }
                    spec::ReadType::DynamicTable(dyn_table) => {
                        sample_opt = dyn_table.sample.as_ref();
                        let name_expression =
                            self.translate_expression(&dyn_table.name, plan_id)?;
                        let options = self.translate_source_options(&dyn_table.options)?;
                        (
                            SourceSyntax::DynamicTable {
                                name_expression,
                                options,
                            },
                            SnapshotSelector::Latest,
                        )
                    }
                };
                let site = self.alloc_site()?;
                let mut relation = self.add_relation(Relation::new(
                    RelationKind::Scan(Scan {
                        site,
                        source: Deferred::Pending(syntax),
                        snapshot: Deferred::Pending(selector),
                        read: Deferred::pending(),
                    }),
                    origin,
                ))?;
                if let Some(table_sample) = sample_opt {
                    relation = self.wrap_table_sample(relation, table_sample, plan_id)?;
                }
                Ok(relation)
            }
            spec::QueryNode::Project { input, expressions } => {
                let origin = self.origins.record("Project", plan_id);
                let input_id = match input {
                    Some(child) => self.translate_query(child)?,
                    None => {
                        let empty_origin = self.origins.record("OneRowEmpty", plan_id);
                        self.add_relation(Relation::new(
                            RelationKind::Empty(Empty {
                                produce_one_row: true,
                            }),
                            empty_origin,
                        ))?
                    }
                };
                let items = expressions
                    .iter()
                    .map(|expression| self.translate_select_item(expression, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::Project(Project {
                        input: input_id,
                        items,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Filter { input, condition } => {
                let origin = self.origins.record("Filter", plan_id);
                let input_id = self.translate_query(input)?;
                let predicate = self.translate_expression(condition, plan_id)?;
                self.add_relation(Relation::new(
                    RelationKind::Filter(Filter {
                        input: input_id,
                        predicate,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Join(join) => {
                let origin = self.origins.record("Join", plan_id);
                let left = self.translate_query(&join.left)?;
                let right = self.translate_query(&join.right)?;
                let kind = translate_join_type(&join.join_type);
                let criteria = match &join.join_criteria {
                    None => JoinCriteriaSyntax::None,
                    Some(spec::JoinCriteria::Natural) => JoinCriteriaSyntax::Natural,
                    Some(spec::JoinCriteria::On(expr)) => {
                        JoinCriteriaSyntax::On(self.translate_expression(expr, plan_id)?)
                    }
                    Some(spec::JoinCriteria::Using(cols)) => {
                        let syms = cols
                            .iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()?;
                        JoinCriteriaSyntax::Using(syms)
                    }
                };
                let join_data_type = join.join_data_type.as_ref().map(|j| JoinDataType {
                    is_left_struct: j.is_left_struct,
                    is_right_struct: j.is_right_struct,
                });
                self.add_relation(Relation::new(
                    RelationKind::Join(Join {
                        left,
                        right,
                        kind,
                        condition: Deferred::Pending(criteria),
                        join_data_type,
                        strategy: Deferred::pending(),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::SetOperation(op) => {
                let origin = self.origins.record("SetOperation", plan_id);
                let left = self.translate_query(&op.left)?;
                let right = self.translate_query(&op.right)?;
                let kind = match op.set_op_type {
                    spec::SetOpType::Union => SetOpKind::Union,
                    spec::SetOpType::Intersect => SetOpKind::Intersect,
                    spec::SetOpType::Except => SetOpKind::Except,
                };
                self.add_relation(Relation::new(
                    RelationKind::SetOperation(SetOperation {
                        left,
                        right,
                        kind,
                        is_all: op.is_all,
                        by_name: op.by_name,
                        allow_missing_columns: op.allow_missing_columns,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Sort {
                input,
                order,
                is_global,
            } => {
                let origin = self.origins.record("Sort", plan_id);
                let input_id = self.translate_query(input)?;
                let order = order
                    .iter()
                    .map(|o| self.translate_sort_order(o, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::Sort(Sort {
                        input: input_id,
                        order,
                        is_global: *is_global,
                        fetch: None,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Limit { input, skip, limit } => {
                let origin = self.origins.record("Limit", plan_id);
                let input_id = self.translate_query(input)?;
                let skip = skip
                    .as_ref()
                    .map(|e| self.translate_expression(e, plan_id))
                    .transpose()?;
                let fetch = limit
                    .as_ref()
                    .map(|e| self.translate_expression(e, plan_id))
                    .transpose()?;
                self.add_relation(Relation::new(
                    RelationKind::Limit(Limit {
                        input: input_id,
                        skip,
                        fetch,
                        resolved_skip: None,
                        resolved_fetch: None,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Aggregate(agg) => {
                let origin = self.origins.record("Aggregate", plan_id);
                let input_id = self.translate_query(&agg.input)?;
                let grouping = agg
                    .grouping
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let aggregates = agg
                    .aggregate
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let having = agg
                    .having
                    .as_ref()
                    .map(|e| self.translate_expression(e, plan_id))
                    .transpose()?;
                self.add_relation(Relation::new(
                    RelationKind::Aggregate(Aggregate {
                        input: input_id,
                        grouping,
                        aggregates,
                        aggregate_aliases: Vec::new(),
                        having,
                        with_grouping_expressions: agg.with_grouping_expressions,
                        mode: AggregateMode::Single,
                        limit: None,
                        slot_mapping: None,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::LocalRelation { data, schema } => {
                let origin = self.origins.record("LocalRelation", plan_id);
                let op_id = self.graph.context().operation_id;
                let host_local = convert_host_local_relation(data, schema, self.graph.context())?;
                let byte_size = Some(host_local.data.as_ref().map_or(0u64, |d| d.len() as u64));
                let binding_handle = self
                    .catalog_state
                    .register_local_relation(op_id, host_local)?;
                let site = self.alloc_site()?;
                let binding_id = self.intern(&binding_handle.0)?;
                self.add_relation(Relation::new(
                    RelationKind::LocalRelation(LocalRelation {
                        site,
                        binding_id,
                        byte_size,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Sample(sample) => {
                let origin = self.origins.record("Sample", plan_id);
                let input_id = self.translate_query(&sample.input)?;
                self.add_relation(Relation::new(
                    RelationKind::Sample(Sample {
                        input: input_id,
                        lower_bound_bits: sample.lower_bound.to_bits(),
                        upper_bound_bits: sample.upper_bound.to_bits(),
                        with_replacement: sample.with_replacement,
                        seed: sample.seed,
                        deterministic_order: sample.deterministic_order,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::TableSample { input, sample } => {
                let input_id = self.translate_query(input)?;
                self.wrap_table_sample(input_id, sample, plan_id)
            }
            spec::QueryNode::Deduplicate(dedup) => {
                let origin = self.origins.record("Deduplicate", plan_id);
                let input_id = self.translate_query(&dedup.input)?;
                let column_names = dedup
                    .column_names
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::Deduplicate {
                        input: input_id,
                        column_names,
                        all_columns_as_keys: dedup.all_columns_as_keys,
                        within_watermark: dedup.within_watermark,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Range(range) => {
                let origin = self.origins.record("Range", plan_id);
                self.add_relation(Relation::new(
                    RelationKind::Range(Range {
                        start: range.start.unwrap_or(0),
                        end: range.end,
                        step: range.step,
                        num_partitions: range.num_partitions.map(|n| n as u32),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::SubqueryAlias {
                input,
                alias,
                qualifier,
            } => {
                let origin = self
                    .origins
                    .record(format!("SubqueryAlias({})", alias.as_ref()), plan_id);
                let input_id = self.translate_query(input)?;
                let alias_symbol = self.intern(alias.as_ref())?;
                let qualifier_syms = qualifier
                    .iter()
                    .map(|q| self.intern(q.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SubqueryAlias(SubqueryAlias {
                        input: input_id,
                        alias: alias_symbol,
                        qualifier: qualifier_syms,
                        columns: Vec::new(),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::TableAlias {
                input,
                name,
                columns,
            } => {
                let origin = self
                    .origins
                    .record(format!("TableAlias({})", name.as_ref()), plan_id);
                let input_id = self.translate_query(input)?;
                let alias_symbol = self.intern(name.as_ref())?;
                let col_syms = columns
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SubqueryAlias(SubqueryAlias {
                        input: input_id,
                        alias: alias_symbol,
                        qualifier: Vec::new(),
                        columns: col_syms,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Repartition {
                input,
                num_partitions,
                shuffle,
            } => {
                if *num_partitions == 0 {
                    return Err(PlanServiceError::InvalidInput(
                        "number of partitions must be greater than 0".to_string(),
                    ));
                }
                let origin = self.origins.record("Repartition", plan_id);
                let input_id = self.translate_query(input)?;
                let kind = if *shuffle {
                    RepartitionKind::RoundRobin
                } else {
                    RepartitionKind::Coalesce
                };
                self.add_relation(Relation::new(
                    RelationKind::Repartition(Repartition {
                        input: input_id,
                        kind,
                        num_partitions: Some(*num_partitions as u32),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::RepartitionByExpression {
                input,
                partition_expressions,
                num_partitions,
            } => {
                if *num_partitions == Some(0) {
                    return Err(PlanServiceError::InvalidInput(
                        "number of partitions must be greater than 0".to_string(),
                    ));
                }
                let origin = self.origins.record("RepartitionByExpression", plan_id);
                let input_id = self.translate_query(input)?;
                let num_sort_orders = partition_expressions
                    .iter()
                    .filter(|e| matches!(e, spec::Expr::SortOrder(_)))
                    .count();
                let is_range =
                    num_sort_orders > 0 && num_sort_orders == partition_expressions.len();
                let effective_partitions = num_partitions
                    .map(|n| n as u32)
                    .unwrap_or(self.graph.context().planning.shuffle_partitions.max(1));
                let is_single = effective_partitions == 1;
                if !is_range && num_sort_orders > 0 && !is_single {
                    return Err(PlanServiceError::InvalidInput(
                        "requirement failed: RepartitionByExpression expects that either all its `partitionExpressions` are of type `SortOrder`, which means `RangePartitioning`, or none of them are `SortOrder`, which means `HashPartitioning`".to_string(),
                    ));
                }
                let kind = if is_range {
                    let order = partition_expressions
                        .iter()
                        .map(|e| match e {
                            spec::Expr::SortOrder(so) => self.translate_sort_order(so, plan_id),
                            _ => unreachable!("all expressions checked as SortOrder"),
                        })
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    RepartitionKind::Range { order }
                } else {
                    let exprs = partition_expressions
                        .iter()
                        .map(|e| match e {
                            spec::Expr::SortOrder(so) => {
                                self.translate_expression(&so.child, plan_id)
                            }
                            other => self.translate_expression(other, plan_id),
                        })
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    RepartitionKind::Hash(exprs)
                };
                self.add_relation(Relation::new(
                    RelationKind::Repartition(Repartition {
                        input: input_id,
                        kind,
                        num_partitions: Some(effective_partitions),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::ToDf {
                input,
                column_names,
            } => {
                let origin = self.origins.record("ToDf", plan_id);
                let input_id = self.translate_query(input)?;
                let names = column_names
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::ToDf {
                        input: input_id,
                        column_names: names,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::WithColumnsRenamed {
                input,
                rename_columns_map,
            } => {
                let origin = self.origins.record("WithColumnsRenamed", plan_id);
                let input_id = self.translate_query(input)?;
                let renames = rename_columns_map
                    .iter()
                    .map(|(k, v)| Ok((self.intern(k.as_ref())?, self.intern(v.as_ref())?)))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::WithColumnsRenamed {
                        input: input_id,
                        renames,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Drop {
                input,
                columns,
                column_names,
            } => {
                let origin = self.origins.record("Drop", plan_id);
                let input_id = self.translate_query(input)?;
                let col_exprs = columns
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let names = column_names
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::Drop {
                        input: input_id,
                        columns: col_exprs,
                        column_names: names,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Tail { input, limit } => {
                let origin = self.origins.record("Tail", plan_id);
                if let Some(n) = try_extract_i64_literal(limit)
                    && n < 0
                {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "The tail expression must be equal to or greater than 0, but got {n}."
                    )));
                }
                let input_id = self.translate_query(input)?;
                let limit_expr = self.translate_expression(limit, plan_id)?;
                self.add_relation(Relation::new(
                    RelationKind::Tail(Tail {
                        input: input_id,
                        limit: limit_expr,
                        resolved_limit: None,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::WithColumns { input, aliases } => {
                let origin = self.origins.record("WithColumns", plan_id);
                let input_id = self.translate_query(input)?;
                let alias_exprs = aliases
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::WithColumns {
                        input: input_id,
                        aliases: alias_exprs,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Hint {
                input,
                name,
                parameters,
            } => {
                let origin = self.origins.record("Hint", plan_id);
                let input_id = self.translate_query(input)?;
                if name.eq_ignore_ascii_case("coalesce") {
                    let [param] = parameters.as_slice() else {
                        return Err(PlanServiceError::DataFusion(
                            datafusion_common::DataFusionError::Plan(
                                "COALESCE hint requires exactly one partition count".to_string(),
                            ),
                        ));
                    };
                    let n = extract_hint_partition_count("COALESCE", param)?;
                    return self.add_relation(Relation::new(
                        RelationKind::Repartition(Repartition {
                            input: input_id,
                            num_partitions: Some(n),
                            kind: RepartitionKind::Coalesce,
                        }),
                        origin,
                    ));
                }
                let is_range = name.eq_ignore_ascii_case("repartition_by_range");
                if is_range || name.eq_ignore_ascii_case("repartition") {
                    let upper = name.to_ascii_uppercase();
                    let (num_partitions, col_slice) =
                        if parameters.first().is_some_and(is_hint_partition_count_expr) {
                            let n = extract_hint_partition_count(&upper, &parameters[0])?;
                            (Some(n), &parameters[1..])
                        } else {
                            (None, parameters.as_slice())
                        };
                    let col_exprs = col_slice
                        .iter()
                        .map(|param| match param {
                            spec::Expr::UnresolvedAttribute { .. } => {
                                self.translate_expression(param, plan_id)
                            }
                            spec::Expr::Literal(spec::Literal::Utf8 { value: Some(text) }) => {
                                let name = sail_sql_analyzer::expression::from_ast_object_name(
                                    sail_sql_analyzer::parser::parse_object_name(text).map_err(
                                        |e| {
                                            PlanServiceError::DataFusion(
                                                datafusion_common::DataFusionError::Plan(
                                                    e.to_string(),
                                                ),
                                            )
                                        },
                                    )?,
                                )
                                .map_err(|e| {
                                    PlanServiceError::DataFusion(
                                        datafusion_common::DataFusionError::Plan(e.to_string()),
                                    )
                                })?;
                                let attr = spec::Expr::UnresolvedAttribute {
                                    name,
                                    plan_id: None,
                                    is_metadata_column: false,
                                };
                                self.translate_expression(&attr, plan_id)
                            }
                            _ => Err(PlanServiceError::DataFusion(
                                datafusion_common::DataFusionError::Plan(format!(
                                    "{upper} hint parameters must be column names after the optional partition count"
                                )),
                            )),
                        })
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    let effective_partitions = num_partitions
                        .unwrap_or(self.graph.context().planning.shuffle_partitions.max(1));
                    let kind = if col_exprs.is_empty() {
                        RepartitionKind::RoundRobin
                    } else if is_range {
                        let order = col_exprs
                            .into_iter()
                            .map(|expression| SortOrderExpression {
                                expression,
                                ascending: true,
                                nulls_first: true,
                                explicit_direction: true,
                                explicit_nulls: false,
                            })
                            .collect();
                        RepartitionKind::Range { order }
                    } else {
                        RepartitionKind::Hash(col_exprs)
                    };
                    return self.add_relation(Relation::new(
                        RelationKind::Repartition(Repartition {
                            input: input_id,
                            num_partitions: Some(effective_partitions),
                            kind,
                        }),
                        origin,
                    ));
                }
                let name_sym = self.intern(name)?;
                let params = parameters
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::Hint(Hint {
                        input: input_id,
                        name: name_sym,
                        parameters: params,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Pivot(pivot) => {
                let origin = self.origins.record("Pivot", plan_id);
                let input_id = self.translate_query(&pivot.input)?;
                let grouping = pivot
                    .grouping
                    .as_ref()
                    .map(|g| {
                        g.iter()
                            .map(|e| self.translate_expression(e, plan_id))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let aggregate = pivot
                    .aggregate
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let columns = pivot
                    .columns
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let values = pivot
                    .values
                    .iter()
                    .map(|v| {
                        let vals = v
                            .values
                            .iter()
                            .map(|e| self.translate_expression(e, plan_id))
                            .collect::<PlanServiceResult<Vec<_>>>()?;
                        let alias = v
                            .alias
                            .as_ref()
                            .map(|a| self.intern(a.as_ref()))
                            .transpose()?;
                        Ok(PivotValueSyntax {
                            values: vals,
                            alias,
                        })
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let site = self
                    .graph
                    .allocate_site_id()
                    .map_err(PlanBackendError::from)?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(PivotSyntax {
                        site,
                        input: input_id,
                        grouping,
                        aggregate,
                        columns,
                        values,
                        resolved: Deferred::pending(),
                    })),
                    origin,
                ))
            }
            spec::QueryNode::Unpivot(unpivot) => {
                let origin = self.origins.record("Unpivot", plan_id);
                let input_id = self.translate_query(&unpivot.input)?;
                let ids = unpivot
                    .ids
                    .as_ref()
                    .map(|v| {
                        v.iter()
                            .map(|e| self.translate_expression(e, plan_id))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let values = unpivot
                    .values
                    .as_ref()
                    .map(|vs| {
                        vs.iter()
                            .map(|v| {
                                let cols = v
                                    .columns
                                    .iter()
                                    .map(|e| self.translate_expression(e, plan_id))
                                    .collect::<PlanServiceResult<Vec<_>>>()?;
                                let alias = v
                                    .alias
                                    .as_ref()
                                    .map(|a| self.intern(a.as_ref()))
                                    .transpose()?;
                                Ok(UnpivotValueSyntax {
                                    columns: cols,
                                    alias,
                                })
                            })
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let variable_column_name = self.intern(unpivot.variable_column_name.as_ref())?;
                let value_column_names = unpivot
                    .value_column_names
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::Unpivot(UnpivotSyntax {
                        input: input_id,
                        ids,
                        values,
                        variable_column_name,
                        value_column_names,
                        include_nulls: unpivot.include_nulls,
                    })),
                    origin,
                ))
            }
            spec::QueryNode::ToSchema { input, schema } => {
                let origin = self.origins.record("ToSchema", plan_id);
                let input_id = self.translate_query(input)?;
                let target_schema = self.translate_schema(schema)?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::ToSchema {
                        input: input_id,
                        target_schema,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::FillNa {
                input,
                columns,
                values,
            } => {
                let origin = self.origins.record("FillNa", plan_id);
                let input_id = self.translate_query(input)?;
                let cols = columns
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let vals = values
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::FillNa {
                        input: input_id,
                        columns: cols,
                        values: vals,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::DropNa {
                input,
                columns,
                min_non_nulls,
            } => {
                let origin = self.origins.record("DropNa", plan_id);
                let input_id = self.translate_query(input)?;
                let cols = columns
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::DropNa {
                        input: input_id,
                        columns: cols,
                        min_non_nulls: min_non_nulls.map(|n| n as u32),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Replace {
                input,
                columns,
                replacements,
            } => {
                let origin = self.origins.record("Replace", plan_id);
                let input_id = self.translate_query(input)?;
                let cols = columns
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let reps = replacements
                    .iter()
                    .map(|r| {
                        Ok(ValueReplacement {
                            old_value: self.translate_literal_to_typed_value(&r.old_value)?,
                            new_value: self.translate_literal_to_typed_value(&r.new_value)?,
                        })
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::Replace {
                        input: input_id,
                        columns: cols,
                        replacements: reps,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatSummary { input, statistics } => {
                let origin = self.origins.record("StatSummary", plan_id);
                let input_id = self.translate_query(input)?;
                let stats = statistics
                    .iter()
                    .map(|s| self.intern(s))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let site = self.alloc_site()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatSummary {
                        site,
                        input: input_id,
                        statistics: stats,
                        resolved: Deferred::pending(),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatDescribe { input, columns } => {
                let origin = self.origins.record("StatDescribe", plan_id);
                let input_id = self.translate_query(input)?;
                let cols = columns
                    .iter()
                    .map(|c| self.intern(c.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let site = self.alloc_site()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatDescribe {
                        site,
                        input: input_id,
                        columns: cols,
                        resolved: Deferred::pending(),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatCrosstab {
                input,
                left_column,
                right_column,
            } => {
                let origin = self.origins.record("StatCrosstab", plan_id);
                let input_id = self.translate_query(input)?;
                let left_sym = self.intern(left_column.as_ref())?;
                let right_sym = self.intern(right_column.as_ref())?;
                let site = self.alloc_site()?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab {
                        site,
                        input: input_id,
                        left_column: left_sym,
                        right_column: right_sym,
                        resolved: Deferred::pending(),
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatCov {
                input,
                left_column,
                right_column,
            } => {
                let origin = self.origins.record("StatCov", plan_id);
                let input_id = self.translate_query(input)?;
                let left_sym = self.intern(left_column.as_ref())?;
                let right_sym = self.intern(right_column.as_ref())?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatCov {
                        input: input_id,
                        left_column: left_sym,
                        right_column: right_sym,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatCorr {
                input,
                left_column,
                right_column,
                method,
            } => {
                let origin = self.origins.record("StatCorr", plan_id);
                let input_id = self.translate_query(input)?;
                let left_sym = self.intern(left_column.as_ref())?;
                let right_sym = self.intern(right_column.as_ref())?;
                let method_sym = self.intern(method)?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatCorr {
                        input: input_id,
                        left_column: left_sym,
                        right_column: right_sym,
                        method: method_sym,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::StatSampleBy {
                input,
                column,
                fractions,
                seed,
            } => {
                let origin = self.origins.record("StatSampleBy", plan_id);
                let input_id = self.translate_query(input)?;
                let col = self.translate_expression(column, plan_id)?;
                let fracs = fractions
                    .iter()
                    .map(|f| {
                        let stratum = self.translate_literal_to_typed_value(&f.stratum)?;
                        Ok(SampleFraction {
                            stratum,
                            fraction_bits: f.fraction.to_bits(),
                        })
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let resolved_seed =
                    Some(seed.unwrap_or_else(|| uuid::Uuid::new_v4().as_u128() as i64));
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatSampleBy {
                        input: input_id,
                        column: col,
                        fractions: fracs,
                        seed: resolved_seed,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Empty { produce_one_row } => {
                let origin = self.origins.record("Empty", plan_id);
                self.add_relation(Relation::new(
                    RelationKind::Empty(Empty {
                        produce_one_row: *produce_one_row,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } => {
                if positional_arguments.is_empty() && named_arguments.is_empty() {
                    return self.translate_query(input);
                }
                let origin = self.origins.record("WithParameters", plan_id);
                let input_id = self.translate_query(input)?;
                let positional = positional_arguments
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let named = named_arguments
                    .iter()
                    .map(|(k, v)| Ok((self.intern(k)?, self.translate_expression(v, plan_id)?)))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::WithParameters(WithParameters {
                        input: input_id,
                        positional,
                        named,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::Values(rows) => {
                let origin = self.origins.record("Values", plan_id);
                let mut translated_rows = Vec::with_capacity(rows.len());
                for row in rows {
                    let exprs = row
                        .iter()
                        .map(|e| self.translate_expression(e, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    translated_rows.push(exprs);
                }
                self.add_relation(Relation::new(
                    RelationKind::Values(Values {
                        rows: translated_rows,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::WithCtes {
                input,
                recursive,
                ctes,
            } => {
                let origin = self.origins.record("WithCtes", plan_id);
                let mut translated_ctes = Vec::with_capacity(ctes.len());
                for (name, cte_plan) in ctes {
                    let sym = self.intern(name.as_ref())?;
                    let relation = self.translate_query(cte_plan)?;
                    translated_ctes.push((sym, relation));
                }
                let input_id = self.translate_query(input)?;
                self.add_relation(Relation::new(
                    RelationKind::WithCtes(WithCtes {
                        input: input_id,
                        recursive: *recursive,
                        ctes: translated_ctes,
                        from_view: false,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::NamedWindows { input, windows } => {
                let origin = self.origins.record("NamedWindows", plan_id);
                let input_id = self.translate_query(input)?;
                let mut seen_names: Vec<String> = Vec::with_capacity(windows.len());
                let mut translated_windows = Vec::with_capacity(windows.len());
                for (name, window) in windows {
                    let raw = name.as_ref();
                    let lower = raw.to_ascii_lowercase();
                    if seen_names.iter().any(|existing| existing == &lower) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "Name {raw} is used more than once in WINDOW clause"
                        )));
                    }
                    seen_names.push(lower);
                    let sym = self.intern(raw)?;
                    let spec = self.translate_window_spec(window, plan_id)?;
                    translated_windows.push((sym, spec));
                }
                self.add_relation(Relation::new(
                    RelationKind::NamedWindows(NamedWindows {
                        input: input_id,
                        windows: translated_windows,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::WithRelations { root, references } => {
                if references.is_empty() {
                    return self.translate_query(root);
                }
                let origin = self.origins.record("WithRelations", plan_id);
                let mut refs = Vec::with_capacity(references.len());
                for r in references {
                    refs.push((r.plan_id, self.translate_query(r)?));
                }
                let root_id = self.translate_query(root)?;
                self.add_relation(Relation::new(
                    RelationKind::WithRelations(WithRelations {
                        root: root_id,
                        references: refs,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::LateralView {
                input,
                function,
                arguments,
                named_arguments,
                table_alias,
                column_aliases,
                outer,
            } => {
                let origin = self.origins.record("LateralView", plan_id);
                let input_id = input
                    .as_ref()
                    .map(|q| self.translate_query(q))
                    .transpose()?;
                let func_syms = self.intern_object_name(function)?;
                let mut args = Vec::with_capacity(arguments.len() + named_arguments.len());
                for a in arguments {
                    args.push(CallArgument {
                        name: None,
                        expression: self.translate_expression(a, plan_id)?,
                    });
                }
                for (k, v) in named_arguments {
                    args.push(CallArgument {
                        name: Some(self.intern(k.as_ref())?),
                        expression: self.translate_expression(v, plan_id)?,
                    });
                }
                let alias_syms = match table_alias {
                    Some(name) => self.intern_object_name(name)?,
                    None => Vec::new(),
                };
                let col_syms = column_aliases
                    .as_ref()
                    .map(|cols| {
                        cols.iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let generator = self
                    .graph
                    .add_named_call(
                        func_syms,
                        args,
                        false,
                        false,
                        None,
                        None,
                        None,
                        Vec::new(),
                        origin,
                    )
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))?;
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::LateralView {
                        input: input_id,
                        generator,
                        table_alias: alias_syms,
                        column_aliases: col_syms,
                        outer: *outer,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::LateralJoin {
                left,
                right,
                join_condition,
                join_type,
            } => {
                let origin = self.origins.record("LateralJoin", plan_id);
                let left_id = self.translate_query(left)?;
                let right_id = self.translate_query(right)?;
                let cond = join_condition
                    .as_ref()
                    .map(|e| self.translate_expression(e, plan_id))
                    .transpose()?;
                self.add_relation(Relation::new(
                    RelationKind::LateralJoin(LateralJoin {
                        left: left_id,
                        right: right_id,
                        kind: translate_join_type(join_type),
                        condition: cond,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::GroupMap(map) => {
                if !map.sorting_expressions.is_empty() {
                    return Err(PlanServiceError::InvalidInput(
                        "sorting expressions not supported in group map".to_string(),
                    ));
                }
                if map.initial_input.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "initial input not supported in group map".to_string(),
                    ));
                }
                if !map.initial_grouping_expressions.is_empty() {
                    return Err(PlanServiceError::InvalidInput(
                        "initial grouping expressions not supported in group map".to_string(),
                    ));
                }
                if map.is_map_groups_with_state.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "is map groups with state not supported in group map".to_string(),
                    ));
                }
                if map.output_mode.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "output mode not supported in group map".to_string(),
                    ));
                }
                if map.timeout_conf.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "timeout configuration not supported in group map".to_string(),
                    ));
                }
                if map.state_schema.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "state schema not supported in group map".to_string(),
                    ));
                }
                if map.transform_with_state_info.is_some() {
                    return Err(PlanServiceError::InvalidInput(
                        "transform with state info not supported in group map".to_string(),
                    ));
                }
                let origin = self.origins.record("GroupMap", plan_id);
                let input_id = self.translate_query(&map.input)?;
                let mut items = Vec::with_capacity(
                    map.function.arguments.len() + map.grouping_expressions.len(),
                );
                if map.function.arguments.is_empty() {
                    items.push(SelectItem::Wildcard {
                        qualifier: Vec::new(),
                        options: Default::default(),
                        plan_id: None,
                    });
                } else {
                    for arg in &map.function.arguments {
                        items.push(self.translate_select_item(arg, plan_id)?);
                    }
                }
                let num_groups = map.grouping_expressions.len();
                for (idx, g) in map.grouping_expressions.iter().enumerate() {
                    let expr_id = self.translate_expression(g, plan_id)?;
                    let alias = self.intern(&format!("__sail_gm_key_{idx}"))?;
                    items.push(SelectItem::Expression {
                        expression: expr_id,
                        alias: Some(alias),
                        metadata: None,
                    });
                }
                let proj_id = self.add_relation(Relation::new(
                    RelationKind::Project(Project {
                        input: input_id,
                        items,
                    }),
                    origin,
                ))?;
                let site = self.alloc_site()?;
                let kind_sym = self.intern("GroupMap")?;
                let udf = convert_inline_python_udf(&map.function, self.graph.context())?;
                let ext_handle = self
                    .catalog_state
                    .register_extension(HostExtension::GroupMap { udf, num_groups })?;
                self.add_relation(Relation::new(
                    RelationKind::Extension(RelationExtension {
                        site,
                        kind: kind_sym,
                        payload_id: ext_handle.0,
                        inputs: vec![proj_id],
                        effect: CommandEffects::read_only(),
                        volatile: false,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::CoGroupMap(map) => {
                if !map.input_sorting_expressions.is_empty()
                    || !map.other_sorting_expressions.is_empty()
                {
                    return Err(PlanServiceError::InvalidInput(
                        "sorting expressions not supported in co-group map".to_string(),
                    ));
                }
                if map.input_grouping_expressions.len() != map.other_grouping_expressions.len() {
                    return Err(PlanServiceError::InvalidInput(
                        "child plan grouping expressions must have the same length".to_string(),
                    ));
                }
                let origin = self.origins.record("CoGroupMap", plan_id);
                let left_id = self.translate_query(&map.input)?;
                let right_id = self.translate_query(&map.other)?;
                let num_groups = map.input_grouping_expressions.len();
                let mut left_items = Vec::with_capacity(1 + num_groups);
                left_items.push(SelectItem::Wildcard {
                    qualifier: Vec::new(),
                    options: Default::default(),
                    plan_id: None,
                });
                for (idx, g) in map.input_grouping_expressions.iter().enumerate() {
                    let expr_id = self.translate_expression(g, plan_id)?;
                    let alias = self.intern(&format!("__sail_cgm_lkey_{idx}"))?;
                    left_items.push(SelectItem::Expression {
                        expression: expr_id,
                        alias: Some(alias),
                        metadata: None,
                    });
                }
                let left_proj = self.add_relation(Relation::new(
                    RelationKind::Project(Project {
                        input: left_id,
                        items: left_items,
                    }),
                    origin,
                ))?;
                let mut right_items = Vec::with_capacity(1 + num_groups);
                right_items.push(SelectItem::Wildcard {
                    qualifier: Vec::new(),
                    options: Default::default(),
                    plan_id: None,
                });
                for (idx, g) in map.other_grouping_expressions.iter().enumerate() {
                    let expr_id = self.translate_expression(g, plan_id)?;
                    let alias = self.intern(&format!("__sail_cgm_rkey_{idx}"))?;
                    right_items.push(SelectItem::Expression {
                        expression: expr_id,
                        alias: Some(alias),
                        metadata: None,
                    });
                }
                let right_proj = self.add_relation(Relation::new(
                    RelationKind::Project(Project {
                        input: right_id,
                        items: right_items,
                    }),
                    origin,
                ))?;
                let site = self.alloc_site()?;
                let kind_sym = self.intern("CoGroupMap")?;
                let udf = convert_inline_python_udf(&map.function, self.graph.context())?;
                let ext_handle = self
                    .catalog_state
                    .register_extension(HostExtension::CoGroupMap { udf, num_groups })?;
                self.add_relation(Relation::new(
                    RelationKind::Extension(RelationExtension {
                        site,
                        kind: kind_sym,
                        payload_id: ext_handle.0,
                        inputs: vec![left_proj, right_proj],
                        effect: CommandEffects::read_only(),
                        volatile: false,
                    }),
                    origin,
                ))
            }
            other => {
                let kind_label = query_extension_label(other);
                let origin = self.origins.record(kind_label, plan_id);
                let mut inputs = Vec::new();
                for child in query_extension_inputs(other) {
                    inputs.push(self.translate_query(child)?);
                }
                let site = self.alloc_site()?;
                let kind_sym = self.intern(kind_label)?;
                let host_ext = convert_host_extension(
                    other,
                    kind_label,
                    self.graph.context().clone(),
                    self.catalog_state,
                )?;
                let ext_handle = self.catalog_state.register_extension(host_ext)?;
                self.add_relation(Relation::new(
                    RelationKind::Extension(RelationExtension {
                        site,
                        kind: kind_sym,
                        payload_id: ext_handle.0,
                        inputs,
                        effect: CommandEffects::read_only(),
                        volatile: false,
                    }),
                    origin,
                ))
            }
        }
    }

    fn wrap_table_sample(
        &mut self,
        input: RelationId,
        sample: &spec::TableSample,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<RelationId> {
        let origin = self.origins.record("TableSample", plan_id);
        match &sample.method {
            spec::TableSampleMethod::Percent { value } => {
                if let Some(percent) = extract_spec_numeric_f64(value) {
                    let fraction = percent / 100.0;
                    return self.add_relation(Relation::new(
                        RelationKind::Sample(Sample {
                            input,
                            lower_bound_bits: 0,
                            upper_bound_bits: fraction.to_bits(),
                            with_replacement: false,
                            seed: sample.seed,
                            deterministic_order: false,
                        }),
                        origin,
                    ));
                }
                let method = TableSampleMethod::Percent(self.translate_expression(value, plan_id)?);
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::TableSample {
                        input,
                        method,
                        seed: sample.seed,
                    }),
                    origin,
                ))
            }
            spec::TableSampleMethod::Rows { value } => {
                let method = TableSampleMethod::Rows(self.translate_expression(value, plan_id)?);
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::TableSample {
                        input,
                        method,
                        seed: sample.seed,
                    }),
                    origin,
                ))
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            } => {
                if *denominator == 0 {
                    let method = TableSampleMethod::Bucket {
                        numerator: *numerator as u32,
                        denominator: 0,
                    };
                    return self.add_relation(Relation::new(
                        RelationKind::SurfaceOp(SurfaceRelationOp::TableSample {
                            input,
                            method,
                            seed: sample.seed,
                        }),
                        origin,
                    ));
                }
                let fraction = (*numerator as f64) / (*denominator as f64);
                self.add_relation(Relation::new(
                    RelationKind::Sample(Sample {
                        input,
                        lower_bound_bits: 0,
                        upper_bound_bits: fraction.to_bits(),
                        with_replacement: false,
                        seed: sample.seed,
                        deterministic_order: false,
                    }),
                    origin,
                ))
            }
        }
    }

    fn translate_select_item(
        &mut self,
        expression: &spec::Expr,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<SelectItem> {
        match expression {
            spec::Expr::UnresolvedStar {
                target,
                plan_id: star_plan_id,
                wildcard_options,
            } => {
                let qualifier = match target {
                    Some(target) => self.intern_object_name(target)?,
                    None => Vec::new(),
                };
                let ilike_pattern = wildcard_options
                    .ilike_pattern
                    .as_deref()
                    .map(|p| self.intern(p))
                    .transpose()?;
                let exclude_columns = wildcard_options
                    .exclude_columns
                    .as_ref()
                    .map(|cols| {
                        cols.iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let except_columns = wildcard_options
                    .except_columns
                    .as_ref()
                    .map(|cols| {
                        cols.iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let replace_columns = wildcard_options
                    .replace_columns
                    .as_ref()
                    .map(|replaces| {
                        replaces
                            .iter()
                            .map(|r| {
                                Ok(WildcardReplaceColumn {
                                    expression: self
                                        .translate_expression(&r.expression, plan_id)?,
                                    column_name: self.intern(r.column_name.as_ref())?,
                                    as_keyword: r.as_keyword,
                                })
                            })
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let rename_columns = wildcard_options
                    .rename_columns
                    .as_ref()
                    .map(|renames| {
                        renames
                            .iter()
                            .map(|r| {
                                Ok((
                                    self.intern(r.identifier.as_ref())?,
                                    self.intern(r.alias.as_ref())?,
                                ))
                            })
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                Ok(SelectItem::Wildcard {
                    qualifier,
                    plan_id: *star_plan_id,
                    options: WildcardOptions {
                        ilike_pattern,
                        exclude_columns,
                        except_columns,
                        replace_columns,
                        rename_columns,
                    },
                })
            }
            spec::Expr::UnresolvedRegex {
                col_name,
                plan_id: regex_plan_id,
            } => Ok(SelectItem::Regex {
                pattern: self.intern(col_name)?,
                plan_id: *regex_plan_id,
            }),
            other => {
                let cast_preserved_alias = extract_cast_preserved_alias(other);
                let alias = match cast_preserved_alias {
                    Some(name) => Some(self.intern(name)?),
                    None => None,
                };
                let expression_id = self.translate_expression(other, plan_id)?;
                Ok(SelectItem::Expression {
                    expression: expression_id,
                    alias,
                    metadata: None,
                })
            }
        }
    }
}

fn translate_join_type(join_type: &spec::JoinType) -> JoinKind {
    match join_type {
        spec::JoinType::Inner => JoinKind::Inner,
        spec::JoinType::LeftOuter => JoinKind::LeftOuter,
        spec::JoinType::RightOuter => JoinKind::RightOuter,
        spec::JoinType::FullOuter => JoinKind::FullOuter,
        spec::JoinType::LeftSemi => JoinKind::LeftSemi,
        spec::JoinType::RightSemi => JoinKind::RightSemi,
        spec::JoinType::LeftAnti => JoinKind::LeftAnti,
        spec::JoinType::RightAnti => JoinKind::RightAnti,
        spec::JoinType::Cross => JoinKind::Cross,
    }
}

fn query_extension_label(node: &spec::QueryNode) -> &'static str {
    match node {
        spec::QueryNode::MapPartitions { .. } => "MapPartitions",
        spec::QueryNode::CollectMetrics { .. } => "CollectMetrics",
        spec::QueryNode::Parse(_) => "Parse",
        spec::QueryNode::GroupMap(_) => "GroupMap",
        spec::QueryNode::CoGroupMap(_) => "CoGroupMap",
        spec::QueryNode::WithWatermark(_) => "WithWatermark",
        spec::QueryNode::ApplyInPandasWithState(_) => "ApplyInPandasWithState",
        spec::QueryNode::CachedLocalRelation { .. } => "CachedLocalRelation",
        spec::QueryNode::CachedRemoteRelation { .. } => "CachedRemoteRelation",
        spec::QueryNode::CommonInlineUserDefinedTableFunction(_) => "InlineUdtf",
        spec::QueryNode::StatApproxQuantile { .. } => "StatApproxQuantile",
        spec::QueryNode::StatFreqItems { .. } => "StatFreqItems",
        _ => "QueryExtension",
    }
}

fn query_extension_inputs(node: &spec::QueryNode) -> Vec<&spec::QueryPlan> {
    match node {
        spec::QueryNode::MapPartitions { input, .. }
        | spec::QueryNode::CollectMetrics { input, .. }
        | spec::QueryNode::StatApproxQuantile { input, .. }
        | spec::QueryNode::StatFreqItems { input, .. } => vec![input.as_ref()],
        spec::QueryNode::Parse(p) => vec![p.input.as_ref()],
        spec::QueryNode::GroupMap(g) => vec![g.input.as_ref()],
        spec::QueryNode::CoGroupMap(c) => vec![c.input.as_ref(), c.other.as_ref()],
        spec::QueryNode::WithWatermark(w) => vec![w.input.as_ref()],
        spec::QueryNode::ApplyInPandasWithState(a) => vec![a.input.as_ref()],
        _ => Vec::new(),
    }
}

fn is_hint_partition_count_expr(expr: &spec::Expr) -> bool {
    let inner = if let spec::Expr::UnresolvedFunction(func) = expr
        && matches!(func.function_name.parts(), [name] if matches!(name.as_ref(), "+" | "-"))
        && let [arg] = func.arguments.as_slice()
    {
        arg
    } else {
        expr
    };
    matches!(
        inner,
        spec::Expr::Literal(
            spec::Literal::Int8 { .. }
                | spec::Literal::Int16 { .. }
                | spec::Literal::Int32 { .. }
                | spec::Literal::Int64 { .. }
        )
    )
}

fn extract_hint_partition_count(hint_name: &str, expr: &spec::Expr) -> PlanServiceResult<u32> {
    let Some(n) = try_extract_i64_literal(expr) else {
        return Err(PlanServiceError::DataFusion(
            datafusion_common::DataFusionError::Plan(format!(
                "{hint_name} hint partition count must be an integer"
            )),
        ));
    };
    if n < 1 {
        return Err(PlanServiceError::InvalidInput(format!(
            "{hint_name} hint requires at least one partition"
        )));
    }
    Ok(u32::try_from(n).unwrap_or(u32::MAX))
}

fn try_extract_i64_literal(expr: &spec::Expr) -> Option<i64> {
    match expr {
        spec::Expr::Literal(spec::Literal::Int8 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int16 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int32 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int64 { value: Some(v) }) => Some(*v),
        spec::Expr::UnresolvedFunction(f)
            if f.function_name.parts().len() == 1
                && f.function_name.parts()[0].as_ref() == "+"
                && f.arguments.len() == 1 =>
        {
            try_extract_i64_literal(&f.arguments[0])
        }
        spec::Expr::UnresolvedFunction(f)
            if f.function_name.parts().len() == 1
                && f.function_name.parts()[0].as_ref() == "-"
                && f.arguments.len() == 1 =>
        {
            try_extract_i64_literal(&f.arguments[0]).and_then(i64::checked_neg)
        }
        _ => None,
    }
}

fn extract_spec_numeric_f64(expr: &spec::Expr) -> Option<f64> {
    match expr {
        spec::Expr::Literal(lit) => match lit {
            spec::Literal::Float64 { value } => *value,
            spec::Literal::Float32 { value } => value.map(f64::from),
            spec::Literal::Int8 { value } => value.map(f64::from),
            spec::Literal::Int16 { value } => value.map(f64::from),
            spec::Literal::Int32 { value } => value.map(f64::from),
            spec::Literal::Int64 { value } => value.map(|n| n as f64),
            spec::Literal::UInt8 { value } => value.map(f64::from),
            spec::Literal::UInt16 { value } => value.map(f64::from),
            spec::Literal::UInt32 { value } => value.map(f64::from),
            spec::Literal::UInt64 { value } => value.map(|n| n as f64),
            spec::Literal::Decimal128 { scale, value, .. } => {
                value.map(|n| (n as f64) / 10f64.powi(i32::from(*scale)))
            }
            _ => None,
        },
        spec::Expr::UnresolvedFunction(func)
            if func.function_name.parts().len() == 1
                && func.arguments.len() == 1
                && !func.is_distinct =>
        {
            let name = func.function_name.parts()[0].as_ref();
            if name == "-" {
                Some(-extract_spec_numeric_f64(&func.arguments[0])?)
            } else if name == "+" {
                extract_spec_numeric_f64(&func.arguments[0])
            } else {
                None
            }
        }
        _ => None,
    }
}

fn extract_cast_preserved_alias(expr: &spec::Expr) -> Option<&str> {
    let spec::Expr::Cast {
        expr: inner,
        cast_to_type,
        naming,
        ..
    } = expr
    else {
        return None;
    };
    let preserves_name = matches!(
        cast_to_type,
        spec::DataType::Uuid | spec::DataType::UserDefined { .. }
    );
    match naming {
        spec::CastNaming::Cast => None,
        spec::CastNaming::SqlProjectionItem => {
            if !preserves_name {
                return None;
            }
            match inner.as_ref() {
                spec::Expr::Alias { name, .. } if name.len() == 1 => Some(name[0].as_ref()),
                spec::Expr::UnresolvedAttribute { name, .. } => {
                    name.parts().last().map(AsRef::as_ref)
                }
                _ => None,
            }
        }
        spec::CastNaming::DataFrameProjectionItem => {
            let mut cur = inner.as_ref();
            for _ in 0..32 {
                match cur {
                    spec::Expr::Alias { name, .. } if name.len() == 1 => {
                        return Some(name[0].as_ref());
                    }
                    spec::Expr::UnresolvedAttribute { name, .. } if preserves_name => {
                        return name.parts().last().map(AsRef::as_ref);
                    }
                    spec::Expr::Cast { expr: next, .. } => {
                        cur = next.as_ref();
                    }
                    _ => return None,
                }
            }
            None
        }
    }
}
