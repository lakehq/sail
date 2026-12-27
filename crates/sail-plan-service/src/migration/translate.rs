// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, AliasSyntax, BetweenSyntax, BinaryOperator, CallArgument,
    CaseExpression, CastNaming, ColumnReference, Command, CommandEffect, CommandKind, DataType,
    DataTypeId, Deferred, DmlAssignment, DmlCommand, Empty, Expression, ExpressionId,
    ExpressionKind, Field, Filter, GroupingSetExpr, Hint, InListExpression, IntervalUnit, Join,
    JoinCriteriaSyntax, JoinDataType, JoinKind, LambdaExpression, LambdaId, LambdaParam,
    LateralJoin, LikeExpression, Limit, LocalRelation, MergeActionKind, MergeClause,
    MergeClauseKind, Metadata, MetadataEntry, MultiAliasSyntax, NamedWindows, Origin, PivotSyntax,
    PivotValueSyntax, PlanContext, PlanGraph, PlanIdScope, PlanRoot, Project, Range, Relation,
    RelationExtension, RelationId, RelationKind, Repartition, RepartitionKind, Sample,
    SampleFraction, Scan, Schema, SelectItem, SetOpKind, SetOperation, SnapshotSelector, Sort,
    SortOrderExpr, SourceOption, SourceSyntax, SubqueryAlias, SubqueryRefKind, SurfaceRelationOp,
    SymbolId, TableSampleMethod, Tail, TemporalLiteralKind, TimeUnit, TimestampZone, TypedValue,
    UnaryOperator, UnpivotSyntax, UnpivotValueSyntax, UnresolvedColumn, UpdateFields, Value,
    ValueReplacement, Values, WildcardOptions, WildcardReplaceColumn, WindowExpression,
    WindowFrame, WindowFrameBoundary, WindowFrameKind, WindowSpec, WithCtes, WithParameters,
    WithRelations,
};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::CatalogLookupState;

/// Inline Arrow IPC payload or explicit schema carried by a `LocalRelation` node.
#[derive(Debug, Clone)]
pub struct LocalRelationPayload {
    pub data: Option<Vec<u8>>,
    pub schema: Option<spec::Schema>,
}

/// Translates a standalone `spec::DataType` into an Arrow `DataType` using the unified IR type
/// translator.
pub(crate) fn spec_data_type_to_arrow(
    data_type: &spec::DataType,
) -> PlanServiceResult<arrow_schema::DataType> {
    let mut catalog_state = CatalogLookupState::new();
    let mut translator = SpecTranslator {
        graph: PlanGraph::from_empty(PlanContext::default(), true, Origin::none()),
        origins: OriginMap::new(),
        catalog_state: &mut catalog_state,
        next_lambda_id: 0,
    };
    let dt_id = translator.translate_data_type(data_type)?;
    Ok(sail_plan_backend::arrow::data_type_to_arrow(
        translator.graph.symbols(),
        translator.graph.data_types(),
        dt_id,
    )?)
}

/// Translates a standalone `spec::Expr` directly into an existing `PlanGraph`, registering any
/// opaque inline UDFs or nested relations in `catalog_state`.
pub(crate) fn translate_expr_into_graph(
    graph: PlanGraph,
    origins: OriginMap,
    catalog_state: &mut CatalogLookupState,
    expr: &spec::Expr,
    plan_id: Option<i64>,
) -> PlanServiceResult<(PlanGraph, OriginMap, ExpressionId)> {
    let mut translator = SpecTranslator {
        graph,
        origins,
        catalog_state,
        next_lambda_id: 0,
    };
    let expr_id = translator.translate_expression(expr, plan_id)?;
    Ok((translator.graph, translator.origins, expr_id))
}

/// Appends one `RelationKind::Project` translating `expressions` directly onto `input_rel` in
/// `graph` without cloning or re-importing the existing subgraph.
pub(crate) fn translate_project_onto_graph(
    graph: PlanGraph,
    catalog_state: &mut CatalogLookupState,
    input_rel: RelationId,
    expressions: &[spec::Expr],
    plan_id: Option<i64>,
) -> PlanServiceResult<PlanGraph> {
    let mut translator = SpecTranslator {
        graph,
        origins: OriginMap::new(),
        catalog_state,
        next_lambda_id: 0,
    };
    let mut items = Vec::with_capacity(expressions.len());
    for expr in expressions {
        items.push(translator.translate_select_item(expr, plan_id)?);
    }
    let proj_id = translator
        .graph
        .add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: input_rel,
                items,
            }),
            Origin::none(),
        ))
        .map_err(sail_plan_backend::error::PlanBackendError::from)?;
    translator
        .graph
        .set_relation_root(proj_id)
        .map_err(sail_plan_backend::error::PlanBackendError::from)?;
    Ok(translator.graph)
}

/// Translates a `sail_common::spec::Plan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn translate_plan(
    plan: &spec::Plan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let mut catalog_state = CatalogLookupState::new();
    translate_plan_for_operation(plan, context, &mut catalog_state)
}

/// Translates a `sail_common::spec::Plan` into a raw `PlanGraph` and `OriginMap`, registering
/// operation-wide opaque payloads (inline UDFs, local relations, commands, extensions, table
/// functions) directly in `catalog_state`.
pub fn translate_plan_for_operation(
    plan: &spec::Plan,
    context: PlanContext,
    catalog_state: &mut CatalogLookupState,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let mut translator = SpecTranslator {
        graph: PlanGraph::from_empty(context, false, Origin::none()),
        origins: OriginMap::new(),
        catalog_state,
        next_lambda_id: 0,
    };
    match plan {
        spec::Plan::Query(query) => {
            let root = translator.translate_query(query)?;
            translator
                .graph
                .set_relation_root(root)
                .map_err(|e| PlanServiceError::from_plan_error(e, &translator.origins))?;
        }
        spec::Plan::Command(command) => {
            translator.translate_command(command)?;
        }
    }
    Ok((translator.graph, translator.origins))
}

/// Translates a `sail_common::spec::QueryPlan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn translate_query(
    query: &spec::QueryPlan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    translate_plan(&spec::Plan::Query(query.clone()), context)
}

struct SpecTranslator<'a> {
    graph: PlanGraph,
    origins: OriginMap,
    catalog_state: &'a mut CatalogLookupState,
    next_lambda_id: u32,
}

impl SpecTranslator<'_> {
    fn intern(&mut self, value: &str) -> PlanServiceResult<SymbolId> {
        self.graph
            .intern_symbol(value)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn add_data_type(&mut self, data_type: DataType) -> PlanServiceResult<DataTypeId> {
        self.graph
            .add_data_type(data_type)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn add_relation(&mut self, relation: Relation) -> PlanServiceResult<RelationId> {
        self.graph
            .add_relation_detached(relation)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn add_expression(&mut self, expression: Expression) -> PlanServiceResult<ExpressionId> {
        self.graph
            .add_expression(expression)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn alloc_site(&mut self) -> PlanServiceResult<sail_plan_core::graph::SiteId> {
        self.graph
            .allocate_site_id()
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn translate_command(&mut self, command: &spec::CommandPlan) -> PlanServiceResult<()> {
        let plan_id = command.plan_id;
        match &command.node {
            spec::CommandNode::ShowString(show) => {
                let origin = self.origins.record("ShowString", plan_id);
                let input = self.translate_query(&show.input)?;
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::ShowString {
                            input,
                            num_rows: show.num_rows as u32,
                            truncate: show.truncate as u32,
                            vertical: show.vertical,
                        },
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            spec::CommandNode::HtmlString(html) => {
                let origin = self.origins.record("HtmlString", plan_id);
                let input = self.translate_query(&html.input)?;
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::HtmlString {
                            input,
                            num_rows: html.num_rows as u32,
                            truncate: html.truncate as u32,
                        },
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            spec::CommandNode::Explain { input, .. } => {
                let origin = self.origins.record("Explain", plan_id);
                let target = match input.as_ref() {
                    spec::Plan::Query(q) => PlanRoot::Relation(self.translate_query(q)?),
                    spec::Plan::Command(c) => {
                        self.translate_command(c)?;
                        self.graph.root()
                    }
                };
                let cmd_id = self
                    .graph
                    .add_command(Command::new(CommandKind::Explain { target }, origin))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            spec::CommandNode::WithRelations { root, references } => {
                if references.is_empty() {
                    return self.translate_command(root);
                }
                if let spec::CommandNode::CreateTemporaryView {
                    view,
                    is_global,
                    definition,
                } = &root.node
                {
                    let mut wrapped_def = definition.clone();
                    wrapped_def.input =
                        Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                            root: wrapped_def.input,
                            references: references.clone(),
                        }));
                    let rewritten =
                        spec::CommandPlan::new(spec::CommandNode::CreateTemporaryView {
                            view: view.clone(),
                            is_global: *is_global,
                            definition: wrapped_def,
                        });
                    return self.translate_command(&rewritten);
                }
                if let spec::CommandNode::MergeInto(merge) = &root.node {
                    let mut wrapped = merge.clone();
                    wrapped.source = match wrapped.source {
                        spec::MergeSource::Query { input, alias } => spec::MergeSource::Query {
                            input: Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                                root: input,
                                references: references.clone(),
                            })),
                            alias,
                        },
                        spec::MergeSource::Table { name, alias } => {
                            let read = spec::QueryPlan::new(spec::QueryNode::Read {
                                read_type: spec::ReadType::NamedTable(Box::new(
                                    spec::ReadNamedTable {
                                        name,
                                        temporal: None,
                                        sample: None,
                                        options: Vec::new(),
                                    },
                                )),
                                is_streaming: false,
                            });
                            spec::MergeSource::Query {
                                input: Box::new(spec::QueryPlan::new(
                                    spec::QueryNode::WithRelations {
                                        root: Box::new(read),
                                        references: references.clone(),
                                    },
                                )),
                                alias,
                            }
                        }
                    };
                    let rewritten = spec::CommandPlan::new(spec::CommandNode::MergeInto(wrapped));
                    return self.translate_command(&rewritten);
                }
                let origin = self.origins.record("CommandWithRelations", plan_id);
                let mut ref_rels = Vec::with_capacity(references.len());
                for r in references {
                    ref_rels.push((r.plan_id, self.translate_query(r)?));
                }
                self.translate_command(root)?;
                if let PlanRoot::Command(cmd_id) = self.graph.root()
                    && let Some(cmd) = self.graph.command(cmd_id).cloned()
                {
                    let mut inputs = Vec::new();
                    cmd.push_input_relations(&mut inputs);
                    let mut wrapped = Vec::with_capacity(inputs.len());
                    for inp in inputs {
                        let w = self.add_relation(Relation::new(
                            RelationKind::WithRelations(WithRelations {
                                root: inp,
                                references: ref_rels.clone(),
                            }),
                            origin,
                        ))?;
                        wrapped.push(w);
                    }
                    if let Some(cmd_mut) = self.graph.command_mut(cmd_id) {
                        match &mut cmd_mut.kind {
                            CommandKind::ShowString { input, .. }
                            | CommandKind::HtmlString { input, .. } => {
                                if let Some(&w) = wrapped.first() {
                                    *input = w;
                                }
                            }
                            CommandKind::Action { inputs, .. } => {
                                *inputs = wrapped;
                            }
                            CommandKind::Dml(dml) => match dml {
                                DmlCommand::Delete { target, .. }
                                | DmlCommand::Update { target, .. } => {
                                    if let Some(&w) = wrapped.first() {
                                        *target = w;
                                    }
                                }
                                DmlCommand::Merge { target, source, .. } => {
                                    if let Some(&t) = wrapped.first() {
                                        *target = t;
                                    }
                                    if let Some(&s) = wrapped.get(1) {
                                        *source = s;
                                    }
                                }
                                DmlCommand::ScopedExpressions { .. } => {}
                            },
                            _ => {}
                        }
                    }
                }
            }
            spec::CommandNode::Delete {
                table,
                table_alias,
                condition,
            } => {
                let origin = self.origins.record("Delete", plan_id);
                let target = self.translate_dml_named_table(table, table_alias.as_ref(), origin)?;
                let condition = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let site = self.alloc_site()?;
                let payload_id = self
                    .catalog_state
                    .register_command_payload(command.node.clone());
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::Dml(DmlCommand::Delete {
                            site,
                            payload_id,
                            target,
                            condition,
                        }),
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            spec::CommandNode::Update {
                table,
                table_alias,
                assignments,
                condition,
            } => {
                let origin = self.origins.record("Update", plan_id);
                let target = self.translate_dml_named_table(table, table_alias.as_ref(), origin)?;
                let condition = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let dml_assignments = self.translate_dml_assignments(assignments, plan_id)?;
                let site = self.alloc_site()?;
                let payload_id = self
                    .catalog_state
                    .register_command_payload(command.node.clone());
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::Dml(DmlCommand::Update {
                            site,
                            payload_id,
                            target,
                            condition,
                            assignments: dml_assignments,
                        }),
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            spec::CommandNode::MergeInto(merge) => {
                let origin = self.origins.record("MergeInto", plan_id);
                let target = self.translate_dml_named_table(
                    &merge.target,
                    merge.target_alias.as_ref(),
                    origin,
                )?;
                let source = match &merge.source {
                    spec::MergeSource::Table { name, alias } => {
                        self.translate_dml_named_table(name, alias.as_ref(), origin)?
                    }
                    spec::MergeSource::Query { input, alias } => {
                        let q = self.translate_query(input)?;
                        if let Some(alias_id) = alias {
                            let alias_sym = self.intern(alias_id.as_ref())?;
                            self.add_relation(Relation::new(
                                RelationKind::SubqueryAlias(SubqueryAlias {
                                    input: q,
                                    alias: alias_sym,
                                    qualifier: Vec::new(),
                                    columns: Vec::new(),
                                }),
                                origin,
                            ))?
                        } else {
                            q
                        }
                    }
                };
                let match_condition =
                    self.translate_expression(&merge.on_condition.expr, plan_id)?;
                let mut clauses = Vec::with_capacity(merge.clauses.len());
                for clause in &merge.clauses {
                    let translated = match clause {
                        spec::MergeClause::Matched(c) => {
                            let cond = c
                                .condition
                                .as_ref()
                                .map(|cond| self.translate_expression(&cond.expr, plan_id))
                                .transpose()?;
                            let action = match &c.action {
                                spec::MergeMatchedAction::Delete => MergeActionKind::Delete,
                                spec::MergeMatchedAction::UpdateAll => MergeActionKind::UpdateAll,
                                spec::MergeMatchedAction::UpdateSet(assignments) => {
                                    MergeActionKind::UpdateSet(
                                        self.translate_dml_assignments(assignments, plan_id)?,
                                    )
                                }
                            };
                            MergeClause {
                                kind: MergeClauseKind::Matched,
                                condition: cond,
                                action,
                            }
                        }
                        spec::MergeClause::NotMatchedByTarget(c) => {
                            let cond = c
                                .condition
                                .as_ref()
                                .map(|cond| self.translate_expression(&cond.expr, plan_id))
                                .transpose()?;
                            let action = match &c.action {
                                spec::MergeNotMatchedByTargetAction::InsertAll => {
                                    MergeActionKind::InsertAll
                                }
                                spec::MergeNotMatchedByTargetAction::InsertColumns {
                                    columns,
                                    values,
                                } => {
                                    let mut col_syms = Vec::with_capacity(columns.len());
                                    for col in columns {
                                        let mut parts = Vec::with_capacity(col.parts().len());
                                        for part in col.parts() {
                                            parts.push(self.intern(part.as_ref())?);
                                        }
                                        col_syms.push(parts);
                                    }
                                    let mut val_exprs = Vec::with_capacity(values.len());
                                    for val in values {
                                        val_exprs.push(self.translate_expression(val, plan_id)?);
                                    }
                                    MergeActionKind::InsertColumns {
                                        columns: col_syms,
                                        values: val_exprs,
                                    }
                                }
                            };
                            MergeClause {
                                kind: MergeClauseKind::NotMatchedByTarget,
                                condition: cond,
                                action,
                            }
                        }
                        spec::MergeClause::NotMatchedBySource(c) => {
                            let cond = c
                                .condition
                                .as_ref()
                                .map(|cond| self.translate_expression(&cond.expr, plan_id))
                                .transpose()?;
                            let action = match &c.action {
                                spec::MergeNotMatchedBySourceAction::Delete => {
                                    MergeActionKind::Delete
                                }
                                spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                                    MergeActionKind::UpdateSet(
                                        self.translate_dml_assignments(assignments, plan_id)?,
                                    )
                                }
                            };
                            MergeClause {
                                kind: MergeClauseKind::NotMatchedBySource,
                                condition: cond,
                                action,
                            }
                        }
                    };
                    clauses.push(translated);
                }
                let site = self.alloc_site()?;
                let payload_id = self
                    .catalog_state
                    .register_command_payload(command.node.clone());
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::Dml(DmlCommand::Merge {
                            site,
                            payload_id,
                            target,
                            source,
                            match_condition,
                            clauses,
                        }),
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
            other => {
                let kind_label = command_kind_label(other);
                let origin = self.origins.record(kind_label, plan_id);
                let mut inputs = Vec::new();
                for child_query in command_input_queries(other) {
                    inputs.push(self.translate_query(child_query)?);
                }
                let site = self.alloc_site()?;
                let kind_sym = self.intern(kind_label)?;
                let payload_id = self.catalog_state.register_command_payload(other.clone());
                let cmd_id = self
                    .graph
                    .add_command(Command::new(
                        CommandKind::Action {
                            site,
                            kind: kind_sym,
                            payload_id,
                            inputs,
                            declared_effect: command_declared_effect(other),
                        },
                        origin,
                    ))
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                self.graph
                    .set_command_root(cmd_id)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
            }
        }
        Ok(())
    }

    fn translate_dml_named_table(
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
        let rel = self.translate_query(&read_plan)?;
        if let Some(alias_id) = alias {
            let alias_sym = self.intern(alias_id.as_ref())?;
            self.add_relation(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: rel,
                    alias: alias_sym,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                origin,
            ))
        } else {
            Ok(rel)
        }
    }

    fn translate_dml_assignments(
        &mut self,
        assignments: &[(spec::ObjectName, spec::Expr)],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<Vec<DmlAssignment>> {
        let mut out = Vec::with_capacity(assignments.len());
        for (col, expr) in assignments {
            let mut target_column = Vec::with_capacity(col.parts().len());
            for part in col.parts() {
                target_column.push(self.intern(part.as_ref())?);
            }
            let value = self.translate_expression(expr, plan_id)?;
            out.push(DmlAssignment {
                target_column,
                value,
            });
        }
        Ok(out)
    }

    fn translate_query(&mut self, query: &spec::QueryPlan) -> PlanServiceResult<RelationId> {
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
        let mut rel_id = self.translate_query_node(&current.node, base_plan_id)?;
        if let Some(pid) = base_plan_id {
            let origin = self.origins.record("PlanIdScope", Some(pid));
            rel_id = self.add_relation(Relation::new(
                RelationKind::PlanIdScope(PlanIdScope {
                    input: rel_id,
                    plan_id: pid,
                }),
                origin,
            ))?;
        }

        while let Some(frame) = frames.pop() {
            let (next_rel, frame_plan_id) = match frame {
                UnaryFrame::Project {
                    expressions,
                    plan_id,
                } => {
                    let origin = self.origins.record("Project", plan_id);
                    let items = expressions
                        .iter()
                        .map(|expression| self.translate_select_item(expression, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    let rel = self.add_relation(Relation::new(
                        RelationKind::Project(Project {
                            input: rel_id,
                            items,
                        }),
                        origin,
                    ))?;
                    (rel, plan_id)
                }
                UnaryFrame::Filter { condition, plan_id } => {
                    let origin = self.origins.record("Filter", plan_id);
                    let predicate = self.translate_expression(condition, plan_id)?;
                    let rel = self.add_relation(Relation::new(
                        RelationKind::Filter(Filter {
                            input: rel_id,
                            predicate,
                        }),
                        origin,
                    ))?;
                    (rel, plan_id)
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
                    let rel = self.add_relation(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: rel_id,
                            alias: alias_symbol,
                            qualifier: qualifier_syms,
                            columns: Vec::new(),
                        }),
                        origin,
                    ))?;
                    (rel, plan_id)
                }
            };
            rel_id = if let Some(pid) = frame_plan_id {
                let origin = self.origins.record("PlanIdScope", Some(pid));
                self.add_relation(Relation::new(
                    RelationKind::PlanIdScope(PlanIdScope {
                        input: next_rel,
                        plan_id: pid,
                    }),
                    origin,
                ))?
            } else {
                next_rel
            };
        }
        Ok(rel_id)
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
                        let payload_id = self
                            .catalog_state
                            .register_table_function_payload(udtf.as_ref().clone());
                        (
                            SourceSyntax::TableFunction {
                                name,
                                arguments,
                                options,
                                payload_id: Some(payload_id),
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
                let mut rel = self.add_relation(Relation::new(
                    RelationKind::Scan(Scan {
                        site,
                        source: Deferred::Pending(syntax),
                        snapshot: Deferred::Pending(selector),
                        read: Deferred::pending(),
                    }),
                    origin,
                ))?;
                if let Some(table_sample) = sample_opt {
                    rel = self.wrap_table_sample(rel, table_sample, plan_id)?;
                }
                Ok(rel)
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
                        slot_mapping: None,
                    }),
                    origin,
                ))
            }
            spec::QueryNode::LocalRelation { data, schema } => {
                let origin = self.origins.record("LocalRelation", plan_id);
                let op_id = self.graph.context().operation_id;
                let binding_key = self.catalog_state.register_local_relation(
                    op_id,
                    LocalRelationPayload {
                        data: data.clone(),
                        schema: schema.clone(),
                    },
                );
                let site = self.alloc_site()?;
                let binding_id = self.intern(&binding_key)?;
                self.add_relation(Relation::new(
                    RelationKind::LocalRelation(LocalRelation { site, binding_id }),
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
                let origin = self.origins.record("RepartitionByExpression", plan_id);
                let input_id = self.translate_query(input)?;
                let exprs = partition_expressions
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_relation(Relation::new(
                    RelationKind::Repartition(Repartition {
                        input: input_id,
                        kind: RepartitionKind::Hash(exprs),
                        num_partitions: num_partitions.map(|n| n as u32),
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
                if name.eq_ignore_ascii_case("coalesce")
                    && parameters.len() == 1
                    && let Some(n) = try_extract_i64_literal(&parameters[0])
                    && n > 0
                {
                    return self.add_relation(Relation::new(
                        RelationKind::Repartition(Repartition {
                            input: input_id,
                            num_partitions: Some(n as u32),
                            kind: RepartitionKind::Coalesce,
                        }),
                        origin,
                    ));
                }
                if name.eq_ignore_ascii_case("repartition") && !parameters.is_empty() {
                    let (num_partitions, expr_slice) = match try_extract_i64_literal(&parameters[0])
                    {
                        Some(n) if n > 0 => (Some(n as u32), &parameters[1..]),
                        _ => (None, parameters.as_slice()),
                    };
                    let kind = if expr_slice.is_empty() {
                        RepartitionKind::RoundRobin
                    } else {
                        let exprs = expr_slice
                            .iter()
                            .map(|e| self.translate_expression(e, plan_id))
                            .collect::<PlanServiceResult<Vec<_>>>()?;
                        RepartitionKind::Hash(exprs)
                    };
                    return self.add_relation(Relation::new(
                        RelationKind::Repartition(Repartition {
                            input: input_id,
                            num_partitions,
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
                    .map_err(sail_plan_backend::error::PlanBackendError::from)?;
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
                        let old_value = self.translate_literal_to_typed_value(&r.old_value)?;
                        let new_value = self.translate_literal_to_typed_value(&r.new_value)?;
                        Ok(ValueReplacement {
                            old_value,
                            new_value,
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
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatSummary {
                        input: input_id,
                        statistics: stats,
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
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatDescribe {
                        input: input_id,
                        columns: cols,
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
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatCrosstab {
                        input: input_id,
                        left_column: left_sym,
                        right_column: right_sym,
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
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::StatSampleBy {
                        input: input_id,
                        column: col,
                        fractions: fracs,
                        seed: *seed,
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
                    let rel = self.translate_query(cte_plan)?;
                    translated_ctes.push((sym, rel));
                }
                let input_id = self.translate_query(input)?;
                self.add_relation(Relation::new(
                    RelationKind::WithCtes(WithCtes {
                        input: input_id,
                        recursive: *recursive,
                        ctes: translated_ctes,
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
                self.add_relation(Relation::new(
                    RelationKind::SurfaceOp(SurfaceRelationOp::LateralView {
                        input: input_id,
                        function: func_syms,
                        arguments: args,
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
            other => {
                let kind_label = query_extension_label(other);
                let origin = self.origins.record(kind_label, plan_id);
                let mut inputs = Vec::new();
                for child in query_extension_inputs(other) {
                    inputs.push(self.translate_query(child)?);
                }
                let site = self.alloc_site()?;
                let kind_sym = self.intern(kind_label)?;
                let payload_id = self.catalog_state.register_extension_payload(other.clone());
                self.add_relation(Relation::new(
                    RelationKind::Extension(RelationExtension {
                        site,
                        kind: kind_sym,
                        payload_id,
                        inputs,
                        effect: sail_plan_core::graph::CommandEffect::ReadOnly,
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

    fn translate_expression(
        &mut self,
        expression: &spec::Expr,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        match expression {
            spec::Expr::Literal(literal) => self.translate_literal(literal, plan_id),
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: attribute_plan_id,
                is_metadata_column,
            } => {
                let parts = name.parts();
                let Some((column_name, qualifiers)) = parts.split_last() else {
                    return Err(PlanServiceError::InvalidInput(
                        "empty unresolved attribute name".to_string(),
                    ));
                };
                let origin = self
                    .origins
                    .record(format!("Column({})", column_name.as_ref()), plan_id);
                let qualifier = qualifiers
                    .iter()
                    .map(|part| self.intern(part.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let name_symbol = self.intern(column_name.as_ref())?;
                self.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier,
                        name: name_symbol,
                        plan_id: *attribute_plan_id,
                        is_metadata_column: *is_metadata_column,
                        resolved_index: None,
                    })),
                    origin,
                ))
            }
            spec::Expr::UnresolvedStar { target, .. } => {
                let origin = self.origins.record("Wildcard", plan_id);
                let qualifier = match target {
                    Some(t) => self.intern_object_name(t)?,
                    None => Vec::new(),
                };
                self.add_expression(Expression::new(
                    ExpressionKind::Wildcard { qualifier },
                    origin,
                ))
            }
            spec::Expr::Alias {
                expr: inner,
                name,
                metadata,
            } => {
                let inner_id = self.translate_expression(inner, plan_id)?;
                let metadata = metadata
                    .as_ref()
                    .map(|pairs| self.translate_metadata_pairs(pairs))
                    .transpose()?;
                if name.len() == 1 {
                    let alias_name = name[0].as_ref();
                    let origin = self.origins.record(format!("Alias({alias_name})"), plan_id);
                    let name_symbol = self.intern(alias_name)?;
                    self.add_expression(Expression::new(
                        ExpressionKind::Alias(AliasSyntax {
                            expression: inner_id,
                            name: name_symbol,
                            metadata,
                        }),
                        origin,
                    ))
                } else {
                    let origin = self.origins.record("MultiAlias", plan_id);
                    let names = name
                        .iter()
                        .map(|n| self.intern(n.as_ref()))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    self.add_expression(Expression::new(
                        ExpressionKind::MultiAlias(MultiAliasSyntax {
                            expression: inner_id,
                            names,
                            metadata,
                        }),
                        origin,
                    ))
                }
            }
            spec::Expr::Cast {
                expr: inner,
                cast_to_type,
                naming,
                is_try,
            } => {
                if let spec::DataType::UserDefined {
                    jvm_class,
                    python_class,
                    serialized_python_class,
                    ..
                } = cast_to_type
                {
                    let udt_meta = spec::SparkUdtMetadata {
                        jvm_class: jvm_class.clone(),
                        python_class: python_class.clone(),
                        serialized_python_class: serialized_python_class.clone(),
                    };
                    let meta_json = serde_json::to_string(&udt_meta).map_err(|e| {
                        PlanServiceError::InvalidInput(format!("invalid UDT metadata: {e}"))
                    })?;
                    let origin = self.origins.record("CastToUdt", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let meta_lit = self.translate_expression(
                        &spec::Expr::Literal(spec::Literal::Utf8 {
                            value: Some(meta_json),
                        }),
                        plan_id,
                    )?;
                    let fn_name = self.intern("spark_cast_to_udt")?;
                    return self
                        .graph
                        .build_named_call(
                            vec![fn_name],
                            vec![
                                CallArgument {
                                    name: None,
                                    expression: inner_id,
                                },
                                CallArgument {
                                    name: None,
                                    expression: meta_lit,
                                },
                            ],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if matches!(cast_to_type, spec::DataType::Variant) {
                    let origin = self.origins.record("CastToVariant", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let fn_name = self.intern("spark_cast_to_variant")?;
                    return self
                        .graph
                        .build_named_call(
                            vec![fn_name],
                            vec![CallArgument {
                                name: None,
                                expression: inner_id,
                            }],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if let spec::DataType::Interval {
                    interval_unit,
                    start_field,
                    end_field,
                } = cast_to_type
                    && let Ok(Some(meta)) = spec::SparkIntervalMetadata::try_new(
                        *interval_unit,
                        *start_field,
                        *end_field,
                    )
                    && let Ok(meta_json) = meta.to_json()
                {
                    let origin = self.origins.record("CastToInterval", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let meta_lit = self.translate_expression(
                        &spec::Expr::Literal(spec::Literal::Utf8 {
                            value: Some(meta_json),
                        }),
                        plan_id,
                    )?;
                    let fn_name_str = match (interval_unit, *is_try) {
                        (spec::IntervalUnit::DayTime, false) => "spark_cast_to_day_time_interval",
                        (spec::IntervalUnit::DayTime, true) => {
                            "spark_try_cast_to_day_time_interval"
                        }
                        (_, false) => "spark_cast_to_year_month_interval",
                        (_, true) => "spark_try_cast_to_year_month_interval",
                    };
                    let fn_name = self.intern(fn_name_str)?;
                    return self
                        .graph
                        .build_named_call(
                            vec![fn_name],
                            vec![
                                CallArgument {
                                    name: None,
                                    expression: inner_id,
                                },
                                CallArgument {
                                    name: None,
                                    expression: meta_lit,
                                },
                            ],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if matches!(cast_to_type, spec::DataType::Uuid) {
                    let origin = self.origins.record("CastToUuid", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let fn_name = self.intern(if *is_try {
                        "spark_try_cast_to_uuid"
                    } else {
                        "spark_cast_to_uuid"
                    })?;
                    return self
                        .graph
                        .build_named_call(
                            vec![fn_name],
                            vec![CallArgument {
                                name: None,
                                expression: inner_id,
                            }],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                let origin = self.origins.record("Cast", plan_id);
                let inner_id = self.translate_expression(inner, plan_id)?;
                let target_type = self.translate_data_type(cast_to_type)?;
                let naming = match naming {
                    spec::CastNaming::Cast => CastNaming::Cast,
                    spec::CastNaming::SqlProjectionItem => CastNaming::SqlProjectionItem,
                    spec::CastNaming::DataFrameProjectionItem => {
                        CastNaming::DataFrameProjectionItem
                    }
                };
                self.graph
                    .build_cast(inner_id, target_type, naming, *is_try, origin)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
            }
            spec::Expr::UnresolvedRegex {
                col_name,
                plan_id: regex_pid,
            } => {
                let origin = self.origins.record("UnresolvedRegex", plan_id);
                let pattern = self.intern(col_name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::UnresolvedRegex {
                        pattern,
                        plan_id: *regex_pid,
                    },
                    origin,
                ))
            }
            spec::Expr::SortOrder(order) => {
                let origin = self.origins.record("SortOrder", plan_id);
                let sort_order = self.translate_sort_order(order, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::SortOrder(sort_order),
                    origin,
                ))
            }
            spec::Expr::LambdaFunction {
                function,
                arguments,
            } => {
                let origin = self.origins.record("Lambda", plan_id);
                let mut parameters = Vec::with_capacity(arguments.len());
                for arg in arguments {
                    let name = arg.name.parts().last().map(AsRef::as_ref).unwrap_or("_");
                    let lambda_id = LambdaId(self.next_lambda_id);
                    self.next_lambda_id += 1;
                    parameters.push(LambdaParam {
                        name: vec![self.intern(name)?],
                        id: lambda_id,
                        field: Deferred::pending(),
                    });
                }
                let body = self.translate_expression(function, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Lambda(LambdaExpression { parameters, body }),
                    origin,
                ))
            }
            spec::Expr::UnresolvedNamedLambdaVariable(var) => {
                let origin = self.origins.record("LambdaVariable", plan_id);
                let name = var.name.parts().last().map(AsRef::as_ref).unwrap_or("_");
                let sym = self.intern(name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::LambdaVariable {
                        name: vec![sym],
                        id: None,
                    },
                    origin,
                ))
            }
            spec::Expr::Window {
                window_function,
                window,
            } => {
                let desc = match window {
                    spec::Window::Named(name) => format!("undefined window: {}", name.as_ref()),
                    spec::Window::Unnamed { .. } => "Window".to_string(),
                };
                let origin = self.origins.record(desc, plan_id);
                let function = self.translate_expression(window_function, plan_id)?;
                let spec = self.translate_window_spec(window, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Window(WindowExpression { function, spec }),
                    origin,
                ))
            }
            spec::Expr::UnresolvedExtractValue { child, extraction } => {
                let origin = self.origins.record("ExtractValue", plan_id);
                let child = self.translate_expression(child, plan_id)?;
                let extraction = self.translate_expression(extraction, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::ExtractValue { child, extraction },
                    origin,
                ))
            }
            spec::Expr::UpdateFields {
                struct_expression,
                field_name,
                value_expression,
            } => {
                let origin = self.origins.record("UpdateFields", plan_id);
                let struct_expr = self.translate_expression(struct_expression, plan_id)?;
                let field_path = self.intern_object_name(field_name)?;
                let value_expr = value_expression
                    .as_ref()
                    .map(|v| self.translate_expression(v, plan_id))
                    .transpose()?;
                self.add_expression(Expression::new(
                    ExpressionKind::UpdateFields(UpdateFields {
                        struct_expr,
                        field_path,
                        value_expr,
                    }),
                    origin,
                ))
            }
            spec::Expr::CommonInlineUserDefinedFunction(udf) => {
                let origin = self.origins.record(
                    format!("InlineUdf({})", udf.function_name.as_ref()),
                    plan_id,
                );
                let is_udaf = matches!(
                    &udf.function,
                    spec::FunctionDefinition::PythonUdf {
                        eval_type: spec::PySparkUdfType::GroupedAggPandas
                            | spec::PySparkUdfType::GroupedAggPandasIter
                            | spec::PySparkUdfType::GroupedAggArrow
                            | spec::PySparkUdfType::GroupedAggArrowIter,
                        ..
                    }
                );
                let inline_id = self.catalog_state.register_inline_udf(udf.clone());
                let display_sym = self.intern(udf.function_name.as_ref())?;
                let arguments = udf
                    .arguments
                    .iter()
                    .map(|arg| match arg {
                        spec::Expr::NamedArgument { key, value } => Ok(CallArgument {
                            name: Some(self.intern(key)?),
                            expression: self.translate_expression(value, plan_id)?,
                        }),
                        other => Ok(CallArgument {
                            name: None,
                            expression: self.translate_expression(other, plan_id)?,
                        }),
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.graph
                    .build_inline_call(
                        display_sym,
                        inline_id,
                        is_udaf,
                        arguments,
                        udf.is_distinct,
                        origin,
                    )
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
            }
            spec::Expr::CallFunction {
                function_name,
                arguments,
            } => {
                let unresolved = spec::UnresolvedFunction {
                    function_name: function_name.clone(),
                    arguments: arguments.clone(),
                    named_arguments: Vec::new(),
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                };
                self.translate_unresolved_function(&unresolved, plan_id)
            }
            spec::Expr::NamedArgument { value, .. } => self.translate_expression(value, plan_id),
            spec::Expr::DefaultColumnValue => {
                let origin = self.origins.record("DefaultColumnValue", plan_id);
                self.add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin))
            }
            spec::Expr::Placeholder(name) => {
                let origin = self.origins.record("Placeholder", plan_id);
                let sym = self.intern(name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Placeholder { name: sym },
                    origin,
                ))
            }
            spec::Expr::Rollup(items) => {
                let origin = self.origins.record("Rollup", plan_id);
                let exprs = items
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpr::Rollup(exprs)),
                    origin,
                ))
            }
            spec::Expr::Cube(items) => {
                let origin = self.origins.record("Cube", plan_id);
                let exprs = items
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpr::Cube(exprs)),
                    origin,
                ))
            }
            spec::Expr::GroupingSets(sets) => {
                let origin = self.origins.record("GroupingSets", plan_id);
                let mut translated = Vec::with_capacity(sets.len());
                for set in sets {
                    let exprs = set
                        .iter()
                        .map(|e| self.translate_expression(e, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    translated.push(exprs);
                }
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpr::GroupingSets(translated)),
                    origin,
                ))
            }
            spec::Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let origin = self.origins.record("InSubquery", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: expr_id,
                        subquery: sub_id,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::ScalarSubquery { subquery } => {
                let origin = self.origins.record("ScalarSubquery", plan_id);
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: sub_id },
                    origin,
                ))
            }
            spec::Expr::Exists { subquery, negated } => {
                let origin = self.origins.record("Exists", plan_id);
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: sub_id,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::Subquery {
                plan_id: target_pid,
                subquery_type,
                in_subquery_values,
                negated,
            } => {
                let origin = self.origins.record("SubqueryRef", plan_id);
                let kind = match subquery_type {
                    spec::SubqueryType::Scalar => SubqueryRefKind::Scalar,
                    spec::SubqueryType::Exists => SubqueryRefKind::Exists,
                    spec::SubqueryType::In => SubqueryRefKind::In,
                };
                let in_values = in_subquery_values
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::SubqueryRef {
                        plan_id: *target_pid,
                        kind,
                        in_values,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::InList {
                expr,
                list,
                negated,
            } => {
                let origin = self.origins.record("InList", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let list_ids = list
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::InList(InListExpression {
                        expression: expr_id,
                        list: list_ids,
                        negated: *negated,
                    }),
                    origin,
                ))
            }
            spec::Expr::IsNull(inner) => {
                self.translate_unary(UnaryOperator::IsNull, inner, "IsNull", plan_id)
            }
            spec::Expr::IsNotNull(inner) => {
                self.translate_unary(UnaryOperator::IsNotNull, inner, "IsNotNull", plan_id)
            }
            spec::Expr::IsUnknown(inner) => {
                self.translate_unary(UnaryOperator::IsUnknown, inner, "IsUnknown", plan_id)
            }
            spec::Expr::IsNotUnknown(inner) => {
                self.translate_unary(UnaryOperator::IsNotUnknown, inner, "IsNotUnknown", plan_id)
            }
            spec::Expr::IsTrue(inner) => {
                self.translate_unary(UnaryOperator::IsTrue, inner, "IsTrue", plan_id)
            }
            spec::Expr::IsNotTrue(inner) => {
                self.translate_unary(UnaryOperator::IsNotTrue, inner, "IsNotTrue", plan_id)
            }
            spec::Expr::IsFalse(inner) => {
                self.translate_unary(UnaryOperator::IsFalse, inner, "IsFalse", plan_id)
            }
            spec::Expr::IsNotFalse(inner) => {
                self.translate_unary(UnaryOperator::IsNotFalse, inner, "IsNotFalse", plan_id)
            }
            spec::Expr::IsDistinctFrom { left, right } => self.translate_binary(
                BinaryOperator::IsDistinctFrom,
                left,
                right,
                "IsDistinctFrom",
                plan_id,
            ),
            spec::Expr::IsNotDistinctFrom { left, right } => self.translate_binary(
                BinaryOperator::IsNotDistinctFrom,
                left,
                right,
                "IsNotDistinctFrom",
                plan_id,
            ),
            spec::Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let origin = self.origins.record("Between", plan_id);
                let expression_id = self.translate_expression(inner, plan_id)?;
                let low_id = self.translate_expression(low, plan_id)?;
                let high_id = self.translate_expression(high, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Between(BetweenSyntax {
                        expression: expression_id,
                        low: low_id,
                        high: high_id,
                        negated: *negated,
                    }),
                    origin,
                ))
            }
            spec::Expr::SimilarTo {
                expr,
                pattern,
                negated,
                escape_char,
                case_insensitive,
            } => {
                let origin = self.origins.record("SimilarTo", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let pattern_id = self.translate_expression(pattern, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Like(LikeExpression {
                        expression: expr_id,
                        pattern: pattern_id,
                        negated: *negated,
                        escape_char: escape_char.map(|c| c as u32),
                        case_insensitive: *case_insensitive,
                        is_similar_to: true,
                    }),
                    origin,
                ))
            }
            spec::Expr::Table { expr } => {
                let origin = self.origins.record("TableArgument", plan_id);
                if let spec::Expr::UnresolvedAttribute { name, .. } = expr.as_ref() {
                    let syms = self.intern_object_name(name)?;
                    let site = self.alloc_site()?;
                    let scan = self.add_relation(Relation::new(
                        RelationKind::Scan(Scan {
                            site,
                            source: Deferred::Pending(SourceSyntax::NamedTable {
                                name: syms,
                                options: Vec::new(),
                            }),
                            snapshot: Deferred::Pending(SnapshotSelector::Latest),
                            read: Deferred::pending(),
                        }),
                        origin,
                    ))?;
                    self.add_expression(Expression::new(
                        ExpressionKind::TableArgument { relation: scan },
                        origin,
                    ))
                } else {
                    self.translate_expression(expr, plan_id)
                }
            }
            spec::Expr::UnresolvedDate { value } => {
                let origin = self.origins.record("UnresolvedDate", plan_id);
                let sym = self.intern(value)?;
                self.add_expression(Expression::new(
                    ExpressionKind::UnresolvedTemporal {
                        kind: TemporalLiteralKind::Date,
                        value: sym,
                    },
                    origin,
                ))
            }
            spec::Expr::UnresolvedTime { value } => {
                let origin = self.origins.record("UnresolvedTime", plan_id);
                let sym = self.intern(value)?;
                self.add_expression(Expression::new(
                    ExpressionKind::UnresolvedTemporal {
                        kind: TemporalLiteralKind::Time,
                        value: sym,
                    },
                    origin,
                ))
            }
            spec::Expr::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => {
                let origin = self.origins.record("UnresolvedTimestamp", plan_id);
                let sym = self.intern(value)?;
                let kind = match timestamp_type {
                    spec::TimestampType::Configured => TemporalLiteralKind::TimestampDefault,
                    spec::TimestampType::WithLocalTimeZone => TemporalLiteralKind::TimestampLtz,
                    spec::TimestampType::WithoutTimeZone => TemporalLiteralKind::TimestampNtz,
                };
                self.add_expression(Expression::new(
                    ExpressionKind::UnresolvedTemporal { kind, value: sym },
                    origin,
                ))
            }
            spec::Expr::IdentifierClause { expr } => {
                let origin = self.origins.record("IdentifierClause", plan_id);
                let child = self.translate_expression(expr, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::IdentifierClause { expression: child },
                    origin,
                ))
            }
            spec::Expr::UnresolvedFunction(function) => {
                self.translate_unresolved_function(function, plan_id)
            }
        }
    }

    fn translate_sort_order(
        &mut self,
        order: &spec::SortOrder,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<SortOrderExpr> {
        let expression = self.translate_expression(&order.child, plan_id)?;
        let (ascending, explicit_direction) = match order.direction {
            spec::SortDirection::Ascending => (true, true),
            spec::SortDirection::Descending => (false, true),
            spec::SortDirection::Unspecified => (true, false),
        };
        let (nulls_first, explicit_nulls) = match order.null_ordering {
            spec::NullOrdering::NullsFirst => (true, true),
            spec::NullOrdering::NullsLast => (false, true),
            spec::NullOrdering::Unspecified => (ascending, false),
        };
        Ok(SortOrderExpr {
            expression,
            ascending,
            nulls_first,
            explicit_direction,
            explicit_nulls,
        })
    }

    fn translate_window_spec(
        &mut self,
        window: &spec::Window,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<WindowSpec> {
        match window {
            spec::Window::Named(name) => Ok(WindowSpec::Named(self.intern(name.as_ref())?)),
            spec::Window::Unnamed {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                let cluster_by = cluster_by
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let partition_by = partition_by
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let order_by = order_by
                    .iter()
                    .map(|o| self.translate_sort_order(o, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let frame = frame
                    .as_ref()
                    .map(|f| {
                        let kind = match f.frame_type {
                            spec::WindowFrameType::Row => WindowFrameKind::Rows,
                            spec::WindowFrameType::Range => WindowFrameKind::Range,
                        };
                        let lower = self.translate_window_boundary(&f.lower, plan_id)?;
                        let upper = self.translate_window_boundary(&f.upper, plan_id)?;
                        Ok::<_, PlanServiceError>(WindowFrame { kind, lower, upper })
                    })
                    .transpose()?;
                Ok(WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                })
            }
        }
    }

    fn translate_window_boundary(
        &mut self,
        boundary: &spec::WindowFrameBoundary,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<WindowFrameBoundary> {
        match boundary {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBoundary::UnboundedPreceding)
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBoundary::UnboundedFollowing)
            }
            spec::WindowFrameBoundary::Preceding(e) => Ok(WindowFrameBoundary::Preceding(
                self.translate_expression(e, plan_id)?,
            )),
            spec::WindowFrameBoundary::Following(e) => Ok(WindowFrameBoundary::Following(
                self.translate_expression(e, plan_id)?,
            )),
            spec::WindowFrameBoundary::Value(e) => Ok(WindowFrameBoundary::Value(
                self.translate_expression(e, plan_id)?,
            )),
        }
    }

    fn translate_unary(
        &mut self,
        operator: UnaryOperator,
        inner: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let child = self.translate_expression(inner, plan_id)?;
        self.add_expression(Expression::new(
            ExpressionKind::Unary {
                operator,
                expression: child,
            },
            origin,
        ))
    }

    fn translate_binary(
        &mut self,
        operator: BinaryOperator,
        left: &spec::Expr,
        right: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let left = self.translate_expression(left, plan_id)?;
        let right = self.translate_expression(right, plan_id)?;
        self.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            origin,
        ))
    }

    fn translate_unresolved_function(
        &mut self,
        function: &spec::UnresolvedFunction,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        // Map Spark and SQL operator function names directly to core operators and CASE/LIKE.
        if !function.is_distinct
            && function.filter.is_none()
            && function.order_by.is_none()
            && function.ignore_nulls.is_none()
            && function.named_arguments.is_empty()
            && function.function_name.parts().len() == 1
        {
            let raw_name = function.function_name.parts()[0].as_ref();
            let normalized_name = raw_name.to_ascii_lowercase();
            match (normalized_name.as_str(), function.arguments.as_slice()) {
                ("not" | "!", [argument]) => {
                    return self.translate_unary(UnaryOperator::Not, argument, "Not", plan_id);
                }
                ("-", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::Negate,
                        argument,
                        "Negate",
                        plan_id,
                    );
                }
                ("~", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::BitwiseNot,
                        argument,
                        "BitwiseNot",
                        plan_id,
                    );
                }
                ("+", [argument]) => {
                    return self.translate_expression(argument, plan_id);
                }
                ("isnull", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::IsNull,
                        argument,
                        "IsNull",
                        plan_id,
                    );
                }
                ("isnotnull", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::IsNotNull,
                        argument,
                        "IsNotNull",
                        plan_id,
                    );
                }
                ("=" | "==", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::Equal,
                        left,
                        right,
                        "Equal",
                        plan_id,
                    );
                }
                ("!=" | "<>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::NotEqual,
                        left,
                        right,
                        "NotEqual",
                        plan_id,
                    );
                }
                ("<", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::LessThan,
                        left,
                        right,
                        "LessThan",
                        plan_id,
                    );
                }
                ("<=", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::LessThanOrEqual,
                        left,
                        right,
                        "LessThanOrEqual",
                        plan_id,
                    );
                }
                (">", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::GreaterThan,
                        left,
                        right,
                        "GreaterThan",
                        plan_id,
                    );
                }
                (">=", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::GreaterThanOrEqual,
                        left,
                        right,
                        "GreaterThanOrEqual",
                        plan_id,
                    );
                }
                ("<=>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::IsNotDistinctFrom,
                        left,
                        right,
                        "IsNotDistinctFrom",
                        plan_id,
                    );
                }
                ("and" | "&&", [left, right]) => {
                    return self.translate_binary(BinaryOperator::And, left, right, "And", plan_id);
                }
                ("or", [left, right]) => {
                    return self.translate_binary(BinaryOperator::Or, left, right, "Or", plan_id);
                }
                ("&", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseAnd,
                        left,
                        right,
                        "BitwiseAnd",
                        plan_id,
                    );
                }
                ("|", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseOr,
                        left,
                        right,
                        "BitwiseOr",
                        plan_id,
                    );
                }
                ("^", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseXor,
                        left,
                        right,
                        "BitwiseXor",
                        plan_id,
                    );
                }
                ("<<", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseShiftLeft,
                        left,
                        right,
                        "BitwiseShiftLeft",
                        plan_id,
                    );
                }
                (">>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseShiftRight,
                        left,
                        right,
                        "BitwiseShiftRight",
                        plan_id,
                    );
                }
                ("like", [expr, pattern]) => {
                    let origin = self.origins.record("Like", plan_id);
                    let e = self.translate_expression(expr, plan_id)?;
                    let p = self.translate_expression(pattern, plan_id)?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::Like(LikeExpression {
                            expression: e,
                            pattern: p,
                            negated: false,
                            escape_char: None,
                            case_insensitive: false,
                            is_similar_to: false,
                        }),
                        origin,
                    ));
                }
                ("ilike", [expr, pattern]) => {
                    let origin = self.origins.record("ILike", plan_id);
                    let e = self.translate_expression(expr, plan_id)?;
                    let p = self.translate_expression(pattern, plan_id)?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::Like(LikeExpression {
                            expression: e,
                            pattern: p,
                            negated: false,
                            escape_char: None,
                            case_insensitive: true,
                            is_similar_to: false,
                        }),
                        origin,
                    ));
                }
                ("when", args) if args.len() >= 2 => {
                    let origin = self.origins.record("Case", plan_id);
                    let mut when_then = Vec::new();
                    let mut i = 0;
                    while i + 1 < args.len() {
                        let w = self.translate_expression(&args[i], plan_id)?;
                        let t = self.translate_expression(&args[i + 1], plan_id)?;
                        when_then.push((w, t));
                        i += 2;
                    }
                    let else_expr = if i < args.len() {
                        Some(self.translate_expression(&args[i], plan_id)?)
                    } else {
                        None
                    };
                    return self.add_expression(Expression::new(
                        ExpressionKind::Case(CaseExpression {
                            operand: None,
                            when_then,
                            else_expr,
                        }),
                        origin,
                    ));
                }
                ("in", args) if !args.is_empty() => {
                    let origin = self.origins.record("InList", plan_id);
                    let expr = self.translate_expression(&args[0], plan_id)?;
                    let list = args[1..]
                        .iter()
                        .map(|e| self.translate_expression(e, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::InList(InListExpression {
                            expression: expr,
                            list,
                            negated: false,
                        }),
                        origin,
                    ));
                }
                _ => {}
            }
        }

        let function_label = function
            .function_name
            .parts()
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>()
            .join(".");
        let origin = self
            .origins
            .record(format!("Function({function_label})"), plan_id);
        let name = self.intern_object_name(&function.function_name)?;
        let is_date_part_fn = function.arguments.len() >= 3
            && function.function_name.parts().len() == 1
            && matches!(
                function.function_name.parts()[0]
                    .as_ref()
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "date_add"
                    | "dateadd"
                    | "datediff"
                    | "date_diff"
                    | "timestampadd"
                    | "timestamp_add"
                    | "timestampdiff"
                    | "timestamp_diff"
            );
        let mut arguments =
            Vec::with_capacity(function.arguments.len() + function.named_arguments.len());
        for (idx, argument) in function.arguments.iter().enumerate() {
            let expression = if idx == 0
                && is_date_part_fn
                && let spec::Expr::UnresolvedAttribute { name, .. } = argument
                && name.parts().len() == 1
            {
                let unit = name.parts()[0].as_ref().to_string();
                let lit_expr = spec::Expr::Literal(spec::Literal::Utf8 { value: Some(unit) });
                self.translate_expression(&lit_expr, plan_id)?
            } else {
                self.translate_expression(argument, plan_id)?
            };
            arguments.push(CallArgument {
                name: None,
                expression,
            });
        }
        for (arg_name, arg_expr) in &function.named_arguments {
            let expression = self.translate_expression(arg_expr, plan_id)?;
            arguments.push(CallArgument {
                name: Some(self.intern(arg_name.as_ref())?),
                expression,
            });
        }
        let filter = function
            .filter
            .as_ref()
            .map(|f| self.translate_expression(f, plan_id))
            .transpose()?;
        let order_by = match &function.order_by {
            Some(orders) => orders
                .iter()
                .map(|o| self.translate_sort_order(o, plan_id))
                .collect::<PlanServiceResult<Vec<_>>>()?,
            None => Vec::new(),
        };
        self.graph
            .build_named_call(
                name,
                arguments,
                function.is_distinct,
                function.is_user_defined_function,
                function.is_internal,
                function.ignore_nulls,
                filter,
                order_by,
                origin,
            )
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
    }

    fn translate_literal(
        &mut self,
        literal: &spec::Literal,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record("Literal", plan_id);
        let interval_meta = match literal {
            spec::Literal::IntervalYearMonth {
                start_field,
                end_field,
                ..
            } => spec::SparkIntervalMetadata::try_new(
                spec::IntervalUnit::YearMonth,
                *start_field,
                *end_field,
            )
            .ok()
            .flatten()
            .map(|m| (false, m)),
            spec::Literal::IntervalDayTimeMicrosecond {
                start_field,
                end_field,
                ..
            } => spec::SparkIntervalMetadata::try_new(
                spec::IntervalUnit::DayTime,
                *start_field,
                *end_field,
            )
            .ok()
            .flatten()
            .map(|m| (true, m)),
            _ => None,
        };
        let typed_value = self.translate_literal_to_typed_value(literal)?;
        let lit_id = self.add_expression(Expression::new(
            ExpressionKind::Literal(typed_value),
            origin,
        ))?;
        if let Some((is_day_time, meta)) = interval_meta
            && let Ok(meta_json) = meta.to_json()
        {
            let meta_lit = self.translate_literal(
                &spec::Literal::Utf8 {
                    value: Some(meta_json),
                },
                plan_id,
            )?;
            let fn_name = self.intern(if is_day_time {
                "spark_cast_to_day_time_interval"
            } else {
                "spark_cast_to_year_month_interval"
            })?;
            return self
                .graph
                .build_named_call(
                    vec![fn_name],
                    vec![
                        CallArgument {
                            name: None,
                            expression: lit_id,
                        },
                        CallArgument {
                            name: None,
                            expression: meta_lit,
                        },
                    ],
                    false,
                    false,
                    Some(true),
                    None,
                    None,
                    Vec::new(),
                    origin,
                )
                .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
        }
        Ok(lit_id)
    }

    fn translate_literal_to_typed_value(
        &mut self,
        literal: &spec::Literal,
    ) -> PlanServiceResult<TypedValue> {
        let (data_type, value) = match literal {
            spec::Literal::Null => (DataType::Null, None),
            spec::Literal::Boolean { value } => (DataType::Boolean, value.map(Value::Boolean)),
            spec::Literal::Int8 { value } => (DataType::Int8, value.map(Value::Int8)),
            spec::Literal::Int16 { value } => (DataType::Int16, value.map(Value::Int16)),
            spec::Literal::Int32 { value } => (DataType::Int32, value.map(Value::Int32)),
            spec::Literal::Int64 { value } => (DataType::Int64, value.map(Value::Int64)),
            spec::Literal::UInt8 { value } => (DataType::UInt8, value.map(Value::UInt8)),
            spec::Literal::UInt16 { value } => (DataType::UInt16, value.map(Value::UInt16)),
            spec::Literal::UInt32 { value } => (DataType::UInt32, value.map(Value::UInt32)),
            spec::Literal::UInt64 { value } => (DataType::UInt64, value.map(Value::UInt64)),
            spec::Literal::Float16 { value } => (
                DataType::Float16,
                value.map(|number| Value::Float16Bits(number.to_bits())),
            ),
            spec::Literal::Float32 { value } => (
                DataType::Float32,
                value.map(|number| Value::Float32Bits(number.to_bits())),
            ),
            spec::Literal::Float64 { value } => (
                DataType::Float64,
                value.map(|number| Value::Float64Bits(number.to_bits())),
            ),
            spec::Literal::Decimal128 {
                precision,
                scale,
                value,
            } => (
                DataType::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                },
                value.map(Value::Decimal128),
            ),
            spec::Literal::Decimal256 {
                precision,
                scale,
                value,
            } => (
                DataType::Decimal256 {
                    precision: *precision,
                    scale: *scale,
                },
                value.map(|v| Value::Decimal256(v.to_le_bytes().to_vec())),
            ),
            spec::Literal::Utf8 { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::Utf8, value)
            }
            spec::Literal::LargeUtf8 { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::LargeUtf8, value)
            }
            spec::Literal::Utf8View { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::Utf8View, value)
            }
            spec::Literal::Binary { value } => (DataType::Binary, value.clone().map(Value::Binary)),
            spec::Literal::LargeBinary { value } => {
                (DataType::LargeBinary, value.clone().map(Value::Binary))
            }
            spec::Literal::BinaryView { value } => {
                (DataType::BinaryView, value.clone().map(Value::Binary))
            }
            spec::Literal::FixedSizeBinary { size, value } => (
                DataType::FixedSizeBinary { size: *size },
                value.clone().map(Value::Binary),
            ),
            spec::Literal::Date32 { days } => (DataType::Date32, days.map(Value::Date32)),
            spec::Literal::Date64 { milliseconds } => {
                (DataType::Date64, milliseconds.map(Value::Date64))
            }
            spec::Literal::Time32Second { seconds } => (
                DataType::Time32 {
                    unit: TimeUnit::Second,
                },
                seconds.map(Value::Time32),
            ),
            spec::Literal::Time32Millisecond { milliseconds } => (
                DataType::Time32 {
                    unit: TimeUnit::Millisecond,
                },
                milliseconds.map(Value::Time32),
            ),
            spec::Literal::Time64Microsecond { microseconds } => (
                DataType::Time64 {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Time64),
            ),
            spec::Literal::Time64Nanosecond { nanoseconds } => (
                DataType::Time64 {
                    unit: TimeUnit::Nanosecond,
                },
                nanoseconds.map(Value::Time64),
            ),
            spec::Literal::TimestampSecond {
                seconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Second,
                    zone: self.timestamp_zone(timestamp_type),
                },
                seconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMillisecond {
                milliseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Millisecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                milliseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMicrosecond {
                microseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                microseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampNanosecond {
                nanoseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Nanosecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                nanoseconds.map(Value::Timestamp),
            ),
            spec::Literal::DurationSecond { seconds } => (
                DataType::Duration {
                    unit: TimeUnit::Second,
                },
                seconds.map(Value::Duration),
            ),
            spec::Literal::DurationMillisecond { milliseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Millisecond,
                },
                milliseconds.map(Value::Duration),
            ),
            spec::Literal::DurationMicrosecond { microseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Duration),
            ),
            spec::Literal::DurationNanosecond { nanoseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Nanosecond,
                },
                nanoseconds.map(Value::Duration),
            ),
            spec::Literal::IntervalYearMonth { months, .. } => (
                DataType::Interval {
                    unit: IntervalUnit::YearMonth,
                },
                months.map(Value::IntervalYearMonth),
            ),
            spec::Literal::IntervalDayTimeMicrosecond { microseconds, .. } => (
                DataType::Duration {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Duration),
            ),
            spec::Literal::IntervalDayTime { value } => (
                DataType::Interval {
                    unit: IntervalUnit::DayTime,
                },
                value.as_ref().map(|v| Value::IntervalDayTime {
                    days: v.days,
                    milliseconds: v.milliseconds,
                }),
            ),
            spec::Literal::IntervalMonthDayNano { value } => (
                DataType::Interval {
                    unit: IntervalUnit::MonthDayNanosecond,
                },
                value.as_ref().map(|v| Value::IntervalMonthDayNano {
                    months: v.months,
                    days: v.days,
                    nanoseconds: v.nanoseconds,
                }),
            ),
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "literal {other:?} is not yet supported"
                )));
            }
        };
        let data_type = self.add_data_type(data_type)?;
        let value = value
            .map(|value| {
                self.graph
                    .add_value(value)
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            })
            .transpose()?;
        Ok(TypedValue { data_type, value })
    }

    fn translate_schema(&mut self, schema: &spec::Schema) -> PlanServiceResult<Schema> {
        let fields = schema
            .fields
            .iter()
            .map(|f| self.translate_field(f))
            .collect::<PlanServiceResult<Vec<_>>>()?;
        Ok(Schema {
            fields,
            metadata: Metadata::empty(),
        })
    }

    fn data_type_resolver(&self) -> sail_common_datafusion::data_type::DataTypeResolver {
        let semantic = &self.graph.context().semantic;
        sail_common_datafusion::data_type::DataTypeResolver {
            session_timezone: std::sync::Arc::from(
                sail_common_datafusion::utils::datetime::resolve_spark_timezone(
                    &semantic.session_timezone,
                )
                .as_ref(),
            ),
            default_timestamp_ltz: !semantic.default_timestamp_type_ntz,
            use_large_var_types: false,
        }
    }

    fn translate_field(&mut self, field: &spec::Field) -> PlanServiceResult<Field> {
        let arrow_field = self.data_type_resolver().resolve_field(field)?;
        self.translate_arrow_field(&arrow_field)
    }

    fn translate_arrow_field(&mut self, field: &arrow_schema::Field) -> PlanServiceResult<Field> {
        let name = self.intern(field.name())?;
        let data_type = self.translate_arrow_data_type(field.data_type())?;
        let pairs: Vec<(String, String)> = field
            .metadata()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let metadata = self.translate_metadata_pairs(&pairs)?;
        Ok(Field::new(name, data_type, field.is_nullable()).with_metadata(metadata))
    }

    fn translate_data_type(&mut self, data_type: &spec::DataType) -> PlanServiceResult<DataTypeId> {
        let arrow_dt = self.data_type_resolver().resolve_data_type(data_type)?;
        self.translate_arrow_data_type(&arrow_dt)
    }

    fn translate_arrow_data_type(
        &mut self,
        data_type: &arrow_schema::DataType,
    ) -> PlanServiceResult<DataTypeId> {
        let data_type = match data_type {
            arrow_schema::DataType::Null => DataType::Null,
            arrow_schema::DataType::Boolean => DataType::Boolean,
            arrow_schema::DataType::Int8 => DataType::Int8,
            arrow_schema::DataType::Int16 => DataType::Int16,
            arrow_schema::DataType::Int32 => DataType::Int32,
            arrow_schema::DataType::Int64 => DataType::Int64,
            arrow_schema::DataType::UInt8 => DataType::UInt8,
            arrow_schema::DataType::UInt16 => DataType::UInt16,
            arrow_schema::DataType::UInt32 => DataType::UInt32,
            arrow_schema::DataType::UInt64 => DataType::UInt64,
            arrow_schema::DataType::Float16 => DataType::Float16,
            arrow_schema::DataType::Float32 => DataType::Float32,
            arrow_schema::DataType::Float64 => DataType::Float64,
            arrow_schema::DataType::Decimal128(precision, scale) => DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            arrow_schema::DataType::Decimal256(precision, scale) => DataType::Decimal256 {
                precision: *precision,
                scale: *scale,
            },
            arrow_schema::DataType::Utf8 => DataType::Utf8,
            arrow_schema::DataType::LargeUtf8 => DataType::LargeUtf8,
            arrow_schema::DataType::Utf8View => DataType::Utf8View,
            arrow_schema::DataType::Binary => DataType::Binary,
            arrow_schema::DataType::LargeBinary => DataType::LargeBinary,
            arrow_schema::DataType::BinaryView => DataType::BinaryView,
            arrow_schema::DataType::FixedSizeBinary(size) => {
                DataType::FixedSizeBinary { size: *size }
            }
            arrow_schema::DataType::Date32 => DataType::Date32,
            arrow_schema::DataType::Date64 => DataType::Date64,
            arrow_schema::DataType::Time32(unit) => DataType::Time32 {
                unit: arrow_time_unit_to_core(*unit),
            },
            arrow_schema::DataType::Time64(unit) => DataType::Time64 {
                unit: arrow_time_unit_to_core(*unit),
            },
            arrow_schema::DataType::Timestamp(unit, tz) => DataType::Timestamp {
                unit: arrow_time_unit_to_core(*unit),
                zone: match tz {
                    Some(z) => TimestampZone::Named(self.intern(z)?),
                    None => TimestampZone::None,
                },
            },
            arrow_schema::DataType::Duration(unit) => DataType::Duration {
                unit: arrow_time_unit_to_core(*unit),
            },
            arrow_schema::DataType::Interval(unit) => DataType::Interval {
                unit: match unit {
                    arrow_schema::IntervalUnit::YearMonth => IntervalUnit::YearMonth,
                    arrow_schema::IntervalUnit::DayTime => IntervalUnit::DayTime,
                    arrow_schema::IntervalUnit::MonthDayNano => IntervalUnit::MonthDayNanosecond,
                },
            },
            arrow_schema::DataType::List(item) => DataType::List {
                item: self.translate_arrow_field(item)?,
            },
            arrow_schema::DataType::LargeList(item) => DataType::LargeList {
                item: self.translate_arrow_field(item)?,
            },
            arrow_schema::DataType::FixedSizeList(item, length) => DataType::FixedSizeList {
                item: self.translate_arrow_field(item)?,
                length: *length,
            },
            arrow_schema::DataType::Struct(fields) => {
                let converted_fields = fields
                    .iter()
                    .map(|field| self.translate_arrow_field(field))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                DataType::Struct {
                    fields: converted_fields,
                }
            }
            arrow_schema::DataType::Map(entries, keys_sorted) => {
                let entry_name = self.intern(entries.name())?;
                let arrow_schema::DataType::Struct(kv_fields) = entries.data_type() else {
                    return Err(PlanServiceError::InvalidInput(
                        "invalid Arrow Map entries field".to_string(),
                    ));
                };
                if kv_fields.len() != 2 {
                    return Err(PlanServiceError::InvalidInput(
                        "invalid Arrow Map key/value field count".to_string(),
                    ));
                }
                let key = self.translate_arrow_field(&kv_fields[0])?;
                let value = self.translate_arrow_field(&kv_fields[1])?;
                DataType::Map {
                    entry_name,
                    key,
                    value,
                    keys_sorted: *keys_sorted,
                }
            }
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "data type {other:?} is not yet supported"
                )));
            }
        };
        self.add_data_type(data_type)
    }

    fn intern_object_name(&mut self, name: &spec::ObjectName) -> PlanServiceResult<Vec<SymbolId>> {
        name.parts()
            .iter()
            .map(|part| self.intern(part.as_ref()))
            .collect()
    }

    fn translate_source_options(
        &mut self,
        options: &[(String, String)],
    ) -> PlanServiceResult<Vec<SourceOption>> {
        options
            .iter()
            .map(|(key, value)| {
                Ok(SourceOption {
                    key: self.intern(key)?,
                    value: self.intern(value)?,
                })
            })
            .collect()
    }

    fn timestamp_zone(&self, timestamp_type: &spec::TimestampType) -> TimestampZone {
        match timestamp_type {
            spec::TimestampType::Configured => {
                if self.graph.context().semantic.default_timestamp_type_ntz {
                    TimestampZone::None
                } else {
                    TimestampZone::Local
                }
            }
            spec::TimestampType::WithLocalTimeZone => TimestampZone::Local,
            spec::TimestampType::WithoutTimeZone => TimestampZone::None,
        }
    }

    fn translate_metadata_pairs(
        &mut self,
        pairs: &[(String, String)],
    ) -> PlanServiceResult<Metadata> {
        let entries = pairs
            .iter()
            .map(|(key, value)| {
                Ok(MetadataEntry {
                    key: self.intern(key)?,
                    value: self.intern(value)?,
                })
            })
            .collect::<PlanServiceResult<Vec<_>>>()?;
        Ok(Metadata { entries })
    }
}

fn arrow_time_unit_to_core(unit: arrow_schema::TimeUnit) -> TimeUnit {
    match unit {
        arrow_schema::TimeUnit::Second => TimeUnit::Second,
        arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
        arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
        arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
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

fn command_kind_label(node: &spec::CommandNode) -> &'static str {
    match node {
        spec::CommandNode::CurrentDatabase => "CurrentDatabase",
        spec::CommandNode::SetCurrentDatabase { .. } => "SetCurrentDatabase",
        spec::CommandNode::SetCurrentNamespace { .. } => "SetCurrentNamespace",
        spec::CommandNode::ListDatabases { .. } => "ListDatabases",
        spec::CommandNode::ListCatalogs { .. } => "ListCatalogs",
        spec::CommandNode::ShowTables { .. } => "ShowTables",
        spec::CommandNode::ListTables { .. } => "ListTables",
        spec::CommandNode::ListViews { .. } => "ListViews",
        spec::CommandNode::ListFunctions { .. } => "ListFunctions",
        spec::CommandNode::ListColumns { .. } => "ListColumns",
        spec::CommandNode::GetDatabase { .. } => "GetDatabase",
        spec::CommandNode::GetTable { .. } => "GetTable",
        spec::CommandNode::GetFunction { .. } => "GetFunction",
        spec::CommandNode::DatabaseExists { .. } => "DatabaseExists",
        spec::CommandNode::TableExists { .. } => "TableExists",
        spec::CommandNode::FunctionExists { .. } => "FunctionExists",
        spec::CommandNode::CreateDatabase { .. } => "CreateDatabase",
        spec::CommandNode::DropDatabase { .. } => "DropDatabase",
        spec::CommandNode::CreateTable { .. } => "CreateTable",
        spec::CommandNode::CreateTableAsSelect { .. } => "CreateTableAsSelect",
        spec::CommandNode::DropTable { .. } => "DropTable",
        spec::CommandNode::CreateView { .. } => "CreateView",
        spec::CommandNode::DropView { .. } => "DropView",
        spec::CommandNode::CreateTemporaryView { .. } => "CreateTemporaryView",
        spec::CommandNode::DropTemporaryView { .. } => "DropTemporaryView",
        spec::CommandNode::CurrentCatalog => "CurrentCatalog",
        spec::CommandNode::SetCurrentCatalog { .. } => "SetCurrentCatalog",
        spec::CommandNode::Write(_) => "Write",
        spec::CommandNode::WriteTo(_) => "WriteTo",
        spec::CommandNode::InsertInto { .. } => "InsertInto",
        spec::CommandNode::RegisterFunction(_) => "RegisterFunction",
        spec::CommandNode::RegisterTableFunction(_) => "RegisterTableFunction",
        spec::CommandNode::CacheTable { .. } => "CacheTable",
        spec::CommandNode::UncacheTable { .. } => "UncacheTable",
        spec::CommandNode::ClearCache => "ClearCache",
        spec::CommandNode::IsCached { .. } => "IsCached",
        _ => "CommandAction",
    }
}

fn command_declared_effect(node: &spec::CommandNode) -> CommandEffect {
    match node {
        spec::CommandNode::CurrentCatalog
        | spec::CommandNode::ListCatalogs { .. }
        | spec::CommandNode::CurrentDatabase
        | spec::CommandNode::ListDatabases { .. }
        | spec::CommandNode::DatabaseExists { .. }
        | spec::CommandNode::GetDatabase { .. }
        | spec::CommandNode::ShowTables { .. }
        | spec::CommandNode::ShowTableExtended { .. }
        | spec::CommandNode::ShowFunctions { .. }
        | spec::CommandNode::ListTables { .. }
        | spec::CommandNode::ListViews { .. }
        | spec::CommandNode::ListFunctions { .. }
        | spec::CommandNode::ListColumns { .. }
        | spec::CommandNode::GetTable { .. }
        | spec::CommandNode::GetFunction { .. }
        | spec::CommandNode::TableExists { .. }
        | spec::CommandNode::FunctionExists { .. }
        | spec::CommandNode::IsCached { .. } => CommandEffect::ReadOnly,
        spec::CommandNode::SetCurrentCatalog { .. }
        | spec::CommandNode::SetCurrentDatabase { .. }
        | spec::CommandNode::SetCurrentNamespace { .. }
        | spec::CommandNode::CreateTemporaryView { .. }
        | spec::CommandNode::DropTemporaryView { .. }
        | spec::CommandNode::RegisterFunction(_)
        | spec::CommandNode::RegisterTableFunction(_)
        | spec::CommandNode::CacheTable { .. }
        | spec::CommandNode::UncacheTable { .. }
        | spec::CommandNode::ClearCache => CommandEffect::SessionState,
        spec::CommandNode::Write(_)
        | spec::CommandNode::WriteTo(_)
        | spec::CommandNode::InsertInto { .. }
        | spec::CommandNode::InsertOverwriteDirectory { .. }
        | spec::CommandNode::CreateTableAsSelect { .. } => CommandEffect::DataPublication,
        _ => CommandEffect::CatalogMetadata,
    }
}

fn command_input_queries(node: &spec::CommandNode) -> Vec<&spec::QueryPlan> {
    match node {
        spec::CommandNode::CreateTableAsSelect { query, .. } => vec![query.as_ref()],
        spec::CommandNode::CreateView { definition, .. } => vec![definition.input.as_ref()],
        spec::CommandNode::Write(w) => vec![w.input.as_ref()],
        spec::CommandNode::WriteTo(w) => vec![w.input.as_ref()],
        spec::CommandNode::InsertInto { input, .. } => vec![input.as_ref()],
        spec::CommandNode::InsertOverwriteDirectory { input, .. } => vec![input.as_ref()],
        spec::CommandNode::RemoteCheckpoint { input, .. } => vec![input.as_ref()],
        spec::CommandNode::MergeInto(merge) => match &merge.source {
            spec::MergeSource::Query { input, .. } => vec![input.as_ref()],
            spec::MergeSource::Table { .. } => Vec::new(),
        },
        spec::CommandNode::DescribeQuery { query } => vec![query.as_ref()],
        spec::CommandNode::CacheTable { query: Some(q), .. } => vec![q.as_ref()],
        _ => Vec::new(),
    }
}

fn try_extract_i64_literal(expr: &spec::Expr) -> Option<i64> {
    match expr {
        spec::Expr::Literal(spec::Literal::Int8 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int16 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int32 { value: Some(v) }) => Some(*v as i64),
        spec::Expr::Literal(spec::Literal::Int64 { value: Some(v) }) => Some(*v),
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
