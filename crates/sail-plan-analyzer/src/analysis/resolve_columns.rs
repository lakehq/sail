// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, CallArgument, CastExpression, CastNaming,
    ColumnReference, DataType, DataTypeId, Deferred, Distinct, DmlExprScope, Expression,
    ExpressionId, ExpressionKind, Field, Filter, FunctionCall, Generate, GetStructField, Join,
    JoinCondition, JoinCriteriaSyntax, JoinKeyPair, JoinKind, LambdaId, LateralJoin, Limit,
    Metadata, MonotonicId, Origin, PlanGraph, Project, Relation, RelationExtension, RelationId,
    RelationKind, RelationSchema, Repartition, RepartitionKind, Sample, SchemaPivot, SeededRandom,
    SelectItem, SetOperation, Sort, SortOrderExpr, SparkPartitionId, SymbolId, Tail, TypedValue,
    UnaryOperator, Value, Values, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations, rewrite_relations_without_compact,
    set_mapped_relation_root, split_conjuncts,
};
use sail_plan_macro::rule;

use crate::analysis::dml::{
    CommandExprRewriter, combine_relation_schemas, command_dml_relations, command_primary_input,
    reachable_commands_with_expressions, rewrite_command_expressions,
};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

type ResolvedProjectItem = (SelectItem, Attribute, bool, Option<(SymbolId, AttributeId)>);

type ResolvedProjectItems = (
    RelationId,
    RelationSchema,
    Vec<SelectItem>,
    Vec<Attribute>,
    bool,
);

/// Resolves all column references to visible `AttributeId` bindings and establishes
/// `RelationSchema` for every reachable relation.
#[rule(
    method = run,
    requires(Desugared),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct ResolveColumns;

impl ResolveColumns {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let case_sensitive = graph.context().semantic.case_sensitive;
        bind_lambda_vars_in_graph(&mut graph, case_sensitive);
        let has_subqueries = graph_contains_subqueries(&graph);
        let rel_count = graph.relations().len();
        let placeholder_null_type = graph.add_data_type(DataType::Null)?;
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let float64_type = graph.add_data_type(DataType::Float64)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let cmd_ids = reachable_commands_with_expressions(&graph);
        let mut rewriter = ResolveColumnsRelationRewriter {
            case_sensitive,
            allow_deferred_outer: has_subqueries,
            mapped_rels: vec![None; rel_count],
            placeholder_null_type,
            int64_type,
            int32_type,
            float64_type,
            utf8_type,
        };
        let graph = if !cmd_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            resolve_columns_in_commands(
                &mut graph,
                &rewriter,
                mapped.as_slice(),
                cmd_ids.as_slice(),
            )?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            graph.compact()?
        } else {
            rewrite_relations(graph, &mut rewriter)?
        };
        if has_subqueries {
            verify_no_unresolved_columns(&graph)?;
        }
        Ok(graph)
    }
}

fn resolve_columns_in_commands(
    graph: &mut PlanGraph,
    rewriter: &ResolveColumnsRelationRewriter,
    mapped: &[Option<RelationId>],
    cmd_ids: &[sail_plan_core::graph::CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cmd_ids.len() {
        let cmd_id = cmd_ids[i];
        let (target_schema, source_schema, combined_schema) =
            build_command_column_schemas(graph, mapped, cmd_id)?;
        let mut cmd_rewriter = ResolveColumnsCommandExprRewriter {
            rel_rewriter: rewriter,
            target_schema,
            source_schema,
            combined_schema,
        };
        rewrite_command_expressions(graph, cmd_id, &mut cmd_rewriter)?;
        i += 1;
    }
    Ok(())
}

fn resolve_command_target_schema(
    target: Option<RelationSchema>,
    input: &Option<RelationSchema>,
) -> RelationSchema {
    if let Some(s) = target {
        return s;
    }
    if let Some(s) = input {
        return s.clone();
    }
    RelationSchema::new(Vec::new())
}

fn build_command_column_schemas(
    graph: &PlanGraph,
    mapped: &[Option<RelationId>],
    cmd_id: sail_plan_core::graph::CommandId,
) -> PlanResult<(RelationSchema, Option<RelationSchema>, RelationSchema)> {
    if let Some((orig_target, orig_source)) = command_dml_relations(graph, cmd_id) {
        let mapped_target = require_mapped_relation(mapped, orig_target, Origin::none())?;
        let target_schema = graph
            .require_relation_schema(mapped_target, Origin::none())?
            .clone();
        let source_schema = match orig_source {
            Some(src) => {
                let mapped_src = require_mapped_relation(mapped, src, Origin::none())?;
                Some(
                    graph
                        .require_relation_schema(mapped_src, Origin::none())?
                        .clone(),
                )
            }
            None => None,
        };
        let combined_schema = match &source_schema {
            Some(src) => combine_relation_schemas(&target_schema, src),
            None => target_schema.clone(),
        };
        return Ok((target_schema, source_schema, combined_schema));
    }
    let input_schema = match command_primary_input(graph, cmd_id) {
        Some(inp) => {
            let mapped_inp = require_mapped_relation(mapped, inp, Origin::none())?;
            Some(
                graph
                    .require_relation_schema(mapped_inp, Origin::none())?
                    .clone(),
            )
        }
        None => None,
    };
    let target_schema = resolve_command_target_schema(
        graph.command_expression_target_schema(cmd_id),
        &input_schema,
    );
    let combined_schema = match &input_schema {
        Some(src) => combine_relation_schemas(&target_schema, src),
        None => target_schema.clone(),
    };
    Ok((target_schema, input_schema, combined_schema))
}

struct ResolveColumnsCommandExprRewriter<'a> {
    rel_rewriter: &'a ResolveColumnsRelationRewriter,
    target_schema: RelationSchema,
    source_schema: Option<RelationSchema>,
    combined_schema: RelationSchema,
}

fn is_unshadowed_dml_default_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    active_schema: &RelationSchema,
    case_sensitive: bool,
) -> Option<Origin> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if !u.qualifier.is_empty()
        || u.plan_id.is_some()
        || u.is_metadata_column
        || u.resolved_index.is_some()
    {
        return None;
    }
    let name_str = graph.symbols().get(u.name)?;
    if !name_str.eq_ignore_ascii_case("DEFAULT") {
        return None;
    }
    let mut shadowed = false;
    let mut i = 0usize;
    while i < active_schema.attributes.len() {
        let attr_name = active_schema.attributes[i].field.name;
        if graph.symbols().matches(attr_name, u.name, case_sensitive) {
            shadowed = true;
        }
        i += 1;
    }
    if shadowed { None } else { Some(expr.origin) }
}

impl ResolveColumnsCommandExprRewriter<'_> {
    fn resolve_with_schema(
        &self,
        graph: &mut PlanGraph,
        expr: ExpressionId,
        active_schema: &RelationSchema,
        allow_default: bool,
    ) -> PlanResult<ExpressionId> {
        if allow_default
            && let Some(origin) = is_unshadowed_dml_default_expr(
                graph,
                expr,
                active_schema,
                self.rel_rewriter.case_sensitive,
            )
        {
            return graph
                .add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin));
        }
        let resolved = self.rel_rewriter.resolve_expression_with_dml_options(
            graph,
            expr,
            active_schema,
            None,
            true,
            allow_default,
        )?;
        if self.rel_rewriter.allow_deferred_outer {
            bind_outer_refs_in_expression_subqueries(
                graph,
                resolved,
                active_schema,
                self.rel_rewriter.case_sensitive,
                self.rel_rewriter.placeholder_null_type,
            )?;
        }
        Ok(resolved)
    }

    fn rewrite_for_scope(
        &self,
        graph: &mut PlanGraph,
        expr: ExpressionId,
        scope: sail_plan_core::graph::CommandExprScope,
        allow_default: bool,
    ) -> PlanResult<ExpressionId> {
        match scope {
            sail_plan_core::graph::CommandExprScope::Scalar => {
                let empty_schema = RelationSchema::new(Vec::new());
                self.resolve_with_schema(graph, expr, &empty_schema, false)
            }
            sail_plan_core::graph::CommandExprScope::TargetTable => {
                self.resolve_with_schema(graph, expr, &self.target_schema, false)
            }
            sail_plan_core::graph::CommandExprScope::TargetAndInput { .. } => {
                self.resolve_with_schema(graph, expr, &self.combined_schema, false)
            }
            sail_plan_core::graph::CommandExprScope::Dml(dml_scope) => match dml_scope {
                DmlExprScope::Target => {
                    self.resolve_with_schema(graph, expr, &self.target_schema, allow_default)
                }
                DmlExprScope::Source => {
                    if let Some(src) = &self.source_schema {
                        return self.resolve_with_schema(graph, expr, src, allow_default);
                    }
                    self.resolve_with_schema(graph, expr, &self.target_schema, allow_default)
                }
                DmlExprScope::TargetAndSource => {
                    self.resolve_with_schema(graph, expr, &self.combined_schema, allow_default)
                }
            },
        }
    }
}

impl CommandExprRewriter for ResolveColumnsCommandExprRewriter<'_> {
    fn rewrite_expr(
        &mut self,
        graph: &mut PlanGraph,
        _command_id: sail_plan_core::graph::CommandId,
        expr: ExpressionId,
        scope: sail_plan_core::graph::CommandExprScope,
        allow_default: bool,
    ) -> PlanResult<ExpressionId> {
        self.rewrite_for_scope(graph, expr, scope, allow_default)
    }
}

fn bind_lambda_vars_in_graph(graph: &mut PlanGraph, case_sensitive: bool) {
    if !graph_has_lambda(graph) {
        return;
    }
    let roots = collect_all_root_expressions(graph);
    let mut scope: Vec<(SymbolId, LambdaId)> = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    let mut stack: Vec<(ExpressionId, usize, bool)> = Vec::new();
    let mut i = 0;
    while i < roots.len() {
        stack.push((roots[i], 0, false));
        i += 1;
    }
    while let Some((expr_id, restore_len, is_exit)) = stack.pop() {
        let idx = expr_id.0 as usize;
        if is_exit {
            if idx < active.len() {
                active[idx] = false;
            }
            while scope.len() > restore_len {
                scope.pop();
            }
        } else if idx < active.len() && !active[idx] {
            active[idx] = true;
            let saved = scope.len();
            stack.push((expr_id, saved, true));
            step_bind_lambda_expr(graph, expr_id, case_sensitive, &mut scope, &mut stack);
        }
    }
}

fn graph_has_lambda(graph: &PlanGraph) -> bool {
    let mut has_lambda = false;
    let expressions = graph.expressions();
    let mut e = 0;
    while e < expressions.len() {
        if matches!(expressions[e].kind, ExpressionKind::Lambda(_)) {
            has_lambda = true;
        }
        e += 1;
    }
    has_lambda
}

fn collect_all_root_expressions(graph: &PlanGraph) -> Vec<ExpressionId> {
    let mut roots = Vec::new();
    let reachable_commands = graph.reachable_commands();
    for (i, command) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len() && reachable_commands[i] {
            crate::analysis::dml::push_analyzed_command_expressions(command, &mut roots);
        }
    }
    let relations = graph.relations();
    let mut r = 0;
    while r < relations.len() {
        relations[r].kind.push_root_expressions(&mut roots);
        r += 1;
    }
    roots
}

enum LambdaBindAction {
    RewriteVar(SymbolId, LambdaId),
    RewriteStructPath(SymbolId, LambdaId, Vec<SymbolId>, Origin),
    EnterLambda(Vec<(SymbolId, LambdaId)>, ExpressionId),
    VisitChildren(Vec<ExpressionId>),
}

fn slice_last_symbol(syms: &[SymbolId]) -> Option<SymbolId> {
    if syms.is_empty() {
        None
    } else {
        Some(syms[syms.len() - 1])
    }
}

fn push_lambda_param(
    params: &mut Vec<(SymbolId, LambdaId)>,
    param_sym: Option<SymbolId>,
    param_id: LambdaId,
) {
    if let Some(sym) = param_sym {
        params.push((sym, param_id));
    }
}

fn classify_lambda_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    scope: &[(SymbolId, LambdaId)],
    case_sensitive: bool,
) -> LambdaBindAction {
    let Some(expr) = graph.expression(expr_id) else {
        return LambdaBindAction::VisitChildren(Vec::new());
    };
    let expr_origin = expr.origin;
    match &expr.kind {
        ExpressionKind::Lambda(lambda) => {
            let mut params = Vec::new();
            let mut p = 0;
            while p < lambda.parameters.len() {
                let param_sym = slice_last_symbol(lambda.parameters[p].name.as_slice());
                let param_id = lambda.parameters[p].id;
                push_lambda_param(&mut params, param_sym, param_id);
                p += 1;
            }
            LambdaBindAction::EnterLambda(params, lambda.body)
        }
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            if scope.is_empty() {
                LambdaBindAction::VisitChildren(Vec::new())
            } else if u.qualifier.is_empty() {
                match find_lambda_param(graph, scope, u.name, case_sensitive) {
                    Some(lid) => LambdaBindAction::RewriteVar(u.name, lid),
                    None => LambdaBindAction::VisitChildren(Vec::new()),
                }
            } else {
                match u.qualifier.first() {
                    Some(&head) => match find_lambda_param(graph, scope, head, case_sensitive) {
                        Some(lid) => {
                            let mut fields = Vec::with_capacity(u.qualifier.len());
                            let mut q = 1;
                            while q < u.qualifier.len() {
                                fields.push(u.qualifier[q]);
                                q += 1;
                            }
                            fields.push(u.name);
                            LambdaBindAction::RewriteStructPath(head, lid, fields, expr_origin)
                        }
                        None => LambdaBindAction::VisitChildren(Vec::new()),
                    },
                    None => LambdaBindAction::VisitChildren(Vec::new()),
                }
            }
        }
        ExpressionKind::LambdaVariable { name, id: None } => {
            if scope.is_empty() {
                LambdaBindAction::VisitChildren(Vec::new())
            } else {
                match name.last() {
                    Some(&sym) => match find_lambda_param(graph, scope, sym, case_sensitive) {
                        Some(lid) => LambdaBindAction::RewriteVar(sym, lid),
                        None => LambdaBindAction::VisitChildren(Vec::new()),
                    },
                    None => LambdaBindAction::VisitChildren(Vec::new()),
                }
            }
        }
        _ => {
            let mut children = Vec::new();
            expr.push_children(&mut children);
            LambdaBindAction::VisitChildren(children)
        }
    }
}

fn step_bind_lambda_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    case_sensitive: bool,
    scope: &mut Vec<(SymbolId, LambdaId)>,
    stack: &mut Vec<(ExpressionId, usize, bool)>,
) {
    match classify_lambda_expr(graph, expr_id, scope.as_slice(), case_sensitive) {
        LambdaBindAction::RewriteVar(sym, lid) => {
            if let Some(slot) = graph.expression_mut(expr_id) {
                slot.kind = ExpressionKind::LambdaVariable {
                    name: vec![sym],
                    id: Some(lid),
                };
            }
        }
        LambdaBindAction::RewriteStructPath(head, lid, fields, _expr_origin) => {
            rewrite_lambda_struct_path(graph, expr_id, head, lid, fields.as_slice());
        }
        LambdaBindAction::EnterLambda(params, body) => {
            let saved = scope.len();
            let mut p = 0;
            while p < params.len() {
                scope.push(params[p]);
                p += 1;
            }
            stack.push((body, saved, false));
        }
        LambdaBindAction::VisitChildren(children) => {
            let cur_len = scope.len();
            let mut c = 0;
            while c < children.len() {
                stack.push((children[c], cur_len, false));
                c += 1;
            }
        }
    }
}

fn rewrite_lambda_struct_path(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    head: SymbolId,
    lid: LambdaId,
    fields: &[SymbolId],
) {
    let mut full_path = Vec::with_capacity(fields.len() + 1);
    full_path.push(head);
    let mut f = 0;
    while f < fields.len() {
        full_path.push(fields[f]);
        f += 1;
    }
    if let Some(slot) = graph.expression_mut(expr_id) {
        slot.kind = ExpressionKind::LambdaVariable {
            name: full_path,
            id: Some(lid),
        };
    }
}

fn find_lambda_param(
    graph: &PlanGraph,
    scope: &[(SymbolId, LambdaId)],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<LambdaId> {
    let mut i = scope.len();
    let mut found = None;
    while i > 0 && found.is_none() {
        i -= 1;
        let (param_sym, param_id) = scope[i];
        if graph.symbols().matches(param_sym, name, case_sensitive) {
            found = Some(param_id);
        }
    }
    found
}

struct ResolveColumnsRelationRewriter {
    case_sensitive: bool,
    allow_deferred_outer: bool,
    mapped_rels: Vec<Option<RelationId>>,
    placeholder_null_type: DataTypeId,
    int64_type: DataTypeId,
    int32_type: DataTypeId,
    float64_type: DataTypeId,
    utf8_type: DataTypeId,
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
        if idx < self.mapped_rels.len() {
            self.mapped_rels[idx] = Some(rewritten);
        }
        Ok(rewritten)
    }
}

impl ResolveColumnsRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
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
            RelationKind::Aggregate(agg) => self.resolve_aggregate(graph, agg, mapped, origin),
            RelationKind::Window(window) => {
                self.resolve_window_relation(graph, window, mapped, origin)
            }
            RelationKind::Sort(sort) => self.resolve_sort(graph, sort, mapped, origin),
            RelationKind::Limit(limit) => self.resolve_limit(graph, limit, mapped, origin),
            RelationKind::Distinct(distinct) => {
                self.resolve_distinct(graph, distinct, mapped, origin)
            }
            RelationKind::SetOperation(op) => self.resolve_set_op(graph, op, mapped, origin),
            RelationKind::Generate(gen_node) => {
                self.resolve_generate(graph, gen_node, mapped, origin)
            }
            RelationKind::Repartition(rep) => self.resolve_repartition(graph, rep, mapped, origin),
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
            RelationKind::Extension(ext) => {
                self.resolve_extension(graph, ext, relation.schema, mapped, origin)
            }
            _ => Err(PlanError::ConstraintViolation { origin }),
        }
    }

    fn resolve_scan(
        &self,
        graph: &mut PlanGraph,
        id: RelationId,
        scan: sail_plan_core::graph::Scan,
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
        let id_sym = graph.intern_symbol("id")?;
        let attr_id = graph.allocate_attribute_id()?;
        let schema = RelationSchema::new(vec![Attribute {
            id: attr_id,
            field: Field::new(id_sym, self.int64_type, false),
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
        let col_count = if resolved_rows.is_empty() {
            0
        } else {
            resolved_rows[0].len()
        };
        let attributes = self.allocate_placeholder_columns(graph, col_count, "col", 1)?;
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
            bind_outer_refs_in_expression_subqueries(
                graph,
                predicate,
                &child_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Filter(Filter {
                input: mapped_input,
                predicate,
            }),
            schema: Deferred::Ready(child_schema),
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
            bind_outer_refs_in_project_items(
                graph,
                items.as_slice(),
                &final_input_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
        }
        let metadata = if all_passthrough {
            child_schema.metadata
        } else {
            Metadata::empty()
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: final_input,
                items,
            }),
            schema: Deferred::Ready(RelationSchema {
                attributes,
                metadata,
            }),
            origin,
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
            bind_outer_refs_in_relation_tree(
                graph,
                right,
                &left_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
        }
        let right_schema = graph.require_relation_schema(right, origin)?.clone();
        let combined_schema = concat_relation_schemas(&left_schema, &right_schema);
        let condition = match join.condition {
            Some(c) => Some(self.resolve_expression(graph, c, &combined_schema, None)?),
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
            bind_outer_refs_in_window_items(
                graph,
                items.as_slice(),
                &child_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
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
            bind_outer_refs_in_sort_orders(
                graph,
                order.as_slice(),
                &child_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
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
        let on_exprs = match distinct.on_exprs {
            Some(exprs) => Some(self.resolve_expr_list(graph, exprs.as_slice(), &child_schema)?),
            None => None,
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Distinct(Distinct {
                input: mapped_input,
                on_exprs,
            }),
            schema: Deferred::Ready(child_schema),
            origin,
        })
    }

    fn resolve_generate(
        &self,
        graph: &mut PlanGraph,
        gen_node: Generate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, gen_node.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let generator = self.resolve_expression(graph, gen_node.generator, &child_schema, None)?;
        let mut attributes = child_schema.attributes.clone();
        for &col_name in &gen_node.column_names {
            let attr_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attr_id,
                field: Field::new(col_name, self.placeholder_null_type, true),
            });
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Generate(Generate {
                input: mapped_input,
                generator,
                outer: gen_node.outer,
                qualifier: gen_node.qualifier,
                column_names: gen_node.column_names,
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
        rep: Repartition,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, rep.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let kind = match rep.kind {
            RepartitionKind::RoundRobin => RepartitionKind::RoundRobin,
            RepartitionKind::Coalesce => RepartitionKind::Coalesce,
            RepartitionKind::Hash(exprs) => RepartitionKind::Hash(self.resolve_expr_list(
                graph,
                exprs.as_slice(),
                &child_schema,
            )?),
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Repartition(Repartition {
                input: mapped_input,
                kind,
                num_partitions: rep.num_partitions,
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
        let attr_id = graph.allocate_attribute_id()?;
        schema.attributes.push(Attribute {
            id: attr_id,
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
        let attr_id = graph.allocate_attribute_id()?;
        schema.attributes.push(Attribute {
            id: attr_id,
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

    fn resolve_seeded_random(
        &self,
        graph: &mut PlanGraph,
        node: SeededRandom,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, node.input, origin)?;
        let mut schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let attr_id = graph.allocate_attribute_id()?;
        schema.attributes.push(Attribute {
            id: attr_id,
            field: Field::new(node.column_name, self.float64_type, false),
        });
        graph.add_relation_detached(Relation {
            kind: RelationKind::SeededRandom(SeededRandom {
                input: mapped_input,
                column_name: node.column_name,
                seed: node.seed,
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
            let attr_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attr_id,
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
        ext: RelationExtension,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let inputs = remap_relation_ids(mapped, ext.inputs.as_slice(), origin)?;
        let schema = match schema {
            Deferred::Ready(s) => s,
            Deferred::Pending(_) => RelationSchema::new(Vec::new()),
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::Extension(RelationExtension {
                site: ext.site,
                kind: ext.kind,
                payload_id: ext.payload_id,
                inputs,
                effect: ext.effect,
            }),
            schema: Deferred::Ready(schema),
            origin,
        })
    }
}

impl ResolveColumnsRelationRewriter {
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
            Deferred::Pending(JoinCriteriaSyntax::On(expr)) => {
                let resolved_expr = self.resolve_expression(graph, expr, &combined_schema, None)?;
                if self.allow_deferred_outer {
                    bind_outer_refs_in_expression_subqueries(
                        graph,
                        resolved_expr,
                        &combined_schema,
                        self.case_sensitive,
                        self.placeholder_null_type,
                    )?;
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
            Deferred::Pending(JoinCriteriaSyntax::Using(names)) => self.resolve_using_join(
                graph,
                left,
                right,
                join.kind,
                names.as_slice(),
                &left_schema,
                &right_schema,
                join.join_data_type,
                join.strategy,
                origin,
            ),
            Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                let names = find_natural_join_columns(
                    graph,
                    &left_schema,
                    &right_schema,
                    self.case_sensitive,
                );
                self.resolve_using_join(
                    graph,
                    left,
                    right,
                    join.kind,
                    names.as_slice(),
                    &left_schema,
                    &right_schema,
                    join.join_data_type,
                    join.strategy,
                    origin,
                )
            }
            Deferred::Ready(cond) => {
                let equi_keys = self.resolve_join_keys(
                    graph,
                    cond.equi_keys.as_slice(),
                    &left_schema,
                    &right_schema,
                )?;
                let filter = match cond.filter {
                    Some(f) => Some(self.resolve_expression(graph, f, &combined_schema, None)?),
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
                            null_aware: cond.null_aware,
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

    #[expect(clippy::too_many_arguments)]
    fn resolve_using_join(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        right: RelationId,
        kind: JoinKind,
        using_names: &[SymbolId],
        left_schema: &RelationSchema,
        right_schema: &RelationSchema,
        join_data_type: Option<sail_plan_core::graph::JoinDataType>,
        strategy: Deferred<sail_plan_core::graph::JoinStrategy>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let (equi_keys, left_key_ids, right_key_ids) = build_using_join_keys(
            graph,
            using_names,
            left_schema,
            right_schema,
            self.case_sensitive,
            origin,
        )?;
        let join_schema = build_join_output_schema(kind, left_schema, right_schema);
        let join_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Join(Join {
                left,
                right,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type,
                strategy,
            }),
            schema: Deferred::Ready(join_schema.clone()),
            origin,
        })?;
        if matches!(
            kind,
            JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::RightSemi
                | JoinKind::RightAnti
                | JoinKind::LeftMark
                | JoinKind::RightMark
        ) {
            return Ok(join_id);
        }
        let coalesce_sym = graph.intern_symbol("coalesce")?;
        let (mut proj_items, mut proj_attrs) = build_using_key_projections(
            graph,
            kind,
            coalesce_sym,
            using_names,
            left_key_ids.as_slice(),
            right_key_ids.as_slice(),
            right_schema,
            &join_schema,
            origin,
        )?;
        append_non_key_join_projections(
            graph,
            join_schema.attributes.as_slice(),
            left_key_ids.as_slice(),
            right_key_ids.as_slice(),
            origin,
            &mut proj_items,
            &mut proj_attrs,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: join_id,
                items: proj_items,
            }),
            schema: Deferred::Ready(RelationSchema::new(proj_attrs)),
            origin,
        })
    }

    fn resolve_aggregate(
        &self,
        graph: &mut PlanGraph,
        agg: Aggregate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let resolved_aggs =
            self.resolve_expr_list(graph, agg.aggregates.as_slice(), &child_schema)?;
        let resolved_grouping = self.resolve_grouping_exprs(
            graph,
            agg.grouping.as_slice(),
            resolved_aggs.as_slice(),
            &child_schema,
            origin,
        )?;
        if self.allow_deferred_outer {
            bind_outer_refs_in_expr_list(
                graph,
                resolved_grouping.as_slice(),
                &child_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
            bind_outer_refs_in_expr_list(
                graph,
                resolved_aggs.as_slice(),
                &child_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
        }
        let mut attributes = Vec::new();
        if agg.with_grouping_expressions {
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
            resolved_aggs.as_slice(),
            agg.aggregate_aliases.as_slice(),
            &child_schema,
            base,
            &mut attributes,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: mapped_input,
                grouping: resolved_grouping,
                aggregates: resolved_aggs,
                aggregate_aliases: agg.aggregate_aliases,
                having: None,
                with_grouping_expressions: agg.with_grouping_expressions,
                mode: agg.mode,
                slot_mapping: None,
            }),
            schema: Deferred::Ready(RelationSchema::new(attributes)),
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
            let (expr, from_grouping_set) = flat_grouping[i];
            let mut attr = self.make_output_attribute(graph, expr, child_schema, i, None)?;
            if from_grouping_set {
                attr.field.nullable = true;
            }
            attributes.push(attr);
            i += 1;
        }
        Ok(())
    }

    fn append_aggregate_output_attributes(
        &self,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
        aliases: &[Option<SymbolId>],
        child_schema: &RelationSchema,
        base_position: usize,
        attributes: &mut Vec<Attribute>,
    ) -> PlanResult<()> {
        for (i, &expr) in exprs.iter().enumerate() {
            let alias = if i < aliases.len() { aliases[i] } else { None };
            let attr =
                self.make_output_attribute(graph, expr, child_schema, base_position + i, alias)?;
            attributes.push(attr);
        }
        Ok(())
    }

    fn resolve_grouping_exprs(
        &self,
        graph: &mut PlanGraph,
        grouping: &[ExpressionId],
        resolved_aggs: &[ExpressionId],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        let group_by_ordinal = graph.context().semantic.group_by_ordinal;
        let mut out = Vec::with_capacity(grouping.len());
        for &g in grouping {
            if group_by_ordinal && let Some(ord) = extract_positive_ordinal(graph, g) {
                let idx = ord - 1;
                if idx < resolved_aggs.len() {
                    out.push(resolved_aggs[idx]);
                    continue;
                }
            }
            out.push(self.resolve_expression(graph, g, child_schema, None)?);
        }
        let _ = origin;
        Ok(out)
    }

    fn resolve_set_op(
        &self,
        graph: &mut PlanGraph,
        op: SetOperation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, op.left, origin)?;
        let right = require_mapped_relation(mapped, op.right, origin)?;
        let left_schema = graph.require_relation_schema(left, origin)?.clone();
        let right_schema = graph.require_relation_schema(right, origin)?.clone();

        if !op.by_name {
            if left_schema.attributes.len() != right_schema.attributes.len() {
                return Err(PlanError::InvalidProjection { origin });
            }
            let out_attrs =
                allocate_fresh_attributes_like(graph, left_schema.attributes.as_slice())?;
            return graph.add_relation_detached(Relation {
                kind: RelationKind::SetOperation(SetOperation {
                    left,
                    right,
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: false,
                    allow_missing_columns: false,
                }),
                schema: Deferred::Ready(RelationSchema::new(out_attrs)),
                origin,
            });
        }

        // `UNION BY NAME` (with optional `ALLOW MISSING COLUMNS`): align both sides via `Project`.
        let target_names = collect_set_op_target_names(
            graph,
            &left_schema,
            &right_schema,
            op.allow_missing_columns,
            self.case_sensitive,
            origin,
        )?;

        let aligned_left = self.align_set_op_side(
            graph,
            left,
            &left_schema,
            target_names.as_slice(),
            op.allow_missing_columns,
            origin,
        )?;
        let aligned_right = self.align_set_op_side(
            graph,
            right,
            &right_schema,
            target_names.as_slice(),
            op.allow_missing_columns,
            origin,
        )?;
        let aligned_left_schema = graph.require_relation_schema(aligned_left, origin)?.clone();
        let out_attrs =
            allocate_fresh_attributes_like(graph, aligned_left_schema.attributes.as_slice())?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::SetOperation(SetOperation {
                left: aligned_left,
                right: aligned_right,
                kind: op.kind,
                is_all: op.is_all,
                by_name: false,
                allow_missing_columns: false,
            }),
            schema: Deferred::Ready(RelationSchema::new(out_attrs)),
            origin,
        })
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
        let mut attrs = Vec::with_capacity(target_names.len());
        for &name in target_names {
            match find_column_optional(graph, schema, name, self.case_sensitive, origin)? {
                Some(attr_id) => {
                    let attr = schema
                        .find_attribute(attr_id)
                        .cloned()
                        .ok_or(PlanError::UnresolvedColumn { origin })?;
                    let expr = graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                        origin,
                    ))?;
                    let out_id = graph.allocate_attribute_id()?;
                    items.push(SelectItem::Expression {
                        expression: expr,
                        alias: Some(name),
                        metadata: None,
                    });
                    attrs.push(Attribute {
                        id: out_id,
                        field: Field {
                            name,
                            data_type: attr.field.data_type,
                            nullable: attr.field.nullable,
                            metadata: attr.field.metadata,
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
                    attrs.push(Attribute {
                        id: out_id,
                        field: Field::new(name, self.placeholder_null_type, true),
                    });
                }
                None => return Err(PlanError::UnresolvedColumn { origin }),
            }
        }
        graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project { input, items }),
            schema: Deferred::Ready(RelationSchema::new(attrs)),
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
            let expr = self.resolve_expression(graph, item.expression, child_schema, None)?;
            let attr_id = graph.allocate_attribute_id()?;
            attributes.push(Attribute {
                id: attr_id,
                field: Field::new(item.alias, self.placeholder_null_type, true),
            });
            resolved.push(WindowItem {
                expression: expr,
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
        orders: &[SortOrderExpr],
        child_schema: &RelationSchema,
        origin: Origin,
    ) -> PlanResult<Vec<SortOrderExpr>> {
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
            for attr in &child_schema.attributes {
                let expr = graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
                    origin,
                ))?;
                expanded.push(SortOrderExpr {
                    expression: expr,
                    ascending: orders[0].ascending,
                    nulls_first: orders[0].nulls_first,
                    explicit_direction: orders[0].explicit_direction,
                    explicit_nulls: orders[0].explicit_nulls,
                });
            }
            return Ok(expanded);
        }
        let mut resolved = Vec::with_capacity(orders.len());
        for order in orders {
            let expr = if let Some(ord) = extract_positive_ordinal(graph, order.expression) {
                let idx = ord - 1;
                let Some(attr) = child_schema.attributes.get(idx) else {
                    return Err(PlanError::UnresolvedColumn { origin });
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
                    origin,
                ))?
            } else {
                self.resolve_expression(graph, order.expression, child_schema, None)?
            };
            resolved.push(SortOrderExpr {
                expression: expr,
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
        let mut committed_laterals: Vec<(SymbolId, AttributeId)> = Vec::new();
        let mut pending_items: Vec<(usize, SelectItem, Attribute)> = Vec::new();
        let mut pending_laterals: Vec<(SymbolId, AttributeId)> = Vec::new();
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
                let (flushed_rel, flushed_schema) = self.flush_lateral_project_layer(
                    graph,
                    current_input,
                    &current_schema,
                    pending_items.as_slice(),
                    &mut resolved_items,
                    origin,
                )?;
                current_input = flushed_rel;
                current_schema = flushed_schema;
                for &entry in &pending_laterals {
                    committed_laterals.push(entry);
                }
                pending_laterals.clear();
                pending_items.clear();
                all_passthrough = false;
            }
            let (resolved_item, attribute, passthrough, lateral_entry) = self
                .resolve_project_item(
                    graph,
                    item,
                    child_schema,
                    &current_schema,
                    committed_laterals.as_slice(),
                    i,
                    origin,
                    &mut used_ids,
                )?;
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
        let mut layer_attrs =
            Vec::with_capacity(current_schema.attributes.len() + pending_items.len());
        append_layer_passthrough_attrs(
            graph,
            current_schema.attributes.as_slice(),
            &mut layer_items,
            &mut layer_attrs,
            origin,
        )?;
        append_layer_pending_items(
            graph,
            pending_items,
            &mut layer_items,
            &mut layer_attrs,
            resolved_items,
            origin,
        )?;
        if self.allow_deferred_outer {
            bind_outer_refs_in_project_items(
                graph,
                layer_items.as_slice(),
                current_schema,
                self.case_sensitive,
                self.placeholder_null_type,
            )?;
        }
        let layer_schema = RelationSchema::new(layer_attrs);
        let rel_id = graph.add_relation_detached(Relation {
            kind: RelationKind::Project(Project {
                input: current_input,
                items: layer_items,
            }),
            schema: Deferred::Ready(layer_schema.clone()),
            origin,
        })?;
        Ok((rel_id, layer_schema))
    }

    #[expect(clippy::too_many_arguments)]
    fn resolve_project_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        child_schema: &RelationSchema,
        current_schema: &RelationSchema,
        lateral_aliases: &[(SymbolId, AttributeId)],
        position: usize,
        origin: Origin,
        used_ids: &mut Vec<AttributeId>,
    ) -> PlanResult<ResolvedProjectItem> {
        let SelectItem::Expression {
            expression,
            alias,
            metadata,
        } = item
        else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let dotted_unresolved_leaf = if alias.is_none() {
            extract_qualified_unresolved_leaf(graph, *expression)
        } else {
            None
        };
        let expression =
            self.resolve_expression(graph, *expression, child_schema, Some(lateral_aliases))?;
        let resolved_attribute = resolved_column_attribute(graph, expression, current_schema);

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
                        derive_spark_expression_name(graph, expression, current_schema, position)?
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
        if let Some(input_attr) = resolved_column_attribute(graph, expression, child_schema) {
            let id = graph.allocate_attribute_id()?;
            return Ok(Attribute {
                id,
                field: Field {
                    name: alias.unwrap_or(input_attr.field.name),
                    data_type: input_attr.field.data_type,
                    nullable: input_attr.field.nullable,
                    metadata: input_attr.field.metadata,
                },
            });
        }
        let id = graph.allocate_attribute_id()?;
        let name = match alias {
            Some(a) => a,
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
        let mut attrs = Vec::with_capacity(count);
        for i in 0..count {
            let mut name = alloc::string::String::from(prefix);
            push_decimal(&mut name, start_index + i);
            let sym = graph.intern_symbol_owned(name)?;
            let id = graph.allocate_attribute_id()?;
            attrs.push(Attribute {
                id,
                field: Field::new(sym, self.placeholder_null_type, true),
            });
        }
        Ok(attrs)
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
        exprs: &[ExpressionId],
        schema: &RelationSchema,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        for &e in exprs {
            out.push(self.resolve_expression(graph, e, schema, None)?);
        }
        Ok(out)
    }

    fn resolve_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
        lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    ) -> PlanResult<ExpressionId> {
        self.resolve_expression_with_dml_options(
            graph,
            root,
            input_schema,
            lateral_aliases,
            false,
            false,
        )
    }

    fn resolve_expression_with_dml_options(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
        lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
        strict_qualifiers: bool,
        allow_dml_default: bool,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = ResolveColumnsExpressionRewriter {
            input_schema,
            lateral_aliases,
            mapped_rels: self.mapped_rels.as_slice(),
            case_sensitive: self.case_sensitive,
            allow_deferred_outer: self.allow_deferred_outer,
            strict_qualifiers,
            allow_dml_default,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }
}

struct ResolveColumnsExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    lateral_aliases: Option<&'a [(SymbolId, AttributeId)]>,
    mapped_rels: &'a [Option<RelationId>],
    case_sensitive: bool,
    allow_deferred_outer: bool,
    strict_qualifiers: bool,
    allow_dml_default: bool,
}

fn resolve_unqualified_column(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    case_sensitive: bool,
    allow_deferred_outer: bool,
    allow_dml_default: bool,
    unresolved: sail_plan_core::graph::UnresolvedColumn,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if let Some(attr_id) =
        find_visible_column_optional(graph, input_schema, unresolved.name, case_sensitive, origin)?
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
            origin,
        ));
    }
    if let Some(laterals) = lateral_aliases
        && let Some(alias_attr_id) =
            find_lateral_alias(graph, laterals, unresolved.name, case_sensitive)
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(alias_attr_id)),
            origin,
        ));
    }
    if let Some(attr_id) =
        find_column_optional(graph, input_schema, unresolved.name, case_sensitive, origin)?
    {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
            origin,
        ));
    }
    if let Some(func_expr) = try_resolve_literal_function(graph, unresolved.name, origin)? {
        return Ok(func_expr);
    }
    if allow_dml_default
        && unresolved.qualifier.is_empty()
        && unresolved.plan_id.is_none()
        && !unresolved.is_metadata_column
        && graph
            .symbols()
            .get(unresolved.name)
            .is_some_and(|s| s.eq_ignore_ascii_case("DEFAULT"))
    {
        return graph.add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin));
    }
    if allow_deferred_outer {
        return graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
            origin,
        ));
    }
    Err(PlanError::UnresolvedColumn { origin })
}

fn try_resolve_qualified_lateral(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    lateral_aliases: Option<&[(SymbolId, AttributeId)]>,
    case_sensitive: bool,
    qualifier: &[SymbolId],
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some(laterals) = lateral_aliases else {
        return Ok(None);
    };
    if qualifier.is_empty() {
        return Ok(None);
    }
    let root_sym = qualifier[0];
    if schema_has_visible_name(graph, input_schema, root_sym, case_sensitive) {
        return Ok(None);
    }
    let Some(alias_attr_id) = find_lateral_alias(graph, laterals, root_sym, case_sensitive) else {
        return Ok(None);
    };
    let root_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(alias_attr_id)),
        origin,
    ))?;
    let path = build_qualified_extract_path(qualifier, name);
    let extracted = build_extract_value_chain(graph, root_expr, path.as_slice(), origin)?;
    Ok(Some(extracted))
}

fn build_qualified_extract_path(qualifier: &[SymbolId], name: SymbolId) -> Vec<SymbolId> {
    let mut path = Vec::with_capacity(qualifier.len());
    let mut qi = 1usize;
    while qi < qualifier.len() {
        path.push(qualifier[qi]);
        qi += 1;
    }
    path.push(name);
    path
}

impl ExpressionRewriter for ResolveColumnsExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    // 0. Honor exact positional disambiguation resolved during desugaring.
                    if let Some(idx) = unresolved.resolved_index
                        && idx < self.input_schema.attributes.len()
                    {
                        let attr_id = self.input_schema.attributes[idx].id;
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                            origin,
                        ));
                    }
                    // Defer outer-indexed references tagged during desugaring until outer binding.
                    if is_outer_index_sentinel(graph, unresolved.qualifier.as_slice()) {
                        if self.allow_deferred_outer {
                            return graph.add_expression(Expression::new(
                                ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                                origin,
                            ));
                        }
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    // If a bound `plan_id` reference failed to match in desugaring (e.g. across an
                    // explicit alias boundary), do not silently bind to an unrelated column by name.
                    if unresolved.plan_id.is_some() && unresolved.qualifier.is_empty() {
                        if self.allow_deferred_outer {
                            return graph.add_expression(Expression::new(
                                ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                                origin,
                            ));
                        }
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    // 1. Try direct unqualified column lookup when qualifier is empty.
                    if unresolved.qualifier.is_empty() {
                        return resolve_unqualified_column(
                            graph,
                            self.input_schema,
                            self.lateral_aliases,
                            self.case_sensitive,
                            self.allow_deferred_outer,
                            self.allow_dml_default,
                            unresolved,
                            origin,
                        );
                    }
                    // Qualified reference: try lateral alias struct extraction first when no
                    // visible input column shares the root name.
                    if let Some(lateral_expr) = try_resolve_qualified_lateral(
                        graph,
                        self.input_schema,
                        self.lateral_aliases,
                        self.case_sensitive,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        origin,
                    )? {
                        return Ok(lateral_expr);
                    }
                    // Try struct field navigation first (`col.field.sub`).
                    if let Some(struct_expr) = try_resolve_struct_path(
                        graph,
                        self.input_schema,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        self.case_sensitive,
                        origin,
                    )? {
                        return Ok(struct_expr);
                    }
                    // Try exact literal dotted column name (e.g. `b.foo` from `select(df.b["foo"])`).
                    if let Some(attr_id) = try_find_dotted_column(
                        graph,
                        self.input_schema,
                        unresolved.qualifier.as_slice(),
                        unresolved.name,
                        self.case_sensitive,
                        origin,
                    )? {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                            origin,
                        ));
                    }
                    // When an unknown qualifier survived desugaring inside a query with subqueries,
                    // defer it for outer-scope correlation rather than stripping it onto an inner
                    // table with the same column name (e.g. `l2.l_suppkey <> l1.l_suppkey`).
                    if self.allow_deferred_outer {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
                            origin,
                        ));
                    }
                    if self.strict_qualifiers {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    // Otherwise strip qualifier and try column name lookup.
                    if let Some(attr_id) = find_column_optional(
                        graph,
                        self.input_schema,
                        unresolved.name,
                        self.case_sensitive,
                        origin,
                    )? {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
                            origin,
                        ));
                    }
                    Err(PlanError::UnresolvedColumn { origin })
                }
                ColumnReference::Resolved(attribute_id) => {
                    if self.input_schema.find_attribute(attribute_id).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        origin,
                    ))
                }
                ColumnReference::Bound { attribute, .. } => {
                    if self.input_schema.find_attribute(attribute).is_none() {
                        return Err(PlanError::UnresolvedColumn { origin });
                    }
                    graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute)),
                        origin,
                    ))
                }
            },
            ExpressionKind::Cast(cast) => {
                let child = require_mapped_expression(mapped, cast.expression, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression: child,
                        target_type: cast.target_type,
                        naming: cast.naming,
                        is_try: cast.is_try,
                    }),
                    origin,
                ))
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_resolve_subquery(self.mapped_rels, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_resolve_subquery(self.mapped_rels, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists { subquery, negated },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let lhs = require_mapped_expression(mapped, lhs, origin)?;
                let subquery = remap_resolve_subquery(self.mapped_rels, subquery);
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: lhs,
                        subquery,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::LambdaVariable { name, id } => {
                if name.len() > 1 {
                    let base = graph.add_expression(Expression::new(
                        ExpressionKind::LambdaVariable {
                            name: vec![name[0]],
                            id,
                        },
                        origin,
                    ))?;
                    build_extract_value_chain(graph, base, &name[1..], origin)
                } else {
                    graph.add_expression(Expression::new(
                        ExpressionKind::LambdaVariable { name, id },
                        origin,
                    ))
                }
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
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
        let (pair, l_id, r_id) = build_single_using_join_key(
            graph,
            name,
            left_schema,
            right_schema,
            case_sensitive,
            origin,
        )?;
        equi_keys.push(pair);
        left_key_ids.push(l_id);
        right_key_ids.push(r_id);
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
    let l_id = find_column(graph, left_schema, name, case_sensitive, origin)?;
    let r_id = find_column(graph, right_schema, name, case_sensitive, origin)?;
    let l_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(l_id)),
        origin,
    ))?;
    let r_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(r_id)),
        origin,
    ))?;
    Ok((
        JoinKeyPair {
            left: l_expr,
            right: r_expr,
            null_safe: false,
        },
        l_id,
        r_id,
    ))
}

#[expect(clippy::too_many_arguments)]
fn build_using_key_projections(
    graph: &mut PlanGraph,
    kind: JoinKind,
    coalesce_sym: SymbolId,
    using_names: &[SymbolId],
    left_key_ids: &[AttributeId],
    right_key_ids: &[AttributeId],
    right_schema: &RelationSchema,
    join_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<Attribute>)> {
    let mut proj_items = Vec::with_capacity(using_names.len());
    let mut proj_attrs = Vec::with_capacity(using_names.len());
    for (i, &name) in using_names.iter().enumerate() {
        let (expr, attr) = build_single_using_key_projection(
            graph,
            kind,
            coalesce_sym,
            name,
            left_key_ids[i],
            right_key_ids[i],
            right_schema,
            join_schema,
            origin,
        )?;
        proj_items.push(SelectItem::Expression {
            expression: expr,
            alias: Some(name),
            metadata: None,
        });
        proj_attrs.push(attr);
    }
    Ok((proj_items, proj_attrs))
}

#[expect(clippy::too_many_arguments)]
fn build_single_using_key_projection(
    graph: &mut PlanGraph,
    kind: JoinKind,
    coalesce_sym: SymbolId,
    name: SymbolId,
    l_id: AttributeId,
    r_id: AttributeId,
    right_schema: &RelationSchema,
    join_schema: &RelationSchema,
    origin: Origin,
) -> PlanResult<(ExpressionId, Attribute)> {
    match kind {
        JoinKind::RightOuter => {
            let attr = right_schema
                .find_attribute(r_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(r_id)),
                origin,
            ))?;
            Ok((expr, attr))
        }
        JoinKind::FullOuter => {
            let l_attr = join_schema
                .find_attribute(l_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let l_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(l_id)),
                origin,
            ))?;
            let r_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(r_id)),
                origin,
            ))?;
            let coal = graph.build_system_call(
                coalesce_sym,
                vec![
                    CallArgument {
                        name: None,
                        expression: l_expr,
                    },
                    CallArgument {
                        name: None,
                        expression: r_expr,
                    },
                ],
                false,
                None,
                None,
                Vec::new(),
                origin,
            )?;
            let out_id = graph.allocate_attribute_id()?;
            let attr = Attribute {
                id: out_id,
                field: Field::new(name, l_attr.field.data_type, true),
            };
            Ok((coal, attr))
        }
        _ => {
            let attr = join_schema
                .find_attribute(l_id)
                .cloned()
                .ok_or(PlanError::UnresolvedColumn { origin })?;
            let expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(l_id)),
                origin,
            ))?;
            Ok((expr, attr))
        }
    }
}

fn append_non_key_join_projections(
    graph: &mut PlanGraph,
    attributes: &[Attribute],
    left_key_ids: &[AttributeId],
    right_key_ids: &[AttributeId],
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    proj_attrs: &mut Vec<Attribute>,
) -> PlanResult<()> {
    for attr in attributes {
        if !contains_attr_id(left_key_ids, attr.id) && !contains_attr_id(right_key_ids, attr.id) {
            let expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
                origin,
            ))?;
            proj_items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            proj_attrs.push(attr.clone());
        }
    }
    Ok(())
}

fn contains_attr_id(ids: &[AttributeId], target: AttributeId) -> bool {
    for &id in ids {
        if id == target {
            return true;
        }
    }
    false
}

fn try_resolve_struct_path(
    graph: &mut PlanGraph,
    schema: &RelationSchema,
    qualifier: &[SymbolId],
    leaf: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    if qualifier.is_empty() {
        return Ok(None);
    }
    let root_name = qualifier[0];
    let Some(root_attr_id) =
        find_column_optional(graph, schema, root_name, case_sensitive, origin)?
    else {
        return Ok(None);
    };
    let Some(root_attr) = schema.find_attribute(root_attr_id) else {
        return Ok(None);
    };
    let root_type = root_attr.field.data_type;
    let root_expr = graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Resolved(root_attr_id)),
        origin,
    ))?;
    let mut path = Vec::with_capacity(qualifier.len());
    for &part in &qualifier[1..] {
        path.push(part);
    }
    path.push(leaf);
    if let Some(steps) =
        resolve_struct_field_steps(graph, root_type, path.as_slice(), case_sensitive)
    {
        let expr = build_struct_field_chain(graph, root_expr, steps.as_slice(), origin)?;
        return Ok(Some(expr));
    }
    if is_null_or_map_data_type(graph, root_type) {
        let expr = build_extract_value_chain(graph, root_expr, path.as_slice(), origin)?;
        return Ok(Some(expr));
    }
    Ok(None)
}

fn is_null_or_map_data_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(
        graph.data_type(dt),
        Some(DataType::Null)
            | Some(DataType::Map { .. })
            | Some(DataType::List { .. })
            | Some(DataType::LargeList { .. })
            | Some(DataType::FixedSizeList { .. })
    )
}

fn extract_unqualified_unresolved_name(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if !u.qualifier.is_empty() || u.resolved_index.is_some() || u.plan_id.is_some() {
        return None;
    }
    Some(u.name)
}

fn is_unresolved_all_keyword(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    child_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<bool> {
    let Some(name) = extract_unqualified_unresolved_name(graph, expr_id) else {
        return Ok(false);
    };
    let all_sym = graph.intern_symbol("all")?;
    if !graph.symbols().matches(name, all_sym, false) {
        return Ok(false);
    }
    let matched = find_column_optional(graph, child_schema, name, case_sensitive, origin)?;
    Ok(matched.is_none())
}

fn append_extract_value_step(
    graph: &mut PlanGraph,
    current_expr: ExpressionId,
    utf8_type: DataTypeId,
    field_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let val_id = graph.add_value(sail_plan_core::graph::Value::Utf8(field_name))?;
    let ext_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(sail_plan_core::graph::TypedValue {
            data_type: utf8_type,
            value: Some(val_id),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child: current_expr,
            extraction: ext_expr,
        },
        origin,
    ))
}

fn build_extract_value_chain(
    graph: &mut PlanGraph,
    mut current_expr: ExpressionId,
    path: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    for &field_name in path {
        current_expr =
            append_extract_value_step(graph, current_expr, utf8_type, field_name, origin)?;
    }
    Ok(current_expr)
}

fn resolve_struct_field_steps(
    graph: &PlanGraph,
    mut current_type: DataTypeId,
    path: &[SymbolId],
    case_sensitive: bool,
) -> Option<Vec<(u32, SymbolId)>> {
    let mut steps = Vec::with_capacity(path.len());
    for &field_name in path {
        let (field_index, field_type) =
            find_struct_field(graph, current_type, field_name, case_sensitive)?;
        steps.push((field_index, field_name));
        current_type = field_type;
    }
    Some(steps)
}

fn build_struct_field_chain(
    graph: &mut PlanGraph,
    mut current_expr: ExpressionId,
    steps: &[(u32, SymbolId)],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for &(field_index, field_name) in steps {
        current_expr = graph.add_expression(Expression::new(
            ExpressionKind::GetStructField(GetStructField {
                expression: current_expr,
                field_index,
                field_name,
            }),
            origin,
        ))?;
    }
    Ok(current_expr)
}

fn resolve_limit_bound(
    graph: &PlanGraph,
    resolved: Option<u64>,
    expr: Option<ExpressionId>,
) -> Option<u64> {
    match resolved {
        Some(v) => Some(v),
        None => match expr {
            Some(e) => extract_non_negative_u64(graph, e),
            None => None,
        },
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
    for attr in &left_schema.attributes {
        target_names.push(attr.field.name);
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
    right_attrs: &[Attribute],
    case_sensitive: bool,
    target_names: &mut Vec<SymbolId>,
) {
    for attr in right_attrs {
        if !contains_name(
            graph,
            target_names.as_slice(),
            attr.field.name,
            case_sensitive,
        ) {
            target_names.push(attr.field.name);
        }
    }
}

fn find_struct_field(
    graph: &PlanGraph,
    data_type_id: DataTypeId,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<(u32, DataTypeId)> {
    let fields = match graph.data_type(data_type_id) {
        Some(DataType::Struct { fields }) => fields.clone(),
        _ => return None,
    };
    find_struct_field_in_slice(graph.symbols(), fields.as_slice(), name, case_sensitive)
}

fn find_struct_field_in_slice(
    symbols: &sail_plan_core::graph::SymbolTable,
    fields: &[Field],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<(u32, DataTypeId)> {
    for (i, field) in fields.iter().enumerate() {
        if symbols.matches(field.name, name, case_sensitive) {
            return Some((i as u32, field.data_type));
        }
    }
    None
}

fn append_layer_passthrough_attrs(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
    layer_items: &mut Vec<SelectItem>,
    layer_attrs: &mut Vec<Attribute>,
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < attrs.len() {
        let attr = &attrs[i];
        let col = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            origin,
        ))?;
        layer_items.push(SelectItem::Expression {
            expression: col,
            alias: None,
            metadata: None,
        });
        layer_attrs.push(attr.clone());
        i += 1;
    }
    Ok(())
}

fn append_layer_pending_items(
    graph: &mut PlanGraph,
    pending_items: &[(usize, SelectItem, Attribute)],
    layer_items: &mut Vec<SelectItem>,
    layer_attrs: &mut Vec<Attribute>,
    resolved_items: &mut [SelectItem],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < pending_items.len() {
        let (item_idx, pending_item, pending_attr) = &pending_items[i];
        if !attrs_contain_id(layer_attrs.as_slice(), pending_attr.id) {
            layer_items.push(pending_item.clone());
            layer_attrs.push(pending_attr.clone());
            let passthrough_col = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Resolved(pending_attr.id)),
                origin,
            ))?;
            if *item_idx < resolved_items.len() {
                resolved_items[*item_idx] = SelectItem::Expression {
                    expression: passthrough_col,
                    alias: None,
                    metadata: None,
                };
            }
        }
        i += 1;
    }
    Ok(())
}

fn attrs_contain_id(attrs: &[Attribute], target: AttributeId) -> bool {
    for attr in attrs {
        if attr.id == target {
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
    while let Some(expr_id) = stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() {
            continue;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(expr_id) else {
            continue;
        };
        if expr_references_pending_lateral(
            graph,
            expr,
            input_schema,
            pending_laterals,
            case_sensitive,
        ) {
            return true;
        }
        expr.push_children(&mut stack);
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
    expr: &Expression,
    input_schema: &RelationSchema,
    pending_laterals: &[(SymbolId, AttributeId)],
    case_sensitive: bool,
) -> bool {
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return false;
    };
    if unresolved.is_metadata_column || unresolved.resolved_index.is_some() {
        return false;
    }
    let sym = first_qualifier_or_name(unresolved.qualifier.as_slice(), unresolved.name);
    !schema_has_visible_name(graph, input_schema, sym, case_sensitive)
        && find_lateral_alias(graph, pending_laterals, sym, case_sensitive).is_some()
}

fn find_lateral_alias(
    graph: &PlanGraph,
    laterals: &[(SymbolId, AttributeId)],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<AttributeId> {
    for &(alias_name, attr_id) in laterals {
        if graph.symbols().matches(alias_name, name, case_sensitive) {
            return Some(attr_id);
        }
    }
    None
}

fn try_resolve_literal_function(
    graph: &mut PlanGraph,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let text = graph.require_symbol(name, origin)?;
    let canonical = if text.eq_ignore_ascii_case("current_date") {
        Some("current_date")
    } else if text.eq_ignore_ascii_case("current_timestamp") {
        Some("current_timestamp")
    } else if text.eq_ignore_ascii_case("current_user")
        || text.eq_ignore_ascii_case("user")
        || text.eq_ignore_ascii_case("session_user")
    {
        Some("current_user")
    } else if text.eq_ignore_ascii_case("current_database")
        || text.eq_ignore_ascii_case("current_schema")
    {
        Some("current_database")
    } else if text.eq_ignore_ascii_case("current_catalog") {
        Some("current_catalog")
    } else {
        None
    };
    match canonical {
        Some(func_name) => {
            let sym = graph.intern_symbol(func_name)?;
            let expr =
                graph.build_system_call(sym, Vec::new(), false, None, None, Vec::new(), origin)?;
            Ok(Some(expr))
        }
        None => Ok(None),
    }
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
    expr_id: ExpressionId,
    left_schema: &RelationSchema,
    right_schema: &RelationSchema,
) -> Option<JoinKeyPair> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Binary {
        operator,
        left,
        right,
    } = expr.kind
    else {
        return None;
    };
    let null_safe = match operator {
        BinaryOperator::Equal => false,
        BinaryOperator::IsNotDistinctFrom => true,
        _ => return None,
    };
    let (l_has_left, l_has_right) = expr_side_usage(graph, left, left_schema, right_schema);
    let (r_has_left, r_has_right) = expr_side_usage(graph, right, left_schema, right_schema);
    if l_has_left && !l_has_right && !r_has_left && r_has_right {
        Some(JoinKeyPair {
            left,
            right,
            null_safe,
        })
    } else if !l_has_left && l_has_right && r_has_left && !r_has_right {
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
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    (visitor.has_left, visitor.has_right)
}

struct JoinSidesVisitor<'a> {
    left_schema: &'a RelationSchema,
    right_schema: &'a RelationSchema,
    has_left: bool,
    has_right: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for JoinSidesVisitor<'_> {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if let ExpressionKind::Column(ColumnReference::Resolved(attr_id)) = expr.kind {
            if self.left_schema.find_attribute(attr_id).is_some() {
                self.has_left = true;
            }
            if self.right_schema.find_attribute(attr_id).is_some() {
                self.has_right = true;
            }
            if self.has_left && self.has_right {
                return Ok(sail_plan_core::rewrite::WalkControl::Stop);
            }
            return Ok(sail_plan_core::rewrite::WalkControl::SkipChildren);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn combine_raw_conjuncts(
    graph: &mut PlanGraph,
    conjuncts: &[ExpressionId],
) -> PlanResult<Option<ExpressionId>> {
    if conjuncts.is_empty() {
        return Ok(None);
    }
    let mut acc = conjuncts[0];
    for &c in &conjuncts[1..] {
        acc = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: acc,
                right: c,
            },
            Origin::none(),
        ))?;
    }
    Ok(Some(acc))
}

fn concat_relation_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attributes = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    for attr in &left.attributes {
        attributes.push(attr.clone());
    }
    for attr in &right.attributes {
        attributes.push(attr.clone());
    }
    RelationSchema::new(attributes)
}

fn make_nullable_attributes(attrs: &[Attribute]) -> Vec<Attribute> {
    let mut out = Vec::with_capacity(attrs.len());
    for attr in attrs {
        out.push(Attribute {
            id: attr.id,
            field: Field {
                name: attr.field.name,
                data_type: attr.field.data_type,
                nullable: true,
                metadata: attr.field.metadata.clone(),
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
    for attr in &left.attributes {
        if schema_has_name(graph, right, attr.field.name, case_sensitive) {
            common.push(attr.field.name);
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
    for attr in &schema.attributes {
        if graph
            .symbols()
            .matches(attr.field.name, name, case_sensitive)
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
    for &n in names {
        if graph.symbols().matches(n, target, case_sensitive) {
            return true;
        }
    }
    false
}

fn allocate_fresh_attributes_like(
    graph: &mut PlanGraph,
    attrs: &[Attribute],
) -> PlanResult<Vec<Attribute>> {
    let mut out = Vec::with_capacity(attrs.len());
    for attr in attrs {
        let id = graph.allocate_attribute_id()?;
        out.push(Attribute {
            id,
            field: attr.field.clone(),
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
    let expr = graph.expression(id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let val = graph.value(tv.value?)?;
    match *val {
        Value::Int32(v) if v > 0 => Some(v as usize),
        Value::Int64(v) if v > 0 => Some(v as usize),
        _ => None,
    }
}

fn extract_non_negative_u64(graph: &PlanGraph, id: ExpressionId) -> Option<u64> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let val = graph.value(tv.value?)?;
    match *val {
        Value::Int32(v) if v >= 0 => Some(v as u64),
        Value::Int64(v) if v >= 0 => Some(v as u64),
        Value::UInt32(v) => Some(v as u64),
        Value::UInt64(v) => Some(v),
        _ => None,
    }
}

fn decimal_digit_str(digit: usize) -> &'static str {
    match digit {
        0 => "0",
        1 => "1",
        2 => "2",
        3 => "3",
        4 => "4",
        5 => "5",
        6 => "6",
        7 => "7",
        8 => "8",
        _ => "9",
    }
}

#[expect(clippy::single_char_add_str)]
fn push_decimal(target: &mut alloc::string::String, mut value: usize) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push(value % 10);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn resolved_column_attribute(
    graph: &PlanGraph,
    id: ExpressionId,
    child_schema: &RelationSchema,
) -> Option<Attribute> {
    let expression = graph.expression(id)?;
    let ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) = expression.kind else {
        return None;
    };
    let attribute = child_schema.find_attribute(attribute_id)?;
    Some(attribute.clone())
}

fn is_hidden_metadata_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(s) => s == "__sail_hidden_metadata",
        None => false,
    }
}

fn is_hidden_metadata_field(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let key = field.metadata.entries[i].key;
        if is_hidden_metadata_key(graph, key) {
            return true;
        }
        i += 1;
    }
    false
}

fn schema_has_visible_name(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for attribute in &schema.attributes {
        if !is_hidden_metadata_field(graph, &attribute.field)
            && graph
                .symbols()
                .matches(attribute.field.name, name, case_sensitive)
        {
            return true;
        }
    }
    false
}

fn is_merge_evolved_target_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(k) => k == "__sail_merge_evolved_target",
        None => false,
    }
}

fn is_merge_evolved_target_field(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let key = field.metadata.entries[i].key;
        if is_merge_evolved_target_key(graph, key) {
            return true;
        }
        i += 1;
    }
    false
}

fn find_visible_column_optional(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut primary: Option<AttributeId> = None;
    let mut primary_ambiguous = false;
    let mut evolved: Option<AttributeId> = None;
    let mut evolved_ambiguous = false;
    for attribute in &schema.attributes {
        if !is_hidden_metadata_field(graph, &attribute.field)
            && graph
                .symbols()
                .matches(attribute.field.name, name, case_sensitive)
        {
            if is_merge_evolved_target_field(graph, &attribute.field) {
                if evolved.is_some() {
                    evolved_ambiguous = true;
                } else {
                    evolved = Some(attribute.id);
                }
            } else if primary.is_some() {
                primary_ambiguous = true;
            } else {
                primary = Some(attribute.id);
            }
        }
    }
    if primary_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    if primary.is_some() {
        return Ok(primary);
    }
    if evolved_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(evolved)
}

fn find_column_optional(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut primary: Option<AttributeId> = None;
    let mut primary_ambiguous = false;
    let mut evolved: Option<AttributeId> = None;
    let mut evolved_ambiguous = false;
    for attribute in &schema.attributes {
        if graph
            .symbols()
            .matches(attribute.field.name, name, case_sensitive)
        {
            if is_merge_evolved_target_field(graph, &attribute.field) {
                if evolved.is_some() {
                    evolved_ambiguous = true;
                } else {
                    evolved = Some(attribute.id);
                }
            } else if primary.is_some() {
                primary_ambiguous = true;
            } else {
                primary = Some(attribute.id);
            }
        }
    }
    if primary_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    if primary.is_some() {
        return Ok(primary);
    }
    if evolved_ambiguous {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(evolved)
}

fn find_column(
    graph: &PlanGraph,
    schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<AttributeId> {
    match find_column_optional(graph, schema, name, case_sensitive, origin)? {
        Some(id) => Ok(id),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn resolve_tail_limit(
    graph: &PlanGraph,
    existing: Option<u64>,
    expr_id: ExpressionId,
) -> Option<u64> {
    match existing {
        Some(v) => Some(v),
        None => extract_non_negative_u64(graph, expr_id),
    }
}

enum FormatWork {
    Expr(ExpressionId),
    ExitExpr(ExpressionId),
    Static(&'static str),
    Symbol(SymbolId),
    DataType(DataTypeId),
}

#[expect(clippy::needless_as_bytes, clippy::redundant_as_str)]
fn derive_spark_expression_name(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    child_schema: &RelationSchema,
    position: usize,
) -> PlanResult<SymbolId> {
    let formatted = format_spark_expression_name(graph, expr_id, child_schema);
    if formatted.as_str().as_bytes().is_empty() {
        graph.intern_generated_column_name(position)
    } else {
        graph.intern_symbol_owned(formatted)
    }
}

fn extract_qualified_unresolved_leaf(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if u.qualifier.is_empty() {
        None
    } else {
        Some(u.name)
    }
}

fn is_extract_value_expression(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expr_id),
        Some(e) if matches!(e.kind, ExpressionKind::ExtractValue { .. })
    )
}

fn is_column_expression(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expr_id),
        Some(e) if matches!(e.kind, ExpressionKind::Column(_))
    )
}

fn unwrap_cast_projection_root(graph: &PlanGraph, root: ExpressionId) -> ExpressionId {
    let Some(expr) = graph.expression(root) else {
        return root;
    };
    let ExpressionKind::Cast(cast) = &expr.kind else {
        return root;
    };
    match cast.naming {
        CastNaming::Cast => root,
        CastNaming::SqlProjectionItem => {
            if is_column_expression(graph, cast.expression) {
                cast.expression
            } else {
                root
            }
        }
        CastNaming::DataFrameProjectionItem => {
            let mut cur = cast.expression;
            let mut result = root;
            let mut visited = vec![false; graph.expressions().len()];
            let mut done = false;
            while !done {
                let idx = cur.0 as usize;
                if idx >= visited.len() || visited[idx] {
                    done = true;
                } else {
                    visited[idx] = true;
                    if is_column_expression(graph, cur) {
                        result = cur;
                        done = true;
                    } else {
                        match unwrap_single_cast_or_uuid_cast(graph, cur) {
                            Some(next) => {
                                cur = next;
                            }
                            None => {
                                done = true;
                            }
                        }
                    }
                }
            }
            result
        }
    }
}

fn unwrap_single_cast_or_uuid_cast(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<ExpressionId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Cast(cast) => Some(cast.expression),
        ExpressionKind::FunctionCall(call) if call.arguments.len() == 1 => {
            let raw_name = function_call_display_name(graph, call);
            if raw_name == "spark_cast_to_uuid" || raw_name == "spark_try_cast_to_uuid" {
                Some(call.arguments[0].expression)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn format_spark_expression_name(
    graph: &PlanGraph,
    root: ExpressionId,
    child_schema: &RelationSchema,
) -> alloc::string::String {
    let effective_root = unwrap_cast_projection_root(graph, root);
    let mut out = alloc::string::String::new();
    let mut work = Vec::new();
    let mut active = vec![false; graph.expressions().len()];
    work.push(FormatWork::Expr(effective_root));
    while let Some(item) = work.pop() {
        match item {
            FormatWork::Static(s) => out.push_str(s),
            FormatWork::Symbol(sym) => {
                if let Some(s) = graph.symbols().get(sym) {
                    out.push_str(s);
                }
            }
            FormatWork::DataType(type_id) => {
                format_spark_sql_type(graph, type_id, &mut out);
            }
            FormatWork::ExitExpr(id) => {
                let idx = id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            FormatWork::Expr(id) => {
                let idx = id.0 as usize;
                if idx < active.len() && !active[idx] {
                    active[idx] = true;
                    work.push(FormatWork::ExitExpr(id));
                    push_format_expr_work(graph, id, child_schema, &mut out, &mut work);
                }
            }
        }
    }
    out
}

fn push_format_expr_work(
    graph: &PlanGraph,
    id: ExpressionId,
    child_schema: &RelationSchema,
    out: &mut alloc::string::String,
    work: &mut Vec<FormatWork>,
) {
    let Some(expr) = graph.expression(id) else {
        return;
    };
    match &expr.kind {
        ExpressionKind::Literal(tv) => format_literal_name(graph, *tv, out),
        ExpressionKind::Column(ColumnReference::Resolved(attr_id)) => {
            if let Some(attr) = child_schema.find_attribute(*attr_id)
                && let Some(s) = graph.symbols().get(attr.field.name)
            {
                out.push_str(s);
            }
        }
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            if let Some(s) = graph.symbols().get(u.name) {
                out.push_str(s);
            }
        }
        ExpressionKind::GetStructField(get) => {
            if let Some(s) = graph.symbols().get(get.field_name) {
                out.push_str(s);
            }
        }
        ExpressionKind::ExtractValue { child, extraction } => {
            if let Some(field_sym) = extract_utf8_literal_symbol(graph, *extraction) {
                work.push(FormatWork::Symbol(field_sym));
                work.push(FormatWork::Static("."));
                work.push(FormatWork::Expr(*child));
            } else {
                work.push(FormatWork::Static("]"));
                work.push(FormatWork::Expr(*extraction));
                work.push(FormatWork::Static("["));
                work.push(FormatWork::Expr(*child));
            }
        }
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => match operator {
            UnaryOperator::Not => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("NOT "));
            }
            UnaryOperator::Negate => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("-"));
            }
            UnaryOperator::BitwiseNot => {
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("~"));
            }
            UnaryOperator::IsNull => {
                work.push(FormatWork::Static(" IS NULL)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotNull => {
                work.push(FormatWork::Static(" IS NOT NULL)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsTrue => {
                work.push(FormatWork::Static(" IS TRUE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotTrue => {
                work.push(FormatWork::Static(" IS NOT TRUE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsFalse => {
                work.push(FormatWork::Static(" IS FALSE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotFalse => {
                work.push(FormatWork::Static(" IS NOT FALSE)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsUnknown => {
                work.push(FormatWork::Static(" IS UNKNOWN)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
            UnaryOperator::IsNotUnknown => {
                work.push(FormatWork::Static(" IS NOT UNKNOWN)"));
                work.push(FormatWork::Expr(*child));
                work.push(FormatWork::Static("("));
            }
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => {
            work.push(FormatWork::Static(")"));
            work.push(FormatWork::Expr(*right));
            work.push(FormatWork::Static(binary_op_display(*operator)));
            work.push(FormatWork::Expr(*left));
            work.push(FormatWork::Static("("));
        }
        ExpressionKind::FunctionCall(call) => {
            push_format_function_call_work(graph, call, out, work);
        }
        ExpressionKind::Cast(cast) => {
            work.push(FormatWork::Static(")"));
            work.push(FormatWork::DataType(cast.target_type));
            work.push(FormatWork::Static(" AS "));
            work.push(FormatWork::Expr(cast.expression));
            work.push(FormatWork::Static(if cast.is_try {
                "TRY_CAST("
            } else {
                "CAST("
            }));
        }
        _ => {}
    }
}

fn uuid_cast_display_prefix(graph: &PlanGraph, call: &FunctionCall) -> Option<&'static str> {
    if call.arguments.len() != 1 {
        return None;
    }
    let raw_name = function_call_display_name(graph, call);
    if raw_name == "spark_cast_to_uuid" {
        Some("CAST(")
    } else if raw_name == "spark_try_cast_to_uuid" {
        Some("TRY_CAST(")
    } else {
        None
    }
}

#[expect(clippy::single_char_add_str)]
fn push_format_function_call_work(
    graph: &PlanGraph,
    call: &FunctionCall,
    out: &mut alloc::string::String,
    work: &mut Vec<FormatWork>,
) {
    if let Some(prefix) = uuid_cast_display_prefix(graph, call) {
        work.push(FormatWork::Static(" AS UUID)"));
        work.push(FormatWork::Expr(call.arguments[0].expression));
        work.push(FormatWork::Static(prefix));
        return;
    }
    let raw_name = function_call_display_name(graph, call);
    if call.arguments.len() == 2
        && let Some(infix) = infix_arithmetic_display(raw_name)
    {
        out.push_str("(");
        work.push(FormatWork::Static(")"));
        work.push(FormatWork::Expr(call.arguments[1].expression));
        work.push(FormatWork::Static(infix));
        work.push(FormatWork::Expr(call.arguments[0].expression));
        return;
    }
    push_function_display_name(raw_name, out);
    out.push_str("(");
    work.push(FormatWork::Static(")"));
    if raw_name.eq_ignore_ascii_case("hmac") && call.arguments.len() == 2 {
        work.push(FormatWork::Static(", SHA-256"));
    }
    let mut i = call.arguments.len();
    while i > 0 {
        i -= 1;
        work.push(FormatWork::Expr(call.arguments[i].expression));
        if i > 0 {
            work.push(FormatWork::Static(", "));
        }
    }
}

#[expect(clippy::manual_unwrap_or_default)]
fn function_call_display_name<'a>(graph: &'a PlanGraph, call: &FunctionCall) -> &'a str {
    match &call.function {
        Deferred::Pending(syntax) => {
            if syntax.name.is_empty() {
                ""
            } else {
                let last = syntax.name[syntax.name.len() - 1];
                match graph.symbols().get(last) {
                    Some(s) => s,
                    None => "",
                }
            }
        }
        Deferred::Ready(fn_id) => match graph.resources().function(*fn_id) {
            Some(def) => match graph.symbols().get(def.key.name) {
                Some(s) => s,
                None => "",
            },
            None => "",
        },
    }
}

fn push_function_display_name(name: &str, out: &mut alloc::string::String) {
    out.push_str(name);
}

fn extract_utf8_literal_symbol(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let val = graph.value(tv.value?)?;
    match *val {
        Value::Utf8(sym) => Some(sym),
        _ => None,
    }
}

fn format_literal_name(
    graph: &PlanGraph,
    tv: sail_plan_core::graph::TypedValue,
    out: &mut alloc::string::String,
) {
    let Some(val_id) = tv.value else {
        out.push_str("NULL");
        return;
    };
    let Some(val) = graph.value(val_id) else {
        return;
    };
    match val {
        Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int8(v) => push_i64_decimal(out, *v as i64),
        Value::Int16(v) => push_i64_decimal(out, *v as i64),
        Value::Int32(v) => push_i64_decimal(out, *v as i64),
        Value::Int64(v) => push_i64_decimal(out, *v),
        Value::UInt8(v) => push_decimal(out, *v as usize),
        Value::UInt16(v) => push_decimal(out, *v as usize),
        Value::UInt32(v) => push_decimal(out, *v as usize),
        Value::UInt64(v) => push_u64_decimal(out, *v),
        Value::Utf8(sym) => {
            if let Some(s) = graph.symbols().get(*sym) {
                out.push_str(s);
            }
        }
        _ => {}
    }
}

#[expect(clippy::single_char_add_str)]
fn push_i64_decimal(target: &mut alloc::string::String, value: i64) {
    if value < 0 {
        target.push_str("-");
        let mag = value.unsigned_abs();
        push_u64_decimal(target, mag);
    } else {
        push_u64_decimal(target, value as u64);
    }
}

#[expect(clippy::single_char_add_str)]
fn push_u64_decimal(target: &mut alloc::string::String, mut value: u64) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push((value % 10) as usize);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn binary_op_display(op: BinaryOperator) -> &'static str {
    match op {
        BinaryOperator::Equal => " = ",
        BinaryOperator::NotEqual => " != ",
        BinaryOperator::LessThan => " < ",
        BinaryOperator::LessThanOrEqual => " <= ",
        BinaryOperator::GreaterThan => " > ",
        BinaryOperator::GreaterThanOrEqual => " >= ",
        BinaryOperator::Add => " + ",
        BinaryOperator::Subtract => " - ",
        BinaryOperator::Multiply => " * ",
        BinaryOperator::Divide => " / ",
        BinaryOperator::Modulo => " % ",
        BinaryOperator::And => " AND ",
        BinaryOperator::Or => " OR ",
        BinaryOperator::IsDistinctFrom => " IS DISTINCT FROM ",
        BinaryOperator::IsNotDistinctFrom => " IS NOT DISTINCT FROM ",
        BinaryOperator::BitwiseAnd => " & ",
        BinaryOperator::BitwiseOr => " | ",
        BinaryOperator::BitwiseXor => " ^ ",
        BinaryOperator::BitwiseShiftLeft => " << ",
        BinaryOperator::BitwiseShiftRight => " >> ",
        BinaryOperator::StringConcat => " || ",
        BinaryOperator::RegexMatch => " RLIKE ",
        BinaryOperator::RegexNotMatch => " NOT RLIKE ",
    }
}

#[expect(clippy::single_char_add_str)]
fn try_find_dotted_column(
    graph: &mut PlanGraph,
    schema: &RelationSchema,
    qualifier: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    let mut joined = alloc::string::String::new();
    for &q in qualifier {
        if let Some(s) = graph.symbols().get(q) {
            joined.push_str(s);
            joined.push_str(".");
        } else {
            return Ok(None);
        }
    }
    let Some(n) = graph.symbols().get(name) else {
        return Ok(None);
    };
    joined.push_str(n);
    let sym = graph.intern_symbol(joined.as_str())?;
    find_column_optional(graph, schema, sym, case_sensitive, origin)
}

fn graph_contains_subqueries(graph: &PlanGraph) -> bool {
    if has_reachable_lateral_join(graph) {
        return true;
    }
    has_reachable_subquery_expression(graph)
}

fn has_reachable_lateral_join(graph: &PlanGraph) -> bool {
    let reachable_rels = graph.reachable_relations();
    let rels = graph.relations();
    let mut found = false;
    let mut i = 0;
    while i < rels.len() && !found {
        if i < reachable_rels.len()
            && reachable_rels[i]
            && matches!(rels[i].kind, RelationKind::LateralJoin(_))
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn has_reachable_subquery_expression(graph: &PlanGraph) -> bool {
    let reachable_exprs = graph.reachable_analyzed_expressions();
    let exprs = graph.expressions();
    let mut found = false;
    let mut i = 0;
    while i < exprs.len() && !found {
        if i < reachable_exprs.len()
            && reachable_exprs[i]
            && matches!(
                exprs[i].kind,
                ExpressionKind::ScalarSubquery { .. }
                    | ExpressionKind::Exists { .. }
                    | ExpressionKind::InSubquery { .. }
            )
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn bind_outer_refs_in_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    for &expr in exprs {
        bind_outer_refs_in_expression_subqueries(
            graph,
            expr,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
    }
    Ok(())
}

fn bind_outer_refs_in_sort_orders(
    graph: &mut PlanGraph,
    orders: &[SortOrderExpr],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    for order in orders {
        bind_outer_refs_in_expression_subqueries(
            graph,
            order.expression,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
    }
    Ok(())
}

fn bind_outer_refs_in_window_items(
    graph: &mut PlanGraph,
    items: &[WindowItem],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    for item in items {
        bind_outer_refs_in_expression_subqueries(
            graph,
            item.expression,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
    }
    Ok(())
}

fn bind_outer_refs_in_project_items(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    for item in items {
        if let SelectItem::Expression { expression, .. } = item {
            bind_outer_refs_in_expression_subqueries(
                graph,
                *expression,
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
        }
    }
    Ok(())
}

fn verify_no_unresolved_columns(graph: &PlanGraph) -> PlanResult<()> {
    let reachable = graph.reachable_analyzed_expressions();
    for (i, expr) in graph.expressions().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && matches!(
                expr.kind,
                ExpressionKind::Column(ColumnReference::Unresolved(_))
            )
        {
            return Err(PlanError::UnresolvedColumn {
                origin: expr.origin,
            });
        }
    }
    Ok(())
}

fn bind_outer_refs_in_expression_subqueries(
    graph: &mut PlanGraph,
    root: ExpressionId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    struct OuterSubqueryCollector {
        subqueries: Vec<RelationId>,
    }
    impl sail_plan_core::rewrite::ExpressionVisitor for OuterSubqueryCollector {
        fn visit(
            &mut self,
            _graph: &PlanGraph,
            _id: ExpressionId,
            expr: &Expression,
        ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
            match expr.kind {
                ExpressionKind::ScalarSubquery { subquery }
                | ExpressionKind::Exists { subquery, .. }
                | ExpressionKind::InSubquery { subquery, .. } => {
                    self.subqueries.push(subquery);
                }
                _ => {}
            }
            Ok(sail_plan_core::rewrite::WalkControl::Continue)
        }
    }
    let mut collector = OuterSubqueryCollector {
        subqueries: Vec::new(),
    };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut collector);
    let subqueries = collector.subqueries;
    for sub in subqueries {
        bind_outer_refs_in_relation_tree(
            graph,
            sub,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
    }
    Ok(())
}

fn drain_subquery_relations(
    graph: &PlanGraph,
    rel_stack: &mut Vec<RelationId>,
    expr_stack: &mut Vec<ExpressionId>,
    visited_rels: &mut Vec<RelationId>,
    rel_visited: &mut [bool],
) {
    while let Some(rel_id) = rel_stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= rel_visited.len() || rel_visited[idx] {
            continue;
        }
        rel_visited[idx] = true;
        visited_rels.push(rel_id);
        if let Some(rel) = graph.relation(rel_id) {
            rel.kind.push_inputs(rel_stack);
            rel.kind.push_root_expressions(expr_stack);
        }
    }
}

fn is_outer_index_sentinel(graph: &PlanGraph, qualifier: &[SymbolId]) -> bool {
    if qualifier.len() != 1 {
        return false;
    }
    match graph.symbols().get(qualifier[0]) {
        Some(s) => s == "__sail_outer_index",
        None => false,
    }
}

fn inspect_subquery_expression(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    rel_stack: &mut Vec<RelationId>,
    expr_stack: &mut Vec<ExpressionId>,
) -> Option<(Vec<SymbolId>, SymbolId, Option<i64>, Origin)> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            Some((u.qualifier.clone(), u.name, u.plan_id, expr.origin))
        }
        ExpressionKind::ScalarSubquery { subquery }
        | ExpressionKind::Exists { subquery, .. }
        | ExpressionKind::InSubquery { subquery, .. } => {
            rel_stack.push(*subquery);
            expr.push_children(expr_stack);
            None
        }
        _ => {
            expr.push_children(expr_stack);
            None
        }
    }
}

fn copy_symbol_suffix(qualifier: &[SymbolId], start_next: usize, leaf: SymbolId) -> Vec<SymbolId> {
    let mut path = Vec::with_capacity(qualifier.len() - start_next + 1);
    let mut j = start_next;
    while j < qualifier.len() {
        path.push(qualifier[j]);
        j += 1;
    }
    path.push(leaf);
    path
}

type OuterStructPath = (AttributeId, OuterStructSteps);

enum OuterStructSteps {
    StructFields(Vec<(u32, SymbolId)>),
    ExtractPath(Vec<SymbolId>),
}

fn find_outer_column_preferring_visible(
    graph: &PlanGraph,
    outer_schema: &RelationSchema,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<AttributeId>> {
    if let Some(attr_id) =
        find_visible_column_optional(graph, outer_schema, name, case_sensitive, origin)?
    {
        return Ok(Some(attr_id));
    }
    find_column_optional(graph, outer_schema, name, case_sensitive, origin)
}

fn try_outer_struct_path_at(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    start: usize,
    leaf: SymbolId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<OuterStructPath>> {
    let root_name = qualifier[start];
    let Some(root_attr_id) = find_outer_column_preferring_visible(
        graph,
        outer_schema,
        root_name,
        case_sensitive,
        origin,
    )?
    else {
        return Ok(None);
    };
    let Some(root_attr) = outer_schema.find_attribute(root_attr_id) else {
        return Ok(None);
    };
    let root_type = root_attr.field.data_type;
    let path = copy_symbol_suffix(qualifier, start + 1, leaf);
    if let Some(steps) =
        resolve_struct_field_steps(graph, root_type, path.as_slice(), case_sensitive)
    {
        return Ok(Some((root_attr_id, OuterStructSteps::StructFields(steps))));
    }
    if is_null_or_map_data_type(graph, root_type) {
        return Ok(Some((root_attr_id, OuterStructSteps::ExtractPath(path))));
    }
    Ok(None)
}

fn find_outer_struct_path_steps(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    leaf: SymbolId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<OuterStructPath>> {
    if qualifier.is_empty() {
        return Ok(None);
    }
    let mut start = 0usize;
    let mut found: Option<OuterStructPath> = None;
    while start < qualifier.len() && found.is_none() {
        found = try_outer_struct_path_at(
            graph,
            qualifier,
            start,
            leaf,
            outer_schema,
            case_sensitive,
            origin,
        )?;
        start += 1;
    }
    Ok(found)
}

struct OuterStructRefRewriter<'a> {
    outer_schema: &'a RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
}

impl ExpressionRewriter for OuterStructRefRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if let ExpressionKind::Column(ColumnReference::Unresolved(ref u)) = expression.kind
            && !u.qualifier.is_empty()
            && let Some((root_attr_id, steps)) = find_outer_struct_path_steps(
                graph,
                u.qualifier.as_slice(),
                u.name,
                self.outer_schema,
                self.case_sensitive,
                origin,
            )?
        {
            return build_outer_struct_chain(
                graph,
                root_attr_id,
                steps,
                self.outer_schema,
                self.placeholder_null_type,
                origin,
            );
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn build_outer_struct_chain(
    graph: &mut PlanGraph,
    root_attr_id: AttributeId,
    steps: OuterStructSteps,
    outer_schema: &RelationSchema,
    placeholder_null_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let root_field = find_outer_attribute_field(outer_schema, root_attr_id, placeholder_null_type);
    let mut current = graph.add_expression(Expression {
        kind: ExpressionKind::OuterReference {
            attribute: root_attr_id,
        },
        field: match root_field {
            Some(f) => Deferred::Ready(f),
            None => Deferred::pending(),
        },
        properties: Deferred::pending(),
        origin,
    })?;
    match steps {
        OuterStructSteps::StructFields(field_steps) => {
            for (idx, field_name) in field_steps {
                current = graph.add_expression(Expression::new(
                    ExpressionKind::GetStructField(GetStructField {
                        expression: current,
                        field_index: idx,
                        field_name,
                    }),
                    origin,
                ))?;
            }
            Ok(current)
        }
        OuterStructSteps::ExtractPath(path) => {
            build_extract_value_chain(graph, current, path.as_slice(), origin)
        }
    }
}

fn rewrite_outer_struct_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = OuterStructRefRewriter {
        outer_schema,
        case_sensitive,
        placeholder_null_type,
    };
    rewrite_expression(graph, expr_id, false, &mut rewriter)
}

fn rewrite_outer_struct_expr_list(
    graph: &mut PlanGraph,
    exprs: &mut [ExpressionId],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < exprs.len() {
        exprs[i] = rewrite_outer_struct_expr(
            graph,
            exprs[i],
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_select_items(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < items.len() {
        if let SelectItem::Expression { expression, .. } = &mut items[i] {
            *expression = rewrite_outer_struct_expr(
                graph,
                *expression,
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
        }
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_join_condition(
    graph: &mut PlanGraph,
    cond: &mut JoinCondition,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cond.equi_keys.len() {
        cond.equi_keys[i].left = rewrite_outer_struct_expr(
            graph,
            cond.equi_keys[i].left,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        cond.equi_keys[i].right = rewrite_outer_struct_expr(
            graph,
            cond.equi_keys[i].right,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        i += 1;
    }
    if let Some(pred) = cond.filter {
        cond.filter = Some(rewrite_outer_struct_expr(
            graph,
            pred,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?);
    }
    Ok(())
}

fn rewrite_outer_struct_sort_orders(
    graph: &mut PlanGraph,
    orders: &mut [SortOrderExpr],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < orders.len() {
        orders[i].expression = rewrite_outer_struct_expr(
            graph,
            orders[i].expression,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_window_items(
    graph: &mut PlanGraph,
    items: &mut [WindowItem],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < items.len() {
        items[i].expression = rewrite_outer_struct_expr(
            graph,
            items[i].expression,
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        i += 1;
    }
    Ok(())
}

fn rewrite_outer_struct_kind(
    graph: &mut PlanGraph,
    kind: &mut RelationKind,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<bool> {
    match kind {
        RelationKind::Filter(f) => {
            f.predicate = rewrite_outer_struct_expr(
                graph,
                f.predicate,
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            Ok(true)
        }
        RelationKind::Project(p) => {
            rewrite_outer_struct_select_items(
                graph,
                p.items.as_mut_slice(),
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            Ok(true)
        }
        RelationKind::Join(j) => {
            if let Deferred::Ready(cond) = &mut j.condition {
                rewrite_outer_struct_join_condition(
                    graph,
                    cond,
                    outer_schema,
                    case_sensitive,
                    placeholder_null_type,
                )?;
                Ok(true)
            } else {
                Ok(false)
            }
        }
        RelationKind::Aggregate(agg) => {
            rewrite_outer_struct_expr_list(
                graph,
                agg.grouping.as_mut_slice(),
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            rewrite_outer_struct_expr_list(
                graph,
                agg.aggregates.as_mut_slice(),
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            Ok(true)
        }
        RelationKind::Sort(s) => {
            rewrite_outer_struct_sort_orders(
                graph,
                s.order.as_mut_slice(),
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            Ok(true)
        }
        RelationKind::Window(w) => {
            rewrite_outer_struct_window_items(
                graph,
                w.items.as_mut_slice(),
                outer_schema,
                case_sensitive,
                placeholder_null_type,
            )?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

fn rewrite_outer_struct_in_relation(
    graph: &mut PlanGraph,
    rel_id: RelationId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let Some(mut kind) = graph.relation(rel_id).map(|r| r.kind.clone()) else {
        return Ok(());
    };
    let changed = rewrite_outer_struct_kind(
        graph,
        &mut kind,
        outer_schema,
        case_sensitive,
        placeholder_null_type,
    )?;
    if changed && let Some(rel) = graph.relation_mut(rel_id) {
        rel.kind = kind;
    }
    Ok(())
}

fn drain_subquery_expressions(
    graph: &mut PlanGraph,
    rel_stack: &mut Vec<RelationId>,
    expr_stack: &mut Vec<ExpressionId>,
    expr_visited: &mut [bool],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
    has_outer_struct: &mut bool,
) -> PlanResult<()> {
    while let Some(expr_id) = expr_stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= expr_visited.len() || expr_visited[idx] {
            continue;
        }
        expr_visited[idx] = true;
        let unresolved_opt = inspect_subquery_expression(graph, expr_id, rel_stack, expr_stack);
        if let Some((qualifier, col_name, plan_id, origin)) = unresolved_opt {
            if is_outer_index_sentinel(graph, qualifier.as_slice())
                && let Some(idx_i64) = plan_id
                && idx_i64 >= 0
            {
                let idx = idx_i64 as usize;
                if idx < outer_schema.attributes.len()
                    && graph.symbols().matches(
                        outer_schema.attributes[idx].field.name,
                        col_name,
                        case_sensitive,
                    )
                {
                    let attr_id = outer_schema.attributes[idx].id;
                    let field_opt =
                        find_outer_attribute_field(outer_schema, attr_id, placeholder_null_type);
                    if let Some(slot) = graph.expression_mut(expr_id) {
                        slot.kind = ExpressionKind::OuterReference { attribute: attr_id };
                        if let Some(field) = field_opt {
                            slot.field = Deferred::Ready(field);
                        }
                    }
                    continue;
                }
            }
            let is_struct_path = if qualifier.is_empty() {
                false
            } else {
                find_outer_struct_path_steps(
                    graph,
                    qualifier.as_slice(),
                    col_name,
                    outer_schema,
                    case_sensitive,
                    origin,
                )?
                .is_some()
            };
            if is_struct_path {
                *has_outer_struct = true;
            } else if let Some(attr_id) = find_outer_column_preferring_visible(
                graph,
                outer_schema,
                col_name,
                case_sensitive,
                origin,
            )? {
                let field_opt =
                    find_outer_attribute_field(outer_schema, attr_id, placeholder_null_type);
                if let Some(slot) = graph.expression_mut(expr_id) {
                    slot.kind = ExpressionKind::OuterReference { attribute: attr_id };
                    if let Some(field) = field_opt {
                        slot.field = Deferred::Ready(field);
                    }
                }
            }
        }
    }
    Ok(())
}

fn rewrite_outer_struct_in_relations(
    graph: &mut PlanGraph,
    visited_rels: &[RelationId],
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < visited_rels.len() {
        rewrite_outer_struct_in_relation(
            graph,
            visited_rels[i],
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
        i += 1;
    }
    Ok(())
}

fn bind_outer_refs_in_relation_tree(
    graph: &mut PlanGraph,
    root_rel: RelationId,
    outer_schema: &RelationSchema,
    case_sensitive: bool,
    placeholder_null_type: DataTypeId,
) -> PlanResult<()> {
    let mut rel_stack = vec![root_rel];
    let mut expr_stack = Vec::new();
    let mut visited_rels = Vec::new();
    let mut rel_visited = vec![false; graph.relations().len()];
    let mut expr_visited = vec![false; graph.expressions().len()];
    let mut has_outer_struct = false;
    while !rel_stack.is_empty() || !expr_stack.is_empty() {
        drain_subquery_relations(
            graph,
            &mut rel_stack,
            &mut expr_stack,
            &mut visited_rels,
            rel_visited.as_mut_slice(),
        );
        drain_subquery_expressions(
            graph,
            &mut rel_stack,
            &mut expr_stack,
            expr_visited.as_mut_slice(),
            outer_schema,
            case_sensitive,
            placeholder_null_type,
            &mut has_outer_struct,
        )?;
    }
    if has_outer_struct {
        rewrite_outer_struct_in_relations(
            graph,
            visited_rels.as_slice(),
            outer_schema,
            case_sensitive,
            placeholder_null_type,
        )?;
    }
    Ok(())
}

fn find_outer_attribute_field(
    outer_schema: &RelationSchema,
    attr_id: AttributeId,
    placeholder_null_type: DataTypeId,
) -> Option<Field> {
    let attr = outer_schema.find_attribute(attr_id)?;
    if attr.field.data_type == placeholder_null_type {
        None
    } else {
        Some(attr.field.clone())
    }
}

fn remap_resolve_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

fn infix_arithmetic_display(name: &str) -> Option<&'static str> {
    match name {
        "+" => Some(" + "),
        "-" => Some(" - "),
        "*" => Some(" * "),
        "/" => Some(" / "),
        "%" => Some(" % "),
        _ => None,
    }
}

fn flatten_resolved_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<(ExpressionId, bool)> {
    crate::analysis::helpers::flatten_grouping_expressions(
        graph,
        grouping,
        sail_plan_core::graph::ExprComparePolicy::BoundStructure,
    )
}

fn push_u8_decimal(out: &mut alloc::string::String, n: u8) {
    if n >= 100 {
        out.push_str(digit_str((n / 100) as usize));
        out.push_str(digit_str(((n / 10) % 10) as usize));
        out.push_str(digit_str((n % 10) as usize));
    } else if n >= 10 {
        out.push_str(digit_str((n / 10) as usize));
        out.push_str(digit_str((n % 10) as usize));
    } else {
        out.push_str(digit_str(n as usize));
    }
}

#[expect(clippy::single_char_add_str)]
fn push_i8_decimal(out: &mut alloc::string::String, n: i8) {
    if n < 0 {
        out.push_str("-");
        let abs = (-(n as i16)) as u8;
        push_u8_decimal(out, abs);
    } else {
        push_u8_decimal(out, n as u8);
    }
}

fn digit_str(d: usize) -> &'static str {
    match d {
        0 => "0",
        1 => "1",
        2 => "2",
        3 => "3",
        4 => "4",
        5 => "5",
        6 => "6",
        7 => "7",
        8 => "8",
        _ => "9",
    }
}

enum TypeFormatWork {
    Type(DataTypeId),
    ExitType(DataTypeId),
    FieldType(Field),
    Static(&'static str),
    Symbol(SymbolId),
}

fn is_uuid_metadata_entry(graph: &PlanGraph, key: SymbolId, value: SymbolId) -> bool {
    let Some(ks) = graph.symbols().get(key) else {
        return false;
    };
    if ks != "ARROW:extension:name" {
        return false;
    }
    let Some(vs) = graph.symbols().get(value) else {
        return false;
    };
    vs == "arrow.uuid"
}

fn is_uuid_field_metadata(graph: &PlanGraph, field: &Field) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < field.metadata.entries.len() && !found {
        let key = field.metadata.entries[i].key;
        let value = field.metadata.entries[i].value;
        if is_uuid_metadata_entry(graph, key, value) {
            found = true;
        }
        i += 1;
    }
    found
}

#[expect(clippy::single_char_add_str)]
fn format_spark_sql_type(graph: &PlanGraph, type_id: DataTypeId, out: &mut alloc::string::String) {
    let mut work: Vec<TypeFormatWork> = Vec::new();
    let mut active = vec![false; graph.data_types().len()];
    work.push(TypeFormatWork::Type(type_id));
    while let Some(item) = work.pop() {
        match item {
            TypeFormatWork::ExitType(dt_id) => {
                let idx = dt_id.0 as usize;
                if idx < active.len() {
                    active[idx] = false;
                }
            }
            TypeFormatWork::Static(s) => out.push_str(s),
            TypeFormatWork::Symbol(sym) => {
                if let Some(s) = graph.symbols().get(sym) {
                    out.push_str(s);
                }
            }
            TypeFormatWork::FieldType(field) => {
                if is_uuid_field_metadata(graph, &field) {
                    out.push_str("UUID");
                } else {
                    work.push(TypeFormatWork::Type(field.data_type));
                }
            }
            TypeFormatWork::Type(dt_id) => {
                let idx = dt_id.0 as usize;
                if idx >= active.len() || active[idx] {
                    continue;
                }
                let Some(dt) = graph.data_type(dt_id) else {
                    continue;
                };
                active[idx] = true;
                work.push(TypeFormatWork::ExitType(dt_id));
                match dt {
                    DataType::Null => out.push_str("VOID"),
                    DataType::Boolean => out.push_str("BOOLEAN"),
                    DataType::Int8 => out.push_str("TINYINT"),
                    DataType::Int16 => out.push_str("SMALLINT"),
                    DataType::Int32 => out.push_str("INT"),
                    DataType::Int64 => out.push_str("BIGINT"),
                    DataType::UInt8 => out.push_str("TINYINT"),
                    DataType::UInt16 => out.push_str("SMALLINT"),
                    DataType::UInt32 => out.push_str("INT"),
                    DataType::UInt64 => out.push_str("BIGINT"),
                    DataType::Float16 | DataType::Float32 => out.push_str("FLOAT"),
                    DataType::Float64 => out.push_str("DOUBLE"),
                    DataType::Decimal128 { precision, scale }
                    | DataType::Decimal256 { precision, scale } => {
                        out.push_str("DECIMAL(");
                        push_u8_decimal(out, *precision);
                        out.push_str(",");
                        push_i8_decimal(out, *scale);
                        out.push_str(")");
                    }
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                        out.push_str("STRING");
                    }
                    DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary { .. } => out.push_str("BINARY"),
                    DataType::Date32 | DataType::Date64 => out.push_str("DATE"),
                    DataType::Timestamp { zone, .. } => match zone {
                        sail_plan_core::graph::TimestampZone::Local
                        | sail_plan_core::graph::TimestampZone::Named(_) => {
                            out.push_str("TIMESTAMP");
                        }
                        sail_plan_core::graph::TimestampZone::None => {
                            out.push_str("TIMESTAMP_NTZ");
                        }
                    },
                    DataType::List { item }
                    | DataType::LargeList { item }
                    | DataType::FixedSizeList { item, .. } => {
                        out.push_str("ARRAY<");
                        work.push(TypeFormatWork::Static(">"));
                        work.push(TypeFormatWork::FieldType(item.clone()));
                    }
                    DataType::Map { key, value, .. } => {
                        out.push_str("MAP<");
                        work.push(TypeFormatWork::Static(">"));
                        work.push(TypeFormatWork::FieldType(value.clone()));
                        work.push(TypeFormatWork::Static(","));
                        work.push(TypeFormatWork::FieldType(key.clone()));
                    }
                    DataType::Struct { fields } => {
                        out.push_str("STRUCT<");
                        work.push(TypeFormatWork::Static(">"));
                        let mut i = fields.len();
                        while i > 0 {
                            i -= 1;
                            let f = &fields[i];
                            work.push(TypeFormatWork::FieldType(f.clone()));
                            work.push(TypeFormatWork::Static(":"));
                            work.push(TypeFormatWork::Symbol(f.name));
                            if i > 0 {
                                work.push(TypeFormatWork::Static(","));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}
