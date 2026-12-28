// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, Attribute, AttributeId, BinaryOperator, BinaryOperatorKind, CallArgument,
    CaseExpression, CastExpression, CastNaming, ColumnReference, DataType, DataTypeId, Deferred,
    Distinct, DmlExprScope, Expression, ExpressionId, ExpressionKind, ExpressionProperties, Field,
    Filter, FunctionCall, Generate, GetStructField, GroupingSetExpr, InListExpression, Join,
    JoinCondition, JoinKeyPair, JoinKind, LambdaExpression, LambdaId, LambdaParam, LateralJoin,
    LikeExpression, Limit, Metadata, MonotonicId, Origin, PlanGraph, Project, Relation,
    RelationExtension, RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind,
    Sample, SchemaPivot, SeededRandom, SelectItem, SetOperation, Sort, SortOrderExpr,
    SparkPartitionId, SymbolId, Tail, TimeUnit, TimestampZone, UnaryOperator, UpdateFields, Values,
    WindowExpression, WindowFrameBoundary, WindowItem, WindowRelation, WindowSpec,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, RelationRewriter, require_mapped_expression, require_mapped_relation,
    rewrite_expression, rewrite_relations, rewrite_relations_without_compact,
    set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::dml::{
    CommandExprRewriter, combine_relation_schemas, command_dml_relations, command_primary_input,
    reachable_commands_with_expressions, rewrite_command_expressions,
};
use crate::analysis::helpers::{
    remap_mapped_exprs, remap_mapped_opt_expr, remap_mapped_sort_orders, remap_mapped_window_frame,
};

/// Best-effort bottom-up type propagation run before each function-binding wavefront so
/// arguments of pending `FunctionCall`s carry ready `Field`s.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct PropagateTypes;

fn run_propagate_pass(
    mut graph: PlanGraph,
    boolean_type: DataTypeId,
    int32_type: DataTypeId,
    int64_type: DataTypeId,
    utf8_type: DataTypeId,
    null_type: DataTypeId,
    default_name: SymbolId,
) -> PlanResult<(PlanGraph, bool)> {
    let mut known_lambda_params = collect_known_lambda_params(&graph);
    let inferred =
        infer_lambda_parameter_fields(&mut graph, int32_type, null_type, &mut known_lambda_params);
    let rel_count = graph.relations().len();
    let known_attributes = collect_known_attributes(&graph);
    let mut rewriter = TypeCheckRelationRewriter {
        boolean_type,
        int64_type,
        utf8_type,
        default_name,
        strict: false,
        mapped_rels: vec![None; rel_count],
        rel_has_pending: vec![false; rel_count],
        defer_current_relation: false,
        known_attributes,
        known_lambda_params,
    };
    let graph = run_type_check_graph(graph, &mut rewriter)?;
    Ok((graph, inferred))
}

fn relation_subtree_has_pending_function(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visited_rels = vec![false; graph.relations().len()];
    let mut visited_exprs = vec![false; graph.expressions().len()];
    let mut rel_stack = vec![root];
    let mut expr_stack: Vec<ExpressionId> = Vec::new();
    while let Some(rel_id) = rel_stack.pop() {
        let idx = rel_id.0 as usize;
        if idx < visited_rels.len() && !visited_rels[idx] {
            visited_rels[idx] = true;
            if let Some(rel) = graph.relation(rel_id) {
                rel.kind.push_inputs(&mut rel_stack);
                rel.kind.push_root_expressions(&mut expr_stack);
            }
        }
    }
    let mut found = false;
    while !found {
        match expr_stack.pop() {
            Some(expr_id) => {
                let idx = expr_id.0 as usize;
                if idx < visited_exprs.len() && !visited_exprs[idx] {
                    visited_exprs[idx] = true;
                    if let Some(expr) = graph.expression(expr_id) {
                        if let ExpressionKind::FunctionCall(call) = &expr.kind
                            && call.function.is_pending()
                        {
                            found = true;
                        } else {
                            expr.push_children(&mut expr_stack);
                        }
                    }
                }
            }
            None => break,
        }
    }
    found
}

fn command_inputs_have_pending_fn(
    graph: &PlanGraph,
    mapped: &[Option<RelationId>],
    inputs: &[RelationId],
) -> PlanResult<bool> {
    let mut i = 0usize;
    let mut found = false;
    while i < inputs.len() && !found {
        let mapped_inp = require_mapped_relation(mapped, inputs[i], Origin::none())?;
        if relation_subtree_has_pending_function(graph, mapped_inp) {
            found = true;
        }
        i += 1;
    }
    Ok(found)
}

fn type_check_commands(
    graph: &mut PlanGraph,
    rewriter: &TypeCheckRelationRewriter,
    mapped: &[Option<RelationId>],
    cmd_ids: &[sail_plan_core::graph::CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cmd_ids.len() {
        let cmd_id = cmd_ids[i];
        let inputs_have_pending_fn = if !rewriter.strict {
            let mut inputs = Vec::new();
            if let Some(cmd) = graph.command(cmd_id) {
                cmd.push_input_relations(&mut inputs);
            }
            command_inputs_have_pending_fn(graph, mapped, inputs.as_slice())?
        } else {
            false
        };
        if !inputs_have_pending_fn {
            let (target_schema, source_schema, combined_schema) =
                build_command_type_check_schemas(graph, mapped, cmd_id)?;
            let mut cmd_rewriter = TypeCheckCommandExprRewriter {
                rel_rewriter: rewriter,
                target_schema,
                source_schema,
                combined_schema,
            };
            rewrite_command_expressions(graph, cmd_id, &mut cmd_rewriter)?;
        }
        i += 1;
    }
    Ok(())
}

fn run_type_check_graph(
    mut graph: PlanGraph,
    rewriter: &mut TypeCheckRelationRewriter,
) -> PlanResult<PlanGraph> {
    let cmd_ids = reachable_commands_with_expressions(&graph);
    if !cmd_ids.is_empty() {
        let mapped = rewrite_relations_without_compact(&mut graph, rewriter)?;
        type_check_commands(&mut graph, rewriter, mapped.as_slice(), cmd_ids.as_slice())?;
        set_mapped_relation_root(&mut graph, mapped.as_slice())?;
        graph.compact()
    } else {
        rewrite_relations(graph, rewriter)
    }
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

fn build_command_type_check_schemas(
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

struct TypeCheckCommandExprRewriter<'a> {
    rel_rewriter: &'a TypeCheckRelationRewriter,
    target_schema: RelationSchema,
    source_schema: Option<RelationSchema>,
    combined_schema: RelationSchema,
}

impl TypeCheckCommandExprRewriter<'_> {
    fn rewrite_for_scope(
        &self,
        graph: &mut PlanGraph,
        expr: ExpressionId,
        scope: sail_plan_core::graph::CommandExprScope,
    ) -> PlanResult<ExpressionId> {
        match scope {
            sail_plan_core::graph::CommandExprScope::Scalar => {
                let empty_schema = RelationSchema::new(Vec::new());
                self.rel_rewriter
                    .type_check_expression(graph, expr, &empty_schema)
            }
            sail_plan_core::graph::CommandExprScope::TargetTable => self
                .rel_rewriter
                .type_check_expression(graph, expr, &self.target_schema),
            sail_plan_core::graph::CommandExprScope::TargetAndInput { .. } => self
                .rel_rewriter
                .type_check_expression(graph, expr, &self.combined_schema),
            sail_plan_core::graph::CommandExprScope::Dml(dml_scope) => match dml_scope {
                DmlExprScope::Target => {
                    self.rel_rewriter
                        .type_check_expression(graph, expr, &self.target_schema)
                }
                DmlExprScope::Source => {
                    if let Some(src) = &self.source_schema {
                        return self.rel_rewriter.type_check_expression(graph, expr, src);
                    }
                    self.rel_rewriter
                        .type_check_expression(graph, expr, &self.target_schema)
                }
                DmlExprScope::TargetAndSource => {
                    self.rel_rewriter
                        .type_check_expression(graph, expr, &self.combined_schema)
                }
            },
        }
    }
}

impl CommandExprRewriter for TypeCheckCommandExprRewriter<'_> {
    fn rewrite_expr(
        &mut self,
        graph: &mut PlanGraph,
        _command_id: sail_plan_core::graph::CommandId,
        expr: ExpressionId,
        scope: sail_plan_core::graph::CommandExprScope,
        _allow_default: bool,
    ) -> PlanResult<ExpressionId> {
        self.rewrite_for_scope(graph, expr, scope)
    }
}

impl PropagateTypes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        propagate_ready_in_place(&mut graph);
        if !needs_full_propagate_pass(&graph) {
            return Ok(graph);
        }
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let null_type = graph.add_data_type(DataType::Null)?;
        let default_name = graph.intern_symbol("expression")?;
        let (mut graph, _) = run_propagate_pass(
            graph,
            boolean_type,
            int32_type,
            int64_type,
            utf8_type,
            null_type,
            default_name,
        )?;
        let max_lambda_rounds = graph.expressions().len() + 1;
        let mut lambda_round = 0usize;
        while lambda_round < max_lambda_rounds {
            lambda_round += 1;
            let mut probe_lambdas = collect_known_lambda_params(&graph);
            let inferred = infer_lambda_parameter_fields(
                &mut graph,
                int32_type,
                null_type,
                &mut probe_lambdas,
            );
            if !inferred {
                break;
            }
            let (next_graph, _) = run_propagate_pass(
                graph,
                boolean_type,
                int32_type,
                int64_type,
                utf8_type,
                null_type,
                default_name,
            )?;
            graph = next_graph;
        }
        Ok(graph)
    }
}

fn propagate_ready_in_place(graph: &mut PlanGraph) {
    let mut known_attributes = collect_known_attributes(graph);
    let mut visited = vec![false; graph.expressions().len()];
    let rel_count = graph.relations().len();
    let mut r = 0usize;
    while r < rel_count {
        propagate_relation_in_place(
            graph,
            RelationId(r as u32),
            &mut known_attributes,
            visited.as_mut_slice(),
        );
        r += 1;
    }
    let reachable_commands = graph.reachable_commands();
    let mut cmd_exprs = Vec::new();
    for (i, cmd) in graph.commands().iter().enumerate() {
        if i < reachable_commands.len() && reachable_commands[i] {
            crate::analysis::dml::push_analyzed_command_expressions(cmd, &mut cmd_exprs);
        }
    }
    if !cmd_exprs.is_empty() {
        propagate_exprs_in_place(
            graph,
            cmd_exprs.as_slice(),
            known_attributes.as_slice(),
            visited.as_mut_slice(),
        );
    }
}

fn propagate_relation_in_place(
    graph: &mut PlanGraph,
    rel_id: RelationId,
    known_attributes: &mut Vec<Option<Field>>,
    visited: &mut [bool],
) {
    let Some(rel) = graph.relation(rel_id) else {
        return;
    };
    let mut root_exprs = Vec::new();
    rel.kind.push_root_expressions(&mut root_exprs);
    propagate_exprs_in_place(
        graph,
        root_exprs.as_slice(),
        known_attributes.as_slice(),
        visited,
    );
    update_simple_relation_schema_in_place(graph, rel_id);
    record_relation_attributes(graph, rel_id, known_attributes);
}

fn inspect_expr_for_propagation(
    graph: &PlanGraph,
    id: ExpressionId,
    stack: &mut Vec<ExpressionId>,
) -> Option<AttributeId> {
    let expr = graph.expression(id)?;
    expr.push_children(stack);
    if !is_expr_field_unset_or_null(graph, expr) {
        return None;
    }
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Resolved(attr)) => Some(*attr),
        ExpressionKind::OuterReference { attribute, .. } => Some(*attribute),
        _ => None,
    }
}

fn propagate_exprs_in_place(
    graph: &mut PlanGraph,
    roots: &[ExpressionId],
    known_attributes: &[Option<Field>],
    visited: &mut [bool],
) {
    let mut stack = Vec::with_capacity(roots.len());
    push_expr_slice(&mut stack, roots);
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(attr) = inspect_expr_for_propagation(graph, id, &mut stack)
            && let Some(field) = lookup_known_attribute(known_attributes, attr)
            && let Some(expr_mut) = graph.expression_mut(id)
        {
            expr_mut.field = Deferred::Ready(field);
            expr_mut.properties = Deferred::Ready(ExpressionProperties {
                constant: false,
                volatile: false,
                fallible: false,
            });
        }
    }
}

fn push_expr_slice(stack: &mut Vec<ExpressionId>, roots: &[ExpressionId]) {
    let mut i = 0usize;
    while i < roots.len() {
        stack.push(roots[i]);
        i += 1;
    }
}

fn is_null_data_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(graph.data_type(dt), Some(DataType::Null))
}

fn is_expr_field_unset_or_null(graph: &PlanGraph, expr: &Expression) -> bool {
    match &expr.field {
        Deferred::Pending(_) => true,
        Deferred::Ready(f) => is_null_data_type(graph, f.data_type),
    }
}

fn update_simple_relation_schema_in_place(graph: &mut PlanGraph, rel_id: RelationId) {
    let Some(rel) = graph.relation(rel_id) else {
        return;
    };
    let updates: Option<Vec<(usize, DataTypeId, bool)>> = match (&rel.kind, &rel.schema) {
        (RelationKind::Project(project), Deferred::Ready(schema)) => {
            collect_project_schema_updates(
                graph,
                project.items.as_slice(),
                schema.attributes.as_slice(),
            )
        }
        (
            RelationKind::Filter(Filter { input, .. })
            | RelationKind::Sort(Sort { input, .. })
            | RelationKind::Limit(Limit { input, .. })
            | RelationKind::Tail(Tail { input, .. })
            | RelationKind::Distinct(Distinct { input, .. })
            | RelationKind::Repartition(Repartition { input, .. })
            | RelationKind::Sample(Sample { input, .. })
            | RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias { input, .. }),
            Deferred::Ready(schema),
        ) => collect_passthrough_schema_updates(graph, *input, schema.attributes.as_slice()),
        _ => None,
    };
    if let Some(updates) = updates
        && !updates.is_empty()
        && let Some(rel_mut) = graph.relation_mut(rel_id)
        && let Deferred::Ready(schema) = &mut rel_mut.schema
    {
        apply_schema_attr_updates(schema.attributes.as_mut_slice(), updates.as_slice());
    }
}

fn apply_schema_attr_updates(attributes: &mut [Attribute], updates: &[(usize, DataTypeId, bool)]) {
    let mut u = 0usize;
    while u < updates.len() {
        let (idx, dt, nullable) = updates[u];
        if idx < attributes.len() {
            attributes[idx].field.data_type = dt;
            attributes[idx].field.nullable = nullable;
        }
        u += 1;
    }
}

fn project_item_schema_update(
    graph: &PlanGraph,
    item: &SelectItem,
    attr: &Attribute,
) -> Option<(DataTypeId, bool)> {
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let field = graph.expression_field(*expression)?;
    if is_null_data_type(graph, field.data_type) {
        return None;
    }
    if attr.field.data_type != field.data_type || attr.field.nullable != field.nullable {
        Some((field.data_type, field.nullable))
    } else {
        None
    }
}

fn collect_project_schema_updates(
    graph: &PlanGraph,
    items: &[SelectItem],
    attributes: &[Attribute],
) -> Option<Vec<(usize, DataTypeId, bool)>> {
    if items.len() != attributes.len() {
        return None;
    }
    let mut updates = Vec::new();
    let mut i = 0usize;
    while i < items.len() {
        if let Some((dt, nullable)) = project_item_schema_update(graph, &items[i], &attributes[i]) {
            updates.push((i, dt, nullable));
        }
        i += 1;
    }
    Some(updates)
}

fn passthrough_attr_update(
    graph: &PlanGraph,
    child_attr: &Attribute,
    attr: &Attribute,
) -> Option<(DataTypeId, bool)> {
    let dt = child_attr.field.data_type;
    let nullable = child_attr.field.nullable;
    if is_null_data_type(graph, dt) {
        return None;
    }
    if attr.field.data_type != dt || attr.field.nullable != nullable {
        Some((dt, nullable))
    } else {
        None
    }
}

fn collect_passthrough_schema_updates(
    graph: &PlanGraph,
    input: RelationId,
    attributes: &[Attribute],
) -> Option<Vec<(usize, DataTypeId, bool)>> {
    let child_schema = graph.relation_schema(input)?;
    if child_schema.attributes.len() != attributes.len() {
        return None;
    }
    let mut updates = Vec::new();
    let mut i = 0usize;
    while i < attributes.len() {
        if let Some((dt, nullable)) =
            passthrough_attr_update(graph, &child_schema.attributes[i], &attributes[i])
        {
            updates.push((i, dt, nullable));
        }
        i += 1;
    }
    Some(updates)
}

fn needs_full_propagate_pass(graph: &PlanGraph) -> bool {
    any_reachable_expr_needs_full_propagate(graph) || any_reachable_rel_needs_full_propagate(graph)
}

fn any_reachable_expr_needs_full_propagate(graph: &PlanGraph) -> bool {
    let reachable_exprs = graph.reachable_analyzed_expressions();
    let expressions = graph.expressions();
    let mut i = 0usize;
    while i < expressions.len() {
        if i < reachable_exprs.len()
            && reachable_exprs[i]
            && expr_needs_full_propagate(graph, &expressions[i])
        {
            return true;
        }
        i += 1;
    }
    false
}

fn any_reachable_rel_needs_full_propagate(graph: &PlanGraph) -> bool {
    let reachable_rels = graph.reachable_relations();
    let relations = graph.relations();
    let mut r = 0usize;
    while r < relations.len() {
        if r < reachable_rels.len()
            && reachable_rels[r]
            && relation_needs_full_propagate(graph, &relations[r])
        {
            return true;
        }
        r += 1;
    }
    false
}

fn is_lambda_param_pending_or_null(graph: &PlanGraph, param: &LambdaParam) -> bool {
    match &param.field {
        Deferred::Pending(_) => true,
        Deferred::Ready(field) => is_null_data_type(graph, field.data_type),
    }
}

fn has_pending_lambda_param(graph: &PlanGraph, params: &[LambdaParam]) -> bool {
    let mut p = 0usize;
    let mut found = false;
    while p < params.len() && !found {
        if is_lambda_param_pending_or_null(graph, &params[p]) {
            found = true;
        }
        p += 1;
    }
    found
}

fn expr_needs_full_propagate(graph: &PlanGraph, expr: &Expression) -> bool {
    match &expr.kind {
        ExpressionKind::Lambda(lambda) => {
            has_pending_lambda_param(graph, lambda.parameters.as_slice()) || expr.field.is_pending()
        }
        ExpressionKind::FunctionCall(call) => {
            if call.function.is_pending() {
                false
            } else {
                expr.field.is_pending()
            }
        }
        ExpressionKind::Column(_) => expr.field.is_pending(),
        ExpressionKind::OuterReference { .. } => false,
        ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. } => false,
        _ => expr.field.is_pending() && all_expr_children_have_ready_field(graph, expr),
    }
}

fn all_expr_children_have_ready_field(graph: &PlanGraph, expr: &Expression) -> bool {
    let mut children = Vec::new();
    expr.push_children(&mut children);
    let mut i = 0usize;
    while i < children.len() {
        if let Some(child) = graph.expression(children[i]) {
            if child.field.is_pending() {
                return false;
            }
        } else {
            return false;
        }
        i += 1;
    }
    true
}

fn relation_needs_full_propagate(graph: &PlanGraph, rel: &Relation) -> bool {
    if rel.schema.is_pending() {
        return true;
    }
    match &rel.kind {
        RelationKind::Values(_)
        | RelationKind::Join(_)
        | RelationKind::LateralJoin(_)
        | RelationKind::Aggregate(_)
        | RelationKind::Window(_)
        | RelationKind::SetOperation(_)
        | RelationKind::Generate(_)
        | RelationKind::SchemaPivot(_) => relation_schema_has_null_attr(graph, rel),
        _ => false,
    }
}

fn relation_schema_has_null_attr(graph: &PlanGraph, rel: &Relation) -> bool {
    let Deferred::Ready(schema) = &rel.schema else {
        return true;
    };
    let mut i = 0usize;
    while i < schema.attributes.len() {
        if is_null_data_type(graph, schema.attributes[i].field.data_type) {
            return true;
        }
        i += 1;
    }
    false
}

/// Type-checks expressions and relations, inserts explicit coercions, and establishes `WellTyped`.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved, FunctionsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved, WellTyped),
    preserves(),
)]
pub struct CheckTypes;

impl CheckTypes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let null_type = graph.add_data_type(DataType::Null)?;
        let default_name = graph.intern_symbol("expression")?;
        let mut known_lambda_params = collect_known_lambda_params(&graph);
        let _ = infer_lambda_parameter_fields(
            &mut graph,
            int32_type,
            null_type,
            &mut known_lambda_params,
        );
        let rel_count = graph.relations().len();
        let known_attributes = collect_known_attributes(&graph);
        let mut rewriter = TypeCheckRelationRewriter {
            boolean_type,
            int64_type,
            utf8_type,
            default_name,
            strict: true,
            mapped_rels: vec![None; rel_count],
            rel_has_pending: vec![false; rel_count],
            defer_current_relation: false,
            known_attributes,
            known_lambda_params,
        };
        run_type_check_graph(graph, &mut rewriter)
    }
}

struct TypeCheckRelationRewriter {
    boolean_type: DataTypeId,
    int64_type: DataTypeId,
    utf8_type: DataTypeId,
    default_name: SymbolId,
    strict: bool,
    mapped_rels: Vec<Option<RelationId>>,
    rel_has_pending: Vec<bool>,
    defer_current_relation: bool,
    known_attributes: Vec<Option<Field>>,
    known_lambda_params: Vec<(LambdaId, Field)>,
}

fn collect_lambda_expr_params(params: &[LambdaParam], out: &mut Vec<(LambdaId, Field)>) {
    let mut p = 0;
    while p < params.len() {
        let param_id = params[p].id;
        let ready_field = match &params[p].field {
            Deferred::Ready(field) => Some(field.clone()),
            Deferred::Pending(_) => None,
        };
        if let Some(field) = ready_field {
            upsert_known_lambda_param(out, param_id, field);
        }
        p += 1;
    }
}

fn collect_known_lambda_params(graph: &PlanGraph) -> Vec<(LambdaId, Field)> {
    let mut out = Vec::new();
    let exprs = graph.expressions();
    let mut i = 0;
    while i < exprs.len() {
        if let ExpressionKind::Lambda(lambda) = &exprs[i].kind {
            collect_lambda_expr_params(lambda.parameters.as_slice(), &mut out);
        }
        i += 1;
    }
    out
}

fn upsert_known_lambda_param(known: &mut Vec<(LambdaId, Field)>, id: LambdaId, field: Field) {
    let mut i = 0;
    let mut found = false;
    while i < known.len() && !found {
        if known[i].0 == id {
            known[i].1 = field.clone();
            found = true;
        }
        i += 1;
    }
    if !found {
        known.push((id, field));
    }
}

fn lookup_known_lambda_param(known: &[(LambdaId, Field)], id: LambdaId) -> Option<Field> {
    let mut i = 0;
    let mut found_idx = known.len();
    while i < known.len() {
        if known[i].0.0 == id.0 {
            found_idx = i;
        }
        i += 1;
    }
    if found_idx < known.len() {
        Some(known[found_idx].1.clone())
    } else {
        None
    }
}

fn extract_list_element_field(graph: &PlanGraph, expr_id: ExpressionId) -> Option<Field> {
    let field = graph.expression_field(expr_id)?;
    let dt = graph.data_type(field.data_type)?;
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.clone()),
        _ => None,
    }
}

fn extract_map_kv_fields(graph: &PlanGraph, expr_id: ExpressionId) -> Option<(Field, Field)> {
    let field = graph.expression_field(expr_id)?;
    let dt = graph.data_type(field.data_type)?;
    match dt {
        DataType::Map { key, value, .. } => Some((key.clone(), value.clone())),
        _ => None,
    }
}

#[expect(clippy::manual_map)]
fn clone_opt_expr_field(graph: &PlanGraph, expr_id: ExpressionId) -> Option<Field> {
    match graph.expression_field(expr_id) {
        Some(f) => Some(f.clone()),
        None => None,
    }
}

fn call_higher_order_signature(call: &FunctionCall) -> sail_plan_core::graph::HigherOrderSignature {
    match &call.function {
        Deferred::Pending(syntax) => match syntax.capabilities {
            Deferred::Ready(caps) => caps.higher_order_signature,
            Deferred::Pending(_) => sail_plan_core::graph::HigherOrderSignature::None,
        },
        Deferred::Ready(_) => sail_plan_core::graph::HigherOrderSignature::None,
    }
}

fn collect_hof_updates_for_call(
    graph: &PlanGraph,
    call: &FunctionCall,
    int32_type: DataTypeId,
    updates: &mut Vec<(ExpressionId, Vec<Field>)>,
) {
    let args = call.arguments.as_slice();
    match call_higher_order_signature(call) {
        sail_plan_core::graph::HigherOrderSignature::None => {}
        sail_plan_core::graph::HigherOrderSignature::TransformOrFilter => {
            if args.len() == 2
                && let Some(elem) = extract_list_element_field(graph, args[0].expression)
            {
                let idx_field = Field::new(elem.name, int32_type, false);
                updates.push((args[1].expression, vec![elem, idx_field]));
            }
        }
        sail_plan_core::graph::HigherOrderSignature::ExistsOrForall => {
            if args.len() == 2
                && let Some(elem) = extract_list_element_field(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![elem]));
            }
        }
        sail_plan_core::graph::HigherOrderSignature::ArraySort => {
            if args.len() == 2
                && let Some(elem) = extract_list_element_field(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![elem.clone(), elem]));
            }
        }
        sail_plan_core::graph::HigherOrderSignature::ZipWith => {
            if args.len() == 3
                && let Some(left_e) = extract_list_element_field(graph, args[0].expression)
                && let Some(right_e) = extract_list_element_field(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![left_e, right_e]));
            }
        }
        sail_plan_core::graph::HigherOrderSignature::Aggregate => {
            if (args.len() == 3 || args.len() == 4)
                && let Some(elem) = extract_list_element_field(graph, args[0].expression)
                && let Some(init_field) = clone_opt_expr_field(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![init_field.clone(), elem]));
                if args.len() == 4 {
                    let acc_field = match clone_opt_expr_field(graph, args[2].expression) {
                        Some(f) => f,
                        None => init_field,
                    };
                    updates.push((args[3].expression, vec![acc_field]));
                }
            }
        }
        sail_plan_core::graph::HigherOrderSignature::MapKv => {
            if args.len() == 2
                && let Some((k, v)) = extract_map_kv_fields(graph, args[0].expression)
            {
                updates.push((args[1].expression, vec![k, v]));
            }
        }
        sail_plan_core::graph::HigherOrderSignature::MapZipWith => {
            if args.len() == 3
                && let Some((k1, v1)) = extract_map_kv_fields(graph, args[0].expression)
                && let Some((_k2, v2)) = extract_map_kv_fields(graph, args[1].expression)
            {
                updates.push((args[2].expression, vec![k1, v1, v2]));
            }
        }
    }
}

fn lambda_field_changed(
    current: &Deferred<Field>,
    new_data_type: DataTypeId,
    new_nullable: bool,
) -> bool {
    match current {
        Deferred::Pending(_) => true,
        Deferred::Ready(prev) => {
            if prev.data_type.0 != new_data_type.0 {
                true
            } else {
                prev.nullable != new_nullable
            }
        }
    }
}

fn select_lambda_param_field(
    param_fields: &[Field],
    index: usize,
    null_type: DataTypeId,
) -> Option<Field> {
    if index < param_fields.len() {
        Some(param_fields[index].clone())
    } else if !param_fields.is_empty() {
        Some(Field::new(param_fields[0].name, null_type, true))
    } else {
        None
    }
}

fn apply_lambda_param_update(
    graph: &mut PlanGraph,
    lambda_expr_id: ExpressionId,
    param_fields: &[Field],
    null_type: DataTypeId,
    known: &mut Vec<(LambdaId, Field)>,
) -> bool {
    let mut changed = false;
    if let Some(slot) = graph.expression_mut(lambda_expr_id)
        && let ExpressionKind::Lambda(lambda) = &mut slot.kind
    {
        let mut p = 0;
        while p < lambda.parameters.len() {
            if let Some(mut f) = select_lambda_param_field(param_fields, p, null_type) {
                if let Some(&param_name) = lambda.parameters[p].name.last() {
                    f.name = param_name;
                }
                let field_changed =
                    lambda_field_changed(&lambda.parameters[p].field, f.data_type, f.nullable);
                lambda.parameters[p].field = Deferred::Ready(f.clone());
                upsert_known_lambda_param(known, lambda.parameters[p].id, f);
                if field_changed {
                    changed = true;
                }
            }
            p += 1;
        }
    }
    changed
}

fn infer_lambda_parameter_fields(
    graph: &mut PlanGraph,
    int32_type: DataTypeId,
    null_type: DataTypeId,
    known: &mut Vec<(LambdaId, Field)>,
) -> bool {
    let mut updates: Vec<(ExpressionId, Vec<Field>)> = Vec::new();
    let exprs = graph.expressions();
    let mut i = 0;
    while i < exprs.len() {
        if let ExpressionKind::FunctionCall(call) = &exprs[i].kind {
            collect_hof_updates_for_call(graph, call, int32_type, &mut updates);
        }
        i += 1;
    }
    let mut changed = false;
    let mut u = 0;
    while u < updates.len() {
        let (lambda_expr_id, param_fields) = &updates[u];
        if apply_lambda_param_update(
            graph,
            *lambda_expr_id,
            param_fields.as_slice(),
            null_type,
            known,
        ) {
            changed = true;
        }
        u += 1;
    }
    changed
}

fn record_schema_attributes(
    graph: &PlanGraph,
    schema: &RelationSchema,
    out: &mut Vec<Option<Field>>,
) {
    let mut a = 0;
    while a < schema.attributes.len() {
        let attr = &schema.attributes[a];
        if let Some(dt) = graph.data_type(attr.field.data_type)
            && *dt != DataType::Null
        {
            upsert_known_attribute(out, attr.id, attr.field.clone());
        }
        a += 1;
    }
}

fn collect_known_attributes(graph: &PlanGraph) -> Vec<Option<Field>> {
    let mut out = Vec::new();
    let relations = graph.relations();
    let mut r = 0;
    while r < relations.len() {
        if let Deferred::Ready(schema) = &relations[r].schema {
            record_schema_attributes(graph, schema, &mut out);
        }
        r += 1;
    }
    out
}

fn record_relation_attributes(graph: &PlanGraph, rel_id: RelationId, out: &mut Vec<Option<Field>>) {
    if let Some(rel) = graph.relation(rel_id)
        && let Deferred::Ready(schema) = &rel.schema
    {
        record_schema_attributes(graph, schema, out);
    }
}

fn upsert_known_attribute(known: &mut Vec<Option<Field>>, id: AttributeId, field: Field) {
    let idx = id.0 as usize;
    while known.len() <= idx {
        known.push(None);
    }
    known[idx] = Some(field);
}

fn lookup_known_attribute(known: &[Option<Field>], id: AttributeId) -> Option<Field> {
    let idx = id.0 as usize;
    if idx < known.len() {
        known[idx].clone()
    } else {
        None
    }
}

fn relation_inputs_have_pending(kind: &RelationKind, rel_has_pending: &[bool]) -> bool {
    let mut inputs = Vec::new();
    kind.push_inputs(&mut inputs);
    let mut i = 0usize;
    let mut found = false;
    while i < inputs.len() && !found {
        let idx = inputs[i].0 as usize;
        if idx < rel_has_pending.len() && rel_has_pending[idx] {
            found = true;
        }
        i += 1;
    }
    found
}

fn relation_direct_has_pending_function(graph: &PlanGraph, rel_id: RelationId) -> bool {
    let Some(rel) = graph.relation(rel_id) else {
        return false;
    };
    let mut expr_stack = Vec::new();
    rel.kind.push_root_expressions(&mut expr_stack);
    if expr_stack.is_empty() {
        return false;
    }
    let mut visited = vec![false; graph.expressions().len()];
    let mut found = false;
    while !found {
        match expr_stack.pop() {
            Some(expr_id) => {
                let idx = expr_id.0 as usize;
                if idx < visited.len() && !visited[idx] {
                    visited[idx] = true;
                    if let Some(expr) = graph.expression(expr_id) {
                        if let ExpressionKind::FunctionCall(call) = &expr.kind
                            && call.function.is_pending()
                        {
                            found = true;
                        } else {
                            expr.push_children(&mut expr_stack);
                        }
                    }
                }
            }
            None => break,
        }
    }
    found
}

impl RelationRewriter for TypeCheckRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let input_has_pending = !self.strict
            && relation_inputs_have_pending(&relation.kind, self.rel_has_pending.as_slice());
        self.defer_current_relation = input_has_pending;
        let rewritten = self.rewrite_relation(graph, id, relation, mapped)?;
        self.defer_current_relation = false;
        let has_pending = !self.strict
            && (input_has_pending || relation_direct_has_pending_function(graph, rewritten));
        if !has_pending {
            record_relation_attributes(graph, rewritten, &mut self.known_attributes);
        }
        let idx = id.0 as usize;
        if idx < self.mapped_rels.len() {
            self.mapped_rels[idx] = Some(rewritten);
        }
        if idx < self.rel_has_pending.len() {
            self.rel_has_pending[idx] = has_pending;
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
            RelationKind::Aggregate(agg) => {
                self.type_check_aggregate(graph, agg, relation.schema, mapped, origin)
            }
            RelationKind::Window(window) => {
                self.type_check_window_relation(graph, window, relation.schema, mapped, origin)
            }
            RelationKind::Sort(sort) => self.type_check_sort(graph, sort, mapped, origin),
            RelationKind::Limit(limit) => self.type_check_limit(graph, limit, mapped, origin),
            RelationKind::Distinct(distinct) => {
                self.type_check_distinct(graph, distinct, mapped, origin)
            }
            RelationKind::SetOperation(op) => {
                self.type_check_set_op(graph, op, relation.schema, mapped, origin)
            }
            RelationKind::Generate(gen_node) => {
                self.type_check_generate(graph, gen_node, relation.schema, mapped, origin)
            }
            RelationKind::Repartition(rep) => {
                self.type_check_repartition(graph, rep, mapped, origin)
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
            RelationKind::Extension(ext) => {
                self.type_check_extension(graph, ext, relation.schema, mapped, origin)
            }
            _ => Err(PlanError::ConstraintViolation { origin }),
        }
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
        let (coerced_rows, attrs) = self.coerce_value_rows(
            graph,
            typed_rows,
            existing_schema.attributes.as_slice(),
            origin,
        )?;
        graph.add_relation_detached(Relation {
            kind: RelationKind::Values(Values { rows: coerced_rows }),
            schema: Deferred::Ready(RelationSchema {
                attributes: attrs,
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
            Some(c) => {
                let checked = self.type_check_expression(graph, c, &combined)?;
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
        agg: Aggregate,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, agg.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let grouping = self.type_check_expr_list(graph, agg.grouping.as_slice(), &child_schema)?;
        let aggregates =
            self.type_check_expr_list(graph, agg.aggregates.as_slice(), &child_schema)?;
        let attributes = update_aggregate_schema(
            graph,
            grouping.as_slice(),
            aggregates.as_slice(),
            agg.with_grouping_expressions,
            existing_schema.attributes.as_slice(),
        );
        graph.add_relation_detached(Relation {
            kind: RelationKind::Aggregate(Aggregate {
                input: mapped_input,
                grouping,
                aggregates,
                aggregate_aliases: agg.aggregate_aliases,
                having: None,
                with_grouping_expressions: agg.with_grouping_expressions,
                mode: agg.mode,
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
        let on_exprs = match distinct.on_exprs {
            Some(exprs) => {
                Some(self.type_check_expr_list(graph, exprs.as_slice(), &child_schema)?)
            }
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

    fn type_check_generate(
        &mut self,
        graph: &mut PlanGraph,
        gen_node: Generate,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let mapped_input = require_mapped_relation(mapped, gen_node.input, origin)?;
        let child_schema = graph.require_relation_schema(mapped_input, origin)?.clone();
        let Deferred::Ready(existing_schema) = schema else {
            return Err(PlanError::InvalidStorage { origin });
        };
        let generator = self.type_check_expression(graph, gen_node.generator, &child_schema)?;
        let attributes = update_generate_schema(
            graph,
            generator,
            gen_node.outer,
            &child_schema,
            existing_schema.attributes.as_slice(),
        )?;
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
                metadata: existing_schema.metadata,
            }),
            origin,
        })
    }

    fn type_check_repartition(
        &mut self,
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
            RepartitionKind::Hash(exprs) => RepartitionKind::Hash(self.type_check_expr_list(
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

    fn type_check_seeded_random(
        &mut self,
        graph: &mut PlanGraph,
        node: SeededRandom,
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
            kind: RelationKind::SeededRandom(SeededRandom {
                input: mapped_input,
                column_name: node.column_name,
                seed: node.seed,
            }),
            schema: Deferred::Ready(schema),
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
        ext: RelationExtension,
        schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let inputs = remap_relation_list(mapped, ext.inputs.as_slice(), origin)?;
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
}

impl TypeCheckRelationRewriter {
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
        let Deferred::Ready(cond) = join.condition else {
            return Err(PlanError::ConstraintViolation { origin });
        };
        let equi_keys = self.type_check_join_keys(
            graph,
            cond.equi_keys.as_slice(),
            &left_schema,
            &right_schema,
            origin,
        )?;
        let filter = match cond.filter {
            Some(f) => {
                let checked = self.type_check_expression(graph, f, &combined)?;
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
                    null_aware: cond.null_aware,
                }),
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            schema: Deferred::Ready(out_schema),
            origin,
        })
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
        let l = self.type_check_expression(graph, pair.left, left_schema)?;
        let r = self.type_check_expression(graph, pair.right, right_schema)?;
        let (l, r) = self.coerce_join_key_pair(graph, l, r, origin)?;
        Ok(JoinKeyPair {
            left: l,
            right: r,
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
        let l_dt = match graph.expression_field(left) {
            Some(f) => f.data_type,
            None => return Ok((left, right)),
        };
        let r_dt = match graph.expression_field(right) {
            Some(f) => f.data_type,
            None => return Ok((left, right)),
        };
        if l_dt == r_dt {
            return Ok((left, right));
        }
        let Some(common) = find_comparison_type(graph, l_dt, r_dt)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
        Ok((left, right))
    }

    fn type_check_set_op(
        &self,
        graph: &mut PlanGraph,
        op: SetOperation,
        existing_schema: Deferred<RelationSchema>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let left = require_mapped_relation(mapped, op.left, origin)?;
        let right = require_mapped_relation(mapped, op.right, origin)?;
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
                    kind: op.kind,
                    is_all: op.is_all,
                    by_name: op.by_name,
                    allow_missing_columns: op.allow_missing_columns,
                }),
                schema: Deferred::Ready(existing),
                origin,
            });
        }
        if left_schema.attributes.len() != right_schema.attributes.len() {
            return Err(PlanError::InvalidProjection { origin });
        }
        let (common_types, out_attrs, need_left_cast, need_right_cast) = compute_set_op_columns(
            graph,
            left_schema.attributes.as_slice(),
            right_schema.attributes.as_slice(),
            existing.attributes.as_slice(),
            origin,
        )?;
        let left = if need_left_cast {
            wrap_cast_projection(graph, left, &left_schema, common_types.as_slice(), origin)?
        } else {
            left
        };
        let right = if need_right_cast {
            wrap_cast_projection(graph, right, &right_schema, common_types.as_slice(), origin)?
        } else {
            right
        };
        graph.add_relation_detached(Relation {
            kind: RelationKind::SetOperation(SetOperation {
                left,
                right,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            }),
            schema: Deferred::Ready(RelationSchema::new(out_attrs)),
            origin,
        })
    }

    fn coerce_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: Vec<Vec<ExpressionId>>,
        existing_attrs: &[Attribute],
        origin: Origin,
    ) -> PlanResult<(Vec<Vec<ExpressionId>>, Vec<Attribute>)> {
        let (col_types, col_nullable) =
            compute_value_row_column_types(graph, rows.as_slice(), existing_attrs)?;
        let coerced_rows = self.coerce_all_value_rows(graph, rows, col_types.as_slice(), origin)?;
        let attrs = build_value_row_attributes(
            graph,
            coerced_rows.as_slice(),
            existing_attrs,
            col_types.as_slice(),
            col_nullable.as_slice(),
        );
        Ok((coerced_rows, attrs))
    }

    fn coerce_all_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: Vec<Vec<ExpressionId>>,
        col_types: &[DataTypeId],
        origin: Origin,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut coerced_rows = Vec::with_capacity(rows.len());
        for row in rows {
            coerced_rows.push(self.coerce_single_value_row(
                graph,
                row.as_slice(),
                col_types,
                origin,
            )?);
        }
        Ok(coerced_rows)
    }

    fn coerce_single_value_row(
        &self,
        graph: &mut PlanGraph,
        row: &[ExpressionId],
        col_types: &[DataTypeId],
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(row.len());
        for (c, &expr_id) in row.iter().enumerate() {
            if c < col_types.len() && graph.expression_field(expr_id).is_some() {
                out.push(wrap_cast(
                    graph,
                    expr_id,
                    col_types[c],
                    self.default_name,
                    origin,
                )?);
            } else {
                out.push(expr_id);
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
        let mut attrs = child_schema.attributes.clone();
        let offset = child_schema.attributes.len();
        for (i, item) in items.iter().enumerate() {
            let (win_item, attr) = self.type_check_single_window_item(
                graph,
                item,
                child_schema,
                existing_attributes.get(offset + i),
            )?;
            attrs.push(attr);
            typed.push(win_item);
        }
        Ok((typed, attrs))
    }

    fn type_check_single_window_item(
        &self,
        graph: &mut PlanGraph,
        item: &WindowItem,
        child_schema: &RelationSchema,
        existing: Option<&Attribute>,
    ) -> PlanResult<(WindowItem, Attribute)> {
        let expr = self.type_check_expression(graph, item.expression, child_schema)?;
        let id = match existing {
            Some(a) => a.id,
            None => graph.allocate_attribute_id()?,
        };
        let (dt, nullable, metadata) = window_item_type(graph, expr, existing, self.int64_type);
        Ok((
            WindowItem {
                expression: expr,
                alias: item.alias,
            },
            Attribute {
                id,
                field: Field::new(item.alias, dt, nullable).with_metadata(metadata),
            },
        ))
    }

    fn type_check_sort_orders(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpr],
        child_schema: &RelationSchema,
    ) -> PlanResult<Vec<SortOrderExpr>> {
        let mut out = Vec::with_capacity(orders.len());
        for order in orders {
            out.push(SortOrderExpr {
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
        exprs: &[ExpressionId],
        child_schema: &RelationSchema,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        for &e in exprs {
            out.push(self.type_check_expression(graph, e, child_schema)?);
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
                let out_metadata = if existing_attribute.field.metadata.entries.is_empty() {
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

    fn type_check_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        input_schema: &RelationSchema,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = TypeCheckExpressionRewriter {
            input_schema,
            types: self,
        };
        rewrite_expression(graph, root, false, &mut rewriter)
    }
}

struct TypeCheckExpressionRewriter<'a> {
    input_schema: &'a RelationSchema,
    types: &'a TypeCheckRelationRewriter,
}

impl ExpressionRewriter for TypeCheckExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let types = self.types;
        match expression.kind {
            ExpressionKind::Literal(typed_value) => {
                let nullable = typed_value.value.is_none();
                graph.add_expression(Expression {
                    kind: ExpressionKind::Literal(typed_value),
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        typed_value.data_type,
                        nullable,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Column(ColumnReference::Resolved(attribute_id)) => {
                let Some(attribute) = self.input_schema.find_attribute(attribute_id) else {
                    return Err(PlanError::UnresolvedColumn { origin });
                };
                if types.defer_current_relation {
                    return graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                        origin,
                    ));
                }
                graph.add_expression(Expression {
                    kind: ExpressionKind::Column(ColumnReference::Resolved(attribute_id)),
                    field: Deferred::Ready(attribute.field.clone()),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::Column(_) => Err(PlanError::ConstraintViolation { origin }),
            ExpressionKind::OuterReference { attribute } => {
                let field =
                    match lookup_known_attribute(types.known_attributes.as_slice(), attribute) {
                        Some(known) => Deferred::Ready(known),
                        None => match expression.field {
                            Deferred::Ready(f) => Deferred::Ready(f),
                            Deferred::Pending(_) => {
                                if types.strict {
                                    Deferred::Ready(Field::new(
                                        types.default_name,
                                        types.int64_type,
                                        true,
                                    ))
                                } else {
                                    Deferred::pending()
                                }
                            }
                        },
                    };
                graph.add_expression(Expression {
                    kind: ExpressionKind::OuterReference { attribute },
                    field,
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::Alias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => types.type_check_unary(graph, operator, child, mapped, origin),
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => types.type_check_binary(graph, operator, left, right, mapped, origin),
            ExpressionKind::Cast(cast) => types.type_check_cast(graph, cast, mapped, origin),
            ExpressionKind::Case(case) => types.type_check_case(graph, case, mapped, origin),
            ExpressionKind::InList(in_list) => {
                types.type_check_in_list(graph, in_list, mapped, origin)
            }
            ExpressionKind::Like(like) => types.type_check_like(graph, like, mapped, origin),
            ExpressionKind::GetStructField(get) => {
                types.type_check_get_struct_field(graph, get, mapped, origin)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                types.type_check_extract_value(graph, child, extraction, mapped, origin)
            }
            ExpressionKind::UpdateFields(update) => {
                types.type_check_update_fields(graph, update, mapped, origin)
            }
            ExpressionKind::FunctionCall(call) => types.type_check_function_call(
                graph,
                call,
                expression.field,
                expression.properties,
                mapped,
                origin,
            ),
            ExpressionKind::Window(window) => {
                types.type_check_window_expr(graph, window, mapped, origin)
            }
            ExpressionKind::Lambda(lambda) => {
                let body = require_mapped_expression(mapped, lambda.body, origin)?;
                let mut parameters = Vec::with_capacity(lambda.parameters.len());
                let mut p = 0;
                while p < lambda.parameters.len() {
                    let param = &lambda.parameters[p];
                    let field = match &param.field {
                        Deferred::Ready(f) => Deferred::Ready(f.clone()),
                        Deferred::Pending(_) => {
                            match lookup_known_lambda_param(
                                types.known_lambda_params.as_slice(),
                                param.id,
                            ) {
                                Some(f) => Deferred::Ready(f),
                                None => Deferred::pending(),
                            }
                        }
                    };
                    parameters.push(LambdaParam {
                        name: param.name.clone(),
                        id: param.id,
                        field,
                    });
                    p += 1;
                }
                let field = match clone_expression_field(graph, body) {
                    Some(f) => Deferred::Ready(f),
                    None => Deferred::pending(),
                };
                let mut properties = combine_optional_expr_properties(
                    graph,
                    ExpressionProperties::pure_total(),
                    body,
                );
                properties.constant = false;
                graph.add_expression(Expression {
                    kind: ExpressionKind::Lambda(LambdaExpression { parameters, body }),
                    field,
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::LambdaVariable { name, id } => {
                let field = match id {
                    Some(lid) => {
                        match lookup_known_lambda_param(types.known_lambda_params.as_slice(), lid) {
                            Some(known) => Deferred::Ready(known),
                            None => expression.field,
                        }
                    }
                    None => expression.field,
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::LambdaVariable { name, id },
                    field,
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::GroupingSet(grouping) => {
                types.type_check_grouping_set(graph, grouping, mapped, origin)
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_typecheck_subquery(types.mapped_rels.as_slice(), subquery);
                graph.add_expression(Expression {
                    kind: ExpressionKind::Exists { subquery, negated },
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        types.boolean_type,
                        false,
                    )),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let lhs = require_mapped_expression(mapped, lhs, origin)?;
                let subquery = remap_typecheck_subquery(types.mapped_rels.as_slice(), subquery);
                let mut properties = combine_optional_expr_properties(
                    graph,
                    ExpressionProperties::pure_total(),
                    lhs,
                );
                properties.constant = false;
                graph.add_expression(Expression {
                    kind: ExpressionKind::InSubquery {
                        expression: lhs,
                        subquery,
                        negated,
                    },
                    field: Deferred::Ready(Field::new(
                        types.default_name,
                        types.boolean_type,
                        true,
                    )),
                    properties: Deferred::Ready(properties),
                    origin,
                })
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_typecheck_subquery(types.mapped_rels.as_slice(), subquery);
                let sub_field = match graph.relation_schema(subquery) {
                    Some(schema) => match schema.attributes.first() {
                        Some(attr) => {
                            let metadata = strip_column_metadata(graph, &attr.field.metadata);
                            Field {
                                name: attr.field.name,
                                data_type: attr.field.data_type,
                                nullable: true,
                                metadata,
                            }
                        }
                        None => return Err(PlanError::InvalidProjection { origin }),
                    },
                    None => return Err(PlanError::InvalidStorage { origin }),
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::ScalarSubquery { subquery },
                    field: Deferred::Ready(sub_field),
                    properties: Deferred::Ready(ExpressionProperties::pure_total()),
                    origin,
                })
            }
            ExpressionKind::DefaultColumnValue => {
                let null_type = graph.add_data_type(DataType::Null)?;
                graph.add_expression(Expression {
                    kind: ExpressionKind::DefaultColumnValue,
                    field: Deferred::Ready(Field::new(types.default_name, null_type, true)),
                    properties: Deferred::Ready(ExpressionProperties::constant_total()),
                    origin,
                })
            }
            ExpressionKind::Wildcard { qualifier } => graph.add_expression(Expression {
                kind: ExpressionKind::Wildcard { qualifier },
                field: Deferred::Ready(Field::new(types.default_name, types.int64_type, false)),
                properties: Deferred::Ready(ExpressionProperties::constant_total()),
                origin,
            }),
            ExpressionKind::TableArgument { relation } => graph.add_expression(Expression {
                kind: ExpressionKind::TableArgument { relation },
                field: Deferred::Ready(Field::new(types.default_name, types.int64_type, false)),
                properties: Deferred::Ready(ExpressionProperties::pure_total()),
                origin,
            }),
            _ => Err(PlanError::ConstraintViolation { origin }),
        }
    }
}

impl TypeCheckRelationRewriter {
    fn type_check_unary(
        &self,
        graph: &mut PlanGraph,
        operator: UnaryOperator,
        child: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, child, origin)?;
        if graph.expression_field(child).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Unary {
                    operator,
                    expression: child,
                },
                origin,
            ));
        }
        let (child_field, _) = graph.require_expression_field_and_properties(child, origin)?;
        let child_type_id = child_field.data_type;
        let child_nullable = child_field.nullable;
        let child_metadata = child_field.metadata.clone();
        let Some(child_data_type) = graph.data_type(child_type_id) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let child_data_type = child_data_type.clone();
        let (child, result_type, result_nullable, result_metadata) = match operator {
            UnaryOperator::Not => {
                let child = self.coerce_to_boolean(graph, child, &child_data_type, origin)?;
                (child, self.boolean_type, child_nullable, Metadata::empty())
            }
            UnaryOperator::IsNull
            | UnaryOperator::IsNotNull
            | UnaryOperator::IsUnknown
            | UnaryOperator::IsNotUnknown => (child, self.boolean_type, false, Metadata::empty()),
            UnaryOperator::IsTrue
            | UnaryOperator::IsNotTrue
            | UnaryOperator::IsFalse
            | UnaryOperator::IsNotFalse => {
                let child = self.coerce_to_boolean(graph, child, &child_data_type, origin)?;
                (child, self.boolean_type, false, Metadata::empty())
            }
            UnaryOperator::Negate => {
                let metadata = strip_column_metadata(graph, &child_metadata);
                (child, child_type_id, child_nullable, metadata)
            }
            UnaryOperator::BitwiseNot => (child, child_type_id, child_nullable, Metadata::empty()),
        };
        let child_properties = require_expression_properties(graph, child, origin)?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Unary {
                operator,
                expression: child,
            },
            field: Deferred::Ready(
                Field::new(self.default_name, result_type, result_nullable)
                    .with_metadata(result_metadata),
            ),
            properties: Deferred::Ready(child_properties),
            origin,
        })
    }

    fn type_check_binary(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let left = require_mapped_expression(mapped, left, origin)?;
        let right = require_mapped_expression(mapped, right, origin)?;
        if graph.expression_field(left).is_none() || graph.expression_field(right).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator,
                    left,
                    right,
                },
                origin,
            ));
        }
        let (left_field, _) = graph.require_expression_field_and_properties(left, origin)?;
        let left_type_id = left_field.data_type;
        let left_nullable = left_field.nullable;
        let (right_field, _) = graph.require_expression_field_and_properties(right, origin)?;
        let right_type_id = right_field.data_type;
        let right_nullable = right_field.nullable;
        let (left, right, result_type, result_nullable, extra_fallible) = match operator.kind() {
            BinaryOperatorKind::Logical => self.type_check_binary_logical(
                graph,
                left,
                right,
                left_nullable,
                right_nullable,
                origin,
            )?,
            BinaryOperatorKind::Comparison => self.type_check_binary_comparison(
                graph,
                left,
                right,
                left_type_id,
                right_type_id,
                left_nullable || right_nullable,
                origin,
            )?,
            BinaryOperatorKind::NullSafeComparison => self.type_check_binary_comparison(
                graph,
                left,
                right,
                left_type_id,
                right_type_id,
                false,
                origin,
            )?,
            BinaryOperatorKind::Arithmetic => self.type_check_binary_arithmetic(
                graph,
                operator,
                left,
                right,
                left_type_id,
                right_type_id,
                left_nullable,
                right_nullable,
                origin,
            )?,
            BinaryOperatorKind::Bitwise => self.type_check_binary_bitwise(
                graph,
                left,
                right,
                left_type_id,
                right_type_id,
                left_nullable,
                right_nullable,
                origin,
            )?,
            BinaryOperatorKind::StringConcat => {
                let left = wrap_cast(graph, left, self.utf8_type, self.default_name, origin)?;
                let right = wrap_cast(graph, right, self.utf8_type, self.default_name, origin)?;
                (
                    left,
                    right,
                    self.utf8_type,
                    left_nullable || right_nullable,
                    false,
                )
            }
            BinaryOperatorKind::Regex => {
                let left = wrap_cast(graph, left, self.utf8_type, self.default_name, origin)?;
                let right = wrap_cast(graph, right, self.utf8_type, self.default_name, origin)?;
                (
                    left,
                    right,
                    self.boolean_type,
                    left_nullable || right_nullable,
                    false,
                )
            }
        };
        let left_properties = require_expression_properties(graph, left, origin)?;
        let right_properties = require_expression_properties(graph, right, origin)?;
        let mut properties = match operator {
            BinaryOperator::And if matches!(literal_bool_state(graph, left), Some(Some(false))) => {
                left_properties
            }
            BinaryOperator::Or if matches!(literal_bool_state(graph, left), Some(Some(true))) => {
                left_properties
            }
            _ => left_properties.combine(right_properties),
        };
        properties.fallible = properties.fallible || extra_fallible;
        graph.add_expression(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            field: Deferred::Ready(Field::new(self.default_name, result_type, result_nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_binary_logical(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        left_nullable: bool,
        right_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let left_data_type = expression_data_type(graph, left)?;
        let right_data_type = expression_data_type(graph, right)?;
        let left = self.coerce_to_boolean(graph, left, &left_data_type, origin)?;
        let right = self.coerce_to_boolean(graph, right, &right_data_type, origin)?;
        Ok((
            left,
            right,
            self.boolean_type,
            left_nullable || right_nullable,
            false,
        ))
    }

    fn type_check_binary_comparison(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        left_type_id: DataTypeId,
        right_type_id: DataTypeId,
        result_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let Some(common) = find_comparison_type(graph, left_type_id, right_type_id)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
        Ok((left, right, self.boolean_type, result_nullable, false))
    }

    #[expect(clippy::too_many_arguments)]
    fn type_check_binary_arithmetic(
        &self,
        graph: &mut PlanGraph,
        operator: BinaryOperator,
        left: ExpressionId,
        right: ExpressionId,
        left_type_id: DataTypeId,
        right_type_id: DataTypeId,
        left_nullable: bool,
        right_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let left_dt = expression_data_type(graph, left)?;
        let right_dt = expression_data_type(graph, right)?;
        if is_temporal_or_interval(&left_dt) || is_temporal_or_interval(&right_dt) {
            let result_type = if is_temporal_or_interval(&left_dt) {
                left_type_id
            } else {
                right_type_id
            };
            return Ok((
                left,
                right,
                result_type,
                left_nullable || right_nullable,
                false,
            ));
        }
        let Some(common) = find_common_type(graph, left_type_id, right_type_id)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
        let division_or_modulo =
            matches!(operator, BinaryOperator::Divide | BinaryOperator::Modulo);
        let result_type = if operator == BinaryOperator::Divide && is_integer_type(graph, common) {
            graph.add_data_type(DataType::Float64)?
        } else {
            common
        };
        let (left, right) = if result_type != common {
            (
                wrap_cast(graph, left, result_type, self.default_name, origin)?,
                wrap_cast(graph, right, result_type, self.default_name, origin)?,
            )
        } else {
            (left, right)
        };
        Ok((
            left,
            right,
            result_type,
            left_nullable || right_nullable || division_or_modulo,
            division_or_modulo && graph.context().semantic.ansi_mode,
        ))
    }

    #[expect(clippy::too_many_arguments)]
    fn type_check_binary_bitwise(
        &self,
        graph: &mut PlanGraph,
        left: ExpressionId,
        right: ExpressionId,
        left_type_id: DataTypeId,
        right_type_id: DataTypeId,
        left_nullable: bool,
        right_nullable: bool,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId, DataTypeId, bool, bool)> {
        let Some(common) = find_common_type(graph, left_type_id, right_type_id)? else {
            return Err(PlanError::TypeMismatch { origin });
        };
        let left = wrap_cast(graph, left, common, self.default_name, origin)?;
        let right = wrap_cast(graph, right, common, self.default_name, origin)?;
        Ok((left, right, common, left_nullable || right_nullable, false))
    }

    fn type_check_case(
        &self,
        graph: &mut PlanGraph,
        case: CaseExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let operand = remap_mapped_opt_expr(case.operand, mapped, origin)?;
        let when_then = remap_case_pairs(case.when_then.as_slice(), mapped, origin)?;
        let else_expr = remap_mapped_opt_expr(case.else_expr, mapped, origin)?;

        if !are_case_children_ready(graph, operand, when_then.as_slice(), else_expr) {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Case(CaseExpression {
                    operand,
                    when_then,
                    else_expr,
                }),
                origin,
            ));
        }

        let (mut common_then, mut nullable) = compute_case_then_common_type(
            graph,
            when_then.as_slice(),
            else_expr.is_none(),
            origin,
        )?;
        if let Some(el) = else_expr {
            let (f, _) = graph.require_expression_field_and_properties(el, origin)?;
            let dt = f.data_type;
            nullable = nullable || f.nullable;
            common_then = match common_then {
                None => Some(dt),
                Some(prev) => find_common_type(graph, prev, dt)?,
            };
        }
        let Some(result_type) = common_then else {
            return Err(PlanError::TypeMismatch { origin });
        };

        let coerced_when_then =
            self.coerce_case_branches(graph, operand, when_then.as_slice(), result_type, origin)?;
        let else_expr = match else_expr {
            Some(el) => Some(wrap_cast(
                graph,
                el,
                result_type,
                self.default_name,
                origin,
            )?),
            None => None,
        };
        let properties = combine_case_properties(
            graph,
            operand,
            coerced_when_then.as_slice(),
            else_expr,
            origin,
        )?;
        graph.add_expression(Expression {
            kind: ExpressionKind::Case(CaseExpression {
                operand,
                when_then: coerced_when_then,
                else_expr,
            }),
            field: Deferred::Ready(Field::new(self.default_name, result_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn coerce_case_branches(
        &self,
        graph: &mut PlanGraph,
        operand: Option<ExpressionId>,
        when_then: &[(ExpressionId, ExpressionId)],
        result_type: DataTypeId,
        origin: Origin,
    ) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
        let mut coerced = Vec::with_capacity(when_then.len());
        for &(when_expr, then_expr) in when_then {
            let pair = self.coerce_single_case_branch(
                graph,
                operand,
                when_expr,
                then_expr,
                result_type,
                origin,
            )?;
            coerced.push(pair);
        }
        Ok(coerced)
    }

    fn coerce_single_case_branch(
        &self,
        graph: &mut PlanGraph,
        operand: Option<ExpressionId>,
        when_expr: ExpressionId,
        then_expr: ExpressionId,
        result_type: DataTypeId,
        origin: Origin,
    ) -> PlanResult<(ExpressionId, ExpressionId)> {
        let when_expr = match operand {
            Some(op) => {
                let op_dt = graph
                    .require_expression_field_and_properties(op, origin)?
                    .0
                    .data_type;
                let w_dt = graph
                    .require_expression_field_and_properties(when_expr, origin)?
                    .0
                    .data_type;
                match find_common_type(graph, op_dt, w_dt)? {
                    Some(common) => wrap_cast(graph, when_expr, common, self.default_name, origin)?,
                    None => when_expr,
                }
            }
            None => {
                let w_dt = expression_data_type(graph, when_expr)?;
                self.coerce_to_boolean(graph, when_expr, &w_dt, origin)?
            }
        };
        let then_expr = wrap_cast(graph, then_expr, result_type, self.default_name, origin)?;
        Ok((when_expr, then_expr))
    }

    fn type_check_in_list(
        &self,
        graph: &mut PlanGraph,
        in_list: InListExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let expr = require_mapped_expression(mapped, in_list.expression, origin)?;
        let list = remap_mapped_exprs(in_list.list.as_slice(), mapped, origin)?;
        if graph.expression_field(expr).is_none() || !all_fields_ready(graph, list.as_slice()) {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::InList(InListExpression {
                    expression: expr,
                    list,
                    negated: in_list.negated,
                }),
                origin,
            ));
        }
        let (expr_field, _) = graph.require_expression_field_and_properties(expr, origin)?;
        let expr_dt = expr_field.data_type;
        let expr_null = expr_field.nullable;
        let (common, nullable) =
            compute_in_list_common_type(graph, expr_dt, expr_null, list.as_slice(), origin)?;
        let expr = wrap_cast(graph, expr, common, self.default_name, origin)?;
        let coerced_list =
            coerce_expr_list(graph, list.as_slice(), common, self.default_name, origin)?;
        let expr_props = require_expression_properties(graph, expr, origin)?;
        let properties =
            combine_expr_list_properties(graph, expr_props, coerced_list.as_slice(), origin)?;
        graph.add_expression(Expression {
            kind: ExpressionKind::InList(InListExpression {
                expression: expr,
                list: coerced_list,
                negated: in_list.negated,
            }),
            field: Deferred::Ready(Field::new(self.default_name, self.boolean_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_like(
        &self,
        graph: &mut PlanGraph,
        like: LikeExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let expr = require_mapped_expression(mapped, like.expression, origin)?;
        let pattern = require_mapped_expression(mapped, like.pattern, origin)?;
        if graph.expression_field(expr).is_none() || graph.expression_field(pattern).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::Like(LikeExpression {
                    expression: expr,
                    pattern,
                    negated: like.negated,
                    escape_char: like.escape_char,
                    case_insensitive: like.case_insensitive,
                    is_similar_to: like.is_similar_to,
                }),
                origin,
            ));
        }
        let (ef, ep) = graph.require_expression_field_and_properties(expr, origin)?;
        let e_null = ef.nullable;
        let (pf, pp) = graph.require_expression_field_and_properties(pattern, origin)?;
        let p_null = pf.nullable;
        let nullable = e_null || p_null;
        let combined_props = ep.combine(pp);
        graph.add_expression(Expression {
            kind: ExpressionKind::Like(LikeExpression {
                expression: expr,
                pattern,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            }),
            field: Deferred::Ready(Field::new(self.default_name, self.boolean_type, nullable)),
            properties: Deferred::Ready(combined_props),
            origin,
        })
    }

    fn type_check_cast(
        &self,
        graph: &mut PlanGraph,
        cast: CastExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, cast.expression, origin)?;
        let Some(child_field) = clone_expression_field(graph, child) else {
            return graph.add_expression(Expression::new(
                ExpressionKind::Cast(CastExpression {
                    expression: child,
                    target_type: cast.target_type,
                    naming: cast.naming,
                    is_try: cast.is_try,
                }),
                origin,
            ));
        };
        let child_properties = require_expression_properties(graph, child, origin)?;
        let ansi_mode = graph.context().semantic.ansi_mode;
        let nullable = if ansi_mode {
            child_field.nullable || cast.is_try
        } else {
            true
        };
        let cast_fallible = !cast.is_try
            && ansi_mode
            && !is_infallible_widening_cast(graph, child_field.data_type, cast.target_type);
        let fallible = child_properties.fallible || cast_fallible;
        let properties = ExpressionProperties {
            volatile: child_properties.volatile,
            fallible,
            constant: child_properties.constant,
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::Cast(CastExpression {
                expression: child,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            field: Deferred::Ready(Field::new(self.default_name, cast.target_type, nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_get_struct_field(
        &self,
        graph: &mut PlanGraph,
        get: GetStructField,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, get.expression, origin)?;
        let Some(child_field) = clone_expression_field(graph, child) else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::GetStructField(GetStructField {
                    expression: child,
                    field_index: get.field_index,
                    field_name: get.field_name,
                }),
                origin,
            ));
        };
        let props = require_expression_properties(graph, child, origin)?;
        let member = lookup_struct_member(graph, child_field.data_type, get.field_index, origin)?;
        let nullable = child_field.nullable || member.nullable;
        graph.add_expression(Expression {
            kind: ExpressionKind::GetStructField(GetStructField {
                expression: child,
                field_index: get.field_index,
                field_name: get.field_name,
            }),
            field: Deferred::Ready(Field {
                name: member.name,
                data_type: member.data_type,
                nullable,
                metadata: member.metadata,
            }),
            properties: Deferred::Ready(props),
            origin,
        })
    }

    fn type_check_extract_value(
        &self,
        graph: &mut PlanGraph,
        child: ExpressionId,
        extraction: ExpressionId,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let child = require_mapped_expression(mapped, child, origin)?;
        let extraction = require_mapped_expression(mapped, extraction, origin)?;
        let Some(child_field) = graph.expression_field(child).cloned() else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        };
        if graph.expression_field(extraction).is_none() {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        }
        let Some(child_dt) = graph.data_type(child_field.data_type).cloned() else {
            return Err(PlanError::InvalidIndex { origin });
        };
        if !self.strict && child_dt == DataType::Null {
            return graph.add_expression(Expression::new(
                ExpressionKind::ExtractValue { child, extraction },
                origin,
            ));
        }
        let result_field = resolve_extract_value_field(
            graph,
            &child_dt,
            child_field.nullable,
            extraction,
            self.default_name,
            origin,
        )?;
        let extraction = coerce_map_extraction_key(graph, &child_dt, extraction, origin)?;
        let cp = require_expression_properties(graph, child, origin)?;
        let ep = require_expression_properties(graph, extraction, origin)?;
        graph.add_expression(Expression {
            kind: ExpressionKind::ExtractValue { child, extraction },
            field: Deferred::Ready(result_field),
            properties: Deferred::Ready(cp.combine(ep)),
            origin,
        })
    }

    fn type_check_update_fields(
        &self,
        graph: &mut PlanGraph,
        update: UpdateFields,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let struct_expr = require_mapped_expression(mapped, update.struct_expr, origin)?;
        let value_expr = remap_mapped_opt_expr(update.value_expr, mapped, origin)?;
        let Some(struct_field) = graph.expression_field(struct_expr).cloned() else {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::UpdateFields(UpdateFields {
                    struct_expr,
                    field_path: update.field_path,
                    value_expr,
                }),
                origin,
            ));
        };
        if let Some(v) = value_expr
            && graph.expression_field(v).is_none()
        {
            if self.strict {
                return Err(PlanError::InvalidStorage { origin });
            }
            return graph.add_expression(Expression::new(
                ExpressionKind::UpdateFields(UpdateFields {
                    struct_expr,
                    field_path: update.field_path,
                    value_expr,
                }),
                origin,
            ));
        }
        let fields = match graph.data_type(struct_field.data_type) {
            Some(dt) => match dt.as_struct_fields() {
                Some(fields) => fields.to_vec(),
                None => {
                    if !self.strict {
                        return graph.add_expression(Expression::new(
                            ExpressionKind::UpdateFields(UpdateFields {
                                struct_expr,
                                field_path: update.field_path,
                                value_expr,
                            }),
                            origin,
                        ));
                    }
                    return Err(PlanError::TypeMismatch { origin });
                }
            },
            None => {
                if !self.strict {
                    return graph.add_expression(Expression::new(
                        ExpressionKind::UpdateFields(UpdateFields {
                            struct_expr,
                            field_path: update.field_path,
                            value_expr,
                        }),
                        origin,
                    ));
                }
                return Err(PlanError::TypeMismatch { origin });
            }
        };
        let case_sensitive = graph.context().semantic.case_sensitive;
        let new_fields = compute_updated_struct_fields(
            graph,
            fields,
            update.field_path.as_slice(),
            value_expr,
            case_sensitive,
        )?;
        let new_dt = graph.add_data_type(DataType::Struct { fields: new_fields })?;
        let mut properties = require_expression_properties(graph, struct_expr, origin)?;
        if let Some(v) = value_expr {
            let v_props = require_expression_properties(graph, v, origin)?;
            properties = properties.combine(v_props);
        }
        graph.add_expression(Expression {
            kind: ExpressionKind::UpdateFields(UpdateFields {
                struct_expr,
                field_path: update.field_path,
                value_expr,
            }),
            field: Deferred::Ready(Field::new(self.default_name, new_dt, struct_field.nullable)),
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_window_expr(
        &self,
        graph: &mut PlanGraph,
        window: WindowExpression,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let function = require_mapped_expression(mapped, window.function, origin)?;
        let spec = match window.spec {
            WindowSpec::Named(s) => WindowSpec::Named(s),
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
        let field = match graph.expression_field(function) {
            Some(f) => Deferred::Ready(f.clone()),
            None if !self.strict => Deferred::pending(),
            None => return Err(PlanError::InvalidStorage { origin }),
        };
        let properties = combine_window_properties(graph, function, &spec);
        graph.add_expression(Expression {
            kind: ExpressionKind::Window(WindowExpression { function, spec }),
            field,
            properties: Deferred::Ready(properties),
            origin,
        })
    }

    fn type_check_grouping_set(
        &self,
        graph: &mut PlanGraph,
        grouping: GroupingSetExpr,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let remapped = match grouping {
            GroupingSetExpr::Rollup(items) => {
                GroupingSetExpr::Rollup(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
            }
            GroupingSetExpr::Cube(items) => {
                GroupingSetExpr::Cube(remap_mapped_exprs(items.as_slice(), mapped, origin)?)
            }
            GroupingSetExpr::GroupingSets(sets) => {
                let mut out = Vec::with_capacity(sets.len());
                for set in sets {
                    out.push(remap_mapped_exprs(set.as_slice(), mapped, origin)?);
                }
                GroupingSetExpr::GroupingSets(out)
            }
        };
        graph.add_expression(Expression {
            kind: ExpressionKind::GroupingSet(remapped),
            field: Deferred::Ready(Field::new(self.default_name, self.int64_type, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })
    }

    fn type_check_function_call(
        &self,
        graph: &mut PlanGraph,
        call: FunctionCall,
        existing_field: Deferred<Field>,
        existing_props: Deferred<ExpressionProperties>,
        mapped: &[Option<ExpressionId>],
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let filter = remap_mapped_opt_expr(call.filter, mapped, origin)?;
        let order_by = remap_mapped_sort_orders(call.order_by.as_slice(), mapped, origin)?;
        let Deferred::Ready(function_id) = call.function else {
            if self.strict {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            let remapped_fn = match call.function {
                Deferred::Pending(mut syntax) => {
                    syntax.filter = remap_mapped_opt_expr(syntax.filter, mapped, origin)?;
                    syntax.order_by =
                        remap_mapped_sort_orders(syntax.order_by.as_slice(), mapped, origin)?;
                    Deferred::Pending(syntax)
                }
                other => other,
            };
            let remapped_args =
                remap_call_args_preserve_names(call.arguments.as_slice(), mapped, origin)?;
            return graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: remapped_fn,
                    arguments: remapped_args,
                    argument_constants: call.argument_constants,
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter,
                    order_by,
                }),
                field: existing_field,
                properties: existing_props,
                origin,
            });
        };

        // Every bound function call carries its ready `Field` and `ExpressionProperties` from the
        // unified function binder. Re-combine with mapped children so wrapped volatile/fallible
        // arguments always propagate to the enclosing call.
        if let (Deferred::Ready(field), Deferred::Ready(props)) = (existing_field, existing_props) {
            let Some(fn_def) = graph.resources().function(function_id) else {
                return Err(PlanError::UnresolvedFunction { origin });
            };
            let fn_options = fn_def.options;
            let remapped_args =
                remap_call_args_preserve_names(call.arguments.as_slice(), mapped, origin)?;
            let mut volatile = props.volatile;
            if !fn_options.deterministic {
                volatile = true;
            }
            let mut fallible = props.fallible || fn_options.fallible;
            let mut constant = props.constant && fn_options.foldable && fn_options.deterministic;
            if volatile {
                constant = false;
            }
            for arg in &remapped_args {
                if let Some(arg_expr) = graph.expression(arg.expression)
                    && let Deferred::Ready(p) = arg_expr.properties
                {
                    volatile = volatile || p.volatile;
                    fallible = fallible || p.fallible;
                    constant = constant && p.constant;
                }
            }
            for ord in &order_by {
                if let Some(ord_expr) = graph.expression(ord.expression)
                    && let Deferred::Ready(p) = ord_expr.properties
                {
                    volatile = volatile || p.volatile;
                    fallible = fallible || p.fallible;
                    constant = constant && p.constant;
                }
            }
            if let Some(f_id) = filter
                && let Some(f_expr) = graph.expression(f_id)
                && let Deferred::Ready(p) = f_expr.properties
            {
                volatile = volatile || p.volatile;
                fallible = fallible || p.fallible;
                constant = constant && p.constant;
            }
            if volatile {
                constant = false;
            }
            let combined_props = ExpressionProperties {
                volatile,
                fallible,
                constant,
            };
            return graph.add_expression(Expression {
                kind: ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function: Deferred::Ready(function_id),
                    arguments: remapped_args,
                    argument_constants: call.argument_constants,
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter,
                    order_by,
                }),
                field: Deferred::Ready(field),
                properties: Deferred::Ready(combined_props),
                origin,
            });
        }

        Err(PlanError::UnresolvedFunction { origin })
    }

    fn coerce_to_boolean(
        &self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        data_type: &DataType,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        if *data_type == DataType::Null {
            wrap_cast(graph, id, self.boolean_type, self.default_name, origin)
        } else if *data_type == DataType::Boolean {
            Ok(id)
        } else {
            Err(PlanError::TypeMismatch { origin })
        }
    }
}

fn compute_set_op_columns(
    graph: &mut PlanGraph,
    left_attrs: &[Attribute],
    right_attrs: &[Attribute],
    existing_attrs: &[Attribute],
    origin: Origin,
) -> PlanResult<(Vec<DataTypeId>, Vec<Attribute>, bool, bool)> {
    let mut common_types = Vec::with_capacity(left_attrs.len());
    let mut out_attrs = Vec::with_capacity(left_attrs.len());
    let mut need_left_cast = false;
    let mut need_right_cast = false;
    for i in 0..left_attrs.len() {
        let (common, out_attr, l_cast, r_cast) = compute_single_set_op_column(
            graph,
            &left_attrs[i],
            &right_attrs[i],
            existing_attrs.get(i),
            origin,
        )?;
        if l_cast {
            need_left_cast = true;
        }
        if r_cast {
            need_right_cast = true;
        }
        common_types.push(common);
        out_attrs.push(out_attr);
    }
    Ok((common_types, out_attrs, need_left_cast, need_right_cast))
}

fn compute_single_set_op_column(
    graph: &mut PlanGraph,
    l_attr: &Attribute,
    r_attr: &Attribute,
    existing: Option<&Attribute>,
    origin: Origin,
) -> PlanResult<(DataTypeId, Attribute, bool, bool)> {
    let Some(common) = find_common_type(graph, l_attr.field.data_type, r_attr.field.data_type)?
    else {
        return Err(PlanError::TypeMismatch { origin });
    };
    let out_id = match existing {
        Some(a) => a.id,
        None => graph.allocate_attribute_id()?,
    };
    let out_attr = Attribute {
        id: out_id,
        field: Field {
            name: l_attr.field.name,
            data_type: common,
            nullable: l_attr.field.nullable || r_attr.field.nullable,
            metadata: l_attr.field.metadata.clone(),
        },
    };
    Ok((
        common,
        out_attr,
        l_attr.field.data_type != common,
        r_attr.field.data_type != common,
    ))
}

fn compute_value_row_column_types(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing_attrs: &[Attribute],
) -> PlanResult<(Vec<DataTypeId>, Vec<bool>)> {
    let mut col_types = Vec::with_capacity(existing_attrs.len());
    let mut col_nullable = Vec::with_capacity(existing_attrs.len());
    for (c, attr) in existing_attrs.iter().enumerate() {
        let (dt, nullable) =
            compute_single_value_column_type(graph, rows, c, attr.field.data_type)?;
        col_types.push(dt);
        col_nullable.push(nullable);
    }
    Ok((col_types, col_nullable))
}

fn compute_single_value_column_type(
    graph: &mut PlanGraph,
    rows: &[Vec<ExpressionId>],
    col_idx: usize,
    default_type: DataTypeId,
) -> PlanResult<(DataTypeId, bool)> {
    let mut common: Option<DataTypeId> = None;
    let mut nullable = false;
    for row in rows {
        let (next_common, next_null) =
            step_value_column_type(graph, row.as_slice(), col_idx, common, nullable)?;
        common = next_common;
        nullable = next_null;
    }
    Ok((common.unwrap_or(default_type), nullable))
}

fn step_value_column_type(
    graph: &mut PlanGraph,
    row: &[ExpressionId],
    col_idx: usize,
    common: Option<DataTypeId>,
    nullable: bool,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let Some(&expr_id) = row.get(col_idx) else {
        return Ok((common, nullable));
    };
    let Some(field) = graph.expression_field(expr_id) else {
        return Ok((common, nullable));
    };
    let field_type = field.data_type;
    let next_null = nullable || field.nullable;
    let next_common = match common {
        None => Some(field_type),
        Some(prev) => find_common_type(graph, prev, field_type)?,
    };
    Ok((next_common, next_null))
}

fn build_single_value_row_attribute(
    graph: &PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing: &Attribute,
    col_idx: usize,
    data_type: DataTypeId,
    nullable: bool,
) -> Attribute {
    let metadata = if existing.field.metadata.entries.is_empty() {
        common_value_column_type_metadata(graph, rows, col_idx)
    } else {
        existing.field.metadata.clone()
    };
    Attribute {
        id: existing.id,
        field: Field {
            name: existing.field.name,
            data_type,
            nullable,
            metadata,
        },
    }
}

fn build_value_row_attributes(
    graph: &PlanGraph,
    rows: &[Vec<ExpressionId>],
    existing_attrs: &[Attribute],
    col_types: &[DataTypeId],
    col_nullable: &[bool],
) -> Vec<Attribute> {
    let mut attrs = Vec::with_capacity(existing_attrs.len());
    let mut c = 0usize;
    while c < existing_attrs.len() {
        attrs.push(build_single_value_row_attribute(
            graph,
            rows,
            &existing_attrs[c],
            c,
            col_types[c],
            col_nullable[c],
        ));
        c += 1;
    }
    attrs
}

fn metadata_entries_equal(a: &Metadata, b: &Metadata) -> bool {
    if a.entries.len() != b.entries.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.entries.len() {
        if a.entries[i].key != b.entries[i].key || a.entries[i].value != b.entries[i].value {
            return false;
        }
        i += 1;
    }
    true
}

fn value_cell_type_metadata(
    graph: &PlanGraph,
    row: &[ExpressionId],
    col_idx: usize,
) -> Option<Metadata> {
    let expr_id = *row.get(col_idx)?;
    let field = graph.expression_field(expr_id)?;
    let dt = graph.data_type(field.data_type)?;
    if *dt == DataType::Null {
        None
    } else {
        Some(strip_column_metadata(graph, &field.metadata))
    }
}

fn step_value_column_type_metadata(
    candidate: Option<Metadata>,
    conflict: bool,
    next: Option<Metadata>,
) -> (Option<Metadata>, bool) {
    let Some(meta) = next else {
        return (candidate, conflict);
    };
    match candidate {
        None => (Some(meta), conflict),
        Some(prev) => {
            let next_conflict = conflict || !metadata_entries_equal(&prev, &meta);
            (Some(prev), next_conflict)
        }
    }
}

fn common_value_column_type_metadata(
    graph: &PlanGraph,
    rows: &[Vec<ExpressionId>],
    col_idx: usize,
) -> Metadata {
    let mut candidate: Option<Metadata> = None;
    let mut conflict = false;
    let mut r = 0usize;
    while r < rows.len() && !conflict {
        let next = value_cell_type_metadata(graph, rows[r].as_slice(), col_idx);
        let (next_candidate, next_conflict) =
            step_value_column_type_metadata(candidate, conflict, next);
        candidate = next_candidate;
        conflict = next_conflict;
        r += 1;
    }
    if conflict {
        Metadata::empty()
    } else {
        match candidate {
            Some(meta) => meta,
            None => Metadata::empty(),
        }
    }
}

fn compute_case_then_common_type(
    graph: &mut PlanGraph,
    when_then: &[(ExpressionId, ExpressionId)],
    initial_nullable: bool,
    origin: Origin,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let mut common: Option<DataTypeId> = None;
    let mut nullable = initial_nullable;
    for &(_, then_expr) in when_then {
        let (next_common, next_null) =
            step_common_expr_type(graph, common, nullable, then_expr, origin)?;
        common = next_common;
        nullable = next_null;
    }
    Ok((common, nullable))
}

fn step_common_expr_type(
    graph: &mut PlanGraph,
    common: Option<DataTypeId>,
    nullable: bool,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(Option<DataTypeId>, bool)> {
    let (f, _) = graph.require_expression_field_and_properties(expr, origin)?;
    let dt = f.data_type;
    let next_null = nullable || f.nullable;
    let next_common = match common {
        None => Some(dt),
        Some(prev) => find_common_type(graph, prev, dt)?,
    };
    Ok((next_common, next_null))
}

fn compute_in_list_common_type(
    graph: &mut PlanGraph,
    mut common: DataTypeId,
    mut nullable: bool,
    list: &[ExpressionId],
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    for &item in list {
        let (next_common, next_null) =
            step_in_list_common_type(graph, common, nullable, item, origin)?;
        common = next_common;
        nullable = next_null;
    }
    Ok((common, nullable))
}

fn step_in_list_common_type(
    graph: &mut PlanGraph,
    common: DataTypeId,
    nullable: bool,
    item: ExpressionId,
    origin: Origin,
) -> PlanResult<(DataTypeId, bool)> {
    let (f, _) = graph.require_expression_field_and_properties(item, origin)?;
    let dt = f.data_type;
    let next_null = nullable || f.nullable;
    let Some(next_common) = find_comparison_type(graph, common, dt)? else {
        return Err(PlanError::TypeMismatch { origin });
    };
    Ok((next_common, next_null))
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

fn remap_case_pairs(
    pairs: &[(ExpressionId, ExpressionId)],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(pairs.len());
    for &(w, t) in pairs {
        out.push((
            require_mapped_expression(mapped, w, origin)?,
            require_mapped_expression(mapped, t, origin)?,
        ));
    }
    Ok(out)
}

fn are_case_children_ready(
    graph: &PlanGraph,
    operand: Option<ExpressionId>,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
) -> bool {
    if let Some(op) = operand
        && graph.expression_field(op).is_none()
    {
        return false;
    }
    if let Some(el) = else_expr
        && graph.expression_field(el).is_none()
    {
        return false;
    }
    for &(w, t) in when_then {
        if graph.expression_field(w).is_none() || graph.expression_field(t).is_none() {
            return false;
        }
    }
    true
}

fn all_fields_ready(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    for &id in exprs {
        if graph.expression_field(id).is_none() {
            return false;
        }
    }
    true
}

fn remap_call_args_preserve_names(
    args: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    for arg in args {
        out.push(CallArgument {
            name: arg.name,
            expression: require_mapped_expression(mapped, arg.expression, origin)?,
        });
    }
    Ok(out)
}

fn read_ready_expression_meta(
    graph: &PlanGraph,
    id: ExpressionId,
) -> Option<(DataTypeId, SymbolId, bool, ExpressionProperties)> {
    let expr = graph.expression(id)?;
    let Deferred::Ready(f) = &expr.field else {
        return None;
    };
    let Deferred::Ready(p) = &expr.properties else {
        return None;
    };
    Some((f.data_type, f.name, f.nullable, *p))
}

fn coerce_map_extraction_key(
    graph: &mut PlanGraph,
    child_dt: &DataType,
    extraction: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let key_type = match child_dt {
        DataType::Map { key, .. } => key.data_type,
        _ => return Ok(extraction),
    };
    let Some((ext_dt, ext_name, ext_nullable, ext_props)) =
        read_ready_expression_meta(graph, extraction)
    else {
        return Ok(extraction);
    };
    if ext_dt == key_type {
        return Ok(extraction);
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    let is_try = !ansi_mode;
    let fallible = ext_props.fallible || ansi_mode;
    let properties = ExpressionProperties {
        volatile: ext_props.volatile,
        fallible,
        constant: ext_props.constant,
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: extraction,
            target_type: key_type,
            naming: CastNaming::Cast,
            is_try,
        }),
        field: Deferred::Ready(Field::new(ext_name, key_type, ext_nullable || is_try)),
        properties: Deferred::Ready(properties),
        origin,
    })
}

enum FieldLookupResult {
    NotFound,
    Ambiguous,
    Found(Field),
}

enum ListStructFieldResult {
    NotStructField,
    MissingField,
    AmbiguousField,
    Found(Field),
}

fn try_resolve_list_struct_field(
    graph: &mut PlanGraph,
    item: &Field,
    extraction: ExpressionId,
) -> PlanResult<ListStructFieldResult> {
    let Some(sym) = extract_utf8_literal_symbol(graph, extraction) else {
        return Ok(ListStructFieldResult::NotStructField);
    };
    let Some(DataType::Struct { fields }) = graph.data_type(item.data_type) else {
        return Ok(ListStructFieldResult::NotStructField);
    };
    let case_sensitive = graph.context().semantic.case_sensitive;
    let member = match find_unique_field_by_symbol(
        graph.symbols(),
        fields.as_slice(),
        sym,
        case_sensitive,
    ) {
        FieldLookupResult::Found(member) => member,
        FieldLookupResult::NotFound => return Ok(ListStructFieldResult::MissingField),
        FieldLookupResult::Ambiguous => return Ok(ListStructFieldResult::AmbiguousField),
    };
    let item_sym = graph.intern_symbol("item")?;
    Ok(ListStructFieldResult::Found(Field::new(
        item_sym,
        member.data_type,
        item.nullable || member.nullable,
    )))
}

fn resolve_extract_value_field(
    graph: &mut PlanGraph,
    child_dt: &DataType,
    child_nullable: bool,
    extraction: ExpressionId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Field> {
    match child_dt {
        DataType::List { item } => match try_resolve_list_struct_field(graph, item, extraction)? {
            ListStructFieldResult::Found(elem_field) => {
                let dt = graph.add_data_type(DataType::List { item: elem_field })?;
                Ok(Field::new(default_name, dt, child_nullable))
            }
            ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
            ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
            ListStructFieldResult::NotStructField => Ok(Field {
                name: default_name,
                data_type: item.data_type,
                nullable: true,
                metadata: item.metadata.clone(),
            }),
        },
        DataType::LargeList { item } => {
            match try_resolve_list_struct_field(graph, item, extraction)? {
                ListStructFieldResult::Found(elem_field) => {
                    let dt = graph.add_data_type(DataType::LargeList { item: elem_field })?;
                    Ok(Field::new(default_name, dt, child_nullable))
                }
                ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
                ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
                ListStructFieldResult::NotStructField => Ok(Field {
                    name: default_name,
                    data_type: item.data_type,
                    nullable: true,
                    metadata: item.metadata.clone(),
                }),
            }
        }
        DataType::FixedSizeList { item, length } => {
            match try_resolve_list_struct_field(graph, item, extraction)? {
                ListStructFieldResult::Found(elem_field) => {
                    let dt = graph.add_data_type(DataType::FixedSizeList {
                        item: elem_field,
                        length: *length,
                    })?;
                    Ok(Field::new(default_name, dt, child_nullable))
                }
                ListStructFieldResult::MissingField => Err(PlanError::UnresolvedColumn { origin }),
                ListStructFieldResult::AmbiguousField => Err(PlanError::AmbiguousColumn { origin }),
                ListStructFieldResult::NotStructField => Ok(Field {
                    name: default_name,
                    data_type: item.data_type,
                    nullable: true,
                    metadata: item.metadata.clone(),
                }),
            }
        }
        DataType::Map { value, .. } => Ok(Field {
            name: default_name,
            data_type: value.data_type,
            nullable: true,
            metadata: value.metadata.clone(),
        }),
        DataType::Struct { fields } => {
            let case_sensitive = graph.context().semantic.case_sensitive;
            let member = match find_struct_member_by_extraction(
                graph,
                fields.as_slice(),
                extraction,
                case_sensitive,
            ) {
                FieldLookupResult::Found(member) => member,
                FieldLookupResult::NotFound => return Err(PlanError::UnresolvedColumn { origin }),
                FieldLookupResult::Ambiguous => return Err(PlanError::AmbiguousColumn { origin }),
            };
            let nullable = child_nullable || member.nullable;
            Ok(Field {
                name: member.name,
                data_type: member.data_type,
                nullable,
                metadata: member.metadata,
            })
        }
        _ => Err(PlanError::TypeMismatch { origin }),
    }
}

fn window_item_type(
    graph: &PlanGraph,
    expr: ExpressionId,
    existing: Option<&Attribute>,
    fallback: DataTypeId,
) -> (DataTypeId, bool, Metadata) {
    if let Some(f) = graph.expression_field(expr) {
        let meta = strip_column_metadata(graph, &f.metadata);
        return (f.data_type, f.nullable, meta);
    }
    if let Some(a) = existing {
        return (
            a.field.data_type,
            a.field.nullable,
            a.field.metadata.clone(),
        );
    }
    (fallback, true, Metadata::empty())
}

fn find_struct_member_by_extraction(
    graph: &PlanGraph,
    fields: &[Field],
    extraction: ExpressionId,
    case_sensitive: bool,
) -> FieldLookupResult {
    let Some(sym) = extract_utf8_literal_symbol(graph, extraction) else {
        return FieldLookupResult::NotFound;
    };
    find_unique_field_by_symbol(graph.symbols(), fields, sym, case_sensitive)
}

fn extract_utf8_literal_symbol(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Literal(tv) = expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match val {
        sail_plan_core::graph::Value::Utf8(s) => Some(*s),
        _ => None,
    }
}

fn find_unique_field_by_symbol(
    symbols: &sail_plan_core::graph::SymbolTable,
    fields: &[Field],
    target: SymbolId,
    case_sensitive: bool,
) -> FieldLookupResult {
    let mut matched: Option<Field> = None;
    let mut count = 0usize;
    for field in fields {
        if symbols.matches(field.name, target, case_sensitive) {
            count += 1;
            if count == 1 {
                matched = Some(field.clone());
            }
        }
    }
    if count > 1 {
        FieldLookupResult::Ambiguous
    } else if let Some(field) = matched {
        FieldLookupResult::Found(field)
    } else {
        FieldLookupResult::NotFound
    }
}

fn compute_updated_struct_fields(
    graph: &PlanGraph,
    fields: Vec<Field>,
    field_path: &[SymbolId],
    value_expr: Option<ExpressionId>,
    case_sensitive: bool,
) -> PlanResult<Vec<Field>> {
    let Some(&target_name) = field_path.last() else {
        return Ok(fields);
    };
    match value_expr {
        Some(val_id) => {
            let val_field =
                graph
                    .expression_field(val_id)
                    .cloned()
                    .ok_or(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    })?;
            let new_field = Field {
                name: target_name,
                data_type: val_field.data_type,
                nullable: val_field.nullable,
                metadata: val_field.metadata,
            };
            Ok(replace_or_append_struct_field(
                graph,
                fields,
                new_field,
                target_name,
                case_sensitive,
            ))
        }
        None => Ok(drop_struct_field(
            graph,
            fields,
            target_name,
            case_sensitive,
        )),
    }
}

fn replace_or_append_struct_field(
    graph: &PlanGraph,
    fields: Vec<Field>,
    new_field: Field,
    target_name: SymbolId,
    case_sensitive: bool,
) -> Vec<Field> {
    let symbols = graph.symbols();
    let mut out = Vec::with_capacity(fields.len() + 1);
    let mut replaced = false;
    for field in fields {
        if !replaced && symbols.matches(field.name, target_name, case_sensitive) {
            out.push(new_field.clone());
            replaced = true;
        } else {
            out.push(field);
        }
    }
    if !replaced {
        out.push(new_field);
    }
    out
}

fn drop_struct_field(
    graph: &PlanGraph,
    fields: Vec<Field>,
    target_name: SymbolId,
    case_sensitive: bool,
) -> Vec<Field> {
    let symbols = graph.symbols();
    let mut kept = Vec::with_capacity(fields.len());
    for field in fields {
        if !symbols.matches(field.name, target_name, case_sensitive) {
            kept.push(field);
        }
    }
    kept
}

fn flatten_typed_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<(ExpressionId, bool)> {
    crate::analysis::helpers::flatten_grouping_expressions(
        graph,
        grouping,
        sail_plan_core::graph::ExprComparePolicy::BoundStructure,
    )
}

fn update_aggregate_schema(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    aggregates: &[ExpressionId],
    with_grouping: bool,
    existing: &[Attribute],
) -> Vec<Attribute> {
    let agg_len = aggregates.len();
    let existing_group_len = if with_grouping && existing.len() >= agg_len {
        existing.len() - agg_len
    } else {
        0
    };
    let flat = if with_grouping {
        flatten_typed_grouping(graph, grouping)
    } else {
        Vec::new()
    };
    let mut selected_groups: Vec<(ExpressionId, bool)> = Vec::with_capacity(existing_group_len);
    let dedup_extra_groups = flat.len() > existing_group_len;
    let mut f = 0usize;
    while f < flat.len() && selected_groups.len() < existing_group_len {
        let (expr_id, force_nullable) = flat[f];
        let skip = dedup_extra_groups
            && has_prior_grouping_output_alias(graph, selected_groups.as_slice(), expr_id);
        if !skip {
            selected_groups.push((expr_id, force_nullable));
        }
        f += 1;
    }

    let mut attrs = Vec::with_capacity(existing.len());
    let mut g = 0usize;
    while g < existing_group_len {
        let updated = if g < selected_groups.len() {
            let (expr_id, force_nullable) = selected_groups[g];
            let mut attr = update_attr_from_expr_opt(graph, &existing[g], Some(expr_id), true);
            if force_nullable {
                attr.field.nullable = true;
            }
            attr
        } else {
            existing[g].clone()
        };
        attrs.push(updated);
        g += 1;
    }
    let mut a = 0usize;
    while a < agg_len {
        let idx = existing_group_len + a;
        if idx < existing.len() {
            let attr = update_attr_from_expr_opt(graph, &existing[idx], Some(aggregates[a]), false);
            attrs.push(attr);
        }
        a += 1;
    }
    attrs
}

fn has_prior_grouping_output_alias(
    graph: &PlanGraph,
    selected: &[(ExpressionId, bool)],
    needle: ExpressionId,
) -> bool {
    let mut i = 0usize;
    while i < selected.len() {
        if sail_plan_core::graph::exprs_equal_bound_display_key(graph, selected[i].0, needle) {
            return true;
        }
        i += 1;
    }
    false
}

fn update_attr_from_expr_opt(
    graph: &PlanGraph,
    attr: &Attribute,
    expr_opt: Option<ExpressionId>,
    is_grouping: bool,
) -> Attribute {
    let Some(id) = expr_opt else {
        return attr.clone();
    };
    let Some(f) = graph.expression_field(id) else {
        return attr.clone();
    };
    let metadata = if attr.field.metadata.entries.is_empty() {
        if is_grouping {
            f.metadata.clone()
        } else {
            strip_column_metadata(graph, &f.metadata)
        }
    } else {
        attr.field.metadata.clone()
    };
    Attribute {
        id: attr.id,
        field: Field {
            name: attr.field.name,
            data_type: f.data_type,
            nullable: f.nullable,
            metadata,
        },
    }
}

fn update_generate_schema(
    graph: &mut PlanGraph,
    generator: ExpressionId,
    outer: bool,
    child_schema: &RelationSchema,
    existing: &[Attribute],
) -> PlanResult<Vec<Attribute>> {
    let mut attrs = child_schema.attributes.clone();
    let offset = child_schema.attributes.len();
    let out_types = compute_generator_output_types(graph, generator, outer)?;
    let mut j = 0;
    let mut i = offset;
    while i < existing.len() {
        let attr = if j < out_types.len() {
            let (dt, nullable, ref meta) = out_types[j];
            Attribute {
                id: existing[i].id,
                field: Field {
                    name: existing[i].field.name,
                    data_type: dt,
                    nullable,
                    metadata: meta.clone(),
                },
            }
        } else {
            update_attr_from_expr_opt(graph, &existing[i], Some(generator), false)
        };
        attrs.push(attr);
        i += 1;
        j += 1;
    }
    Ok(attrs)
}

fn generator_call_shape(
    graph: &PlanGraph,
    function: &Deferred<sail_plan_core::graph::FunctionId, sail_plan_core::graph::FunctionSyntax>,
) -> sail_plan_core::graph::GeneratorOutputShape {
    match function {
        Deferred::Pending(syntax) => match syntax.capabilities {
            Deferred::Ready(caps) => caps.generator_shape,
            Deferred::Pending(_) => sail_plan_core::graph::GeneratorOutputShape::None,
        },
        Deferred::Ready(fn_id) => match graph.resources().function(*fn_id) {
            Some(def) => def.options.generator_shape,
            None => sail_plan_core::graph::GeneratorOutputShape::None,
        },
    }
}

#[expect(clippy::manual_map)]
fn generator_call_kind(
    graph: &PlanGraph,
    generator: ExpressionId,
) -> (
    sail_plan_core::graph::GeneratorOutputShape,
    Option<DataTypeId>,
) {
    let Some(expr) = graph.expression(generator) else {
        return (sail_plan_core::graph::GeneratorOutputShape::None, None);
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return (sail_plan_core::graph::GeneratorOutputShape::None, None);
    };
    let shape = generator_call_shape(graph, &call.function);
    let arg_dt = if call.arguments.is_empty() {
        None
    } else {
        match graph.expression_field(call.arguments[0].expression) {
            Some(f) => Some(f.data_type),
            None => None,
        }
    };
    (shape, arg_dt)
}

fn extract_struct_generator_fields(
    graph: &PlanGraph,
    dt_id: DataTypeId,
    force_nullable: bool,
) -> Option<Vec<(DataTypeId, bool, Metadata)>> {
    let Some(DataType::Struct { fields }) = graph.data_type(dt_id).cloned() else {
        return None;
    };
    let mut out = Vec::with_capacity(fields.len());
    for f in fields {
        let nullable = f.nullable || force_nullable;
        out.push((f.data_type, nullable, f.metadata));
    }
    Some(out)
}

fn generator_arg_list_item(arg_dt: &DataType) -> Option<Field> {
    if let Some(item) = arg_dt.as_list_item() {
        return Some(item.clone());
    }
    if let Some(item) = arg_dt.as_large_list_item() {
        return Some(item.clone());
    }
    if let Some((item, _)) = arg_dt.as_fixed_size_list() {
        return Some(item.clone());
    }
    None
}

fn compute_generator_output_types(
    graph: &mut PlanGraph,
    generator: ExpressionId,
    outer: bool,
) -> PlanResult<Vec<(DataTypeId, bool, Metadata)>> {
    let (shape, arg_dt_opt) = generator_call_kind(graph, generator);
    if matches!(
        shape,
        sail_plan_core::graph::GeneratorOutputShape::VariantExplode
            | sail_plan_core::graph::GeneratorOutputShape::Stack
            | sail_plan_core::graph::GeneratorOutputShape::JsonTuple
    ) && let Some(gen_field) = clone_expression_field(graph, generator)
        && let Some(out) = extract_struct_generator_fields(graph, gen_field.data_type, outer)
    {
        return Ok(out);
    }
    let Some(arg_dt_id) = arg_dt_opt else {
        return Ok(Vec::new());
    };
    let Some(arg_dt) = graph.data_type(arg_dt_id).cloned() else {
        return Ok(Vec::new());
    };
    let int32_type = graph.add_data_type(DataType::Int32)?;
    let mut out = Vec::new();
    if let Some(item) = generator_arg_list_item(&arg_dt) {
        if shape == sail_plan_core::graph::GeneratorOutputShape::Inline
            && let Some(fields_out) = extract_struct_generator_fields(graph, item.data_type, true)
        {
            return Ok(fields_out);
        }
        if shape == sail_plan_core::graph::GeneratorOutputShape::PosExplode {
            out.push((int32_type, outer, Metadata::empty()));
        }
        let elem_null = item.nullable || outer;
        out.push((item.data_type, elem_null, item.metadata));
        return Ok(out);
    }
    if let Some((_, key, value, _)) = arg_dt.as_map() {
        if shape == sail_plan_core::graph::GeneratorOutputShape::PosExplode {
            out.push((int32_type, outer, Metadata::empty()));
        }
        let key_null = key.nullable || outer;
        let val_null = value.nullable || outer;
        out.push((key.data_type, key_null, key.metadata.clone()));
        out.push((value.data_type, val_null, value.metadata.clone()));
    }
    Ok(out)
}

fn concat_schemas(left: &RelationSchema, right: &RelationSchema) -> RelationSchema {
    let mut attrs = Vec::with_capacity(left.attributes.len() + right.attributes.len());
    for a in &left.attributes {
        attrs.push(a.clone());
    }
    for a in &right.attributes {
        attrs.push(a.clone());
    }
    RelationSchema::new(attrs)
}

fn make_nullable_attrs(attrs: &[Attribute]) -> Vec<Attribute> {
    let mut out = Vec::with_capacity(attrs.len());
    for a in attrs {
        out.push(Attribute {
            id: a.id,
            field: Field {
                name: a.field.name,
                data_type: a.field.data_type,
                nullable: true,
                metadata: a.field.metadata.clone(),
            },
        });
    }
    out
}

fn compute_join_schema(
    kind: JoinKind,
    left: &RelationSchema,
    right: &RelationSchema,
) -> RelationSchema {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right.clone(),
        JoinKind::Inner | JoinKind::Cross => concat_schemas(left, right),
        JoinKind::LeftOuter => {
            let right_null = RelationSchema::new(make_nullable_attrs(right.attributes.as_slice()));
            concat_schemas(left, &right_null)
        }
        JoinKind::RightOuter => {
            let left_null = RelationSchema::new(make_nullable_attrs(left.attributes.as_slice()));
            concat_schemas(&left_null, right)
        }
        JoinKind::FullOuter => {
            let left_null = RelationSchema::new(make_nullable_attrs(left.attributes.as_slice()));
            let right_null = RelationSchema::new(make_nullable_attrs(right.attributes.as_slice()));
            concat_schemas(&left_null, &right_null)
        }
    }
}

fn wrap_cast_projection(
    graph: &mut PlanGraph,
    input: RelationId,
    input_schema: &RelationSchema,
    target_types: &[DataTypeId],
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut items = Vec::with_capacity(input_schema.attributes.len());
    let mut attrs = Vec::with_capacity(input_schema.attributes.len());
    for (i, attr) in input_schema.attributes.iter().enumerate() {
        let col_expr = graph.add_expression(Expression {
            kind: ExpressionKind::Column(ColumnReference::Resolved(attr.id)),
            field: Deferred::Ready(attr.field.clone()),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin,
        })?;
        let target = target_types[i];
        let expr = if target == attr.field.data_type {
            col_expr
        } else {
            wrap_cast(graph, col_expr, target, attr.field.name, origin)?
        };
        let out_id = graph.allocate_attribute_id()?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: Some(attr.field.name),
            metadata: None,
        });
        attrs.push(Attribute {
            id: out_id,
            field: Field {
                name: attr.field.name,
                data_type: target,
                nullable: attr.field.nullable,
                metadata: attr.field.metadata.clone(),
            },
        });
    }
    graph.add_relation_detached(Relation {
        kind: RelationKind::Project(Project { input, items }),
        schema: Deferred::Ready(RelationSchema::new(attrs)),
        origin,
    })
}

fn expression_data_type(graph: &PlanGraph, id: ExpressionId) -> PlanResult<DataType> {
    let expression = graph.require_expression(id, Origin::none())?;
    let Some(field) = expression.field.as_ready() else {
        return Err(PlanError::InvalidStorage {
            origin: expression.origin,
        });
    };
    let Some(data_type) = graph.data_type(field.data_type) else {
        return Err(PlanError::InvalidIndex {
            origin: expression.origin,
        });
    };
    Ok(data_type.clone())
}

fn cast_may_produce_null(graph: &PlanGraph, from: DataTypeId, to: DataTypeId) -> bool {
    let Some(from_dt) = graph.data_type(from) else {
        return false;
    };
    let Some(to_dt) = graph.data_type(to) else {
        return false;
    };
    matches!(
        from_dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && !matches!(
        to_dt,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}

fn wrap_cast(
    graph: &mut PlanGraph,
    child: ExpressionId,
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let (child_field, child_properties) =
        graph.require_expression_field_and_properties(child, origin)?;
    let child_data_type = child_field.data_type;
    let child_nullable = child_field.nullable;
    if child_data_type == target_type {
        return Ok(child);
    }
    let nullable = child_nullable || cast_may_produce_null(graph, child_data_type, target_type);
    let properties = ExpressionProperties {
        volatile: child_properties.volatile,
        fallible: child_properties.fallible || graph.context().semantic.ansi_mode,
        constant: child_properties.constant,
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Cast(CastExpression {
            expression: child,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        field: Deferred::Ready(Field {
            name: default_name,
            data_type: target_type,
            nullable,
            metadata: Metadata::empty(),
        }),
        properties: Deferred::Ready(properties),
        origin,
    })
}

fn is_infallible_widening_cast(graph: &PlanGraph, from: DataTypeId, to: DataTypeId) -> bool {
    if from == to {
        return true;
    }
    let (Some(src), Some(dst)) = (graph.data_type(from), graph.data_type(to)) else {
        return false;
    };
    matches!(
        (src, dst),
        (DataType::Null, _)
            | (
                DataType::Int8,
                DataType::Int16 | DataType::Int32 | DataType::Int64
            )
            | (DataType::Int16, DataType::Int32 | DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (DataType::Float32, DataType::Float64)
            | (
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            )
    )
}

fn literal_bool_state(graph: &PlanGraph, id: ExpressionId) -> Option<Option<bool>> {
    let expr = graph.expression(id)?;
    let tv = expr.kind.as_literal()?;
    match tv.value {
        None => Some(None),
        Some(value_id) => match graph.value(value_id) {
            Some(sail_plan_core::graph::Value::Boolean(b)) => Some(Some(*b)),
            _ => None,
        },
    }
}

fn combine_case_properties(
    graph: &PlanGraph,
    operand: Option<ExpressionId>,
    when_then: &[(ExpressionId, ExpressionId)],
    else_expr: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut props = ExpressionProperties::constant_total();
    if let Some(op) = operand {
        let op_props = require_expression_properties(graph, op, origin)?;
        props = props.combine(op_props);
        let mut i = 0usize;
        while i < when_then.len() {
            let (when_expr, then_expr) = when_then[i];
            let when_props = require_expression_properties(graph, when_expr, origin)?;
            props = props.combine(when_props);
            let then_props = require_expression_properties(graph, then_expr, origin)?;
            props = props.combine(then_props);
            i += 1;
        }
        if let Some(el) = else_expr {
            let el_props = require_expression_properties(graph, el, origin)?;
            props = props.combine(el_props);
        }
        return Ok(props);
    }
    let mut always_matched = false;
    let mut i = 0usize;
    while i < when_then.len() && !always_matched {
        let (when_expr, then_expr) = when_then[i];
        let when_props = require_expression_properties(graph, when_expr, origin)?;
        props = props.combine(when_props);
        match literal_bool_state(graph, when_expr) {
            Some(Some(true)) => {
                let then_props = require_expression_properties(graph, then_expr, origin)?;
                props = props.combine(then_props);
                always_matched = true;
            }
            Some(Some(false)) | Some(None) => {}
            None => {
                let then_props = require_expression_properties(graph, then_expr, origin)?;
                props = props.combine(then_props);
            }
        }
        i += 1;
    }
    if !always_matched && let Some(el) = else_expr {
        let el_props = require_expression_properties(graph, el, origin)?;
        props = props.combine(el_props);
    }
    Ok(props)
}

fn combine_expr_list_properties(
    graph: &PlanGraph,
    initial: ExpressionProperties,
    exprs: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let mut props = initial;
    let mut i = 0usize;
    while i < exprs.len() {
        let item_props = require_expression_properties(graph, exprs[i], origin)?;
        props = props.combine(item_props);
        i += 1;
    }
    Ok(props)
}

fn combine_optional_expr_properties(
    graph: &PlanGraph,
    props: ExpressionProperties,
    id: ExpressionId,
) -> ExpressionProperties {
    match graph.expression(id) {
        Some(expr) => match expr.properties {
            Deferred::Ready(p) => props.combine(p),
            Deferred::Pending(_) => props,
        },
        None => props,
    }
}

fn combine_window_boundary_properties(
    graph: &PlanGraph,
    props: ExpressionProperties,
    boundary: WindowFrameBoundary,
) -> ExpressionProperties {
    match boundary {
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => combine_optional_expr_properties(graph, props, id),
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => props,
    }
}

fn combine_window_properties(
    graph: &PlanGraph,
    function: ExpressionId,
    spec: &WindowSpec,
) -> ExpressionProperties {
    let mut props =
        combine_optional_expr_properties(graph, ExpressionProperties::pure_total(), function);
    if let WindowSpec::Inline {
        cluster_by,
        partition_by,
        order_by,
        frame,
    } = spec
    {
        let mut i = 0usize;
        while i < cluster_by.len() {
            props = combine_optional_expr_properties(graph, props, cluster_by[i]);
            i += 1;
        }
        let mut p = 0usize;
        while p < partition_by.len() {
            props = combine_optional_expr_properties(graph, props, partition_by[p]);
            p += 1;
        }
        let mut o = 0usize;
        while o < order_by.len() {
            props = combine_optional_expr_properties(graph, props, order_by[o].expression);
            o += 1;
        }
        if let Some(frame) = frame {
            props = combine_window_boundary_properties(graph, props, frame.lower);
            props = combine_window_boundary_properties(graph, props, frame.upper);
        }
    }
    props.constant = false;
    props
}

fn coerce_expr_list(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    target_type: DataTypeId,
    default_name: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for &id in exprs {
        out.push(wrap_cast(graph, id, target_type, default_name, origin)?);
    }
    Ok(out)
}

fn is_integer_type(graph: &PlanGraph, id: DataTypeId) -> bool {
    matches!(
        graph.data_type(id),
        Some(
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    )
}

fn is_temporal_or_interval(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Date32
            | DataType::Date64
            | DataType::Time32 { .. }
            | DataType::Time64 { .. }
            | DataType::Timestamp { .. }
            | DataType::Duration { .. }
            | DataType::Interval { .. }
    )
}

fn find_common_scalar_type_with_mode(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    comparison: bool,
) -> PlanResult<Option<DataTypeId>> {
    if left == right {
        return Ok(Some(left));
    }
    let Some(left_data_type) = graph.data_type(left).cloned() else {
        return Ok(None);
    };
    let Some(right_data_type) = graph.data_type(right).cloned() else {
        return Ok(None);
    };
    if left_data_type == DataType::Null {
        return Ok(Some(right));
    }
    if right_data_type == DataType::Null {
        return Ok(Some(left));
    }
    let ansi_mode = graph.context().semantic.ansi_mode;
    let common = match widen_string(&left_data_type, &right_data_type) {
        Some(data_type) => Some(data_type),
        None => match widen_numeric(&left_data_type, &right_data_type, ansi_mode) {
            Some(data_type) => Some(data_type),
            None => {
                if comparison {
                    widen_comparison_spark_compatible(&left_data_type, &right_data_type, ansi_mode)
                } else {
                    widen_spark_compatible(&left_data_type, &right_data_type, ansi_mode)
                }
            }
        },
    };
    match common {
        Some(data_type) => Ok(Some(graph.add_data_type(data_type)?)),
        None => Ok(None),
    }
}

fn find_common_type(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    find_common_type_with_mode(graph, left, right, false)
}

fn find_comparison_type(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
) -> PlanResult<Option<DataTypeId>> {
    find_common_type_with_mode(graph, left, right, true)
}

struct FieldTemplate {
    name: SymbolId,
    nullable: bool,
    metadata: Metadata,
}

enum WidenTask {
    TypePair {
        left: DataTypeId,
        right: DataTypeId,
    },
    FinishList {
        item: FieldTemplate,
    },
    FinishLargeList {
        item: FieldTemplate,
    },
    FinishMap {
        entry_name: SymbolId,
        key: FieldTemplate,
        value: FieldTemplate,
        keys_sorted: bool,
    },
    FinishStruct {
        fields: Vec<FieldTemplate>,
    },
}

fn find_common_type_with_mode(
    graph: &mut PlanGraph,
    left: DataTypeId,
    right: DataTypeId,
    comparison: bool,
) -> PlanResult<Option<DataTypeId>> {
    let mut work = vec![WidenTask::TypePair { left, right }];
    let mut results: Vec<DataTypeId> = Vec::new();

    while let Some(task) = work.pop() {
        match task {
            WidenTask::TypePair { left, right } => {
                if let Some(scalar) =
                    find_common_scalar_type_with_mode(graph, left, right, comparison)?
                {
                    results.push(scalar);
                    continue;
                }
                let Some(l_dt) = graph.data_type(left).cloned() else {
                    return Ok(None);
                };
                let Some(r_dt) = graph.data_type(right).cloned() else {
                    return Ok(None);
                };
                if !push_container_widen_tasks(&l_dt, &r_dt, &mut work) {
                    return Ok(None);
                }
            }
            WidenTask::FinishList { item } => {
                let Some(item_dt) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::List {
                    item: Field {
                        name: item.name,
                        data_type: item_dt,
                        nullable: item.nullable,
                        metadata: item.metadata,
                    },
                })?;
                results.push(id);
            }
            WidenTask::FinishLargeList { item } => {
                let Some(item_dt) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::LargeList {
                    item: Field {
                        name: item.name,
                        data_type: item_dt,
                        nullable: item.nullable,
                        metadata: item.metadata,
                    },
                })?;
                results.push(id);
            }
            WidenTask::FinishMap {
                entry_name,
                key,
                value,
                keys_sorted,
            } => {
                let Some(val_dt) = results.pop() else {
                    return Ok(None);
                };
                let Some(key_dt) = results.pop() else {
                    return Ok(None);
                };
                let id = graph.add_data_type(DataType::Map {
                    entry_name,
                    key: Field {
                        name: key.name,
                        data_type: key_dt,
                        nullable: key.nullable,
                        metadata: key.metadata,
                    },
                    value: Field {
                        name: value.name,
                        data_type: val_dt,
                        nullable: value.nullable,
                        metadata: value.metadata,
                    },
                    keys_sorted,
                })?;
                results.push(id);
            }
            WidenTask::FinishStruct { fields } => {
                let count = fields.len();
                if results.len() < count {
                    return Ok(None);
                }
                let start = results.len() - count;
                let mut merged = Vec::with_capacity(count);
                let mut i = 0usize;
                #[expect(clippy::explicit_counter_loop)]
                for tmpl in fields {
                    merged.push(Field {
                        name: tmpl.name,
                        data_type: results[start + i],
                        nullable: tmpl.nullable,
                        metadata: tmpl.metadata,
                    });
                    i += 1;
                }
                results.truncate(start);
                let id = graph.add_data_type(DataType::Struct { fields: merged })?;
                results.push(id);
            }
        }
    }

    Ok(results.pop())
}

fn push_container_widen_tasks(
    left: &DataType,
    right: &DataType,
    work: &mut Vec<WidenTask>,
) -> bool {
    if let Some(l_item) = left.as_list_item() {
        let Some(r_item) = right.as_list_item() else {
            return false;
        };
        work.push(WidenTask::FinishList {
            item: FieldTemplate {
                name: l_item.name,
                nullable: l_item.nullable || r_item.nullable,
                metadata: l_item.metadata.clone(),
            },
        });
        work.push(WidenTask::TypePair {
            left: l_item.data_type,
            right: r_item.data_type,
        });
        return true;
    }
    if let Some(l_item) = left.as_large_list_item() {
        let Some(r_item) = right.as_large_list_item() else {
            return false;
        };
        work.push(WidenTask::FinishLargeList {
            item: FieldTemplate {
                name: l_item.name,
                nullable: l_item.nullable || r_item.nullable,
                metadata: l_item.metadata.clone(),
            },
        });
        work.push(WidenTask::TypePair {
            left: l_item.data_type,
            right: r_item.data_type,
        });
        return true;
    }
    if let Some(l_fields) = left.as_struct_fields() {
        let Some(r_fields) = right.as_struct_fields() else {
            return false;
        };
        if l_fields.len() != r_fields.len() {
            return false;
        }
        let len = l_fields.len();
        let mut templates = Vec::with_capacity(len);
        let mut i = 0usize;
        while i < len {
            templates.push(FieldTemplate {
                name: l_fields[i].name,
                nullable: l_fields[i].nullable || r_fields[i].nullable,
                metadata: l_fields[i].metadata.clone(),
            });
            i += 1;
        }
        work.push(WidenTask::FinishStruct { fields: templates });
        let mut j = len;
        while j > 0 {
            j -= 1;
            work.push(WidenTask::TypePair {
                left: l_fields[j].data_type,
                right: r_fields[j].data_type,
            });
        }
        return true;
    }
    if let Some((l_entry, l_key, l_val, l_sorted)) = left.as_map() {
        let Some((_, r_key, r_val, r_sorted)) = right.as_map() else {
            return false;
        };
        work.push(WidenTask::FinishMap {
            entry_name: l_entry,
            key: FieldTemplate {
                name: l_key.name,
                nullable: l_key.nullable || r_key.nullable,
                metadata: l_key.metadata.clone(),
            },
            value: FieldTemplate {
                name: l_val.name,
                nullable: l_val.nullable || r_val.nullable,
                metadata: l_val.metadata.clone(),
            },
            keys_sorted: l_sorted && r_sorted,
        });
        work.push(WidenTask::TypePair {
            left: l_val.data_type,
            right: r_val.data_type,
        });
        work.push(WidenTask::TypePair {
            left: l_key.data_type,
            right: r_key.data_type,
        });
        return true;
    }
    false
}

#[derive(Clone, Copy)]
enum StringBinaryKind {
    Utf8,
    LargeUtf8,
    Utf8View,
    Binary,
    LargeBinary,
    BinaryView,
    Other,
}

fn classify_string_binary(dt: &DataType) -> StringBinaryKind {
    match dt {
        DataType::Utf8 => StringBinaryKind::Utf8,
        DataType::LargeUtf8 => StringBinaryKind::LargeUtf8,
        DataType::Utf8View => StringBinaryKind::Utf8View,
        DataType::Binary => StringBinaryKind::Binary,
        DataType::LargeBinary => StringBinaryKind::LargeBinary,
        DataType::BinaryView => StringBinaryKind::BinaryView,
        _ => StringBinaryKind::Other,
    }
}

fn widen_string(left: &DataType, right: &DataType) -> Option<DataType> {
    match (classify_string_binary(left), classify_string_binary(right)) {
        (StringBinaryKind::Utf8, StringBinaryKind::Utf8View)
        | (StringBinaryKind::Utf8View, StringBinaryKind::Utf8)
        | (StringBinaryKind::Utf8View, StringBinaryKind::LargeUtf8)
        | (StringBinaryKind::LargeUtf8, StringBinaryKind::Utf8View) => Some(DataType::Utf8View),
        (StringBinaryKind::Utf8, StringBinaryKind::LargeUtf8)
        | (StringBinaryKind::LargeUtf8, StringBinaryKind::Utf8) => Some(DataType::LargeUtf8),
        (StringBinaryKind::Binary, StringBinaryKind::LargeBinary)
        | (StringBinaryKind::LargeBinary, StringBinaryKind::Binary) => Some(DataType::LargeBinary),
        (StringBinaryKind::Binary, StringBinaryKind::BinaryView)
        | (StringBinaryKind::BinaryView, StringBinaryKind::Binary) => Some(DataType::BinaryView),
        _ => None,
    }
}

fn numeric_rank(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 => Some(1),
        DataType::Int16 => Some(2),
        DataType::Int32 => Some(3),
        DataType::Int64 => Some(4),
        DataType::UInt8 => Some(2),
        DataType::UInt16 => Some(3),
        DataType::UInt32 => Some(4),
        DataType::UInt64 => Some(5),
        DataType::Float16 | DataType::Float32 => Some(6),
        DataType::Float64 => Some(7),
        _ => None,
    }
}

fn is_type_metadata_key(key: &str) -> bool {
    key == "SAIL::spark::interval"
        || key == "SAIL::spark::udt"
        || key == "ARROW:extension:name"
        || key == "ARROW:extension:metadata"
}

fn strip_column_metadata(graph: &PlanGraph, metadata: &Metadata) -> Metadata {
    let mut entries = Vec::new();
    for entry in &metadata.entries {
        if let Some(key) = graph.symbols().get(entry.key)
            && is_type_metadata_key(key)
        {
            entries.push(*entry);
        }
    }
    Metadata { entries }
}

fn decimal_precision_scale(data_type: &DataType) -> Option<(u8, i8, bool)> {
    match data_type {
        DataType::Decimal128 { precision, scale } => Some((*precision, *scale, false)),
        DataType::Decimal256 { precision, scale } => Some((*precision, *scale, true)),
        _ => None,
    }
}

fn integer_decimal_precision(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Int8 | DataType::UInt8 => Some(3),
        DataType::Int16 | DataType::UInt16 => Some(5),
        DataType::Int32 | DataType::UInt32 => Some(10),
        DataType::Int64 | DataType::UInt64 => Some(20),
        _ => None,
    }
}

#[expect(clippy::manual_clamp)]
fn widen_decimal_pair(p1: u8, s1: i8, p2: u8, s2: i8, is_256: bool) -> DataType {
    let scale = if s1 >= s2 { s1 } else { s2 };
    let int1 = (p1 as i16) - (s1 as i16);
    let int2 = (p2 as i16) - (s2 as i16);
    let max_int = if int1 >= int2 { int1 } else { int2 };
    let raw_precision = max_int + (scale as i16);
    if is_256 {
        let precision = if raw_precision < 1 {
            1
        } else if raw_precision > 76 {
            76
        } else {
            raw_precision
        } as u8;
        DataType::Decimal256 { precision, scale }
    } else {
        let precision = if raw_precision < 1 {
            1
        } else if raw_precision > 38 {
            38
        } else {
            raw_precision
        } as u8;
        DataType::Decimal128 { precision, scale }
    }
}

fn is_float_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

fn widen_numeric(left: &DataType, right: &DataType, ansi_mode: bool) -> Option<DataType> {
    let left_dec = decimal_precision_scale(left);
    let right_dec = decimal_precision_scale(right);
    if let (Some((p1, s1, w1)), Some((p2, s2, w2))) = (left_dec, right_dec) {
        return Some(widen_decimal_pair(p1, s1, p2, s2, w1 || w2));
    }
    let left_rank = numeric_rank(left);
    let right_rank = numeric_rank(right);
    let decimal_with_numeric = (left_dec.is_some() && right_rank.is_some())
        || (right_dec.is_some() && left_rank.is_some());
    if decimal_with_numeric {
        if is_float_type(left) || is_float_type(right) {
            return Some(DataType::Float64);
        }
        if let (Some((p1, s1, w1)), Some(p2)) = (left_dec, integer_decimal_precision(right)) {
            return Some(widen_decimal_pair(p1, s1, p2, 0, w1));
        }
        if let (Some(p1), Some((p2, s2, w2))) = (integer_decimal_precision(left), right_dec) {
            return Some(widen_decimal_pair(p1, 0, p2, s2, w2));
        }
        return Some(DataType::Decimal128 {
            precision: 38,
            scale: 10,
        });
    }
    if ansi_mode
        && ((is_integer_data_type(left) && *right == DataType::Float32)
            || (is_integer_data_type(right) && *left == DataType::Float32))
    {
        return Some(DataType::Float64);
    }
    let l = left_rank?;
    let r = right_rank?;
    let max_rank = if l >= r { l } else { r };
    match max_rank {
        1 => Some(DataType::Int8),
        2 => Some(DataType::Int16),
        3 => Some(DataType::Int32),
        4 | 5 => Some(DataType::Int64),
        6 => Some(DataType::Float32),
        7 => Some(DataType::Float64),
        _ => None,
    }
}

fn time_unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 2,
        TimeUnit::Microsecond => 3,
        TimeUnit::Nanosecond => 4,
    }
}

fn max_time_unit(left: TimeUnit, right: TimeUnit) -> TimeUnit {
    if time_unit_rank(left) >= time_unit_rank(right) {
        left
    } else {
        right
    }
}

fn is_integer_data_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
    )
}

fn is_numeric_data_type(dt: &DataType) -> bool {
    is_integer_data_type(dt)
        || matches!(
            dt,
            DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128 { .. }
                | DataType::Decimal256 { .. }
        )
}

fn widen_comparison_spark_compatible(
    left: &DataType,
    right: &DataType,
    ansi_mode: bool,
) -> Option<DataType> {
    if (is_utf8_data_type(left) && is_date_data_type(right))
        || (is_date_data_type(left) && is_utf8_data_type(right))
    {
        return Some(DataType::Date32);
    }
    widen_spark_compatible(left, right, ansi_mode)
}

fn is_utf8_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn is_date_data_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Date64)
}

fn extract_timestamp_parts(data_type: &DataType) -> Option<(TimeUnit, TimestampZone)> {
    match data_type {
        DataType::Timestamp { unit, zone } => Some((*unit, *zone)),
        _ => None,
    }
}

fn normalize_timestamp_zone(zone: TimestampZone) -> TimestampZone {
    if zone == TimestampZone::None {
        TimestampZone::None
    } else {
        TimestampZone::Local
    }
}

fn widen_utf8_with_other(other: &DataType, ansi_mode: bool) -> DataType {
    if !ansi_mode {
        return DataType::Utf8;
    }
    if is_integer_data_type(other) {
        return DataType::Int64;
    }
    if is_numeric_data_type(other) {
        return DataType::Float64;
    }
    if matches!(other, DataType::Boolean) {
        return DataType::Boolean;
    }
    if is_date_data_type(other) {
        return DataType::Date32;
    }
    if let Some((_, zone)) = extract_timestamp_parts(other) {
        return DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: normalize_timestamp_zone(zone),
        };
    }
    DataType::Utf8
}

fn widen_spark_compatible(left: &DataType, right: &DataType, ansi_mode: bool) -> Option<DataType> {
    let left_ts = extract_timestamp_parts(left);
    let right_ts = extract_timestamp_parts(right);
    if let (Some((u1, z1)), Some((u2, z2))) = (left_ts, right_ts) {
        let unit = max_time_unit(u1, u2);
        let zone = if z1 == z2 { z1 } else { TimestampZone::Local };
        return Some(DataType::Timestamp { unit, zone });
    }
    let left_date = is_date_data_type(left);
    let right_date = is_date_data_type(right);
    if left_date && let Some((unit, zone)) = right_ts {
        return Some(DataType::Timestamp {
            unit,
            zone: normalize_timestamp_zone(zone),
        });
    }
    if right_date && let Some((unit, zone)) = left_ts {
        return Some(DataType::Timestamp {
            unit,
            zone: normalize_timestamp_zone(zone),
        });
    }
    if left_date && right_date && left != right {
        return Some(DataType::Date32);
    }
    if is_utf8_data_type(left) {
        return Some(widen_utf8_with_other(right, ansi_mode));
    }
    if is_utf8_data_type(right) {
        return Some(widen_utf8_with_other(left, ansi_mode));
    }
    None
}

#[expect(clippy::manual_map)]
fn clone_expression_field(graph: &PlanGraph, id: ExpressionId) -> Option<Field> {
    match graph.expression_field(id) {
        Some(field) => Some(field.clone()),
        None => None,
    }
}

fn require_expression_properties(
    graph: &PlanGraph,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let (_, props) = graph.require_expression_field_and_properties(id, origin)?;
    Ok(props)
}

fn lookup_struct_member(
    graph: &PlanGraph,
    struct_type: DataTypeId,
    field_index: u32,
    origin: Origin,
) -> PlanResult<Field> {
    let Some(DataType::Struct { fields }) = graph.data_type(struct_type) else {
        return Err(PlanError::TypeMismatch { origin });
    };
    let idx = field_index as usize;
    if idx >= fields.len() {
        return Err(PlanError::InvalidIndex { origin });
    }
    Ok(fields[idx].clone())
}

fn remap_typecheck_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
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
