// SPDX-License-Identifier: Apache-2.0

mod coercion;
mod expression;
mod lambda;
mod propagate;
mod relation;
mod schema;

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AttributeId, CommandId, DataType, DataTypeId, Deferred, ExpressionId, ExpressionKind,
    ExpressionProperties, ExpressionScope, ExpressionUseContext, Field, LambdaId, Metadata,
    MetadataEntry, Origin, PlanGraph, RelationId, RelationSchema, SymbolId, TimeUnit,
};
use sail_plan_core::rewrite::{
    require_mapped_relation, rewrite_relations, rewrite_relations_without_compact,
    set_mapped_relation_root,
};
use sail_plan_macro::rule;

use crate::analysis::command::{
    CommandExpressionRewriter, mark_resolved_dynamic_expressions,
    reachable_commands_with_expressions, resolve_expression_scope_schema,
    rewrite_command_expressions,
};
use crate::analysis::type_check::lambda::{
    collect_known_lambda_params, infer_lambda_parameter_fields,
};
use crate::analysis::type_check::propagate::{needs_full_propagate_pass, propagate_ready_in_place};

/// Best-effort bottom-up type propagation run before each function-binding wavefront so
/// arguments of pending `FunctionCall`s carry ready `Field`s.
#[rule(
    method = run,
    requires(Desugared, ColumnsResolved),
    ensures(Desugared, ColumnsResolved),
    preserves(),
)]
pub struct PropagateTypes;

impl PropagateTypes {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        propagate_ready_in_place(&mut graph);
        if !needs_full_propagate_pass(&graph) {
            return Ok(graph);
        }
        let builtins = BuiltinTypes::intern(&mut graph)?;
        let (mut graph, _) = run_propagate_pass(graph, &builtins)?;
        let max_lambda_rounds = graph.expressions().len() + 1;
        let mut lambda_round = 0usize;
        while lambda_round < max_lambda_rounds {
            lambda_round += 1;
            let mut probe_lambdas = collect_known_lambda_params(&graph);
            let inferred = infer_lambda_parameter_fields(
                &mut graph,
                builtins.int32_type,
                builtins.null_type,
                &mut probe_lambdas,
            );
            if !inferred {
                break;
            }
            let (next_graph, _) = run_propagate_pass(graph, &builtins)?;
            graph = next_graph;
        }
        Ok(graph)
    }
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
        let builtins = BuiltinTypes::intern(&mut graph)?;
        let mut known_lambda_params = collect_known_lambda_params(&graph);
        let _ = infer_lambda_parameter_fields(
            &mut graph,
            builtins.int32_type,
            builtins.null_type,
            &mut known_lambda_params,
        );
        let relation_count = graph.relations().len();
        let known_attributes = collect_known_attributes(&graph);
        let mut rewriter = TypeCheckRelationRewriter {
            boolean_type: builtins.boolean_type,
            int64_type: builtins.int64_type,
            utf8_type: builtins.utf8_type,
            default_name: builtins.default_name,
            strict: true,
            mapped_relations: vec![None; relation_count],
            relation_has_pending: vec![false; relation_count],
            defer_current_relation: false,
            known_attributes,
            known_lambda_params,
        };
        run_type_check_graph(graph, &mut rewriter)
    }
}

struct BuiltinTypes {
    boolean_type: DataTypeId,
    int32_type: DataTypeId,
    int64_type: DataTypeId,
    utf8_type: DataTypeId,
    null_type: DataTypeId,
    default_name: SymbolId,
}

impl BuiltinTypes {
    fn intern(graph: &mut PlanGraph) -> PlanResult<Self> {
        let boolean_type = graph.add_data_type(DataType::Boolean)?;
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let null_type = graph.add_data_type(DataType::Null)?;
        let default_name = graph.intern_symbol("expression")?;
        Ok(Self {
            boolean_type,
            int32_type,
            int64_type,
            utf8_type,
            null_type,
            default_name,
        })
    }
}

pub(crate) struct TypeCheckRelationRewriter {
    pub(crate) boolean_type: DataTypeId,
    pub(crate) int64_type: DataTypeId,
    pub(crate) utf8_type: DataTypeId,
    pub(crate) default_name: SymbolId,
    pub(crate) strict: bool,
    pub(crate) mapped_relations: Vec<Option<RelationId>>,
    pub(crate) relation_has_pending: Vec<bool>,
    pub(crate) defer_current_relation: bool,
    pub(crate) known_attributes: Vec<Option<Field>>,
    pub(crate) known_lambda_params: Vec<(LambdaId, Field)>,
}

fn run_propagate_pass(
    mut graph: PlanGraph,
    builtins: &BuiltinTypes,
) -> PlanResult<(PlanGraph, bool)> {
    let mut known_lambda_params = collect_known_lambda_params(&graph);
    let inferred = infer_lambda_parameter_fields(
        &mut graph,
        builtins.int32_type,
        builtins.null_type,
        &mut known_lambda_params,
    );
    let relation_count = graph.relations().len();
    let known_attributes = collect_known_attributes(&graph);
    let mut rewriter = TypeCheckRelationRewriter {
        boolean_type: builtins.boolean_type,
        int64_type: builtins.int64_type,
        utf8_type: builtins.utf8_type,
        default_name: builtins.default_name,
        strict: false,
        mapped_relations: vec![None; relation_count],
        relation_has_pending: vec![false; relation_count],
        defer_current_relation: false,
        known_attributes,
        known_lambda_params,
    };
    let graph = run_type_check_graph(graph, &mut rewriter)?;
    Ok((graph, inferred))
}

fn run_type_check_graph(
    mut graph: PlanGraph,
    rewriter: &mut TypeCheckRelationRewriter,
) -> PlanResult<PlanGraph> {
    let command_ids = reachable_commands_with_expressions(&graph);
    if !command_ids.is_empty() {
        let mapped = rewrite_relations_without_compact(&mut graph, rewriter)?;
        type_check_commands(
            &mut graph,
            rewriter,
            mapped.as_slice(),
            command_ids.as_slice(),
        )?;
        set_mapped_relation_root(&mut graph, mapped.as_slice())?;
        graph.compact()
    } else {
        rewrite_relations(graph, rewriter)
    }
}

fn type_check_commands(
    graph: &mut PlanGraph,
    rewriter: &TypeCheckRelationRewriter,
    mapped: &[Option<RelationId>],
    command_ids: &[CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < command_ids.len() {
        let command_id = command_ids[i];
        let inputs_have_pending_fn = if !rewriter.strict {
            let mut inputs = Vec::new();
            if let Some(command) = graph.command(command_id) {
                command.push_input_relations(&mut inputs);
            }
            command_inputs_have_pending_fn(graph, mapped, inputs.as_slice())?
        } else {
            false
        };
        if !inputs_have_pending_fn {
            let mut command_rewriter = TypeCheckCommandExprRewriter {
                relation_rewriter: rewriter,
                mapped,
            };
            rewrite_command_expressions(graph, command_id, &mut command_rewriter)?;
            mark_resolved_dynamic_expressions(graph, command_id);
        }
        i += 1;
    }
    Ok(())
}

fn command_inputs_have_pending_fn(
    graph: &PlanGraph,
    mapped: &[Option<RelationId>],
    inputs: &[RelationId],
) -> PlanResult<bool> {
    let mut i = 0usize;
    let mut found = false;
    while i < inputs.len() && !found {
        let mapped_input = require_mapped_relation(mapped, inputs[i], Origin::none())?;
        if relation_subtree_has_pending_function(graph, mapped_input) {
            found = true;
        }
        i += 1;
    }
    Ok(found)
}

fn relation_subtree_has_pending_function(graph: &PlanGraph, root: RelationId) -> bool {
    let mut visited_relations = vec![false; graph.relations().len()];
    let mut visited_expressions = vec![false; graph.expressions().len()];
    let mut relation_stack = vec![root];
    let mut expression_stack = Vec::new();
    while let Some(relation_id) = relation_stack.pop() {
        let idx = relation_id.0 as usize;
        if idx < visited_relations.len() && !visited_relations[idx] {
            visited_relations[idx] = true;
            if let Some(relation) = graph.relation(relation_id) {
                relation.kind.push_inputs(&mut relation_stack);
                relation.kind.push_root_expressions(&mut expression_stack);
            }
        }
    }
    while let Some(expression_id) = expression_stack.pop() {
        let idx = expression_id.0 as usize;
        if idx >= visited_expressions.len() || visited_expressions[idx] {
            continue;
        }
        visited_expressions[idx] = true;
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

struct TypeCheckCommandExprRewriter<'a> {
    relation_rewriter: &'a TypeCheckRelationRewriter,
    mapped: &'a [Option<RelationId>],
}

impl CommandExpressionRewriter for TypeCheckCommandExprRewriter<'_> {
    fn rewrite_expression(
        &mut self,
        graph: &mut PlanGraph,
        command_id: CommandId,
        expression: ExpressionId,
        scope: &ExpressionScope,
        _context: ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        let active_schema = resolve_expression_scope_schema(
            graph,
            command_id,
            Some(self.mapped),
            scope,
            Origin::none(),
        )?;
        self.relation_rewriter
            .type_check_expression(graph, expression, &active_schema)
    }
}

pub(crate) fn record_schema_attributes(
    graph: &PlanGraph,
    schema: &RelationSchema,
    out: &mut Vec<Option<Field>>,
) {
    let mut a = 0;
    while a < schema.attributes.len() {
        let attribute = &schema.attributes[a];
        if let Some(data_type) = graph.data_type(attribute.field.data_type)
            && *data_type != DataType::Null
        {
            upsert_known_attribute(out, attribute.id, attribute.field.clone());
        }
        a += 1;
    }
}

pub(crate) fn collect_known_attributes(graph: &PlanGraph) -> Vec<Option<Field>> {
    let mut out = Vec::new();
    let relations = graph.relations();
    let mut r = 0;
    while r < relations.len() {
        if let Deferred::Ready(schema) = &relations[r].schema {
            record_schema_attributes(graph, schema, &mut out);
        }
        r += 1;
    }
    let commands = graph.commands();
    let mut c = 0;
    while c < commands.len() {
        let bindings = &commands[c].schema_bindings;
        let mut b = 0;
        while b < bindings.len() {
            record_schema_attributes(graph, &bindings[b].schema, &mut out);
            b += 1;
        }
        c += 1;
    }
    out
}

pub(crate) fn record_relation_attributes(
    graph: &PlanGraph,
    relation_id: RelationId,
    out: &mut Vec<Option<Field>>,
) {
    if let Some(relation) = graph.relation(relation_id)
        && let Deferred::Ready(schema) = &relation.schema
    {
        record_schema_attributes(graph, schema, out);
    }
}

pub(crate) fn upsert_known_attribute(
    known: &mut Vec<Option<Field>>,
    id: AttributeId,
    field: Field,
) {
    let idx = id.0 as usize;
    while known.len() <= idx {
        known.push(None);
    }
    known[idx] = Some(field);
}

pub(crate) fn find_known_attribute(known: &[Option<Field>], id: AttributeId) -> Option<Field> {
    let idx = id.0 as usize;
    if idx < known.len() {
        known[idx].clone()
    } else {
        None
    }
}

#[expect(clippy::manual_map)]
pub(crate) fn clone_expression_field(graph: &PlanGraph, id: ExpressionId) -> Option<Field> {
    match graph.expression_field(id) {
        Some(field) => Some(field.clone()),
        None => None,
    }
}

pub(crate) fn require_expression_properties(
    graph: &PlanGraph,
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionProperties> {
    let (_, properties) = graph.require_expression_field_and_properties(id, origin)?;
    Ok(properties)
}

const SPARK_TIME_PRECISION_KEY: &str = "SPARK::time::precision";

fn is_type_metadata_key(key: &str) -> bool {
    key == "SAIL::spark::interval"
        || key == "SAIL::spark::udt"
        || key == SPARK_TIME_PRECISION_KEY
        || key == "ARROW:extension:name"
        || key == "ARROW:extension:metadata"
}

fn time_precision_for_graph_type(graph: &PlanGraph, data_type: DataTypeId) -> Option<u8> {
    let dt = graph.data_type(data_type)?;
    match dt {
        DataType::Time32 {
            unit: TimeUnit::Second,
        } => Some(0),
        DataType::Time32 {
            unit: TimeUnit::Millisecond,
        } => Some(3),
        DataType::Time64 {
            unit: TimeUnit::Microsecond,
        } => Some(6),
        DataType::Time64 {
            unit: TimeUnit::Nanosecond,
        } => Some(9),
        _ => None,
    }
}

fn parse_single_digit_precision(text: &str) -> Option<u8> {
    match text {
        "0" => Some(0),
        "1" => Some(1),
        "2" => Some(2),
        "3" => Some(3),
        "4" => Some(4),
        "5" => Some(5),
        "6" => Some(6),
        "7" => Some(7),
        "8" => Some(8),
        "9" => Some(9),
        _ => None,
    }
}

fn precision_digit_str(precision: u8) -> &'static str {
    match precision {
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

fn field_time_precision_in_graph(graph: &PlanGraph, field: &Field) -> Option<u8> {
    let default_p = time_precision_for_graph_type(graph, field.data_type)?;
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        if let Some(entry) = field.metadata.entries.get(i)
            && let Some(key) = graph.symbols().get(entry.key)
            && key == SPARK_TIME_PRECISION_KEY
            && let Some(val) = graph.symbols().get(entry.value)
            && let Some(p) = parse_single_digit_precision(val)
            && p <= default_p
        {
            return Some(p);
        }
        i += 1;
    }
    Some(default_p)
}

pub(crate) fn reconcile_time_precision_metadata(
    graph: &mut PlanGraph,
    output_type: DataTypeId,
    base_metadata: &Metadata,
    branch_fields: &[Field],
) -> PlanResult<Metadata> {
    let mut entries = Vec::new();
    let mut i = 0usize;
    while i < base_metadata.entries.len() {
        if let Some(entry) = base_metadata.entries.get(i) {
            let is_time_prec = match graph.symbols().get(entry.key) {
                Some(key) => key == SPARK_TIME_PRECISION_KEY,
                None => false,
            };
            if !is_time_prec {
                entries.push(*entry);
            }
        }
        i += 1;
    }
    if let Some(default_p) = time_precision_for_graph_type(graph, output_type) {
        let mut max_p: Option<u8> = None;
        let mut j = 0usize;
        while j < branch_fields.len() {
            if let Some(branch) = branch_fields.get(j)
                && let Some(branch_p) = field_time_precision_in_graph(graph, branch)
            {
                max_p = match max_p {
                    None => Some(branch_p),
                    Some(prev) => {
                        if branch_p > prev {
                            Some(branch_p)
                        } else {
                            Some(prev)
                        }
                    }
                };
            }
            j += 1;
        }
        if let Some(p) = max_p
            && p < default_p
        {
            let key = graph.intern_symbol(SPARK_TIME_PRECISION_KEY)?;
            let value = graph.intern_symbol(precision_digit_str(p))?;
            entries.push(MetadataEntry { key, value });
        }
    }
    Ok(Metadata { entries })
}

pub(crate) fn strip_column_metadata(graph: &PlanGraph, metadata: &Metadata) -> Metadata {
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

pub(crate) fn remap_typecheck_subquery(
    mapped: &[Option<RelationId>],
    id: RelationId,
) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}
