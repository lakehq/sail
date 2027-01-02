// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    CallArgument, ColumnReference, DataType, DataTypeId, Deferred, Empty, Expression, ExpressionId,
    ExpressionKind, FunctionCall, FunctionSyntax, Generate, GeneratorOutputShape, Origin,
    PlanGraph, Relation, RelationId, RelationKind, SelectItem, SymbolId, UnresolvedColumn,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, require_mapped_relation,
    rewrite_expression, walk_expression_unique,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{
    collect_field_name_symbols, make_unresolved_col, push_usize_decimal,
};
use crate::analysis::desugar::partition::{
    extract_partition_ops_from_expr, extract_partition_ops_from_single_expr,
    trim_generate_partition_op_cols,
};
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, require_scope};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

pub(crate) struct LateralViewSpec {
    pub(crate) input: Option<RelationId>,
    pub(crate) function: Vec<SymbolId>,
    pub(crate) arguments: Vec<CallArgument>,
    pub(crate) table_alias: Vec<SymbolId>,
    pub(crate) column_aliases: Option<Vec<SymbolId>>,
    pub(crate) outer: bool,
    pub(crate) origin: Origin,
}

pub(crate) struct ProjectGeneratorsInput<'a> {
    pub(crate) input: RelationId,
    pub(crate) items: Vec<SelectItem>,
    pub(crate) multi_aliases: Vec<Option<Vec<SymbolId>>>,
    pub(crate) output_names: Vec<SymbolId>,
    pub(crate) input_scope: &'a ScopeInfo,
    pub(crate) case_sensitive: bool,
    pub(crate) origin: Origin,
}

struct LateralViewGenerateSpec<'a> {
    table_alias: &'a [SymbolId],
    column_aliases: Option<Vec<SymbolId>>,
    outer: bool,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct GeneratorExtractContext<'a> {
    input_scope: &'a ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
}

struct GeneratorExtractState {
    current_input: RelationId,
    gen_counter: usize,
    items: Vec<SelectItem>,
    names: Vec<SymbolId>,
}

struct ContainsGeneratorVisitor {
    found: bool,
}

impl ExpressionVisitor for ContainsGeneratorVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if is_generator_call(graph, id) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

struct ExtractNestedGeneratorRewriter {
    current_input: RelationId,
    gen_counter: usize,
    skip_root: Option<ExpressionId>,
}

impl ExpressionRewriter for ExtractNestedGeneratorRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let rebuilt =
            rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)?;
        if Some(id) != self.skip_root && is_generator_call(graph, rebuilt) {
            let (next_input, generator_expr) =
                extract_partition_ops_from_single_expr(graph, self.current_input, rebuilt, origin)?;
            self.current_input = next_input;
            let gen_idx = self.gen_counter;
            self.gen_counter += 1;
            let synthetic = intern_gen_column_name(graph, gen_idx, 0)?;
            let is_outer = is_outer_generator_call(graph, generator_expr);
            let generate_relation = graph.add_relation_detached(Relation::new(
                RelationKind::Generate(Generate {
                    input: self.current_input,
                    generator: generator_expr,
                    outer: is_outer,
                    qualifier: None,
                    column_names: vec![synthetic],
                }),
                origin,
            ))?;
            self.current_input = generate_relation;
            return make_unresolved_col(graph, synthetic, origin);
        }
        Ok(rebuilt)
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_generate(
        &self,
        graph: &mut PlanGraph,
        generate: Generate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, generate.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), generate.input, origin)?;
        let generator = self.desugar_expression(graph, generate.generator, &input_scope)?;
        let (work_input, generator, extra_partition_cols) =
            extract_partition_ops_from_expr(graph, input, generator, origin)?;
        let mut output_scope = input_scope.clone().with_transparent_parent(generate.input);
        let qualifier = match generate.qualifier {
            Some(q) => vec![q],
            None => Vec::new(),
        };
        for &column_name in &generate.column_names {
            output_scope.columns.push(ScopedColumn {
                name: column_name,
                qualifier: qualifier.clone(),
                plan_ids: Vec::new(),
                data_type: None,
                hidden_metadata: false,
                hidden_using_key: false,
                origin: None,
            });
        }
        let generated = graph.add_relation_detached(Relation::new(
            RelationKind::Generate(Generate {
                input: work_input,
                generator,
                outer: generate.outer,
                qualifier: generate.qualifier,
                column_names: generate.column_names.clone(),
            }),
            origin,
        ))?;
        let rewritten = if extra_partition_cols > 0 {
            trim_generate_partition_op_cols(
                graph,
                generated,
                input_scope.columns.as_slice(),
                extra_partition_cols,
                generate.column_names.as_slice(),
                origin,
            )?
        } else {
            generated
        };
        Ok((rewritten, output_scope))
    }

    pub(crate) fn desugar_lateral_view(
        &self,
        graph: &mut PlanGraph,
        spec: LateralViewSpec,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (mapped_input, input_scope) =
            self.resolve_lateral_view_input(graph, spec.input, mapped, spec.origin)?;
        let desugared_arguments =
            self.desugar_call_args(graph, spec.arguments.as_slice(), &input_scope)?;
        let site = graph.allocate_site_id()?;
        let generator_expr = graph.add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Pending(FunctionSyntax::simple(spec.function, false)),
                arguments: desugared_arguments,
                argument_constants: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            spec.origin,
        ))?;
        let generate_spec = LateralViewGenerateSpec {
            table_alias: spec.table_alias.as_slice(),
            column_aliases: spec.column_aliases,
            outer: spec.outer,
            origin: spec.origin,
        };
        finish_lateral_view_generate(
            graph,
            mapped_input,
            input_scope,
            generator_expr,
            generate_spec,
        )
    }

    fn resolve_lateral_view_input(
        &self,
        graph: &mut PlanGraph,
        input: Option<RelationId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        match input {
            Some(id) => Ok((
                require_mapped_relation(mapped, id, origin)?,
                require_scope(self.scopes.as_slice(), id, origin)?,
            )),
            None => {
                let empty = graph.add_relation_detached(Relation::new(
                    RelationKind::Empty(Empty {
                        produce_one_row: true,
                    }),
                    origin,
                ))?;
                Ok((empty, ScopeInfo::empty()))
            }
        }
    }
}

pub(crate) fn extract_generators_from_project(
    graph: &mut PlanGraph,
    project: ProjectGeneratorsInput<'_>,
) -> PlanResult<(RelationId, Vec<SelectItem>, Vec<SymbolId>)> {
    let mut any_generator = false;
    for item in &project.items {
        if let SelectItem::Expression { expression, .. } = item
            && expression_contains_generator(graph, *expression)
        {
            any_generator = true;
        }
    }
    if !any_generator {
        return Ok((project.input, project.items, project.output_names));
    }
    let context = GeneratorExtractContext {
        input_scope: project.input_scope,
        case_sensitive: project.case_sensitive,
        origin: project.origin,
    };
    let state = extract_generators_from_items_loop(
        graph,
        project.input,
        project.items.as_slice(),
        project.multi_aliases.as_slice(),
        project.output_names.as_slice(),
        context,
    )?;
    Ok((state.current_input, state.items, state.names))
}

pub(crate) fn expr_is_map_producing(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    let mut stack = vec![expr_id];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(current) = stack.pop() {
        let idx = current.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(current) else {
            continue;
        };
        if let Some(field) = graph.expression_field(current)
            && is_map_data_type(graph, Some(field.data_type))
        {
            return true;
        }
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                let data_type =
                    find_scope_column_data_type(graph, unresolved, input_scope, case_sensitive);
                if is_map_data_type(graph, data_type) {
                    return true;
                }
            }
            ExpressionKind::Cast(cast) => {
                if is_map_data_type(graph, Some(cast.target_type)) {
                    return true;
                }
            }
            ExpressionKind::Alias(alias_syntax) => {
                stack.push(alias_syntax.expression);
            }
            ExpressionKind::Case(case) => {
                let mut i = 0usize;
                while i < case.when_then.len() {
                    stack.push(case.when_then[i].1);
                    i += 1;
                }
                if let Some(else_expr) = case.else_expression {
                    stack.push(else_expr);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                if let Deferred::Pending(syntax) = &call.function
                    && let Deferred::Ready(caps) = syntax.capabilities
                {
                    if caps.produces_map {
                        return true;
                    }
                    if caps.preserves_child_map_shape {
                        let mut i = 0usize;
                        while i < call.arguments.len() {
                            stack.push(call.arguments[i].expression);
                            i += 1;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    false
}

fn extract_generators_from_items_loop(
    graph: &mut PlanGraph,
    input: RelationId,
    items: &[SelectItem],
    multi_aliases: &[Option<Vec<SymbolId>>],
    output_names: &[SymbolId],
    context: GeneratorExtractContext<'_>,
) -> PlanResult<GeneratorExtractState> {
    let mut state = GeneratorExtractState {
        current_input: input,
        gen_counter: 0,
        items: Vec::new(),
        names: Vec::new(),
    };
    let mut i = 0usize;
    while i < items.len() {
        let multi = if i < multi_aliases.len() {
            multi_aliases[i].clone()
        } else {
            None
        };
        let out_name = if i < output_names.len() {
            output_names[i]
        } else {
            graph.intern_generated_column_name(i)?
        };
        extract_generators_from_single_item(
            graph, &items[i], multi, out_name, context, &mut state,
        )?;
        i += 1;
    }
    Ok(state)
}

fn extract_generators_from_single_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    multi_alias: Option<Vec<SymbolId>>,
    out_name: SymbolId,
    context: GeneratorExtractContext<'_>,
    state: &mut GeneratorExtractState,
) -> PlanResult<()> {
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item
    else {
        state.items.push(item.clone());
        state.names.push(out_name);
        return Ok(());
    };
    let expr = *expression;
    if !expression_contains_generator(graph, expr) {
        state.items.push(item.clone());
        state.names.push(out_name);
        return Ok(());
    }
    let top_is_generator = is_generator_call(graph, expr);
    let skip_root = if top_is_generator { Some(expr) } else { None };
    let (rewritten, next_input) = rewrite_nested_generators(
        graph,
        expr,
        state.current_input,
        &mut state.gen_counter,
        skip_root,
    )?;
    state.current_input = next_input;
    if !top_is_generator {
        state.items.push(SelectItem::Expression {
            expression: rewritten,
            alias: *alias,
            metadata: metadata.clone(),
        });
        state.names.push(out_name);
        return Ok(());
    }
    let column_names = resolve_generator_column_names(
        graph,
        multi_alias,
        *alias,
        rewritten,
        context.input_scope,
        context.case_sensitive,
    )?;
    let (current_input, rewritten) = extract_partition_ops_from_single_expr(
        graph,
        state.current_input,
        rewritten,
        context.origin,
    )?;
    let gen_idx = state.gen_counter;
    state.gen_counter = gen_idx + 1;
    let internal_names = intern_gen_column_names(graph, gen_idx, column_names.len())?;
    let is_outer = is_outer_generator_call(graph, rewritten);
    let generate_relation = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: current_input,
            generator: rewritten,
            outer: is_outer,
            qualifier: None,
            column_names: internal_names.clone(),
        }),
        context.origin,
    ))?;
    state.current_input = generate_relation;
    push_generated_alias_items(
        graph,
        internal_names.as_slice(),
        column_names.as_slice(),
        context.origin,
        &mut state.items,
        &mut state.names,
    )
}

fn push_generated_alias_items(
    graph: &mut PlanGraph,
    internal_names: &[SymbolId],
    column_names: &[SymbolId],
    origin: Origin,
    final_items: &mut Vec<SelectItem>,
    final_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut j = 0usize;
    while j < internal_names.len() && j < column_names.len() {
        let column_expr = make_unresolved_col(graph, internal_names[j], origin)?;
        final_items.push(SelectItem::Expression {
            expression: column_expr,
            alias: Some(column_names[j]),
            metadata: None,
        });
        final_names.push(column_names[j]);
        j += 1;
    }
    Ok(())
}

fn rewrite_nested_generators(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    current_input: RelationId,
    gen_counter: &mut usize,
    skip_root: Option<ExpressionId>,
) -> PlanResult<(ExpressionId, RelationId)> {
    let mut rewriter = ExtractNestedGeneratorRewriter {
        current_input,
        gen_counter: *gen_counter,
        skip_root,
    };
    let rewritten = rewrite_expression(graph, expr, true, &mut rewriter)?;
    *gen_counter = rewriter.gen_counter;
    Ok((rewritten, rewriter.current_input))
}

fn finish_lateral_view_generate(
    graph: &mut PlanGraph,
    mapped_input: RelationId,
    input_scope: ScopeInfo,
    generator_expr: ExpressionId,
    spec: LateralViewGenerateSpec<'_>,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let qualifier = if spec.table_alias.is_empty() {
        None
    } else {
        Some(spec.table_alias[spec.table_alias.len() - 1])
    };
    let column_names =
        resolve_lateral_view_column_names(graph, generator_expr, spec.column_aliases)?;
    let (gen_input, generator_expr, extra_partition_cols) =
        extract_partition_ops_from_expr(graph, mapped_input, generator_expr, spec.origin)?;
    let output_scope =
        append_lateral_view_scope_columns(&input_scope, qualifier, column_names.as_slice());
    let is_outer = spec.outer || is_outer_generator_call(graph, generator_expr);
    let generated = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: gen_input,
            generator: generator_expr,
            outer: is_outer,
            qualifier,
            column_names: column_names.clone(),
        }),
        spec.origin,
    ))?;
    let rewritten = if extra_partition_cols > 0 {
        trim_generate_partition_op_cols(
            graph,
            generated,
            input_scope.columns.as_slice(),
            extra_partition_cols,
            column_names.as_slice(),
            spec.origin,
        )?
    } else {
        generated
    };
    Ok((rewritten, output_scope))
}

fn resolve_lateral_view_column_names(
    graph: &mut PlanGraph,
    generator_expr: ExpressionId,
    column_aliases: Option<Vec<SymbolId>>,
) -> PlanResult<Vec<SymbolId>> {
    match column_aliases {
        Some(columns) if !columns.is_empty() => Ok(columns),
        _ => default_generator_column_names(graph, generator_expr),
    }
}

fn append_lateral_view_scope_columns(
    input_scope: &ScopeInfo,
    qualifier: Option<SymbolId>,
    column_names: &[SymbolId],
) -> ScopeInfo {
    let mut output_scope = input_scope.clone();
    let qualifier_vec = match qualifier {
        Some(q) => vec![q],
        None => Vec::new(),
    };
    for &column in column_names {
        output_scope.columns.push(ScopedColumn {
            name: column,
            qualifier: qualifier_vec.clone(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        });
    }
    output_scope
}

fn resolve_generator_column_names(
    graph: &mut PlanGraph,
    multi_alias: Option<Vec<SymbolId>>,
    alias: Option<SymbolId>,
    rewritten: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<Vec<SymbolId>> {
    match multi_alias {
        Some(names) => Ok(names),
        None => match alias {
            Some(a) => Ok(vec![a]),
            None => infer_generator_output_names(graph, rewritten, input_scope, case_sensitive),
        },
    }
}

fn expression_contains_generator(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsGeneratorVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn is_generator_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_generator)
}

fn is_outer_generator_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_outer_generator)
}

fn generator_output_shape(graph: &PlanGraph, id: ExpressionId) -> GeneratorOutputShape {
    let Some(expr) = graph.expression(id) else {
        return GeneratorOutputShape::None;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return GeneratorOutputShape::None;
    };
    match &call.function {
        Deferred::Pending(syntax) => match syntax.capabilities {
            Deferred::Ready(caps) => caps.generator_shape,
            Deferred::Pending(_) => GeneratorOutputShape::None,
        },
        Deferred::Ready(function_id) => match graph.resources().function(*function_id) {
            Some(definition) => definition.options.generator_shape,
            None => GeneratorOutputShape::None,
        },
    }
}

fn generator_column_kind(graph: &PlanGraph, id: ExpressionId) -> u8 {
    match generator_output_shape(graph, id) {
        GeneratorOutputShape::PosExplode => 1,
        GeneratorOutputShape::VariantExplode => 2,
        GeneratorOutputShape::TimeWindow => 3,
        GeneratorOutputShape::JsonTuple => 4,
        GeneratorOutputShape::None
        | GeneratorOutputShape::SingleColumn
        | GeneratorOutputShape::Inline
        | GeneratorOutputShape::Stack => 0,
    }
}

fn generator_function_kind(graph: &PlanGraph, id: ExpressionId) -> u8 {
    match generator_output_shape(graph, id) {
        GeneratorOutputShape::PosExplode => 1,
        GeneratorOutputShape::VariantExplode => 2,
        GeneratorOutputShape::Inline => 3,
        GeneratorOutputShape::None
        | GeneratorOutputShape::SingleColumn
        | GeneratorOutputShape::Stack
        | GeneratorOutputShape::TimeWindow
        | GeneratorOutputShape::JsonTuple => 0,
    }
}

fn json_tuple_field_count(graph: &PlanGraph, id: ExpressionId) -> usize {
    let Some(expr) = graph.expression(id) else {
        return 1;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return 1;
    };
    if call.arguments.len() > 1 {
        call.arguments.len() - 1
    } else {
        1
    }
}

fn intern_json_tuple_column_names(
    graph: &mut PlanGraph,
    count: usize,
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count {
        let mut s = String::from("c");
        push_usize_decimal(&mut s, i);
        names.push(graph.intern_symbol(s.as_str())?);
        i += 1;
    }
    Ok(names)
}

fn default_generator_column_names(
    graph: &mut PlanGraph,
    id: ExpressionId,
) -> PlanResult<Vec<SymbolId>> {
    match generator_column_kind(graph, id) {
        1 => {
            let pos = graph.intern_symbol("pos")?;
            let col = graph.intern_symbol("col")?;
            Ok(vec![pos, col])
        }
        2 => {
            let pos = graph.intern_symbol("pos")?;
            let key = graph.intern_symbol("key")?;
            let value = graph.intern_symbol("value")?;
            Ok(vec![pos, key, value])
        }
        3 => {
            let window = graph.intern_symbol("window")?;
            Ok(vec![window])
        }
        4 => {
            let count = json_tuple_field_count(graph, id);
            intern_json_tuple_column_names(graph, count)
        }
        _ => {
            let col = graph.intern_symbol("col")?;
            Ok(vec![col])
        }
    }
}

fn intern_generator_output_names(
    graph: &mut PlanGraph,
    kind: u8,
    is_map: bool,
) -> PlanResult<Vec<SymbolId>> {
    if kind == 1 {
        let pos = graph.intern_symbol("pos")?;
        if is_map {
            let key = graph.intern_symbol("key")?;
            let value = graph.intern_symbol("value")?;
            return Ok(vec![pos, key, value]);
        }
        let col = graph.intern_symbol("col")?;
        return Ok(vec![pos, col]);
    }
    if kind == 2 {
        let pos = graph.intern_symbol("pos")?;
        let key = graph.intern_symbol("key")?;
        let value = graph.intern_symbol("value")?;
        return Ok(vec![pos, key, value]);
    }
    if is_map {
        let key = graph.intern_symbol("key")?;
        let value = graph.intern_symbol("value")?;
        return Ok(vec![key, value]);
    }
    let col = graph.intern_symbol("col")?;
    Ok(vec![col])
}

fn infer_generator_output_names(
    graph: &mut PlanGraph,
    generator_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<Vec<SymbolId>> {
    let arg_data_type = generator_arg_data_type(graph, generator_expr, input_scope, case_sensitive);
    let kind = generator_function_kind(graph, generator_expr);
    if kind == 3
        && let Some(field_names) = inline_struct_field_names(graph, arg_data_type)
    {
        return Ok(field_names);
    }
    let is_map = is_map_data_type(graph, arg_data_type)
        || generator_arg_is_map(graph, generator_expr, input_scope, case_sensitive);
    intern_generator_output_names(graph, kind, is_map)
}

fn generator_arg_data_type(
    graph: &PlanGraph,
    generator_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let expr = graph.expression(generator_expr)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    if call.arguments.is_empty() {
        return None;
    }
    let arg_expr = graph.expression(call.arguments[0].expression)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &arg_expr.kind else {
        return None;
    };
    let mut found = None;
    let mut matched = false;
    let mut i = 0usize;
    while i < input_scope.columns.len() && !matched {
        if graph
            .symbols()
            .matches(input_scope.columns[i].name, unresolved.name, case_sensitive)
        {
            found = input_scope.columns[i].data_type;
            matched = true;
        }
        i += 1;
    }
    found
}

fn find_scope_column_data_type(
    graph: &PlanGraph,
    unresolved: &UnresolvedColumn,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    if let Some(idx) = unresolved.resolved_index
        && idx < input_scope.columns.len()
    {
        return input_scope.columns[idx].data_type;
    }
    let mut found = None;
    let mut matched = false;
    let mut i = 0usize;
    while i < input_scope.columns.len() && !matched {
        if graph
            .symbols()
            .matches(input_scope.columns[i].name, unresolved.name, case_sensitive)
        {
            found = input_scope.columns[i].data_type;
            matched = true;
        }
        i += 1;
    }
    found
}

fn generator_arg_is_map(
    graph: &PlanGraph,
    generator_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    let Some(expr) = graph.expression(generator_expr) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.arguments.is_empty() {
        return false;
    }
    expr_is_map_producing(
        graph,
        call.arguments[0].expression,
        input_scope,
        case_sensitive,
    )
}

fn is_map_data_type(graph: &PlanGraph, data_type: Option<DataTypeId>) -> bool {
    let Some(id) = data_type else {
        return false;
    };
    matches!(graph.data_type(id), Some(DataType::Map { .. }))
}

fn list_element_data_type(data_type: &DataType) -> Option<DataTypeId> {
    match data_type {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.data_type),
        _ => None,
    }
}

fn inline_struct_field_names(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
) -> Option<Vec<SymbolId>> {
    let id = data_type?;
    let element_data_type = list_element_data_type(graph.data_type(id)?)?;
    let fields = graph.data_type(element_data_type)?.as_struct_fields()?;
    if fields.is_empty() {
        return None;
    }
    Some(collect_field_name_symbols(fields))
}

#[expect(clippy::single_char_add_str)]
fn intern_gen_column_name(
    graph: &mut PlanGraph,
    gen_idx: usize,
    column_idx: usize,
) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_gen_");
    push_usize_decimal(&mut name, gen_idx);
    name.push_str("_");
    push_usize_decimal(&mut name, column_idx);
    graph.intern_symbol_owned(name)
}

fn intern_gen_column_names(
    graph: &mut PlanGraph,
    gen_idx: usize,
    count: usize,
) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(count);
    let mut c = 0usize;
    while c < count {
        out.push(intern_gen_column_name(graph, gen_idx, c)?);
        c += 1;
    }
    Ok(out)
}
