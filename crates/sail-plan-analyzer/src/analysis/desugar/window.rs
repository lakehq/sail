// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind, FunctionCall, Generate,
    GeneratorOutputShape, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    SelectItem, SymbolId, WindowItem, WindowRelation,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, require_mapped_relation,
    rewrite_expression, walk_expression_unique,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::helpers::{
    desugar_exprs_equal, extract_call_name_symbol, make_indexed_unresolved_col,
    make_unresolved_col, push_usize_decimal, symbol_in_slice,
};
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, require_scope};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

pub(crate) struct ExtractedAggregateWindowGenerators {
    pub(crate) input: RelationId,
    pub(crate) grouping: Vec<ExpressionId>,
    pub(crate) aggregates: Vec<ExpressionId>,
    pub(crate) extracted_windows: Vec<(ExpressionId, SymbolId)>,
}

struct ContainsWindowVisitor {
    found: bool,
}

impl ExpressionVisitor for ContainsWindowVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if matches!(expr.kind, ExpressionKind::Window(_)) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

struct ExtractWindowRewriter {
    window_items: Vec<WindowItem>,
    base_index: usize,
}

impl ExpressionRewriter for ExtractWindowRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Window(_) => {
                let win_alias =
                    intern_window_column_name(graph, self.base_index + self.window_items.len())?;
                self.window_items.push(WindowItem {
                    expression: id,
                    alias: win_alias,
                });
                make_unresolved_col(graph, win_alias, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

struct CollectWindowFunctionIdsVisitor {
    result: Vec<ExpressionId>,
}

impl ExpressionVisitor for CollectWindowFunctionIdsVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if let ExpressionKind::Window(win) = &expr.kind {
            self.result.push(win.function);
        }
        Ok(WalkControl::Continue)
    }
}

struct ReferencesAnySymbolVisitor<'a> {
    targets: &'a [SymbolId],
    case_sensitive: bool,
    found: bool,
}

impl ExpressionVisitor for ReferencesAnySymbolVisitor<'_> {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind
            && unresolved.qualifier.is_empty()
            && unresolved.resolved_index.is_none()
            && symbol_in_slice(graph, self.targets, unresolved.name, self.case_sensitive)
        {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

struct ContainsInputFileVisitor {
    found: bool,
}

impl ExpressionVisitor for ContainsInputFileVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if is_zero_arg_input_file_call(graph, id) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

struct StageInputFileRewriter {
    base_len: usize,
    staged: Vec<(ExpressionId, SymbolId)>,
}

impl ExpressionRewriter for StageInputFileRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if is_zero_arg_input_file_call(graph, id) {
            let slot_idx = self.base_len + self.staged.len();
            let alias = intern_win_input_file_name(graph, self.staged.len())?;
            self.staged.push((id, alias));
            return make_indexed_unresolved_col(graph, alias, slot_idx, origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

struct ExtractWindowGeneratorsRewriter {
    windows: Vec<(ExpressionId, SymbolId)>,
    case_sensitive: bool,
}

impl ExpressionRewriter for ExtractWindowGeneratorsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if is_window_generator_call(graph, call) => {
                let rebuilt = rebuild_expression_with_mapped_children(
                    graph,
                    expression.kind,
                    mapped,
                    origin,
                )?;
                let column_name = match find_matching_window_generator(
                    graph,
                    self.windows.as_slice(),
                    rebuilt,
                    self.case_sensitive,
                ) {
                    Some(existing) => existing,
                    None => {
                        let name = intern_window_gen_column_name(graph, self.windows.len())?;
                        self.windows.push((rebuilt, name));
                        name
                    }
                };
                make_unresolved_col(graph, column_name, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

struct ReplaceExistingWindowGenRewriter<'a> {
    windows: &'a [(ExpressionId, SymbolId)],
    case_sensitive: bool,
}

impl ExpressionRewriter for ReplaceExistingWindowGenRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if is_window_generator_call(graph, call) => {
                let rebuilt = rebuild_expression_with_mapped_children(
                    graph,
                    expression.kind,
                    mapped,
                    origin,
                )?;
                if let Some(existing) = find_matching_window_generator(
                    graph,
                    self.windows,
                    rebuilt,
                    self.case_sensitive,
                ) {
                    make_unresolved_col(graph, existing, origin)
                } else {
                    Ok(rebuilt)
                }
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_window_relation(
        &self,
        graph: &mut PlanGraph,
        window: WindowRelation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, window.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), window.input, origin)?;
        let items = self.desugar_window_items(graph, window.items.as_slice(), &input_scope)?;
        let mut output_scope = input_scope.with_transparent_parent(window.input);
        for item in &items {
            output_scope.columns.push(ScopedColumn::plain(item.alias));
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Window(WindowRelation { input, items }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }
}

pub(crate) fn extract_windows_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    stage_scope: &ScopeInfo,
    allow_stage_input_file: bool,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut window_items = Vec::new();
    let mut rewritten_items = Vec::with_capacity(items.len());
    let mut item_has_window = Vec::with_capacity(items.len());
    let mut win_dep_aliases = Vec::new();
    for item in items {
        let (has_win, alias_opt) = classify_select_item_window_dep(
            graph,
            &item,
            win_dep_aliases.as_slice(),
            case_sensitive,
        );
        if has_win && let Some(alias_symbol) = alias_opt {
            win_dep_aliases.push(alias_symbol);
        }
        item_has_window.push(has_win);
        let rewritten = extract_windows_from_select_item(graph, item, &mut window_items)?;
        rewritten_items.push(rewritten);
    }
    if window_items.is_empty() {
        Ok((input, rewritten_items))
    } else {
        let win_input = if allow_stage_input_file {
            stage_input_file_for_window_siblings(
                graph,
                input,
                stage_scope,
                &mut rewritten_items,
                item_has_window.as_slice(),
                origin,
            )?
        } else {
            input
        };
        let window_relation = graph.add_relation_detached(Relation::new(
            RelationKind::Window(WindowRelation {
                input: win_input,
                items: window_items,
            }),
            origin,
        ))?;
        Ok((window_relation, rewritten_items))
    }
}

pub(crate) fn extract_windows_from_filter_expr(
    graph: &mut PlanGraph,
    input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId, usize)> {
    if !expression_contains_window(graph, expr) {
        return Ok((input, expr, 0));
    }
    let mut window_items = Vec::new();
    let rewritten = replace_windows_with_columns(graph, expr, &mut window_items)?;
    let count = window_items.len();
    if count == 0 {
        return Ok((input, rewritten, 0));
    }
    let window_relation = graph.add_relation_detached(Relation::new(
        RelationKind::Window(WindowRelation {
            input,
            items: window_items,
        }),
        origin,
    ))?;
    Ok((window_relation, rewritten, count))
}

pub(crate) fn collect_window_function_ids(
    graph: &PlanGraph,
    root: ExpressionId,
) -> Vec<ExpressionId> {
    let mut visitor = CollectWindowFunctionIdsVisitor { result: Vec::new() };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.result
}

pub(crate) fn expression_references_any_symbol(
    graph: &PlanGraph,
    root: ExpressionId,
    targets: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if targets.is_empty() {
        return false;
    }
    let mut visitor = ReferencesAnySymbolVisitor {
        targets,
        case_sensitive,
        found: false,
    };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

pub(crate) fn extract_window_generators_from_aggregate(
    graph: &mut PlanGraph,
    mut input: RelationId,
    grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<ExtractedAggregateWindowGenerators> {
    let mut rewriter = ExtractWindowGeneratorsRewriter {
        windows: Vec::new(),
        case_sensitive,
    };
    let out_grouping = rewrite_expr_list_window_generators(graph, grouping, &mut rewriter)?;
    let out_aggregates = rewrite_expr_list_window_generators(graph, aggregates, &mut rewriter)?;
    let mut i = 0usize;
    while i < rewriter.windows.len() {
        let (generator_expr, column_name) = rewriter.windows[i];
        input = graph.add_relation_detached(Relation::new(
            RelationKind::Generate(Generate {
                input,
                generator: generator_expr,
                outer: false,
                qualifier: None,
                column_names: vec![column_name],
            }),
            origin,
        ))?;
        i += 1;
    }
    Ok(ExtractedAggregateWindowGenerators {
        input,
        grouping: out_grouping,
        aggregates: out_aggregates,
        extracted_windows: rewriter.windows,
    })
}

pub(crate) fn rewrite_having_window_generators(
    graph: &mut PlanGraph,
    having: ExpressionId,
    windows: &[(ExpressionId, SymbolId)],
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    if windows.is_empty() {
        return Ok(having);
    }
    let mut rewriter = ReplaceExistingWindowGenRewriter {
        windows,
        case_sensitive,
    };
    rewrite_expression(graph, having, false, &mut rewriter)
}

fn expression_contains_window(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsWindowVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn extract_windows_from_select_item(
    graph: &mut PlanGraph,
    item: SelectItem,
    window_items: &mut Vec<WindowItem>,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            if expression_contains_window(graph, expression) {
                let rewritten_expr = replace_windows_with_columns(graph, expression, window_items)?;
                Ok(SelectItem::Expression {
                    expression: rewritten_expr,
                    alias,
                    metadata,
                })
            } else {
                Ok(SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                })
            }
        }
        other => Ok(other),
    }
}

fn replace_windows_with_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    window_items: &mut Vec<WindowItem>,
) -> PlanResult<ExpressionId> {
    let mut rewriter = ExtractWindowRewriter {
        window_items: Vec::new(),
        base_index: window_items.len(),
    };
    let rewritten = rewrite_expression(graph, root, true, &mut rewriter)?;
    for item in rewriter.window_items {
        window_items.push(item);
    }
    Ok(rewritten)
}

fn classify_select_item_window_dep(
    graph: &PlanGraph,
    item: &SelectItem,
    win_dep_aliases: &[SymbolId],
    case_sensitive: bool,
) -> (bool, Option<SymbolId>) {
    let SelectItem::Expression {
        expression, alias, ..
    } = item
    else {
        return (false, None);
    };
    let has_win = expression_contains_window(graph, *expression)
        || expression_references_any_symbol(graph, *expression, win_dep_aliases, case_sensitive);
    (has_win, *alias)
}

fn stage_input_file_for_window_siblings(
    graph: &mut PlanGraph,
    input: RelationId,
    input_scope: &ScopeInfo,
    items: &mut [SelectItem],
    item_has_window: &[bool],
    origin: Origin,
) -> PlanResult<RelationId> {
    if !any_window_free_input_file(graph, items, item_has_window) {
        return Ok(input);
    }
    let mut rewriter = StageInputFileRewriter {
        base_len: input_scope.columns.len(),
        staged: Vec::new(),
    };
    rewrite_all_window_free_input_file_items(graph, items, item_has_window, &mut rewriter)?;
    if rewriter.staged.is_empty() {
        return Ok(input);
    }
    let mut stage_items =
        build_staged_passthrough_items(graph, input_scope, rewriter.staged.len(), origin)?;
    append_staged_input_file_items(&mut stage_items, rewriter.staged);
    graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input,
            items: stage_items,
        }),
        origin,
    ))
}

fn any_window_free_input_file(
    graph: &PlanGraph,
    items: &[SelectItem],
    item_has_window: &[bool],
) -> bool {
    let mut needed = false;
    let mut i = 0usize;
    while i < items.len() && i < item_has_window.len() && !needed {
        if select_item_has_window_free_input_file(graph, &items[i], item_has_window[i]) {
            needed = true;
        }
        i += 1;
    }
    needed
}

fn select_item_has_window_free_input_file(
    graph: &PlanGraph,
    item: &SelectItem,
    has_win: bool,
) -> bool {
    if has_win {
        return false;
    }
    match item {
        SelectItem::Expression { expression, .. } => {
            expression_contains_input_file_call(graph, *expression)
        }
        _ => false,
    }
}

fn rewrite_all_window_free_input_file_items(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    item_has_window: &[bool],
    rewriter: &mut StageInputFileRewriter,
) -> PlanResult<()> {
    let mut idx = 0usize;
    while idx < items.len() && idx < item_has_window.len() {
        rewrite_window_free_input_file_item(
            graph,
            &mut items[idx],
            item_has_window[idx],
            rewriter,
        )?;
        idx += 1;
    }
    Ok(())
}

fn rewrite_window_free_input_file_item(
    graph: &mut PlanGraph,
    item: &mut SelectItem,
    has_win: bool,
    rewriter: &mut StageInputFileRewriter,
) -> PlanResult<()> {
    if has_win {
        return Ok(());
    }
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item.clone()
    else {
        return Ok(());
    };
    if expression_contains_input_file_call(graph, expression) {
        let replaced = rewrite_expression(graph, expression, true, rewriter)?;
        *item = SelectItem::Expression {
            expression: replaced,
            alias,
            metadata,
        };
    }
    Ok(())
}

fn build_staged_passthrough_items(
    graph: &mut PlanGraph,
    input_scope: &ScopeInfo,
    extra_capacity: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut stage_items = Vec::with_capacity(input_scope.columns.len() + extra_capacity);
    let mut c = 0usize;
    while c < input_scope.columns.len() {
        let column_expr =
            make_indexed_unresolved_col(graph, input_scope.columns[c].name, c, origin)?;
        stage_items.push(SelectItem::Expression {
            expression: column_expr,
            alias: None,
            metadata: None,
        });
        c += 1;
    }
    Ok(stage_items)
}

fn append_staged_input_file_items(
    stage_items: &mut Vec<SelectItem>,
    staged: Vec<(ExpressionId, SymbolId)>,
) {
    for (call_expr, alias) in staged {
        stage_items.push(SelectItem::Expression {
            expression: call_expr,
            alias: Some(alias),
            metadata: None,
        });
    }
}

fn expression_contains_input_file_call(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsInputFileVisitor { found: false };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn is_zero_arg_input_file_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if !call.arguments.is_empty() {
        return false;
    }
    let Some(name_symbol) = extract_call_name_symbol(graph, &call.function) else {
        return false;
    };
    let Some(name) = graph.symbols().get(name_symbol) else {
        return false;
    };
    name.eq_ignore_ascii_case("input_file_name")
        || name.eq_ignore_ascii_case("input_file_block_start")
        || name.eq_ignore_ascii_case("input_file_block_length")
}

fn is_window_generator_call(_graph: &PlanGraph, call: &FunctionCall) -> bool {
    if call.arguments.len() < 2 || call.arguments.len() > 4 {
        return false;
    }
    let Deferred::Pending(ref syntax) = call.function else {
        return false;
    };
    matches!(
        syntax.capabilities,
        Deferred::Ready(caps) if caps.generator_shape == GeneratorOutputShape::TimeWindow
    )
}

fn rewrite_expr_list_window_generators(
    graph: &mut PlanGraph,
    expressions: Vec<ExpressionId>,
    rewriter: &mut ExtractWindowGeneratorsRewriter,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(expressions.len());
    for expr in expressions {
        out.push(rewrite_expression(graph, expr, false, rewriter)?);
    }
    Ok(out)
}

fn find_matching_window_generator(
    graph: &PlanGraph,
    windows: &[(ExpressionId, SymbolId)],
    candidate: ExpressionId,
    case_sensitive: bool,
) -> Option<SymbolId> {
    let mut found = None;
    let mut i = 0usize;
    while i < windows.len() && found.is_none() {
        if desugar_exprs_equal(graph, windows[i].0, candidate, case_sensitive) {
            found = Some(windows[i].1);
        }
        i += 1;
    }
    found
}

fn intern_window_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_window_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn intern_win_input_file_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_win_input_file_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn intern_window_gen_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    if index == 0 {
        graph.intern_symbol("window")
    } else {
        let mut name = String::from("__sail_window_");
        push_usize_decimal(&mut name, index);
        graph.intern_symbol(name.as_str())
    }
}
