// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec::Vec;

use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    Aggregate, AggregateMode, ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind,
    Filter, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem, SymbolId,
    WildcardOptions,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, WalkControl, require_mapped_relation,
    rewrite_expression, walk_expression_unique,
};

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::generator::{
    ProjectGeneratorsInput, extract_generators_from_project,
};
use crate::analysis::desugar::grouping::{
    HavingAliasContext, build_grouping_passthrough_items, build_grouping_scoped_column,
    extract_grouping_explicit_aliases, flatten_desugar_grouping, has_any_grouping_alias,
    has_any_grouping_set_expr, replace_grouping_exprs_with_indexed_cols,
    substitute_having_select_aliases,
};
use crate::analysis::desugar::helpers::{
    collect_derived_names, contains_expression_id, derive_expression_name, make_unresolved_col,
    push_usize_decimal, select_item_expr, unwrap_top_alias,
};
use crate::analysis::desugar::partition::{
    PartitionOpKind, extract_partition_ops_from_aggregate, extract_partition_ops_from_expr,
    extract_partition_ops_from_project, replace_existing_partition_ops,
};
use crate::analysis::desugar::scope::{ScopeInfo, ScopedColumn, require_scope};
use crate::analysis::desugar::wildcard::{
    ExpandedSelectItems, WildcardSpec, extract_wildcard_qualifier,
};
use crate::analysis::desugar::window::{
    collect_window_function_ids, extract_window_generators_from_aggregate,
    extract_windows_from_project, rewrite_having_window_generators,
};
use crate::analysis::helpers::rebuild_expression_with_mapped_children;

pub(crate) struct PureAggregates {
    pub(crate) expressions: Vec<ExpressionId>,
    pub(crate) aliases: Vec<Option<SymbolId>>,
}

impl PureAggregates {
    pub(crate) fn new() -> Self {
        Self {
            expressions: Vec::new(),
            aliases: Vec::new(),
        }
    }
}

struct DesugaredAggregateList {
    expressions: Vec<ExpressionId>,
    explicit_aliases: Vec<Option<SymbolId>>,
    names: Vec<SymbolId>,
}

struct BareAggregateSpec<'a> {
    input: RelationId,
    grouping: Vec<ExpressionId>,
    flat_grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    explicit_aliases: Vec<Option<SymbolId>>,
    aggregate_names: Vec<SymbolId>,
    mode: AggregateMode,
    input_scope: &'a ScopeInfo,
    include_grouping_in_scope: bool,
    origin: Origin,
}

struct MixedAggregateSpec<'a> {
    input: RelationId,
    grouping: Vec<ExpressionId>,
    flat_grouping: Vec<ExpressionId>,
    grouping_aliases: Vec<Option<SymbolId>>,
    aggregates: Vec<ExpressionId>,
    explicit_aliases: Vec<Option<SymbolId>>,
    aggregate_names: Vec<SymbolId>,
    having: Option<ExpressionId>,
    with_grouping_expressions: bool,
    mode: AggregateMode,
    extracted_partition_ops: Vec<(PartitionOpKind, SymbolId)>,
    extracted_windows: Vec<(ExpressionId, SymbolId)>,
    input_scope: &'a ScopeInfo,
    include_grouping_in_scope: bool,
    origin: Origin,
}

#[derive(Clone, Copy)]
struct AggregateHavingContext<'a> {
    input_scope: &'a ScopeInfo,
    aggregates: &'a [ExpressionId],
    explicit_aliases: &'a [Option<SymbolId>],
    flat_grouping: &'a [ExpressionId],
    extracted_partition_ops: &'a [(PartitionOpKind, SymbolId)],
    extracted_windows: &'a [(ExpressionId, SymbolId)],
    origin: Origin,
}

#[derive(Clone, Copy)]
struct MixedAggregateExtractSpec<'a> {
    aggregates: &'a [ExpressionId],
    explicit_aliases: &'a [Option<SymbolId>],
    aggregate_names: &'a [SymbolId],
    flat_grouping: &'a [ExpressionId],
    case_sensitive: bool,
    origin: Origin,
}

struct ExtractedMixedAggregates {
    pure_aggregates: PureAggregates,
    project_items: Vec<SelectItem>,
    output_names: Vec<SymbolId>,
}

struct ExtractedGlobalAggregates {
    pure_aggregates: PureAggregates,
    rewritten_items: Vec<SelectItem>,
}

#[derive(Clone, Copy)]
struct MixedAggregateScopeContext<'a> {
    with_grouping_expressions: bool,
    flat_grouping: &'a [ExpressionId],
    grouping_aliases: &'a [Option<SymbolId>],
    project_items: &'a [SelectItem],
    output_names: &'a [SymbolId],
    input_scope: &'a ScopeInfo,
    preserve_plan_ids: bool,
}

struct ContainsAggregateVisitor<'a> {
    window_functions: &'a [ExpressionId],
    found: bool,
}

impl ExpressionVisitor for ContainsAggregateVisitor<'_> {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<WalkControl> {
        if !contains_expression_id(self.window_functions, id) && is_aggregate_call(graph, id) {
            self.found = true;
            return Ok(WalkControl::Stop);
        }
        Ok(WalkControl::Continue)
    }
}

struct ExtractAggregateRewriter {
    pure_aggregates: Vec<ExpressionId>,
    pure_aliases: Vec<Option<SymbolId>>,
    base_index: usize,
    window_function_ids: Vec<ExpressionId>,
}

impl ExpressionRewriter for ExtractAggregateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let is_pure_aggregate = !contains_expression_id(self.window_function_ids.as_slice(), id)
            && is_aggregate_call(graph, id);
        if is_pure_aggregate {
            let agg_alias =
                intern_agg_column_name(graph, self.base_index + self.pure_aggregates.len())?;
            self.pure_aggregates.push(id);
            self.pure_aliases.push(Some(agg_alias));
            return make_unresolved_col(graph, agg_alias, origin);
        }
        if let Some(unresolved) = expression.kind.as_unresolved_column() {
            let mut cleared = unresolved.clone();
            cleared.resolved_index = None;
            return graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(cleared)),
                origin,
            ));
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_aggregate(
        &self,
        graph: &mut PlanGraph,
        aggregate: Aggregate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, aggregate.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), aggregate.input, origin)?;
        let grouping_aliases =
            extract_grouping_explicit_aliases(graph, aggregate.grouping.as_slice());
        let raw_grouping =
            self.desugar_expr_list(graph, aggregate.grouping.as_slice(), &input_scope)?;
        let desugared_aggregates = self.desugar_aggregate_list(
            graph,
            aggregate.aggregates.as_slice(),
            &input_scope,
            origin,
        )?;
        let grouping = self.desugar_aggregate_grouping(
            graph,
            raw_grouping,
            desugared_aggregates.expressions.as_slice(),
            desugared_aggregates.explicit_aliases.as_slice(),
            &input_scope,
            origin,
        )?;
        let partition_ops = extract_partition_ops_from_aggregate(
            graph,
            input,
            grouping,
            desugared_aggregates.expressions,
            origin,
        )?;
        let window_generators = extract_window_generators_from_aggregate(
            graph,
            partition_ops.input,
            partition_ops.grouping,
            partition_ops.aggregates,
            self.case_sensitive,
            origin,
        )?;
        let flat_grouping = flatten_desugar_grouping(
            graph,
            window_generators.grouping.as_slice(),
            self.case_sensitive,
        );
        let has_grouping_alias = has_any_grouping_alias(grouping_aliases.as_slice());
        let has_grouping_sets =
            has_any_grouping_set_expr(graph, window_generators.grouping.as_slice());

        if aggregate.with_grouping_expressions
            && aggregate.having.is_none()
            && !has_grouping_alias
            && all_bare_aggregate_calls(graph, window_generators.aggregates.as_slice())
        {
            let bare_spec = BareAggregateSpec {
                input: window_generators.input,
                grouping: window_generators.grouping,
                flat_grouping,
                aggregates: window_generators.aggregates,
                explicit_aliases: desugared_aggregates.explicit_aliases,
                aggregate_names: desugared_aggregates.names,
                mode: aggregate.mode,
                input_scope: &input_scope,
                include_grouping_in_scope: !has_grouping_sets,
                origin,
            };
            return desugar_aggregate_bare(graph, bare_spec);
        }

        let mixed_spec = MixedAggregateSpec {
            input: window_generators.input,
            grouping: window_generators.grouping,
            flat_grouping,
            grouping_aliases,
            aggregates: window_generators.aggregates,
            explicit_aliases: desugared_aggregates.explicit_aliases,
            aggregate_names: desugared_aggregates.names,
            having: aggregate.having,
            with_grouping_expressions: aggregate.with_grouping_expressions,
            mode: aggregate.mode,
            extracted_partition_ops: partition_ops.extracted_ops,
            extracted_windows: window_generators.extracted_windows,
            input_scope: &input_scope,
            include_grouping_in_scope: !has_grouping_sets,
            origin,
        };
        self.desugar_aggregate_mixed(graph, mixed_spec)
    }

    fn desugar_aggregate_mixed(
        &self,
        graph: &mut PlanGraph,
        spec: MixedAggregateSpec<'_>,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        // Mixed aggregate/projection list (e.g. `SELECT k, SUM(v) FROM t GROUP BY k` or
        // `SELECT SUM(v) + 1 FROM t`): extract pure aggregate calls into `Aggregate` and project.
        let (mut project_items, mut output_names) = if spec.with_grouping_expressions {
            build_grouping_passthrough_items(
                graph,
                spec.flat_grouping.as_slice(),
                spec.grouping_aliases.as_slice(),
                spec.origin,
            )?
        } else {
            (Vec::new(), Vec::new())
        };
        let extract_spec = MixedAggregateExtractSpec {
            aggregates: spec.aggregates.as_slice(),
            explicit_aliases: spec.explicit_aliases.as_slice(),
            aggregate_names: spec.aggregate_names.as_slice(),
            flat_grouping: spec.flat_grouping.as_slice(),
            case_sensitive: self.case_sensitive,
            origin: spec.origin,
        };
        let mut extracted = extract_mixed_aggregate_items(graph, extract_spec)?;
        for item in extracted.project_items {
            project_items.push(item);
        }
        for name in extracted.output_names {
            output_names.push(name);
        }
        let having_context = AggregateHavingContext {
            input_scope: spec.input_scope,
            aggregates: spec.aggregates.as_slice(),
            explicit_aliases: spec.explicit_aliases.as_slice(),
            flat_grouping: spec.flat_grouping.as_slice(),
            extracted_partition_ops: spec.extracted_partition_ops.as_slice(),
            extracted_windows: spec.extracted_windows.as_slice(),
            origin: spec.origin,
        };
        let rewritten_having = self.desugar_aggregate_having(
            graph,
            spec.having,
            having_context,
            &mut extracted.pure_aggregates,
        )?;
        let aggregate_id = graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: spec.input,
                grouping: spec.grouping,
                aggregates: extracted.pure_aggregates.expressions,
                aggregate_aliases: extracted.pure_aggregates.aliases,
                having: None,
                with_grouping_expressions: true,
                mode: spec.mode,
                slot_mapping: None,
            }),
            spec.origin,
        ))?;
        let filtered =
            apply_optional_having_filter(graph, aggregate_id, rewritten_having, spec.origin)?;
        let (windowed, project_items, output_names) = finish_mixed_aggregate_projection(
            graph,
            filtered,
            project_items,
            output_names,
            self.case_sensitive,
            spec.origin,
        )?;
        let scope_context = MixedAggregateScopeContext {
            with_grouping_expressions: spec.with_grouping_expressions,
            flat_grouping: spec.flat_grouping.as_slice(),
            grouping_aliases: spec.grouping_aliases.as_slice(),
            project_items: project_items.as_slice(),
            output_names: output_names.as_slice(),
            input_scope: spec.input_scope,
            preserve_plan_ids: spec.include_grouping_in_scope,
        };
        let output_scope = build_mixed_aggregate_output_scope(graph, scope_context);
        let project = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: windowed,
                items: project_items,
            }),
            spec.origin,
        ))?;
        Ok((project, output_scope))
    }

    fn desugar_aggregate_having(
        &self,
        graph: &mut PlanGraph,
        having: Option<ExpressionId>,
        context: AggregateHavingContext<'_>,
        pure_aggregates: &mut PureAggregates,
    ) -> PlanResult<Option<ExpressionId>> {
        let Some(having) = having else {
            return Ok(None);
        };
        let desugared_having = self.desugar_expression(graph, having, context.input_scope)?;
        let desugared_having = replace_existing_partition_ops(
            graph,
            desugared_having,
            context.extracted_partition_ops,
        )?;
        let desugared_having = rewrite_having_window_generators(
            graph,
            desugared_having,
            context.extracted_windows,
            self.case_sensitive,
        )?;
        let alias_context = HavingAliasContext {
            aggregates: context.aggregates,
            explicit_aliases: context.explicit_aliases,
            flat_grouping: context.flat_grouping,
            input_scope: context.input_scope,
            case_sensitive: self.case_sensitive,
        };
        let desugared_having =
            substitute_having_select_aliases(graph, desugared_having, alias_context)?;
        let rewritten = replace_aggregates_with_columns(graph, desugared_having, pure_aggregates)?;
        let rewritten = replace_grouping_exprs_with_indexed_cols(
            graph,
            rewritten,
            context.flat_grouping,
            self.case_sensitive,
            context.origin,
        )?;
        Ok(Some(rewritten))
    }

    fn desugar_aggregate_list(
        &self,
        graph: &mut PlanGraph,
        expressions: &[ExpressionId],
        scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<DesugaredAggregateList> {
        let mut out = DesugaredAggregateList {
            expressions: Vec::with_capacity(expressions.len()),
            explicit_aliases: Vec::with_capacity(expressions.len()),
            names: Vec::with_capacity(expressions.len()),
        };
        let empty_options = WildcardOptions {
            ilike_pattern: None,
            exclude_columns: None,
            except_columns: None,
            replace_columns: None,
            rename_columns: None,
        };
        for (i, &expr) in expressions.iter().enumerate() {
            let (inner, alias, _) = unwrap_top_alias(graph, expr)?;
            if alias.is_none()
                && let Some(qualifier) = extract_wildcard_qualifier(graph, inner)
            {
                let spec = WildcardSpec {
                    qualifier: qualifier.as_slice(),
                    plan_id: None,
                    options: &empty_options,
                    origin,
                };
                let expanded = self.expand_wildcard(graph, spec, scope)?;
                append_expanded_aggregate_items(graph, &expanded, &mut out)?;
            } else {
                let desugared = self.desugar_expression(graph, inner, scope)?;
                let name = match alias {
                    Some(a) => a,
                    None => derive_expression_name(graph, desugared, i)?,
                };
                out.expressions.push(desugared);
                out.explicit_aliases.push(alias);
                out.names.push(name);
            }
        }
        Ok(out)
    }
}

pub(crate) fn extract_global_aggregates_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut has_agg = false;
    for item in &items {
        if let SelectItem::Expression { expression, .. } = item
            && expression_contains_aggregate(graph, *expression)
        {
            has_agg = true;
        }
    }
    if !has_agg {
        return Ok((input, items));
    }
    let extracted = extract_global_agg_items_loop(graph, items)?;
    let aggregate_relation = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input,
            grouping: Vec::new(),
            aggregates: extracted.pure_aggregates.expressions,
            aggregate_aliases: extracted.pure_aggregates.aliases,
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            slot_mapping: None,
        }),
        origin,
    ))?;
    Ok((aggregate_relation, extracted.rewritten_items))
}

pub(crate) fn is_aggregate_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.is_distinct || call.filter.is_some() || !call.order_by.is_empty() {
        return true;
    }
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    if syntax.inline_id.is_some() {
        return syntax.inline_is_aggregate;
    }
    if syntax.is_distinct || syntax.filter.is_some() || !syntax.order_by.is_empty() {
        return true;
    }
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_aggregate)
}

pub(crate) fn expression_contains_aggregate(graph: &PlanGraph, root: ExpressionId) -> bool {
    let window_functions = collect_window_function_ids(graph, root);
    let mut visitor = ContainsAggregateVisitor {
        window_functions: window_functions.as_slice(),
        found: false,
    };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

pub(crate) fn replace_aggregates_with_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    pure_aggregates: &mut PureAggregates,
) -> PlanResult<ExpressionId> {
    let window_function_ids = collect_window_function_ids(graph, root);
    let mut rewriter = ExtractAggregateRewriter {
        pure_aggregates: Vec::new(),
        pure_aliases: Vec::new(),
        base_index: pure_aggregates.expressions.len(),
        window_function_ids,
    };
    let rewritten = rewrite_expression(graph, root, true, &mut rewriter)?;
    for agg in rewriter.pure_aggregates {
        pure_aggregates.expressions.push(agg);
    }
    for alias in rewriter.pure_aliases {
        pure_aggregates.aliases.push(alias);
    }
    Ok(rewritten)
}

pub(crate) fn intern_agg_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_agg_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn all_bare_aggregate_calls(graph: &PlanGraph, expressions: &[ExpressionId]) -> bool {
    for &expr in expressions {
        if !is_aggregate_call(graph, expr) {
            return false;
        }
    }
    true
}

fn desugar_aggregate_bare(
    graph: &mut PlanGraph,
    spec: BareAggregateSpec<'_>,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let grouping_names = collect_derived_names(graph, spec.flat_grouping.as_slice())?;
    let aggregate_scope = build_aggregate_output_scope(
        graph,
        spec.flat_grouping.as_slice(),
        grouping_names.as_slice(),
        spec.aggregate_names.as_slice(),
        spec.input_scope,
        spec.include_grouping_in_scope,
    );
    let aggregate_id = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input: spec.input,
            grouping: spec.grouping,
            aggregates: spec.aggregates,
            aggregate_aliases: spec.explicit_aliases,
            having: None,
            with_grouping_expressions: true,
            mode: spec.mode,
            slot_mapping: None,
        }),
        spec.origin,
    ))?;
    Ok((aggregate_id, aggregate_scope))
}

fn apply_optional_having_filter(
    graph: &mut PlanGraph,
    aggregate_id: RelationId,
    rewritten_having: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some(predicate) = rewritten_having else {
        return Ok(aggregate_id);
    };
    let (filter_input, predicate, _) =
        extract_partition_ops_from_expr(graph, aggregate_id, predicate, origin)?;
    graph.add_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: filter_input,
            predicate,
        }),
        origin,
    ))
}

fn extract_mixed_aggregate_items(
    graph: &mut PlanGraph,
    spec: MixedAggregateExtractSpec<'_>,
) -> PlanResult<ExtractedMixedAggregates> {
    let mut pure_aggregates = PureAggregates::new();
    let mut project_items = Vec::with_capacity(spec.aggregates.len());
    let mut output_names = Vec::with_capacity(spec.aggregates.len());
    let mut i = 0usize;
    while i < spec.aggregates.len() {
        let expr = spec.aggregates[i];
        let explicit = if i < spec.explicit_aliases.len() {
            spec.explicit_aliases[i]
        } else {
            None
        };
        let fallback_name = if i < spec.aggregate_names.len() {
            spec.aggregate_names[i]
        } else {
            graph.intern_generated_column_name(i)?
        };
        let has_agg = expression_contains_aggregate(graph, expr);
        let rewritten = replace_aggregates_with_columns(graph, expr, &mut pure_aggregates)?;
        let rewritten = replace_grouping_exprs_with_indexed_cols(
            graph,
            rewritten,
            spec.flat_grouping,
            spec.case_sensitive,
            spec.origin,
        )?;
        let item_alias = match explicit {
            Some(a) => Some(a),
            None => {
                if has_agg {
                    Some(fallback_name)
                } else {
                    None
                }
            }
        };
        project_items.push(SelectItem::Expression {
            expression: rewritten,
            alias: item_alias,
            metadata: None,
        });
        output_names.push(fallback_name);
        i += 1;
    }
    Ok(ExtractedMixedAggregates {
        pure_aggregates,
        project_items,
        output_names,
    })
}

fn finish_mixed_aggregate_projection(
    graph: &mut PlanGraph,
    filtered: RelationId,
    project_items: Vec<SelectItem>,
    output_names: Vec<SymbolId>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>, Vec<SymbolId>)> {
    let empty_scope = ScopeInfo::empty();
    let (windowed, project_items) = extract_windows_from_project(
        graph,
        filtered,
        project_items,
        &empty_scope,
        false,
        case_sensitive,
        origin,
    )?;
    let (windowed, project_items, output_names) = extract_generators_from_project(
        graph,
        ProjectGeneratorsInput {
            input: windowed,
            items: project_items,
            multi_aliases: Vec::new(),
            output_names,
            input_scope: &empty_scope,
            case_sensitive,
            origin,
        },
    )?;
    let (windowed, project_items) =
        extract_partition_ops_from_project(graph, windowed, project_items, origin)?;
    Ok((windowed, project_items, output_names))
}

fn append_expanded_aggregate_items(
    graph: &mut PlanGraph,
    expanded: &ExpandedSelectItems,
    out: &mut DesugaredAggregateList,
) -> PlanResult<()> {
    let mut k = 0usize;
    while k < expanded.items.len() {
        if let Some((expression, item_alias)) = select_item_expr(&expanded.items[k]) {
            let item_name = if k < expanded.output_names.len() {
                expanded.output_names[k]
            } else {
                derive_expression_name(graph, expression, out.expressions.len())?
            };
            out.expressions.push(expression);
            out.explicit_aliases.push(item_alias);
            out.names.push(item_name);
        }
        k += 1;
    }
    Ok(())
}

#[expect(clippy::explicit_counter_loop)]
fn extract_global_agg_items_loop(
    graph: &mut PlanGraph,
    items: Vec<SelectItem>,
) -> PlanResult<ExtractedGlobalAggregates> {
    let mut pure_aggregates = PureAggregates::new();
    let mut rewritten_items = Vec::with_capacity(items.len());
    let mut idx = 0usize;
    for item in items {
        let rewritten =
            extract_global_agg_from_select_item(graph, item, idx, &mut pure_aggregates)?;
        rewritten_items.push(rewritten);
        idx += 1;
    }
    Ok(ExtractedGlobalAggregates {
        pure_aggregates,
        rewritten_items,
    })
}

fn extract_global_agg_from_select_item(
    graph: &mut PlanGraph,
    item: SelectItem,
    position: usize,
    pure_aggregates: &mut PureAggregates,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let before_count = pure_aggregates.expressions.len();
            let rewritten = replace_aggregates_with_columns(graph, expression, pure_aggregates)?;
            let out_alias = match alias {
                Some(a) => Some(a),
                None => {
                    if pure_aggregates.expressions.len() > before_count {
                        Some(derive_expression_name(graph, expression, position)?)
                    } else {
                        None
                    }
                }
            };
            Ok(SelectItem::Expression {
                expression: rewritten,
                alias: out_alias,
                metadata,
            })
        }
        other => Ok(other),
    }
}

fn build_aggregate_output_scope(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    grouping_names: &[SymbolId],
    aggregate_names: &[SymbolId],
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(grouping_names.len() + aggregate_names.len());
    let mut i = 0usize;
    while i < grouping_names.len() {
        let column = if i < flat_grouping.len() {
            build_grouping_scoped_column(
                graph,
                flat_grouping[i],
                grouping_names[i],
                input_scope,
                preserve_plan_ids,
            )
        } else {
            ScopedColumn::plain(grouping_names[i])
        };
        columns.push(column);
        i += 1;
    }
    for &name in aggregate_names {
        columns.push(ScopedColumn::plain(name));
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn build_mixed_aggregate_output_scope(
    graph: &PlanGraph,
    context: MixedAggregateScopeContext<'_>,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(context.output_names.len());
    let mut i = 0usize;
    while i < context.output_names.len() {
        columns.push(resolve_mixed_aggregate_output_column(
            graph,
            i,
            context.output_names[i],
            context,
        ));
        i += 1;
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn resolve_mixed_aggregate_output_column(
    graph: &PlanGraph,
    index: usize,
    output_name: SymbolId,
    context: MixedAggregateScopeContext<'_>,
) -> ScopedColumn {
    if context.with_grouping_expressions && index < context.flat_grouping.len() {
        let has_alias =
            index < context.grouping_aliases.len() && context.grouping_aliases[index].is_some();
        if has_alias {
            return ScopedColumn::plain(output_name);
        }
        return build_grouping_scoped_column(
            graph,
            context.flat_grouping[index],
            output_name,
            context.input_scope,
            context.preserve_plan_ids,
        );
    }
    if index >= context.project_items.len() {
        return ScopedColumn::plain(output_name);
    }
    let SelectItem::Expression {
        expression,
        alias: None,
        ..
    } = &context.project_items[index]
    else {
        return ScopedColumn::plain(output_name);
    };
    let Some(expr) = graph.expression(*expression) else {
        return ScopedColumn::plain(output_name);
    };
    if let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind
        && let Some(grouping_idx) = unresolved.resolved_index
        && grouping_idx < context.flat_grouping.len()
    {
        return build_grouping_scoped_column(
            graph,
            context.flat_grouping[grouping_idx],
            output_name,
            context.input_scope,
            context.preserve_plan_ids,
        );
    }
    ScopedColumn::plain(output_name)
}
