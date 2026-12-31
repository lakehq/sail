// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ColumnReference, DataType, Distinct, Expression, ExpressionId, ExpressionKind, Filter, Limit,
    Metadata, Origin, PlanGraph, Project, Relation, RelationId, RelationKind, Repartition,
    RepartitionKind, SelectItem, SetOpKind, SetOperation, SubqueryAlias, SymbolId, TypedValue,
    Value,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::extract_global_aggregates_from_project;
use crate::analysis::desugar::generator::{
    ProjectGeneratorsInput, extract_generators_from_project,
};
use crate::analysis::desugar::helpers::{
    build_passthrough_items_by_index, derive_expression_name, extract_item_explicit_alias,
    extract_item_multi_alias, unwrap_top_alias,
};
use crate::analysis::desugar::partition::{
    extract_partition_ops_from_expr, extract_partition_ops_from_expr_list,
    extract_partition_ops_from_project, extract_partition_ops_from_sort_orders,
};
use crate::analysis::desugar::recovery::RecoveryRequest;
use crate::analysis::desugar::scope::{
    ScopeInfo, build_project_output_scope, build_visible_indexed_column_expr_list,
    build_visible_rename_projection_items, carry_through_projection_metadata,
    count_visible_columns, mark_bound_through_projection_metadata_in_scope, renamed_visible_scope,
    require_scope, scope_contains_name, scope_has_hidden_columns, scope_has_hidden_metadata,
    scope_has_through_projection_metadata, shadow_hidden_metadata_by_aliases,
    strip_connector_metadata_from_relation, strip_hidden_columns_from_relation,
    strip_hidden_metadata_on_explicit_project_items,
};
use crate::analysis::desugar::wildcard::{ExpandedSelectItems, WildcardSpec};
use crate::analysis::desugar::window::{
    extract_windows_from_filter_expr, extract_windows_from_project,
};

#[derive(Clone, Copy)]
struct ProjectItemContext<'a> {
    input_scope: &'a ScopeInfo,
    has_hidden_metadata: bool,
    origin: Origin,
}

struct ProjectItemOutput {
    items: Vec<SelectItem>,
    output_names: Vec<SymbolId>,
    multi_alias: Option<Vec<SymbolId>>,
    explicit_alias: Option<SymbolId>,
}

#[derive(Clone, Copy)]
struct SelectExpressionSpec<'a> {
    expression: ExpressionId,
    alias: Option<SymbolId>,
    metadata: &'a Option<Metadata>,
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_subquery_alias(
        &self,
        graph: &mut PlanGraph,
        alias: SubqueryAlias,
        mapped: &[Option<RelationId>],
        keep_wrapper: bool,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let orig_input = alias.input;
        let mapped_input = require_mapped_relation(mapped, orig_input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), orig_input, origin)?;
        let strips_connector_metadata = !((orig_input.0 as usize) < self.is_leaf_or_alias.len()
            && self.is_leaf_or_alias[orig_input.0 as usize]);
        let (mapped_input, input_scope) = if strips_connector_metadata {
            strip_connector_metadata_from_relation(graph, mapped_input, input_scope, origin)?
        } else {
            (mapped_input, input_scope)
        };
        let raw_alias = alias.alias;
        let raw_qualifier = alias.qualifier.clone();
        let mut qualifier = alias.qualifier;
        qualifier.push(raw_alias);
        if alias.columns.is_empty() {
            let rewritten = if keep_wrapper {
                graph.add_relation_detached(Relation::new(
                    RelationKind::SubqueryAlias(SubqueryAlias {
                        input: mapped_input,
                        alias: raw_alias,
                        qualifier: raw_qualifier,
                        columns: Vec::new(),
                    }),
                    origin,
                ))?
            } else {
                mapped_input
            };
            Ok((rewritten, input_scope.with_qualifier(qualifier)))
        } else {
            let visible_count = count_visible_columns(input_scope.columns.as_slice());
            if alias.columns.len() != visible_count {
                return Err(PlanError::InvalidProjection { origin });
            }
            let items = build_visible_rename_projection_items(
                graph,
                input_scope.columns.as_slice(),
                alias.columns.as_slice(),
                origin,
            )?;
            let projected = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: mapped_input,
                    items,
                }),
                origin,
            ))?;
            let rewritten = if keep_wrapper {
                graph.add_relation_detached(Relation::new(
                    RelationKind::SubqueryAlias(SubqueryAlias {
                        input: projected,
                        alias: raw_alias,
                        qualifier: raw_qualifier,
                        columns: Vec::new(),
                    }),
                    origin,
                ))?
            } else {
                projected
            };
            let renamed_scope = renamed_visible_scope(&input_scope, alias.columns.as_slice())
                .with_qualifier(qualifier);
            Ok((rewritten, renamed_scope))
        }
    }

    pub(crate) fn desugar_limit(
        &self,
        graph: &mut PlanGraph,
        limit: Limit,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, limit.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), limit.input, origin)?;
        let skip = match limit.skip {
            Some(expr) => Some(self.desugar_expression(graph, expr, &input_scope)?),
            None => None,
        };
        let fetch = match limit.fetch {
            Some(expr) => Some(self.desugar_expression(graph, expr, &input_scope)?),
            None => None,
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Limit(Limit {
                input,
                skip,
                fetch,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            }),
            origin,
        ))?;
        Ok((rewritten, input_scope.with_transparent_parent(limit.input)))
    }

    pub(crate) fn desugar_distinct(
        &self,
        graph: &mut PlanGraph,
        distinct: Distinct,
        mapped: &[Option<RelationId>],
        is_dataframe: bool,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, distinct.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), distinct.input, origin)?;
        let is_on = distinct.on_expressions.is_some();
        let on_expressions = match distinct.on_expressions {
            Some(exprs) => Some(self.desugar_expr_list(graph, exprs.as_slice(), &input_scope)?),
            None => {
                if is_dataframe && scope_has_hidden_columns(&input_scope) {
                    if count_visible_columns(input_scope.columns.as_slice()) > 0 {
                        Some(build_visible_indexed_column_expr_list(
                            graph,
                            input_scope.columns.as_slice(),
                            origin,
                        )?)
                    } else {
                        let int32_type = graph.add_data_type(DataType::Int32)?;
                        let zero_val = graph.add_value(Value::Int32(0))?;
                        let zero_lit = graph.add_expression(Expression::new(
                            ExpressionKind::Literal(TypedValue {
                                data_type: int32_type,
                                value: Some(zero_val),
                            }),
                            origin,
                        ))?;
                        Some(vec![zero_lit])
                    }
                } else {
                    None
                }
            }
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Distinct(Distinct {
                input,
                on_expressions,
            }),
            origin,
        ))?;
        let mut output_scope = input_scope;
        if is_on || is_dataframe {
            output_scope.transparent_parent = Some(distinct.input);
        } else {
            output_scope.transparent_parent = None;
        }
        Ok((rewritten, output_scope))
    }

    pub(crate) fn desugar_set_operation(
        &self,
        graph: &mut PlanGraph,
        operation: SetOperation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, operation.left, origin)?;
        let right = require_mapped_relation(mapped, operation.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), operation.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), operation.right, origin)?;
        let (left, left_scope) =
            strip_hidden_columns_from_relation(graph, left, left_scope, origin)?;
        let (right, right_scope) =
            strip_hidden_columns_from_relation(graph, right, right_scope, origin)?;
        let mut output_scope = if operation.by_name && operation.allow_missing_columns {
            merge_set_op_scope(graph, &left_scope, &right_scope, self.case_sensitive)
        } else {
            left_scope
        };
        if matches!(operation.kind, SetOpKind::Union) {
            clear_union_scope_qualifiers_and_non_cte_plan_ids(&mut output_scope);
            output_scope.transparent_parent = None;
        } else {
            output_scope.transparent_parent = Some(operation.left);
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::SetOperation(SetOperation {
                left,
                right,
                kind: operation.kind,
                is_all: operation.is_all,
                by_name: operation.by_name,
                allow_missing_columns: operation.allow_missing_columns,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }

    pub(crate) fn desugar_repartition(
        &self,
        graph: &mut PlanGraph,
        repartition: Repartition,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, repartition.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), repartition.input, origin)?;
        let raw_expressions = match &repartition.kind {
            RepartitionKind::Hash(exprs) => exprs.clone(),
            RepartitionKind::Range { order } => {
                let mut exprs = Vec::with_capacity(order.len());
                let mut i = 0usize;
                while i < order.len() {
                    exprs.push(order[i].expression);
                    i += 1;
                }
                exprs
            }
            _ => Vec::new(),
        };
        let (work_input, work_scope, recovered) = if raw_expressions.is_empty() {
            (input, input_scope.clone(), false)
        } else {
            let request = RecoveryRequest {
                input_pre: repartition.input,
                mapped_input: input,
                input_scope: &input_scope,
                raw_expressions: raw_expressions.as_slice(),
                mapped,
                allow_shadowed_extract_recovery: false,
                resolve_independently: true,
                origin,
            };
            self.recover_missing_inputs(graph, request)?
        };
        let recovered_start = if recovered {
            Some(input_scope.columns.len())
        } else {
            None
        };
        let (repartition_input, kind, extra_partition_cols) = match repartition.kind {
            RepartitionKind::RoundRobin => (work_input, RepartitionKind::RoundRobin, 0),
            RepartitionKind::Coalesce => (work_input, RepartitionKind::Coalesce, 0),
            RepartitionKind::Hash(exprs) => {
                let desugared = self.desugar_exprs_with_recovered(
                    graph,
                    exprs.as_slice(),
                    &work_scope,
                    recovered_start,
                )?;
                let (next_input, rewritten_exprs, extra) =
                    extract_partition_ops_from_expr_list(graph, work_input, desugared, origin)?;
                (next_input, RepartitionKind::Hash(rewritten_exprs), extra)
            }
            RepartitionKind::Range { order } => {
                let desugared = self.desugar_sort_orders_with_recovered(
                    graph,
                    order.as_slice(),
                    &work_scope,
                    recovered_start,
                )?;
                let (next_input, rewritten_order, extra) =
                    extract_partition_ops_from_sort_orders(graph, work_input, desugared, origin)?;
                (
                    next_input,
                    RepartitionKind::Range {
                        order: rewritten_order,
                    },
                    extra,
                )
            }
            other => (work_input, other, 0),
        };
        let mut rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Repartition(Repartition {
                input: repartition_input,
                kind,
                num_partitions: repartition.num_partitions,
            }),
            origin,
        ))?;
        if recovered || extra_partition_cols > 0 {
            let restore_items = build_passthrough_items_by_index(
                graph,
                input_scope.columns.as_slice(),
                input_scope.columns.len(),
                origin,
            )?;
            rewritten = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: rewritten,
                    items: restore_items,
                }),
                origin,
            ))?;
        }
        Ok((
            rewritten,
            input_scope.with_transparent_parent(repartition.input),
        ))
    }

    pub(crate) fn desugar_filter(
        &self,
        graph: &mut PlanGraph,
        filter: Filter,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), filter.input, origin)?;
        let raw_expressions = [filter.predicate];
        let request = RecoveryRequest {
            input_pre: filter.input,
            mapped_input,
            input_scope: &input_scope,
            raw_expressions: raw_expressions.as_slice(),
            mapped,
            allow_shadowed_extract_recovery: false,
            resolve_independently: false,
            origin,
        };
        let (work_input, work_scope, recovered) = self.recover_missing_inputs(graph, request)?;
        let recovered_start = if recovered {
            Some(input_scope.columns.len())
        } else {
            None
        };
        let predicate = self.desugar_expression_with_recovered(
            graph,
            filter.predicate,
            &work_scope,
            recovered_start,
        )?;
        let (work_input, predicate, extra_partition_cols) =
            extract_partition_ops_from_expr(graph, work_input, predicate, origin)?;
        let (work_input, predicate, extra_window_cols) =
            extract_windows_from_filter_expr(graph, work_input, predicate, origin)?;
        let mut output_scope = input_scope.with_transparent_parent(filter.input);
        mark_bound_through_projection_metadata_in_scope(graph, &mut output_scope, &[predicate]);
        let filtered = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: work_input,
                predicate,
            }),
            origin,
        ))?;
        if recovered || extra_partition_cols > 0 || extra_window_cols > 0 {
            let orig_len = output_scope.columns.len();
            let restore_items = build_passthrough_items_by_index(
                graph,
                output_scope.columns.as_slice(),
                orig_len,
                origin,
            )?;
            let restored = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: filtered,
                    items: restore_items,
                }),
                origin,
            ))?;
            Ok((restored, output_scope))
        } else {
            Ok((filtered, output_scope))
        }
    }

    pub(crate) fn desugar_project(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        items: &[SelectItem],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo, bool)> {
        let mut desugared = Vec::new();
        let mut item_multi_aliases = Vec::new();
        let mut output_names = Vec::new();
        let mut prior_aliases = Vec::new();
        let context = ProjectItemContext {
            input_scope,
            has_hidden_metadata: scope_has_hidden_metadata(input_scope),
            origin,
        };
        for (i, item) in items.iter().enumerate() {
            let step =
                self.desugar_project_item_step(graph, item, context, i, prior_aliases.as_slice())?;
            let added = step.items.len();
            for select_item in step.items {
                desugared.push(select_item);
            }
            for name in step.output_names {
                output_names.push(name);
            }
            if let Some(explicit_alias) = step.explicit_alias {
                prior_aliases.push(explicit_alias);
            }
            push_item_multi_aliases(&mut item_multi_aliases, step.multi_alias, added);
        }

        let original_input = input;
        // Extract any generator calls (single, multiple, expression-wrapped, or nested).
        // Partition-aware functions inside generator arguments are staged before `Generate`,
        // while sibling partition-aware functions are staged after `Generate`.
        let (input, desugared, output_names) = extract_generators_from_project(
            graph,
            ProjectGeneratorsInput {
                input,
                items: desugared,
                multi_aliases: item_multi_aliases,
                output_names,
                input_scope,
                case_sensitive: self.case_sensitive,
                origin,
            },
        )?;

        // Extract global aggregate calls from `Project` BEFORE sibling partition ops and windows
        // (e.g. `SELECT sum(count(*)) OVER () FROM t` or `SELECT max(id), monotonically_increasing_id()`).
        let before_global_agg = input;
        let (input, desugared) =
            extract_global_aggregates_from_project(graph, input, desugared, origin)?;
        let has_global_agg = input != before_global_agg;

        // Extract any sibling partition-aware functions after generators and global aggregates.
        let (input, desugared) =
            extract_partition_ops_from_project(graph, input, desugared, origin)?;

        // Extract window expressions inside projection items into a `WindowRelation` below `Project`.
        let allow_stage_input_file = input.0 == original_input.0;
        let (input, desugared) = extract_windows_from_project(
            graph,
            input,
            desugared,
            input_scope,
            allow_stage_input_file,
            self.case_sensitive,
            origin,
        )?;

        let mut output_scope = build_project_output_scope(
            graph,
            desugared.as_slice(),
            output_names.as_slice(),
            input_scope,
            self.case_sensitive,
        )?;
        let mut desugared = desugared;
        // Clear hidden metadata tags on any explicit user projection of a hidden metadata column
        // so it becomes a regular visible output column.
        strip_hidden_metadata_on_explicit_project_items(
            graph,
            desugared.as_mut_slice(),
            input_scope,
        );
        // Spark file-source metadata (`through_projection == true`) flows through non-aggregate
        // projections as hidden columns.
        if !has_global_agg && scope_has_through_projection_metadata(input_scope) {
            carry_through_projection_metadata(
                graph,
                input_scope,
                &mut desugared,
                &mut output_scope,
                origin,
            )?;
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input,
                items: desugared,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope, has_global_agg))
    }

    fn desugar_project_item_step(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        context: ProjectItemContext<'_>,
        position: usize,
        prior_aliases: &[SymbolId],
    ) -> PlanResult<ProjectItemOutput> {
        let multi_alias = extract_item_multi_alias(graph, item);
        let item_scope = if context.has_hidden_metadata && !prior_aliases.is_empty() {
            shadow_hidden_metadata_by_aliases(
                graph,
                context.input_scope,
                prior_aliases,
                self.case_sensitive,
            )
        } else {
            context.input_scope.clone()
        };
        let expanded =
            self.desugar_select_item(graph, item, &item_scope, position, context.origin)?;
        let explicit_alias = if context.has_hidden_metadata {
            extract_item_explicit_alias(graph, item)
        } else {
            None
        };
        Ok(ProjectItemOutput {
            items: expanded.items,
            output_names: expanded.output_names,
            multi_alias,
            explicit_alias,
        })
    }

    fn desugar_select_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        input_scope: &ScopeInfo,
        position: usize,
        origin: Origin,
    ) -> PlanResult<ExpandedSelectItems> {
        match item {
            SelectItem::Wildcard {
                qualifier,
                plan_id,
                options,
            } => {
                let spec = WildcardSpec {
                    qualifier: qualifier.as_slice(),
                    plan_id: *plan_id,
                    options,
                    origin,
                };
                self.expand_wildcard(graph, spec, input_scope)
            }
            SelectItem::Regex { pattern, plan_id } => {
                self.expand_regex_item(graph, *pattern, *plan_id, input_scope, origin)
            }
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                if let Some(expr) = graph.expression(*expression)
                    && let Some((pattern, plan_id)) = expr.kind.as_unresolved_regex()
                {
                    return self.expand_regex_item(graph, pattern, plan_id, input_scope, origin);
                }
                let spec = SelectExpressionSpec {
                    expression: *expression,
                    alias: *alias,
                    metadata,
                };
                let (select_item, derived_name) =
                    self.desugar_select_expression_item(graph, spec, input_scope, position)?;
                Ok(ExpandedSelectItems {
                    items: vec![select_item],
                    output_names: vec![derived_name],
                })
            }
        }
    }

    fn desugar_select_expression_item(
        &self,
        graph: &mut PlanGraph,
        spec: SelectExpressionSpec<'_>,
        input_scope: &ScopeInfo,
        position: usize,
    ) -> PlanResult<(SelectItem, SymbolId)> {
        let (expression, hoisted_alias, hoisted_metadata) =
            unwrap_top_alias(graph, spec.expression)?;
        let alias = match spec.alias {
            Some(alias) => Some(alias),
            None => hoisted_alias,
        };
        let metadata = match spec.metadata {
            Some(metadata) => Some(metadata.clone()),
            None => hoisted_metadata,
        };
        let dotted_leaf = if alias.is_none() {
            extract_dotted_unresolved_leaf(graph, expression)
        } else {
            None
        };
        let expression = self.desugar_expression(graph, expression, input_scope)?;
        let alias = match alias {
            Some(alias) => Some(alias),
            None => match dotted_leaf {
                Some(leaf) if is_extract_value_expr(graph, expression) => Some(leaf),
                _ => None,
            },
        };
        let derived_name = match alias {
            Some(alias) => alias,
            None => derive_expression_name(graph, expression, position)?,
        };
        Ok((
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            },
            derived_name,
        ))
    }
}

fn clear_union_scope_qualifiers_and_non_cte_plan_ids(scope: &mut ScopeInfo) {
    let mut i = 0usize;
    while i < scope.columns.len() {
        scope.columns[i].qualifier.clear();
        if !scope.columns[i].from_unrenewed_cte {
            scope.columns[i].plan_ids.clear();
        }
        scope.columns[i].from_unrenewed_cte = false;
        i += 1;
    }
}

fn merge_set_op_scope(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> ScopeInfo {
    let mut out = left.clone();
    for column in &right.columns {
        if !scope_contains_name(graph, &out, column.name, case_sensitive) {
            out.columns.push(column.clone());
        }
    }
    out
}

fn extract_dotted_unresolved_leaf(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind else {
        return None;
    };
    if unresolved.qualifier.is_empty() {
        None
    } else {
        Some(unresolved.name)
    }
}

fn is_extract_value_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expr_id),
        Some(expr) if matches!(expr.kind, ExpressionKind::ExtractValue { .. })
    )
}

fn push_item_multi_aliases(
    item_multi_aliases: &mut Vec<Option<Vec<SymbolId>>>,
    multi_alias: Option<Vec<SymbolId>>,
    added: usize,
) {
    let mut k = 0usize;
    while k < added {
        if k == 0 {
            item_multi_aliases.push(multi_alias.clone());
        } else {
            item_multi_aliases.push(None);
        }
        k += 1;
    }
}
