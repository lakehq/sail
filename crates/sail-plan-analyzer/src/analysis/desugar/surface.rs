// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, BinaryOperator, CallArgument, CaseExpression, CastExpression,
    CastNaming, ColumnReference, DataType, Distinct, Expression, ExpressionId, ExpressionKind,
    Filter, Limit, Metadata, Origin, PlanGraph, Project, Relation, RelationId, RelationKind,
    Schema, SelectItem, SurfaceRelationOp, SymbolId, TableSampleMethod, TypedValue, UnaryOperator,
    Value, ValueReplacement,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::extract_global_aggregates_from_project;
use crate::analysis::desugar::generator::{
    LateralViewSpec, ProjectGeneratorsInput, extract_generators_from_project,
};
use crate::analysis::desugar::helpers::{
    build_column_expr_list, build_indexed_column_expr_list, contains_symbol,
    make_indexed_unresolved_col, make_unresolved_col, symbol_in_slice, unwrap_top_alias,
};
use crate::analysis::desugar::partition::extract_partition_ops_from_project;
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, build_visible_indexed_column_expr_list, collect_scoped_column_names,
    count_visible_columns, require_scope, scope_has_hidden_columns,
};
use crate::analysis::desugar::wildcard::find_symbol_rename;
use crate::analysis::desugar::window::{
    expression_references_any_symbol, extract_windows_from_project,
};

#[derive(Clone, Copy)]
struct WithColumnSpec<'a> {
    column_name: SymbolId,
    expression: ExpressionId,
    metadata: &'a Option<Metadata>,
    case_sensitive: bool,
    origin: Origin,
}

struct WithColumnEntryStep {
    entry: Option<(SelectItem, ScopedColumn)>,
    replaced: bool,
}

#[derive(Clone, Copy)]
struct FillNaContext<'a> {
    coalesce_symbol: SymbolId,
    columns: &'a [SymbolId],
    values: &'a [ExpressionId],
    input_scope: &'a ScopeInfo,
    origin: Origin,
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_surface_op(
        &self,
        graph: &mut PlanGraph,
        operation: SurfaceRelationOp,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        match operation {
            SurfaceRelationOp::ToDf {
                input,
                column_names,
            } => self.desugar_to_df(graph, input, column_names, mapped, origin),
            SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
                self.desugar_with_columns_renamed(graph, input, renames, mapped, origin)
            }
            SurfaceRelationOp::Drop {
                input,
                columns,
                column_names,
            } => self.desugar_drop(graph, input, columns, column_names, mapped, origin),
            SurfaceRelationOp::WithColumns { input, aliases } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                let (rewritten, output_scope) = self.desugar_with_columns(
                    graph,
                    mapped_input,
                    aliases.as_slice(),
                    &input_scope,
                    origin,
                )?;
                Ok((rewritten, output_scope.with_transparent_parent(input)))
            }
            SurfaceRelationOp::ToSchema {
                input,
                target_schema,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                self.desugar_to_schema(graph, mapped_input, &target_schema, origin)
            }
            SurfaceRelationOp::FillNa {
                input,
                columns,
                values,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_fill_na(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    values.as_slice(),
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::DropNa {
                input,
                columns,
                min_non_nulls,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_drop_na(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    min_non_nulls,
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::Replace {
                input,
                columns,
                replacements,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_replace(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    replacements.as_slice(),
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::Deduplicate {
                input,
                column_names,
                all_columns_as_keys,
                within_watermark: _,
            } => self.desugar_deduplicate(
                graph,
                input,
                column_names,
                all_columns_as_keys,
                mapped,
                origin,
            ),
            SurfaceRelationOp::LateralView {
                input,
                function,
                arguments,
                table_alias,
                column_aliases,
                outer,
            } => {
                let spec = LateralViewSpec {
                    input,
                    function,
                    arguments,
                    table_alias,
                    column_aliases,
                    outer,
                    origin,
                };
                self.desugar_lateral_view(graph, spec, mapped)
            }
            SurfaceRelationOp::TableSample {
                input,
                method,
                seed: _,
            } => self.desugar_table_sample(graph, input, method, mapped, origin),
            SurfaceRelationOp::Pivot(pivot) => self.desugar_pivot(graph, pivot, mapped, origin),
            SurfaceRelationOp::Unpivot(unpivot) => {
                self.desugar_unpivot(graph, unpivot, mapped, origin)
            }
            SurfaceRelationOp::StatCov {
                input,
                left_column,
                right_column,
            } => desugar_stat_binary_agg(
                graph,
                input,
                left_column,
                right_column,
                "covar_samp",
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatCorr {
                input,
                left_column,
                right_column,
                method: _,
            } => desugar_stat_binary_agg(
                graph,
                input,
                left_column,
                right_column,
                "corr",
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatSummary { input, .. }
            | SurfaceRelationOp::StatDescribe { input, .. }
            | SurfaceRelationOp::StatCrosstab { input, .. }
            | SurfaceRelationOp::StatSampleBy { input, .. } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                Ok((mapped_input, input_scope))
            }
        }
    }

    fn desugar_to_df(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        column_names: Vec<SymbolId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let visible_count = count_visible_columns(input_scope.columns.as_slice());
        if column_names.len() != visible_count {
            return Err(PlanError::InvalidProjection { origin });
        }
        let (items, output_scope) = if visible_count == input_scope.columns.len() {
            let items = build_rename_projection_items(
                graph,
                input_scope.columns.as_slice(),
                column_names.as_slice(),
                origin,
            )?;
            (
                items,
                input_scope
                    .renamed_preserving_types(column_names.as_slice())
                    .with_transparent_parent(input),
            )
        } else {
            let (items, columns) = build_to_df_preserving_hidden_items(
                graph,
                input_scope.columns.as_slice(),
                column_names.as_slice(),
                origin,
            )?;
            (
                items,
                ScopeInfo {
                    columns,
                    transparent_parent: Some(input),
                },
            )
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }

    fn desugar_with_columns_renamed(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        renames: Vec<(SymbolId, SymbolId)>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let (items, columns) = build_with_columns_renamed_items(
            graph,
            input_scope.columns.as_slice(),
            renames.as_slice(),
            self.case_sensitive,
            origin,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((
            rewritten,
            ScopeInfo {
                columns,
                transparent_parent: Some(input),
            },
        ))
    }

    fn desugar_drop(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        columns: Vec<ExpressionId>,
        mut drop_names: Vec<SymbolId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let expr_names = collect_drop_column_expr_names(graph, columns.as_slice());
        for name in expr_names {
            drop_names.push(name);
        }
        let (items, output_columns) = build_drop_items(
            graph,
            input_scope.columns.as_slice(),
            drop_names.as_slice(),
            self.case_sensitive,
            origin,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((
            rewritten,
            ScopeInfo {
                columns: output_columns,
                transparent_parent: Some(input),
            },
        ))
    }

    fn build_deduplicate_on_expressions(
        graph: &mut PlanGraph,
        input_scope: &ScopeInfo,
        column_names: &[SymbolId],
        all_columns_as_keys: bool,
        origin: Origin,
    ) -> PlanResult<(Option<Vec<ExpressionId>>, bool)> {
        let use_all = all_columns_as_keys || column_names.is_empty();
        if !use_all {
            return Ok((
                Some(build_column_expr_list(graph, column_names, origin)?),
                true,
            ));
        }
        if input_scope.columns.is_empty() {
            return Ok((None, false));
        }
        let use_visible = scope_has_hidden_columns(input_scope)
            && count_visible_columns(input_scope.columns.as_slice()) > 0;
        let exprs = if use_visible {
            build_visible_indexed_column_expr_list(graph, input_scope.columns.as_slice(), origin)?
        } else {
            build_indexed_column_expr_list(graph, input_scope.columns.as_slice(), origin)?
        };
        Ok((Some(exprs), true))
    }

    fn desugar_deduplicate(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        column_names: Vec<SymbolId>,
        all_columns_as_keys: bool,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let (on_expressions, is_on) = Self::build_deduplicate_on_expressions(
            graph,
            &input_scope,
            column_names.as_slice(),
            all_columns_as_keys,
            origin,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Distinct(Distinct {
                input: mapped_input,
                on_expressions,
            }),
            origin,
        ))?;
        let mut output_scope = input_scope;
        output_scope.transparent_parent = if is_on { Some(input) } else { None };
        Ok((rewritten, output_scope))
    }

    fn desugar_table_sample(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        method: TableSampleMethod,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        match method {
            TableSampleMethod::Rows(expr) => {
                let fetch = self.desugar_expression(graph, expr, &input_scope)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Limit(Limit {
                        input: mapped_input,
                        skip: None,
                        fetch: Some(fetch),
                        resolved_skip: None,
                        resolved_fetch: None,
                    }),
                    origin,
                ))?;
                Ok((rewritten, input_scope))
            }
            TableSampleMethod::Percent(_expr) => Err(PlanError::InvalidProjection { origin }),
            TableSampleMethod::Bucket {
                numerator: _,
                denominator,
            } => {
                if denominator == 0 {
                    return Err(PlanError::UnsupportedSyntax { origin });
                }
                Err(PlanError::UnsupportedSyntax { origin })
            }
        }
    }

    fn desugar_with_columns(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if aliases.len() > 1 && can_batch_with_columns(graph, aliases, self.case_sensitive)? {
            return self.apply_batched_with_columns(
                graph,
                mapped_input,
                aliases,
                input_scope,
                origin,
            );
        }
        let mut current = mapped_input;
        let mut current_scope = input_scope.clone();
        for &alias_expr in aliases {
            let (next_relation, next_scope) =
                self.apply_single_with_column(graph, current, alias_expr, &current_scope, origin)?;
            current = next_relation;
            current_scope = next_scope;
        }
        Ok((current, current_scope))
    }

    fn apply_batched_with_columns(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (mut items, mut next_columns) =
            build_initial_with_column_items(graph, input_scope, aliases.len(), origin)?;
        self.apply_batched_with_column_aliases(
            graph,
            aliases,
            input_scope,
            origin,
            &mut items,
            &mut next_columns,
        )?;
        let (input, items) =
            extract_partition_ops_from_project(graph, mapped_input, items, origin)?;
        let item_multi_aliases = vec![None; items.len()];
        let out_names = collect_scoped_column_names(next_columns.as_slice());
        let (input, items, final_names) = extract_generators_from_project(
            graph,
            ProjectGeneratorsInput {
                input,
                items,
                multi_aliases: item_multi_aliases,
                output_names: out_names,
                input_scope,
                case_sensitive: self.case_sensitive,
                origin,
            },
        )?;
        let (input, items) = extract_global_aggregates_from_project(graph, input, items, origin)?;
        let allow_stage_input_file = input.0 == mapped_input.0;
        let (input, items) = extract_windows_from_project(
            graph,
            input,
            items,
            input_scope,
            allow_stage_input_file,
            self.case_sensitive,
            origin,
        )?;
        let final_columns =
            build_final_with_column_scope(final_names.as_slice(), next_columns.as_slice());
        let next_relation = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project { input, items }),
            origin,
        ))?;
        Ok((
            next_relation,
            ScopeInfo {
                columns: final_columns,
                transparent_parent: None,
            },
        ))
    }

    fn apply_batched_with_column_aliases(
        &self,
        graph: &mut PlanGraph,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        next_columns: &mut Vec<ScopedColumn>,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i < aliases.len() {
            let (inner, alias_opt, meta_opt) = unwrap_top_alias(graph, aliases[i])?;
            let Some(column_name) = alias_opt else {
                return Err(PlanError::InvalidProjection { origin });
            };
            let desugared = self.desugar_expression(graph, inner, input_scope)?;
            apply_batched_with_column_entry(
                graph,
                column_name,
                desugared,
                meta_opt,
                self.case_sensitive,
                items,
                next_columns,
            );
            i += 1;
        }
        Ok(())
    }

    fn apply_single_with_column(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        alias_expr: ExpressionId,
        current_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (inner, alias_opt, meta_opt) = unwrap_top_alias(graph, alias_expr)?;
        let Some(column_name) = alias_opt else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let desugared = self.desugar_expression(graph, inner, current_scope)?;
        let spec = WithColumnSpec {
            column_name,
            expression: desugared,
            metadata: &meta_opt,
            case_sensitive: self.case_sensitive,
            origin,
        };
        let (mut items, mut next_columns, replaced) =
            build_with_column_items(graph, current_scope.columns.as_slice(), spec)?;
        if !replaced {
            items.push(SelectItem::Expression {
                expression: desugared,
                alias: Some(column_name),
                metadata: meta_opt,
            });
            next_columns.push(ScopedColumn::plain(column_name));
        }
        let (input, items) = extract_partition_ops_from_project(graph, current, items, origin)?;
        let item_multi_aliases = vec![None; items.len()];
        let out_names = collect_scoped_column_names(next_columns.as_slice());
        let (input, items, final_names) = extract_generators_from_project(
            graph,
            ProjectGeneratorsInput {
                input,
                items,
                multi_aliases: item_multi_aliases,
                output_names: out_names,
                input_scope: current_scope,
                case_sensitive: self.case_sensitive,
                origin,
            },
        )?;
        let (input, items) = extract_global_aggregates_from_project(graph, input, items, origin)?;
        let (input, items) = extract_windows_from_project(
            graph,
            input,
            items,
            current_scope,
            false,
            self.case_sensitive,
            origin,
        )?;
        let final_columns =
            build_final_with_column_scope(final_names.as_slice(), next_columns.as_slice());
        let next_relation = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project { input, items }),
            origin,
        ))?;
        Ok((
            next_relation,
            ScopeInfo {
                columns: final_columns,
                transparent_parent: None,
            },
        ))
    }

    fn desugar_to_schema(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        target_schema: &Schema,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mut items = Vec::with_capacity(target_schema.fields.len());
        let mut names = Vec::with_capacity(target_schema.fields.len());
        for field in &target_schema.fields {
            let column_expr = make_unresolved_col(graph, field.name, origin)?;
            let cast_expr = graph.add_expression(Expression::new(
                ExpressionKind::Cast(CastExpression {
                    expression: column_expr,
                    target_type: field.data_type,
                    naming: CastNaming::DataFrameProjectionItem,
                    is_try: false,
                }),
                origin,
            ))?;
            let metadata = if field.metadata.entries.is_empty() {
                None
            } else {
                Some(field.metadata.clone())
            };
            items.push(SelectItem::Expression {
                expression: cast_expr,
                alias: Some(field.name),
                metadata,
            });
            names.push(field.name);
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }

    fn desugar_fill_na(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        values: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if values.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let coalesce_symbol = graph.intern_symbol("coalesce")?;
        let context = FillNaContext {
            coalesce_symbol,
            columns,
            values,
            input_scope,
            origin,
        };
        let (items, names) = self.build_fill_na_items(graph, context)?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }

    fn build_fill_na_items(
        &self,
        graph: &mut PlanGraph,
        context: FillNaContext<'_>,
    ) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
        let mut items = Vec::with_capacity(context.input_scope.columns.len());
        let mut names = Vec::with_capacity(context.input_scope.columns.len());
        for column in &context.input_scope.columns {
            let item = self.build_fill_na_item(graph, column.name, context)?;
            items.push(item);
            names.push(column.name);
        }
        Ok((items, names))
    }

    fn build_fill_na_item(
        &self,
        graph: &mut PlanGraph,
        column_name: SymbolId,
        context: FillNaContext<'_>,
    ) -> PlanResult<SelectItem> {
        let column_expr = make_unresolved_col(graph, column_name, context.origin)?;
        let fill_value = find_fill_value(
            graph,
            column_name,
            context.columns,
            context.values,
            self.case_sensitive,
        );
        let expr = match fill_value {
            Some(value_expr) => {
                let value_desugared =
                    self.desugar_expression(graph, value_expr, context.input_scope)?;
                graph.add_system_call(
                    context.coalesce_symbol,
                    vec![
                        CallArgument {
                            name: None,
                            expression: column_expr,
                        },
                        CallArgument {
                            name: None,
                            expression: value_desugared,
                        },
                    ],
                    false,
                    None,
                    None,
                    Vec::new(),
                    context.origin,
                )?
            }
            None => column_expr,
        };
        Ok(SelectItem::Expression {
            expression: expr,
            alias: Some(column_name),
            metadata: None,
        })
    }

    fn desugar_drop_na(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        min_non_nulls: Option<u32>,
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mut target_columns = Vec::new();
        if columns.is_empty() {
            for column in &input_scope.columns {
                target_columns.push(column.name);
            }
        } else {
            for &column in columns {
                target_columns.push(column);
            }
        }
        if target_columns.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let threshold = min_non_nulls.unwrap_or(target_columns.len() as u32);
        let predicate = if threshold as usize >= target_columns.len() {
            build_all_not_null_predicate(graph, target_columns.as_slice(), origin)?
        } else if threshold <= 1 {
            build_any_not_null_predicate(graph, target_columns.as_slice(), origin)?
        } else {
            build_count_not_null_predicate(graph, target_columns.as_slice(), threshold, origin)?
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: mapped_input,
                predicate,
            }),
            origin,
        ))?;
        Ok((rewritten, input_scope.clone()))
    }

    fn desugar_replace(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        replacements: &[ValueReplacement],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if replacements.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let mut items = Vec::with_capacity(input_scope.columns.len());
        let mut names = Vec::with_capacity(input_scope.columns.len());
        for column in &input_scope.columns {
            let column_expr = make_unresolved_col(graph, column.name, origin)?;
            let apply = columns.is_empty()
                || contains_symbol(graph, columns, column.name, self.case_sensitive);
            let expr = if apply {
                build_replace_case(graph, column_expr, replacements, origin)?
            } else {
                column_expr
            };
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(column.name),
                metadata: None,
            });
            names.push(column.name);
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }
}

pub(crate) fn build_any_not_null_predicate(
    graph: &mut PlanGraph,
    columns: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let first_column = make_unresolved_col(graph, columns[0], origin)?;
    let acc = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: first_column,
        },
        origin,
    ))?;
    extend_binary_not_null_predicate(graph, acc, &columns[1..], BinaryOperator::Or, origin)
}

fn build_all_not_null_predicate(
    graph: &mut PlanGraph,
    columns: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let first_column = make_unresolved_col(graph, columns[0], origin)?;
    let acc = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: first_column,
        },
        origin,
    ))?;
    extend_binary_not_null_predicate(graph, acc, &columns[1..], BinaryOperator::And, origin)
}

fn extend_binary_not_null_predicate(
    graph: &mut PlanGraph,
    mut acc: ExpressionId,
    columns: &[SymbolId],
    operator: BinaryOperator,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for &column in columns {
        acc = combine_not_null_term(graph, acc, column, operator, origin)?;
    }
    Ok(acc)
}

fn combine_not_null_term(
    graph: &mut PlanGraph,
    acc: ExpressionId,
    column: SymbolId,
    operator: BinaryOperator,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let column_expr = make_unresolved_col(graph, column, origin)?;
    let not_null = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: column_expr,
        },
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator,
            left: acc,
            right: not_null,
        },
        origin,
    ))
}

fn build_count_not_null_predicate(
    graph: &mut PlanGraph,
    columns: &[SymbolId],
    threshold: u32,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let int32_type = graph.add_data_type(DataType::Int32)?;
    let one_val = graph.add_value(Value::Int32(1))?;
    let zero_val = graph.add_value(Value::Int32(0))?;
    let threshold_val = graph.add_value(Value::Int32(threshold as i32))?;
    let one_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(one_val),
        }),
        origin,
    ))?;
    let zero_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(zero_val),
        }),
        origin,
    ))?;
    let threshold_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(threshold_val),
        }),
        origin,
    ))?;
    let sum = accumulate_not_null_count(graph, columns, zero_lit, one_lit, origin)?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThanOrEqual,
            left: sum,
            right: threshold_lit,
        },
        origin,
    ))
}

fn accumulate_not_null_count(
    graph: &mut PlanGraph,
    columns: &[SymbolId],
    zero_lit: ExpressionId,
    one_lit: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut sum = zero_lit;
    for &column in columns {
        sum = add_not_null_count_term(graph, sum, column, one_lit, zero_lit, origin)?;
    }
    Ok(sum)
}

fn add_not_null_count_term(
    graph: &mut PlanGraph,
    sum: ExpressionId,
    column: SymbolId,
    one_lit: ExpressionId,
    zero_lit: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let column_expr = make_unresolved_col(graph, column, origin)?;
    let not_null = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: column_expr,
        },
        origin,
    ))?;
    let term = graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(not_null, one_lit)],
            else_expression: Some(zero_lit),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Add,
            left: sum,
            right: term,
        },
        origin,
    ))
}

fn build_replace_case(
    graph: &mut PlanGraph,
    column_expr: ExpressionId,
    replacements: &[ValueReplacement],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut when_then = Vec::with_capacity(replacements.len());
    for replacement in replacements {
        let old_literal = graph.add_expression(Expression::new(
            ExpressionKind::Literal(replacement.old_value),
            origin,
        ))?;
        let replacement_literal = graph.add_expression(Expression::new(
            ExpressionKind::Literal(replacement.new_value),
            origin,
        ))?;
        let condition = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::IsNotDistinctFrom,
                left: column_expr,
                right: old_literal,
            },
            origin,
        ))?;
        when_then.push((condition, replacement_literal));
    }
    graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then,
            else_expression: Some(column_expr),
        }),
        origin,
    ))
}

#[expect(clippy::manual_map)]
fn find_fill_value(
    graph: &PlanGraph,
    column_name: SymbolId,
    columns: &[SymbolId],
    values: &[ExpressionId],
    case_sensitive: bool,
) -> Option<ExpressionId> {
    if columns.is_empty() {
        return match values.first() {
            Some(&v) => Some(v),
            None => None,
        };
    }
    for (i, &column) in columns.iter().enumerate() {
        if graph.symbols().matches(column, column_name, case_sensitive) {
            return if i < values.len() {
                Some(values[i])
            } else {
                match values.first() {
                    Some(&v) => Some(v),
                    None => None,
                }
            };
        }
    }
    None
}

fn desugar_stat_binary_agg(
    graph: &mut PlanGraph,
    input: RelationId,
    left_column: SymbolId,
    right_column: SymbolId,
    function_name: &str,
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let mapped_input = require_mapped_relation(mapped, input, origin)?;
    let left = make_unresolved_col(graph, left_column, origin)?;
    let right = make_unresolved_col(graph, right_column, origin)?;
    let function_symbol = graph.intern_symbol(function_name)?;
    let call = graph.add_system_call(
        function_symbol,
        vec![
            CallArgument {
                name: None,
                expression: left,
            },
            CallArgument {
                name: None,
                expression: right,
            },
        ],
        false,
        None,
        None,
        Vec::new(),
        origin,
    )?;
    let aggregate = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input: mapped_input,
            grouping: Vec::new(),
            aggregates: vec![call],
            aggregate_aliases: vec![Some(function_symbol)],
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            slot_mapping: None,
        }),
        origin,
    ))?;
    Ok((aggregate, ScopeInfo::from_names(&[function_symbol])))
}

fn build_rename_projection_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    target_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(old_columns.len());
    for (i, column) in old_columns.iter().enumerate() {
        let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: Some(target_names[i]),
            metadata: None,
        });
    }
    Ok(items)
}

fn build_to_df_preserving_hidden_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    target_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(old_columns.len());
    let mut columns = Vec::with_capacity(old_columns.len());
    let mut next_name = 0usize;
    for (i, column) in old_columns.iter().enumerate() {
        let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
        if !column.is_hidden() && next_name < target_names.len() {
            let renamed = target_names[next_name];
            next_name += 1;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(renamed),
                metadata: None,
            });
            let mut out = ScopedColumn::plain(renamed);
            out.data_type = column.data_type;
            columns.push(out);
        } else {
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            columns.push(column.clone());
        }
    }
    Ok((items, columns))
}

fn build_with_columns_renamed_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    renames: &[(SymbolId, SymbolId)],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(columns.len());
    let mut out_columns = Vec::with_capacity(columns.len());
    for (i, column) in columns.iter().enumerate() {
        let renamed_name = if column.is_hidden() {
            None
        } else {
            find_symbol_rename(graph, column.name, renames, case_sensitive)
        };
        let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
        let out_column = match renamed_name {
            Some(renamed) => ScopedColumn {
                name: renamed,
                qualifier: Vec::new(),
                plan_ids: Vec::new(),
                data_type: column.data_type,
                hidden_metadata: false,
                hidden_using_key: false,
                origin: None,
            },
            None => column.clone(),
        };
        items.push(SelectItem::Expression {
            expression: expr,
            alias: renamed_name,
            metadata: None,
        });
        out_columns.push(out_column);
    }
    Ok((items, out_columns))
}

fn collect_drop_column_expr_names(
    graph: &PlanGraph,
    expressions: &[ExpressionId],
) -> Vec<SymbolId> {
    let mut names = Vec::new();
    for &id in expressions {
        if let Some(expr) = graph.expression(id)
            && let ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) = &expr.kind
        {
            names.push(unresolved.name);
        }
    }
    names
}

fn build_drop_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    drop_names: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::new();
    let mut out_columns = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        if column.is_hidden() || !contains_symbol(graph, drop_names, column.name, case_sensitive) {
            let expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            out_columns.push(column.clone());
        }
    }
    Ok((items, out_columns))
}

fn build_with_column_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    spec: WithColumnSpec<'_>,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>, bool)> {
    let mut items = Vec::with_capacity(columns.len() + 1);
    let mut next_columns = Vec::with_capacity(columns.len() + 1);
    let mut replaced = false;
    for (i, column) in columns.iter().enumerate() {
        let step = build_with_column_entry(graph, column, i, spec, replaced)?;
        if let Some((item, next_column)) = step.entry {
            items.push(item);
            next_columns.push(next_column);
        }
        replaced = step.replaced;
    }
    Ok((items, next_columns, replaced))
}

fn build_with_column_entry(
    graph: &mut PlanGraph,
    column: &ScopedColumn,
    column_index: usize,
    spec: WithColumnSpec<'_>,
    replaced: bool,
) -> PlanResult<WithColumnEntryStep> {
    if !column.is_hidden()
        && graph
            .symbols()
            .matches(column.name, spec.column_name, spec.case_sensitive)
    {
        if !replaced {
            Ok(WithColumnEntryStep {
                entry: Some((
                    SelectItem::Expression {
                        expression: spec.expression,
                        alias: Some(spec.column_name),
                        metadata: spec.metadata.clone(),
                    },
                    ScopedColumn::plain(spec.column_name),
                )),
                replaced: true,
            })
        } else {
            Ok(WithColumnEntryStep {
                entry: None,
                replaced: true,
            })
        }
    } else {
        let column_expr =
            make_indexed_unresolved_col(graph, column.name, column_index, spec.origin)?;
        Ok(WithColumnEntryStep {
            entry: Some((
                SelectItem::Expression {
                    expression: column_expr,
                    alias: None,
                    metadata: None,
                },
                column.clone(),
            )),
            replaced,
        })
    }
}

fn build_initial_with_column_items(
    graph: &mut PlanGraph,
    input_scope: &ScopeInfo,
    extra_capacity: usize,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(input_scope.columns.len() + extra_capacity);
    let mut next_columns = Vec::with_capacity(input_scope.columns.len() + extra_capacity);
    let mut i = 0usize;
    while i < input_scope.columns.len() {
        let column = &input_scope.columns[i];
        if !column.hidden_metadata {
            let column_expr = make_indexed_unresolved_col(graph, column.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: column_expr,
                alias: None,
                metadata: None,
            });
            next_columns.push(column.clone());
        }
        i += 1;
    }
    Ok((items, next_columns))
}

fn apply_batched_with_column_entry(
    graph: &PlanGraph,
    column_name: SymbolId,
    desugared: ExpressionId,
    meta_opt: Option<Metadata>,
    case_sensitive: bool,
    items: &mut Vec<SelectItem>,
    next_columns: &mut Vec<ScopedColumn>,
) {
    let mut replaced = false;
    let mut j = 0usize;
    while j < next_columns.len() {
        if graph
            .symbols()
            .matches(next_columns[j].name, column_name, case_sensitive)
        {
            items[j] = SelectItem::Expression {
                expression: desugared,
                alias: Some(column_name),
                metadata: meta_opt.clone(),
            };
            next_columns[j] = ScopedColumn::plain(column_name);
            replaced = true;
        }
        j += 1;
    }
    if !replaced {
        items.push(SelectItem::Expression {
            expression: desugared,
            alias: Some(column_name),
            metadata: meta_opt,
        });
        next_columns.push(ScopedColumn::plain(column_name));
    }
}

fn can_batch_with_columns(
    graph: &PlanGraph,
    aliases: &[ExpressionId],
    case_sensitive: bool,
) -> PlanResult<bool> {
    let mut seen_names = Vec::with_capacity(aliases.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < aliases.len() && ok {
        let (inner, alias_opt, _) = unwrap_top_alias(graph, aliases[i])?;
        match alias_opt {
            Some(column_name) => {
                if symbol_in_slice(graph, seen_names.as_slice(), column_name, case_sensitive)
                    || expression_references_any_symbol(
                        graph,
                        inner,
                        seen_names.as_slice(),
                        case_sensitive,
                    )
                {
                    ok = false;
                } else {
                    seen_names.push(column_name);
                }
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    Ok(ok)
}

fn build_final_with_column_scope(
    final_names: &[SymbolId],
    next_columns: &[ScopedColumn],
) -> Vec<ScopedColumn> {
    let mut out = Vec::with_capacity(final_names.len());
    let mut i = 0usize;
    while i < final_names.len() {
        out.push(resolve_with_column_entry(final_names[i], i, next_columns));
        i += 1;
    }
    out
}

fn resolve_with_column_entry(
    name: SymbolId,
    index: usize,
    next_columns: &[ScopedColumn],
) -> ScopedColumn {
    if index < next_columns.len() && next_columns[index].name == name {
        next_columns[index].clone()
    } else {
        ScopedColumn::plain(name)
    }
}
