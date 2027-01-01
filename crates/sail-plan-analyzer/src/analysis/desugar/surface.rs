// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, BinaryOperator, CallArgument, CaseExpression, CastExpression,
    CastNaming, ColumnReference, DataType, DataTypeId, Deferred, Distinct, Empty, Expression,
    ExpressionId, ExpressionKind, Filter, Limit, Metadata, Origin, PlanGraph, Project, Relation,
    RelationId, RelationKind, SampleFraction, Schema, SeededRandom, SeededRandomColumn, SelectItem,
    SetOpKind, SetOperation, SurfaceRelationOp, SymbolId, TableSampleMethod, TypedValue,
    UnaryOperator, UnresolvedColumn, Value, ValueReplacement,
};
use sail_plan_core::rewrite::require_mapped_relation;

use crate::analysis::desugar::DesugarPlanRelationRewriter;
use crate::analysis::desugar::aggregate::extract_global_aggregates_from_project;
use crate::analysis::desugar::generator::{
    LateralViewSpec, ProjectGeneratorsInput, extract_generators_from_project,
};
use crate::analysis::desugar::helpers::{
    build_column_expr_list, build_indexed_column_expr_list, build_passthrough_items_by_index,
    contains_symbol, make_indexed_unresolved_col, make_unresolved_col, push_usize_decimal,
    symbol_in_slice, unwrap_top_alias,
};
use crate::analysis::desugar::partition::extract_partition_ops_from_project;
use crate::analysis::desugar::scope::{
    ScopeInfo, ScopedColumn, build_visible_indexed_column_expr_list, collect_scoped_column_names,
    count_visible_columns, qualifier_matches_suffix, require_scope, scope_has_column_with_name,
    scope_has_hidden_columns,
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
    isnan_symbol: SymbolId,
    columns: &'a [SymbolId],
    values: &'a [ExpressionId],
    input_scope: &'a ScopeInfo,
    origin: Origin,
}

impl DesugarPlanRelationRewriter {
    pub(crate) fn desugar_surface_op(
        &self,
        graph: &mut PlanGraph,
        rel_id: RelationId,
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
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_to_schema(graph, mapped_input, &target_schema, &input_scope, origin)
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
                rel_id,
                input,
                column_names,
                all_columns_as_keys,
                mapped,
                origin,
            ),
            SurfaceRelationOp::MissingInputBoundary { input } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let mut scope = require_scope(self.scopes.as_slice(), input, origin)?;
                scope.transparent_parent = None;
                Ok((mapped_input, scope))
            }
            SurfaceRelationOp::LateralView {
                input,
                generator,
                table_alias,
                column_aliases,
                outer,
            } => {
                let spec = LateralViewSpec {
                    input,
                    generator,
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
            SurfaceRelationOp::StatSummary {
                site: _,
                input,
                statistics,
                resolved,
            } => self.desugar_stat_summary(
                graph,
                input,
                &[],
                statistics.as_slice(),
                resolved,
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatDescribe {
                site: _,
                input,
                columns,
                resolved,
            } => {
                #[expect(clippy::vec_init_then_push)]
                let default_stats = {
                    let mut stats = Vec::with_capacity(5);
                    stats.push(graph.intern_symbol("count")?);
                    stats.push(graph.intern_symbol("mean")?);
                    stats.push(graph.intern_symbol("stddev")?);
                    stats.push(graph.intern_symbol("min")?);
                    stats.push(graph.intern_symbol("max")?);
                    stats
                };
                self.desugar_stat_summary(
                    graph,
                    input,
                    columns.as_slice(),
                    default_stats.as_slice(),
                    resolved,
                    mapped,
                    origin,
                )
            }
            SurfaceRelationOp::StatCrosstab {
                site: _,
                input,
                left_column,
                right_column,
                resolved,
            } => self.desugar_stat_crosstab(
                graph,
                input,
                left_column,
                right_column,
                resolved,
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatSampleBy {
                input,
                column,
                fractions,
                seed,
            } => self.desugar_stat_sample_by(
                graph,
                input,
                column,
                fractions.as_slice(),
                seed,
                mapped,
                origin,
            ),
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
        drop_names: Vec<SymbolId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let mut excluded = vec![false; input_scope.columns.len()];
        mark_dropped_column_exprs(
            graph,
            columns.as_slice(),
            input_scope.columns.as_slice(),
            self.case_sensitive,
            origin,
            excluded.as_mut_slice(),
        )?;
        mark_dropped_column_names(
            graph,
            drop_names.as_slice(),
            input_scope.columns.as_slice(),
            self.case_sensitive,
            excluded.as_mut_slice(),
        );
        let (items, output_columns) = build_drop_items_from_mask(
            graph,
            input_scope.columns.as_slice(),
            excluded.as_slice(),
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

    fn desugar_stat_summary(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        requested_columns: &[SymbolId],
        requested_statistics: &[SymbolId],
        resolved: Deferred<Vec<(SymbolId, DataTypeId)>>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let Deferred::Ready(resolved_cols) = resolved else {
            return Err(PlanError::ConstraintViolation { origin });
        };

        let selected_cols = select_stat_summary_columns(
            graph,
            resolved_cols.as_slice(),
            requested_columns,
            self.case_sensitive,
            origin,
        )?;
        let stats = normalize_stat_summary_kinds(graph, requested_statistics);
        if stats.is_empty() {
            return Err(PlanError::InvalidProjection { origin });
        }

        let float64_ty = graph.add_data_type(DataType::Float64)?;
        let utf8_ty = graph.add_data_type(DataType::Utf8)?;
        let (agg_exprs, agg_aliases, col_agg_indices) = build_stat_summary_aggregates(
            graph,
            selected_cols.as_slice(),
            stats.as_slice(),
            float64_ty,
            origin,
        )?;

        let stats_plan = if agg_exprs.is_empty() {
            graph.add_relation_detached(Relation::new(
                RelationKind::Empty(Empty {
                    produce_one_row: true,
                }),
                origin,
            ))?
        } else {
            graph.add_relation_detached(Relation::new(
                RelationKind::Aggregate(Aggregate {
                    input: mapped_input,
                    grouping: Vec::new(),
                    aggregates: agg_exprs,
                    aggregate_aliases: agg_aliases.clone(),
                    having: None,
                    with_grouping_expressions: false,
                    mode: AggregateMode::Single,
                    limit: None,
                    slot_mapping: None,
                }),
                origin,
            ))?
        };

        let summary_sym = graph.intern_symbol("summary")?;
        let out_names = collect_stat_summary_out_names(summary_sym, selected_cols.as_slice());
        let final_rel = build_stat_summary_union(
            graph,
            stats_plan,
            selected_cols.as_slice(),
            stats.as_slice(),
            col_agg_indices.as_slice(),
            agg_aliases.as_slice(),
            summary_sym,
            utf8_ty,
            origin,
        )?;
        Ok((final_rel, ScopeInfo::from_names(out_names.as_slice())))
    }

    fn desugar_stat_crosstab(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        left_column: SymbolId,
        right_column: SymbolId,
        resolved: Deferred<Vec<SymbolId>>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let Deferred::Ready(unique_values) = resolved else {
            return Err(PlanError::ConstraintViolation { origin });
        };

        let left_idx = find_unique_visible_column(
            graph,
            input_scope.columns.as_slice(),
            left_column,
            self.case_sensitive,
            origin,
        )?;
        let right_idx = find_unique_visible_column(
            graph,
            input_scope.columns.as_slice(),
            right_column,
            self.case_sensitive,
            origin,
        )?;

        let left_name_str = graph.symbols().get(left_column).unwrap_or("");
        let right_name_str = graph.symbols().get(right_column).unwrap_or("");
        let mut cross_tab_name = String::from(left_name_str);
        cross_tab_name.push('_');
        cross_tab_name.push_str(right_name_str);
        let cross_tab_alias = graph.intern_symbol(cross_tab_name.as_str())?;

        let utf8_ty = graph.add_data_type(DataType::Utf8)?;
        let int32_ty = graph.add_data_type(DataType::Int32)?;
        let one_val = graph.add_value(Value::Int32(1))?;
        let zero_val = graph.add_value(Value::Int32(0))?;
        let one_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int32_ty,
                value: Some(one_val),
            }),
            origin,
        ))?;
        let zero_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int32_ty,
                value: Some(zero_val),
            }),
            origin,
        ))?;

        let left_ref = make_indexed_unresolved_col(
            graph,
            input_scope.columns[left_idx].name,
            left_idx,
            origin,
        )?;
        let right_ref = make_indexed_unresolved_col(
            graph,
            input_scope.columns[right_idx].name,
            right_idx,
            origin,
        )?;
        let right_str = graph.add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: right_ref,
                target_type: utf8_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            origin,
        ))?;

        let (proj_items, temp_syms) = build_crosstab_count_items(
            graph,
            left_ref,
            cross_tab_alias,
            right_str,
            unique_values.as_slice(),
            utf8_ty,
            one_lit,
            zero_lit,
            origin,
        )?;
        let counts_proj = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items: proj_items,
            }),
            origin,
        ))?;

        let group_ref = make_indexed_unresolved_col(graph, cross_tab_alias, 0, origin)?;
        let (agg_exprs, agg_aliases) = build_crosstab_sum_aggs(
            graph,
            unique_values.as_slice(),
            temp_syms.as_slice(),
            origin,
        )?;
        let agg_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: counts_proj,
                grouping: vec![group_ref],
                aggregates: agg_exprs,
                aggregate_aliases: agg_aliases,
                having: None,
                with_grouping_expressions: true,
                mode: AggregateMode::Single,
                limit: None,
                slot_mapping: None,
            }),
            origin,
        ))?;

        let agg_left_ref = make_indexed_unresolved_col(graph, cross_tab_alias, 0, origin)?;
        let cast_left = graph.add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: agg_left_ref,
                target_type: utf8_ty,
                naming: CastNaming::Cast,
                is_try: false,
            }),
            origin,
        ))?;
        let (final_items, out_names) = build_crosstab_final_items(
            graph,
            cast_left,
            cross_tab_alias,
            unique_values.as_slice(),
            origin,
        )?;
        let final_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: agg_rel,
                items: final_items,
            }),
            origin,
        ))?;
        Ok((final_rel, ScopeInfo::from_names(out_names.as_slice())))
    }

    fn desugar_stat_sample_by(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        column: ExpressionId,
        fractions: &[SampleFraction],
        seed: Option<i64>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        validate_sample_fractions(fractions, origin)?;
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;

        let Some(expr) = graph.expression(column) else {
            return Err(PlanError::InvalidIndex { origin });
        };
        let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
            return Err(PlanError::InvalidProjection { origin });
        };
        if u.is_metadata_column || !u.qualifier.is_empty() {
            return Err(PlanError::InvalidProjection { origin });
        }
        let col_name = u.name;
        let col_plan_id = u.plan_id;
        let col_idx = find_sample_by_column(
            graph,
            &input_scope,
            col_name,
            col_plan_id,
            self.case_sensitive,
            origin,
        )?;

        let mut rand_col_name = String::from("__sail_sample_by_rand_");
        push_usize_decimal(&mut rand_col_name, graph.relations().len());
        let rand_col_sym = graph.intern_symbol(rand_col_name.as_str())?;
        let rand_fn_sym = graph.intern_symbol("rand")?;
        let int64_ty = graph.add_data_type(DataType::Int64)?;
        let seed_val = graph.add_value(Value::Int64(seed.unwrap_or(0)))?;
        let seed_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int64_ty,
                value: Some(seed_val),
            }),
            origin,
        ))?;
        let rand_expr = graph.add_named_call(
            vec![rand_fn_sym],
            vec![CallArgument {
                name: None,
                expression: seed_lit,
            }],
            false,
            false,
            Some(true),
            None,
            None,
            Vec::new(),
            origin,
        )?;
        let seeded_rel = graph.add_relation_detached(Relation::new(
            RelationKind::SeededRandom(SeededRandom {
                input: mapped_input,
                columns: vec![SeededRandomColumn {
                    name: rand_col_sym,
                    expression: rand_expr,
                }],
            }),
            origin,
        ))?;

        let float64_ty = graph.add_data_type(DataType::Float64)?;
        let predicate = build_sample_by_predicate(
            graph,
            fractions,
            input_scope.columns[col_idx].name,
            col_idx,
            rand_col_sym,
            float64_ty,
            origin,
        )?;
        let final_pred = match predicate {
            Some(p) => p,
            None => {
                let bool_ty = graph.add_data_type(DataType::Boolean)?;
                let false_val = graph.add_value(Value::Boolean(false))?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Literal(TypedValue {
                        data_type: bool_ty,
                        value: Some(false_val),
                    }),
                    origin,
                ))?
            }
        };
        let filtered_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: seeded_rel,
                predicate: final_pred,
            }),
            origin,
        ))?;
        let passthrough_items = build_passthrough_items_by_index(
            graph,
            input_scope.columns.as_slice(),
            input_scope.columns.len(),
            origin,
        )?;
        let projected_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: filtered_rel,
                items: passthrough_items,
            }),
            origin,
        ))?;
        Ok((projected_rel, input_scope.with_transparent_parent(input)))
    }

    fn build_deduplicate_on_expressions(
        graph: &mut PlanGraph,
        input_scope: &ScopeInfo,
        column_names: &[SymbolId],
        all_columns_as_keys: bool,
        is_dataframe: bool,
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
        if scope_has_hidden_columns(input_scope) {
            if !is_dataframe {
                return Ok((None, false));
            }
            if count_visible_columns(input_scope.columns.as_slice()) > 0 {
                let exprs = build_visible_indexed_column_expr_list(
                    graph,
                    input_scope.columns.as_slice(),
                    origin,
                )?;
                return Ok((Some(exprs), false));
            }
            let int32_type = graph.add_data_type(DataType::Int32)?;
            let zero_val = graph.add_value(Value::Int32(0))?;
            let zero_lit = graph.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: int32_type,
                    value: Some(zero_val),
                }),
                origin,
            ))?;
            return Ok((Some(vec![zero_lit]), false));
        }
        let exprs = build_indexed_column_expr_list(graph, input_scope.columns.as_slice(), origin)?;
        Ok((Some(exprs), false))
    }

    fn desugar_deduplicate(
        &self,
        graph: &mut PlanGraph,
        rel_id: RelationId,
        input: RelationId,
        column_names: Vec<SymbolId>,
        all_columns_as_keys: bool,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let is_dataframe = (rel_id.0 as usize) < self.has_plan_id_parent.len()
            && self.has_plan_id_parent[rel_id.0 as usize];
        let (on_expressions, is_on) = Self::build_deduplicate_on_expressions(
            graph,
            &input_scope,
            column_names.as_slice(),
            all_columns_as_keys,
            is_dataframe,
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
        output_scope.transparent_parent = if is_on || is_dataframe {
            Some(input)
        } else {
            None
        };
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
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mut items = Vec::with_capacity(target_schema.fields.len());
        let mut names = Vec::with_capacity(target_schema.fields.len());
        for field in &target_schema.fields {
            let exists_in_input =
                scope_has_column_with_name(graph, input_scope, field.name, self.case_sensitive);
            let expr = if exists_in_input {
                let column_expr = make_unresolved_col(graph, field.name, origin)?;
                graph.add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression: column_expr,
                        target_type: field.data_type,
                        naming: CastNaming::DataFrameProjectionItem,
                        is_try: false,
                    }),
                    origin,
                ))?
            } else if field.nullable {
                graph.add_expression(Expression::new(
                    ExpressionKind::Literal(TypedValue {
                        data_type: field.data_type,
                        value: None,
                    }),
                    origin,
                ))?
            } else {
                return Err(PlanError::UnresolvedColumn { origin });
            };
            let metadata = if field.metadata.entries.is_empty() {
                None
            } else {
                Some(field.metadata.clone())
            };
            items.push(SelectItem::Expression {
                expression: expr,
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
        let isnan_symbol = graph.intern_symbol("isnan")?;
        let context = FillNaContext {
            coalesce_symbol,
            isnan_symbol,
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
            let is_float = match column.data_type {
                Some(dt_id) => matches!(
                    graph.data_type(dt_id),
                    Some(DataType::Float16 | DataType::Float32 | DataType::Float64)
                ),
                None => false,
            };
            let item = self.build_fill_na_item(graph, column.name, is_float, context)?;
            items.push(item);
            names.push(column.name);
        }
        Ok((items, names))
    }

    fn build_fill_na_item(
        &self,
        graph: &mut PlanGraph,
        column_name: SymbolId,
        is_float: bool,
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
                if is_float {
                    let col_for_null = make_unresolved_col(graph, column_name, context.origin)?;
                    let col_for_nan = make_unresolved_col(graph, column_name, context.origin)?;
                    let is_null_expr = graph.add_expression(Expression::new(
                        ExpressionKind::Unary {
                            operator: UnaryOperator::IsNull,
                            expression: col_for_null,
                        },
                        context.origin,
                    ))?;
                    let is_nan_expr = graph.add_system_call(
                        context.isnan_symbol,
                        vec![CallArgument {
                            name: None,
                            expression: col_for_nan,
                        }],
                        false,
                        None,
                        None,
                        Vec::new(),
                        context.origin,
                    )?;
                    let cond = graph.add_expression(Expression::new(
                        ExpressionKind::Binary {
                            operator: BinaryOperator::Or,
                            left: is_null_expr,
                            right: is_nan_expr,
                        },
                        context.origin,
                    ))?;
                    graph.add_expression(Expression::new(
                        ExpressionKind::Case(CaseExpression {
                            operand: None,
                            when_then: vec![(cond, value_desugared)],
                            else_expression: Some(column_expr),
                        }),
                        context.origin,
                    ))?
                } else {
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
            limit: None,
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
                through_projection: false,
                bound_for_outer: false,
                hidden_using_key: false,
                origin: None,
                from_unrenewed_cte: false,
                recovery_depth: 0,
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

#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Eq))]
enum StatKind {
    Count,
    Mean,
    Stddev,
    Min,
    P25,
    P50,
    P75,
    Max,
}

impl StatKind {
    fn label(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Mean => "mean",
            Self::Stddev => "stddev",
            Self::Min => "min",
            Self::P25 => "25%",
            Self::P50 => "50%",
            Self::P75 => "75%",
            Self::Max => "max",
        }
    }
}

fn is_ascii_ws_byte(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0c
}

fn trim_ascii_bytes(bytes: &[u8]) -> &[u8] {
    let mut start = 0usize;
    while start < bytes.len() && is_ascii_ws_byte(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_ascii_ws_byte(bytes[end - 1]) {
        end -= 1;
    }
    &bytes[start..end]
}

#[expect(clippy::manual_range_contains)]
fn eq_ascii_bytes_ci(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.len() {
        let mut ca = a[i];
        let mut cb = b[i];
        if ca >= b'A' && ca <= b'Z' {
            ca += 32;
        }
        if cb >= b'A' && cb <= b'Z' {
            cb += 32;
        }
        if ca != cb {
            return false;
        }
        i += 1;
    }
    true
}

fn parse_stat_kind(raw: &str) -> Option<StatKind> {
    let trimmed = trim_ascii_bytes(raw.as_bytes());
    if eq_ascii_bytes_ci(trimmed, b"count") {
        Some(StatKind::Count)
    } else if eq_ascii_bytes_ci(trimmed, b"mean") {
        Some(StatKind::Mean)
    } else if eq_ascii_bytes_ci(trimmed, b"stddev") {
        Some(StatKind::Stddev)
    } else if eq_ascii_bytes_ci(trimmed, b"min") {
        Some(StatKind::Min)
    } else if trimmed == b"25%" {
        Some(StatKind::P25)
    } else if trimmed == b"50%" {
        Some(StatKind::P50)
    } else if trimmed == b"75%" {
        Some(StatKind::P75)
    } else if eq_ascii_bytes_ci(trimmed, b"max") {
        Some(StatKind::Max)
    } else {
        None
    }
}

fn is_integer_data_type_id(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(
        graph.data_type(dt),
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

fn is_string_data_type_id(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(
        graph.data_type(dt),
        Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
    )
}

fn is_stat_summary_supported_type(graph: &PlanGraph, dt: DataTypeId) -> bool {
    matches!(
        graph.data_type(dt),
        Some(
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float16
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128 { .. }
                | DataType::Decimal256 { .. }
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        )
    )
}

fn build_stat_agg_call(
    graph: &mut PlanGraph,
    fn_name: &str,
    args: Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let name_sym = graph.intern_symbol(fn_name)?;
    let mut call_args = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        call_args.push(CallArgument {
            name: None,
            expression: args[i],
        });
        i += 1;
    }
    graph.add_named_call(
        vec![name_sym],
        call_args,
        false,
        false,
        Some(true),
        None,
        None,
        Vec::new(),
        origin,
    )
}

fn find_resolved_stat_column(
    graph: &PlanGraph,
    resolved_cols: &[(SymbolId, DataTypeId)],
    req: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(usize, SymbolId, DataTypeId)> {
    let mut found: Option<(usize, SymbolId, DataTypeId)> = None;
    let mut idx = 0usize;
    while idx < resolved_cols.len() {
        let (name, dt) = resolved_cols[idx];
        if graph.symbols().matches(name, req, case_sensitive) {
            if found.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            found = Some((idx, name, dt));
        }
        idx += 1;
    }
    match found {
        Some(v) => Ok(v),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn select_stat_summary_columns(
    graph: &PlanGraph,
    resolved_cols: &[(SymbolId, DataTypeId)],
    requested_columns: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Vec<(usize, SymbolId, DataTypeId)>> {
    let mut selected_cols: Vec<(usize, SymbolId, DataTypeId)> = Vec::new();
    if requested_columns.is_empty() {
        let mut idx = 0usize;
        while idx < resolved_cols.len() {
            let (name, dt) = resolved_cols[idx];
            if is_stat_summary_supported_type(graph, dt) {
                selected_cols.push((idx, name, dt));
            }
            idx += 1;
        }
    } else {
        let mut req_i = 0usize;
        while req_i < requested_columns.len() {
            let (idx, name, dt) = find_resolved_stat_column(
                graph,
                resolved_cols,
                requested_columns[req_i],
                case_sensitive,
                origin,
            )?;
            if is_stat_summary_supported_type(graph, dt) {
                selected_cols.push((idx, name, dt));
            }
            req_i += 1;
        }
    }
    Ok(selected_cols)
}

fn stat_list_contains(stats: &[StatKind], target: StatKind) -> bool {
    let mut i = 0usize;
    while i < stats.len() {
        if stats[i] == target {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::collapsible_if)]
fn normalize_stat_summary_kinds(
    graph: &PlanGraph,
    requested_statistics: &[SymbolId],
) -> Vec<StatKind> {
    let mut stats: Vec<StatKind> = Vec::new();
    if requested_statistics.is_empty() {
        stats.push(StatKind::Count);
        stats.push(StatKind::Mean);
        stats.push(StatKind::Stddev);
        stats.push(StatKind::Min);
        stats.push(StatKind::P25);
        stats.push(StatKind::P50);
        stats.push(StatKind::P75);
        stats.push(StatKind::Max);
        return stats;
    }
    let mut i = 0usize;
    while i < requested_statistics.len() {
        if let Some(raw) = graph.symbols().get(requested_statistics[i]) {
            if let Some(kind) = parse_stat_kind(raw) {
                if !stat_list_contains(stats.as_slice(), kind) {
                    stats.push(kind);
                }
            }
        }
        i += 1;
    }
    stats
}

fn build_stat_percentile_call(
    graph: &mut PlanGraph,
    numeric_expr: ExpressionId,
    percentile_bits: u64,
    float64_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let p_val = graph.add_value(Value::Float64Bits(percentile_bits))?;
    let p_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: float64_ty,
            value: Some(p_val),
        }),
        origin,
    ))?;
    build_stat_agg_call(
        graph,
        "approx_percentile",
        vec![numeric_expr, p_lit],
        origin,
    )
}

fn build_one_stat_agg_expr(
    graph: &mut PlanGraph,
    stat: StatKind,
    col_expr: ExpressionId,
    numeric_expr: ExpressionId,
    float64_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match stat {
        StatKind::Count => build_stat_agg_call(graph, "count", vec![col_expr], origin),
        StatKind::Mean => build_stat_agg_call(graph, "avg", vec![numeric_expr], origin),
        StatKind::Stddev => build_stat_agg_call(graph, "stddev", vec![numeric_expr], origin),
        StatKind::Min => build_stat_agg_call(graph, "min", vec![col_expr], origin),
        StatKind::Max => build_stat_agg_call(graph, "max", vec![col_expr], origin),
        StatKind::P25 => build_stat_percentile_call(
            graph,
            numeric_expr,
            0x3fd0_0000_0000_0000_u64,
            float64_ty,
            origin,
        ),
        StatKind::P50 => build_stat_percentile_call(
            graph,
            numeric_expr,
            0x3fe0_0000_0000_0000_u64,
            float64_ty,
            origin,
        ),
        StatKind::P75 => build_stat_percentile_call(
            graph,
            numeric_expr,
            0x3fe8_0000_0000_0000_u64,
            float64_ty,
            origin,
        ),
    }
}

#[expect(clippy::too_many_arguments)]
fn append_stat_summary_col_aggs(
    graph: &mut PlanGraph,
    sel_i: usize,
    col_expr: ExpressionId,
    numeric_expr: ExpressionId,
    percentile_cast: Option<DataTypeId>,
    stats: &[StatKind],
    float64_ty: DataTypeId,
    agg_exprs: &mut Vec<ExpressionId>,
    agg_aliases: &mut Vec<Option<SymbolId>>,
    origin: Origin,
) -> PlanResult<Vec<(StatKind, usize, Option<DataTypeId>)>> {
    let mut entries = Vec::new();
    let mut s_i = 0usize;
    while s_i < stats.len() {
        let stat = stats[s_i];
        let agg_call =
            build_one_stat_agg_expr(graph, stat, col_expr, numeric_expr, float64_ty, origin)?;
        let agg_out_idx = agg_exprs.len();
        let mut alias_buf = String::from("__sail_stat_");
        alias_buf.push_str(stat.label());
        alias_buf.push('_');
        push_usize_decimal(&mut alias_buf, sel_i);
        let alias_sym = graph.intern_symbol(alias_buf.as_str())?;
        agg_exprs.push(agg_call);
        agg_aliases.push(Some(alias_sym));
        let cast_back = match stat {
            StatKind::P25 | StatKind::P50 | StatKind::P75 => percentile_cast,
            _ => None,
        };
        entries.push((stat, agg_out_idx, cast_back));
        s_i += 1;
    }
    Ok(entries)
}

#[expect(clippy::too_many_arguments)]
fn build_stat_summary_col_aggs(
    graph: &mut PlanGraph,
    sel_i: usize,
    col_idx: usize,
    col_name: SymbolId,
    col_dt: DataTypeId,
    stats: &[StatKind],
    float64_ty: DataTypeId,
    agg_exprs: &mut Vec<ExpressionId>,
    agg_aliases: &mut Vec<Option<SymbolId>>,
    origin: Origin,
) -> PlanResult<Vec<(StatKind, usize, Option<DataTypeId>)>> {
    let col_expr = make_indexed_unresolved_col(graph, col_name, col_idx, origin)?;
    let is_string = is_string_data_type_id(graph, col_dt);
    let is_int = is_integer_data_type_id(graph, col_dt);
    let numeric_expr = if is_string {
        graph.add_expression(Expression::new(
            ExpressionKind::Cast(CastExpression {
                expression: col_expr,
                target_type: float64_ty,
                naming: CastNaming::Cast,
                is_try: true,
            }),
            origin,
        ))?
    } else {
        col_expr
    };
    let percentile_cast = if is_int { Some(col_dt) } else { None };
    append_stat_summary_col_aggs(
        graph,
        sel_i,
        col_expr,
        numeric_expr,
        percentile_cast,
        stats,
        float64_ty,
        agg_exprs,
        agg_aliases,
        origin,
    )
}

type StatSummaryAggregates = (
    Vec<ExpressionId>,
    Vec<Option<SymbolId>>,
    Vec<Vec<(StatKind, usize, Option<DataTypeId>)>>,
);

fn build_stat_summary_aggregates(
    graph: &mut PlanGraph,
    selected_cols: &[(usize, SymbolId, DataTypeId)],
    stats: &[StatKind],
    float64_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<StatSummaryAggregates> {
    let mut agg_exprs: Vec<ExpressionId> = Vec::new();
    let mut agg_aliases: Vec<Option<SymbolId>> = Vec::new();
    let mut col_agg_indices: Vec<Vec<(StatKind, usize, Option<DataTypeId>)>> =
        Vec::with_capacity(selected_cols.len());
    let mut sel_i = 0usize;
    while sel_i < selected_cols.len() {
        let (col_idx, col_name, col_dt) = selected_cols[sel_i];
        let entries = build_stat_summary_col_aggs(
            graph,
            sel_i,
            col_idx,
            col_name,
            col_dt,
            stats,
            float64_ty,
            &mut agg_exprs,
            &mut agg_aliases,
            origin,
        )?;
        col_agg_indices.push(entries);
        sel_i += 1;
    }
    Ok((agg_exprs, agg_aliases, col_agg_indices))
}

fn collect_stat_summary_out_names(
    summary_sym: SymbolId,
    selected_cols: &[(usize, SymbolId, DataTypeId)],
) -> Vec<SymbolId> {
    let mut out_names = Vec::with_capacity(selected_cols.len() + 1);
    out_names.push(summary_sym);
    let mut i = 0usize;
    while i < selected_cols.len() {
        out_names.push(selected_cols[i].1);
        i += 1;
    }
    out_names
}

fn find_stat_entry(
    entries: &[(StatKind, usize, Option<DataTypeId>)],
    stat: StatKind,
) -> Option<(usize, Option<DataTypeId>)> {
    let mut i = 0usize;
    while i < entries.len() {
        let (k, idx, cast_back) = entries[i];
        if k == stat {
            return Some((idx, cast_back));
        }
        i += 1;
    }
    None
}

#[expect(clippy::too_many_arguments)]
fn build_stat_summary_row_items(
    graph: &mut PlanGraph,
    stat: StatKind,
    label_lit: ExpressionId,
    summary_sym: SymbolId,
    selected_cols: &[(usize, SymbolId, DataTypeId)],
    col_agg_indices: &[Vec<(StatKind, usize, Option<DataTypeId>)>],
    agg_aliases: &[Option<SymbolId>],
    utf8_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(selected_cols.len() + 1);
    items.push(SelectItem::Expression {
        expression: label_lit,
        alias: Some(summary_sym),
        metadata: None,
    });
    let mut sel_i = 0usize;
    while sel_i < selected_cols.len() {
        let col_name = selected_cols[sel_i].1;
        let entry_opt = find_stat_entry(col_agg_indices[sel_i].as_slice(), stat);
        let val_expr = match entry_opt {
            Some((agg_idx, cast_back)) => {
                let alias_sym = match &agg_aliases[agg_idx] {
                    Some(s) => *s,
                    None => col_name,
                };
                let raw_ref = make_indexed_unresolved_col(graph, alias_sym, agg_idx, origin)?;
                let typed_ref = match cast_back {
                    Some(int_dt) => graph.add_expression(Expression::new(
                        ExpressionKind::Cast(CastExpression {
                            expression: raw_ref,
                            target_type: int_dt,
                            naming: CastNaming::Cast,
                            is_try: false,
                        }),
                        origin,
                    ))?,
                    None => raw_ref,
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Cast(CastExpression {
                        expression: typed_ref,
                        target_type: utf8_ty,
                        naming: CastNaming::Cast,
                        is_try: false,
                    }),
                    origin,
                ))?
            }
            None => graph.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: utf8_ty,
                    value: None,
                }),
                origin,
            ))?,
        };
        items.push(SelectItem::Expression {
            expression: val_expr,
            alias: Some(col_name),
            metadata: None,
        });
        sel_i += 1;
    }
    Ok(items)
}

#[expect(clippy::too_many_arguments)]
fn build_stat_summary_union(
    graph: &mut PlanGraph,
    stats_plan: RelationId,
    selected_cols: &[(usize, SymbolId, DataTypeId)],
    stats: &[StatKind],
    col_agg_indices: &[Vec<(StatKind, usize, Option<DataTypeId>)>],
    agg_aliases: &[Option<SymbolId>],
    summary_sym: SymbolId,
    utf8_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<RelationId> {
    let mut union_rel: Option<RelationId> = None;
    let mut s_i = 0usize;
    while s_i < stats.len() {
        let stat = stats[s_i];
        let label_sym = graph.intern_symbol(stat.label())?;
        let label_val = graph.add_value(Value::Utf8(label_sym))?;
        let label_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: utf8_ty,
                value: Some(label_val),
            }),
            origin,
        ))?;
        let items = build_stat_summary_row_items(
            graph,
            stat,
            label_lit,
            summary_sym,
            selected_cols,
            col_agg_indices,
            agg_aliases,
            utf8_ty,
            origin,
        )?;
        let row_proj = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: stats_plan,
                items,
            }),
            origin,
        ))?;
        union_rel = Some(match union_rel {
            Some(prev) => graph.add_relation_detached(Relation::new(
                RelationKind::SetOperation(SetOperation {
                    left: prev,
                    right: row_proj,
                    kind: SetOpKind::Union,
                    is_all: true,
                    by_name: false,
                    allow_missing_columns: false,
                }),
                origin,
            ))?,
            None => row_proj,
        });
        s_i += 1;
    }
    match union_rel {
        Some(final_rel) => Ok(final_rel),
        None => Err(PlanError::InvalidProjection { origin }),
    }
}

#[expect(clippy::too_many_arguments)]
fn build_crosstab_count_items(
    graph: &mut PlanGraph,
    left_ref: ExpressionId,
    cross_tab_alias: SymbolId,
    right_str: ExpressionId,
    unique_values: &[SymbolId],
    utf8_ty: DataTypeId,
    one_lit: ExpressionId,
    zero_lit: ExpressionId,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
    let mut proj_items = Vec::with_capacity(unique_values.len() + 1);
    let mut temp_syms = Vec::with_capacity(unique_values.len());
    proj_items.push(SelectItem::Expression {
        expression: left_ref,
        alias: Some(cross_tab_alias),
        metadata: None,
    });
    let mut i = 0usize;
    while i < unique_values.len() {
        let val_sym = unique_values[i];
        let val_id = graph.add_value(Value::Utf8(val_sym))?;
        let val_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: utf8_ty,
                value: Some(val_id),
            }),
            origin,
        ))?;
        let cond = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: val_lit,
                right: right_str,
            },
            origin,
        ))?;
        let case_expr = graph.add_expression(Expression::new(
            ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: vec![(cond, one_lit)],
                else_expression: Some(zero_lit),
            }),
            origin,
        ))?;
        let mut tmp_name = String::from("__sail_ct_");
        push_usize_decimal(&mut tmp_name, i);
        let tmp_sym = graph.intern_symbol(tmp_name.as_str())?;
        temp_syms.push(tmp_sym);
        proj_items.push(SelectItem::Expression {
            expression: case_expr,
            alias: Some(tmp_sym),
            metadata: None,
        });
        i += 1;
    }
    Ok((proj_items, temp_syms))
}

fn build_crosstab_sum_aggs(
    graph: &mut PlanGraph,
    unique_values: &[SymbolId],
    temp_syms: &[SymbolId],
    origin: Origin,
) -> PlanResult<(Vec<ExpressionId>, Vec<Option<SymbolId>>)> {
    let mut agg_exprs = Vec::with_capacity(unique_values.len());
    let mut agg_aliases = Vec::with_capacity(unique_values.len());
    let mut i = 0usize;
    while i < unique_values.len() {
        let col_ref = make_indexed_unresolved_col(graph, temp_syms[i], i + 1, origin)?;
        let sum_call = build_stat_agg_call(graph, "sum", vec![col_ref], origin)?;
        agg_exprs.push(sum_call);
        agg_aliases.push(Some(unique_values[i]));
        i += 1;
    }
    Ok((agg_exprs, agg_aliases))
}

fn build_crosstab_final_items(
    graph: &mut PlanGraph,
    cast_left: ExpressionId,
    cross_tab_alias: SymbolId,
    unique_values: &[SymbolId],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
    let mut final_items = Vec::with_capacity(unique_values.len() + 1);
    let mut out_names = Vec::with_capacity(unique_values.len() + 1);
    final_items.push(SelectItem::Expression {
        expression: cast_left,
        alias: Some(cross_tab_alias),
        metadata: None,
    });
    out_names.push(cross_tab_alias);
    let mut i = 0usize;
    while i < unique_values.len() {
        let val_sym = unique_values[i];
        let col_ref = make_indexed_unresolved_col(graph, val_sym, i + 1, origin)?;
        final_items.push(SelectItem::Expression {
            expression: col_ref,
            alias: Some(val_sym),
            metadata: None,
        });
        out_names.push(val_sym);
        i += 1;
    }
    Ok((final_items, out_names))
}

fn validate_sample_fractions(fractions: &[SampleFraction], origin: Origin) -> PlanResult<()> {
    let mut i = 0usize;
    while i < fractions.len() {
        let bits = fractions[i].fraction_bits;
        if bits > 0x3ff0_0000_0000_0000_u64 && bits != 0x8000_0000_0000_0000_u64 {
            return Err(PlanError::InvalidProjection { origin });
        }
        i += 1;
    }
    Ok(())
}

fn find_sample_by_column(
    graph: &PlanGraph,
    input_scope: &ScopeInfo,
    col_name: SymbolId,
    col_plan_id: Option<i64>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<usize> {
    let mut matched_idx: Option<usize> = None;
    let mut i = 0usize;
    while i < input_scope.columns.len() {
        let col = &input_scope.columns[i];
        let plan_id_ok = match col_plan_id {
            Some(pid) => col.has_plan_id(pid),
            None => true,
        };
        if !col.is_hidden()
            && plan_id_ok
            && graph.symbols().matches(col.name, col_name, case_sensitive)
        {
            if matched_idx.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            matched_idx = Some(i);
        }
        i += 1;
    }
    match matched_idx {
        Some(idx) => Ok(idx),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn build_sample_by_predicate(
    graph: &mut PlanGraph,
    fractions: &[SampleFraction],
    col_name: SymbolId,
    col_idx: usize,
    rand_col_sym: SymbolId,
    float64_ty: DataTypeId,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let mut predicate: Option<ExpressionId> = None;
    let mut i = 0usize;
    while i < fractions.len() {
        let frac = &fractions[i];
        let col_ref = make_indexed_unresolved_col(graph, col_name, col_idx, origin)?;
        let stratum_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(frac.stratum),
            origin,
        ))?;
        let eq = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: col_ref,
                right: stratum_lit,
            },
            origin,
        ))?;
        let rand_ref = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: Vec::new(),
                name: rand_col_sym,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            origin,
        ))?;
        let frac_val = graph.add_value(Value::Float64Bits(frac.fraction_bits))?;
        let frac_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: float64_ty,
                value: Some(frac_val),
            }),
            origin,
        ))?;
        let le = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::LessThanOrEqual,
                left: rand_ref,
                right: frac_lit,
            },
            origin,
        ))?;
        let term = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: eq,
                right: le,
            },
            origin,
        ))?;
        predicate = Some(match predicate {
            Some(prev) => graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Or,
                    left: prev,
                    right: term,
                },
                origin,
            ))?,
            None => term,
        });
        i += 1;
    }
    Ok(predicate)
}

fn find_unique_visible_column(
    graph: &PlanGraph,
    columns: &[ScopedColumn],
    target: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<usize> {
    let mut matched: Option<usize> = None;
    let mut i = 0usize;
    while i < columns.len() {
        let col = &columns[i];
        if !col.is_hidden() && graph.symbols().matches(col.name, target, case_sensitive) {
            if matched.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            matched = Some(i);
        }
        i += 1;
    }
    match matched {
        Some(idx) => Ok(idx),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn mark_dropped_column_exprs(
    graph: &PlanGraph,
    columns: &[ExpressionId],
    scope_columns: &[ScopedColumn],
    case_sensitive: bool,
    origin: Origin,
    excluded: &mut [bool],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < columns.len() {
        mark_dropped_column_expr(
            graph,
            columns[i],
            scope_columns,
            case_sensitive,
            origin,
            excluded,
        )?;
        i += 1;
    }
    Ok(())
}

fn mark_dropped_column_names(
    graph: &PlanGraph,
    drop_names: &[SymbolId],
    scope_columns: &[ScopedColumn],
    case_sensitive: bool,
    excluded: &mut [bool],
) {
    let mut i = 0usize;
    while i < scope_columns.len() {
        if !scope_columns[i].is_hidden()
            && contains_symbol(graph, drop_names, scope_columns[i].name, case_sensitive)
        {
            excluded[i] = true;
        }
        i += 1;
    }
}

fn find_unique_drop_column_index(
    graph: &PlanGraph,
    columns: &[ScopedColumn],
    qualifier: &[SymbolId],
    name: SymbolId,
    plan_id: Option<i64>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Option<usize>> {
    let mut matched: Option<usize> = None;
    let mut i = 0usize;
    while i < columns.len() {
        let col = &columns[i];
        let mut matches_col =
            !col.is_hidden() && graph.symbols().matches(col.name, name, case_sensitive);
        if matches_col && !qualifier.is_empty() {
            matches_col = qualifier_matches_suffix(
                graph,
                col.qualifier.as_slice(),
                qualifier,
                case_sensitive,
            );
        }
        if matches_col
            && let Some(pid) = plan_id
            && !col.has_plan_id(pid)
        {
            matches_col = false;
        }
        if matches_col {
            if matched.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            matched = Some(i);
        }
        i += 1;
    }
    Ok(matched)
}

fn mark_dropped_column_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    columns: &[ScopedColumn],
    case_sensitive: bool,
    origin: Origin,
    excluded: &mut [bool],
) -> PlanResult<()> {
    let Some(expr) = graph.expression(expr_id) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return Err(PlanError::InvalidProjection { origin });
    };
    if u.is_metadata_column {
        return Err(PlanError::InvalidProjection { origin });
    }
    if u.qualifier.is_empty() {
        if let Some(idx) = find_unique_drop_column_index(
            graph,
            columns,
            &[],
            u.name,
            u.plan_id,
            case_sensitive,
            origin,
        )? {
            excluded[idx] = true;
        }
        return Ok(());
    }

    let mut parts = u.qualifier.clone();
    parts.push(u.name);
    let direct_qual = &parts[..parts.len() - 1];
    let direct_name = parts[parts.len() - 1];
    if let Some(idx) = find_unique_drop_column_index(
        graph,
        columns,
        direct_qual,
        direct_name,
        u.plan_id,
        case_sensitive,
        origin,
    )? {
        excluded[idx] = true;
        return Ok(());
    }

    let mut split = parts.len() - 1;
    let mut done = false;
    while !done && split >= 1 {
        let prefix_qual = &parts[..split - 1];
        let prefix_name = parts[split - 1];
        let nested_path = &parts[split..];
        if let Some(idx) = find_unique_drop_column_index(
            graph,
            columns,
            prefix_qual,
            prefix_name,
            u.plan_id,
            case_sensitive,
            origin,
        )? {
            if let Some(dt_id) = &columns[idx].data_type {
                validate_drop_nested_field_path(
                    graph,
                    *dt_id,
                    nested_path,
                    case_sensitive,
                    origin,
                )?;
            }
            done = true;
        } else {
            split -= 1;
        }
    }
    Ok(())
}

fn resolve_struct_field_data_type(
    graph: &PlanGraph,
    current_dt: DataTypeId,
    field_sym: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<DataTypeId> {
    let Some(dt) = graph.data_type(current_dt) else {
        return Err(PlanError::UnresolvedColumn { origin });
    };
    let DataType::Struct { fields } = dt else {
        return Err(PlanError::UnresolvedColumn { origin });
    };
    let mut next_dt: Option<DataTypeId> = None;
    let mut i = 0usize;
    while i < fields.len() {
        if graph
            .symbols()
            .matches(fields[i].name, field_sym, case_sensitive)
        {
            if next_dt.is_some() {
                return Err(PlanError::AmbiguousColumn { origin });
            }
            next_dt = Some(fields[i].data_type);
        }
        i += 1;
    }
    match next_dt {
        Some(found) => Ok(found),
        None => Err(PlanError::UnresolvedColumn { origin }),
    }
}

fn validate_drop_nested_field_path(
    graph: &PlanGraph,
    mut current_dt: DataTypeId,
    nested_path: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < nested_path.len() {
        current_dt = resolve_struct_field_data_type(
            graph,
            current_dt,
            nested_path[i],
            case_sensitive,
            origin,
        )?;
        i += 1;
    }
    Ok(())
}

fn build_drop_items_from_mask(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    excluded: &[bool],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::new();
    let mut out_columns = Vec::new();
    for (i, column) in columns.iter().enumerate() {
        if column.is_hidden() || !excluded[i] {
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
