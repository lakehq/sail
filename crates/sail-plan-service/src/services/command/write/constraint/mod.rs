// SPDX-License-Identifier: Apache-2.0

mod check;
mod dynamic;
mod raise_error;

pub(crate) use crate::services::command::write::constraint::check::{
    DeltaConstraintEnforcementContext, are_delta_constraint_names_equal,
    enforce_delta_write_constraints, validate_analyzed_delta_check_expression,
    validate_check_expression, validate_resolved_delta_check_expression,
};
pub(crate) use crate::services::command::write::constraint::dynamic::{
    build_analyzed_dynamic_table_exprs, build_analyzed_dynamic_table_exprs_with_input,
    build_check_constraint_dynamic_expressions, collect_column_status_default_expressions,
    collect_table_dynamic_expressions, collect_table_dynamic_expressions_with_options,
};
pub(crate) use crate::services::command::write::constraint::raise_error::build_raise_error_expr;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use datafusion::prelude::SessionContext;
    use sail_plan_backend::registry::FunctionKernels;
    use sail_plan_core::graph::{
        ColumnReference, Expression, ExpressionKind, Origin, PlanContext, PlanGraph,
        UnresolvedColumn,
    };
    use sail_plan_function::registry::FunctionPrimitiveRegistry;

    use crate::config::ServicePlanConfig;
    use crate::operation::PlanningOperation;
    use crate::services::command::write::{
        MergeExpressionBatchRequest, MergeScopeKind, analyze_scoped_merge_expr_batch,
    };

    #[tokio::test]
    async fn batched_merge_disambiguation_preserves_source_scope_in_single_schedule()
    -> Result<(), Box<dyn std::error::Error>> {
        let context = SessionContext::new();
        let config = ServicePlanConfig::default();
        let kernels: Arc<dyn FunctionKernels> =
            Arc::new(FunctionPrimitiveRegistry::with_builtins());
        let mut parent_op = PlanningOperation::new(&context, &config, kernels);

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
        ]));
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("v", DataType::Int32, true),
            Field::new("src_only", DataType::Int32, true),
        ]));

        // 1. Spark Connect MERGE (`source_plan_id = Some(42)`) batch mixing TargetAndSource
        //    and Source items that share the exact same unqualified column node `v` (present
        //    in both target and source). Disambiguating TargetAndSource must clone before
        //    mutating so the Source item resolves cleanly in `MergeScopeKind::Source`.
        {
            let mut g = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
            let v_sym = g.intern_symbol("v").map_err(|e| format!("{e:?}"))?;
            let shared_v = g
                .add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: v_sym,
                        plan_id: None,
                        is_metadata_column: false,
                        resolved_index: None,
                    })),
                    Origin::none(),
                ))
                .map_err(|e| format!("{e:?}"))?;
            let src_only_sym = g.intern_symbol("src_only").map_err(|e| format!("{e:?}"))?;
            let src_only_col = g
                .add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: src_only_sym,
                        plan_id: None,
                        is_metadata_column: false,
                        resolved_index: None,
                    })),
                    Origin::none(),
                ))
                .map_err(|e| format!("{e:?}"))?;
            let frag = g
                .extract_expression_fragment(&[shared_v, shared_v, src_only_col], None, Vec::new())
                .map_err(|e| format!("{e:?}"))?;

            let source_aliases = vec![
                ("id".to_string(), "__src_id".to_string()),
                ("v".to_string(), "__src_v".to_string()),
                ("src_only".to_string(), "__src_src_only".to_string()),
            ];
            let resolved = analyze_scoped_merge_expr_batch(
                &mut parent_op,
                MergeExpressionBatchRequest {
                    fragment: &frag,
                    scopes: &[
                        MergeScopeKind::TargetAndSource,
                        MergeScopeKind::Source,
                        MergeScopeKind::Source,
                    ],
                    required_flags: None,
                    target_schema: &target_schema,
                    source_schema: &source_schema,
                    source_column_aliases: &source_aliases,
                    target_alias: Some("t"),
                    source_alias: Some("s"),
                    source_plan_id: Some(42),
                },
            )
            .await?;
            assert_eq!(resolved.len(), 3);
            assert_eq!(
                resolved[0]
                    .as_ref()
                    .ok_or("expected resolved[0]")?
                    .to_string(),
                "v",
                "TargetAndSource unqualified v should resolve to target column v"
            );
            assert_eq!(
                resolved[1]
                    .as_ref()
                    .ok_or("expected resolved[1]")?
                    .to_string(),
                "__src_v",
                "Source-scoped v must resolve to source column and not be mutated to target"
            );
            assert_eq!(
                resolved[2]
                    .as_ref()
                    .ok_or("expected resolved[2]")?
                    .to_string(),
                "__src_src_only"
            );
        }

        // 2. Scaling from 2 to 10 assignments resolves all expressions cleanly in a single
        //    batched call with exact output arity.
        for width in [2usize, 10usize] {
            let mut src_fields = vec![Field::new("id", DataType::Int32, false)];
            let mut g = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
            let mut roots = Vec::with_capacity(width);
            let mut scopes = Vec::with_capacity(width);
            for i in 0..width {
                let col_name = format!("c_{i}");
                src_fields.push(Field::new(&col_name, DataType::Int32, true));
                let sym = g.intern_symbol(&col_name).map_err(|e| format!("{e:?}"))?;
                let col_expr = g
                    .add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier: Vec::new(),
                            name: sym,
                            plan_id: None,
                            is_metadata_column: false,
                            resolved_index: None,
                        })),
                        Origin::none(),
                    ))
                    .map_err(|e| format!("{e:?}"))?;
                roots.push(col_expr);
                scopes.push(if i % 2 == 0 {
                    MergeScopeKind::TargetAndSource
                } else {
                    MergeScopeKind::Source
                });
            }
            let wide_source = Arc::new(Schema::new(src_fields));
            let wide_aliases: Vec<(String, String)> = wide_source
                .fields()
                .iter()
                .map(|f| (f.name().clone(), format!("__src_{}", f.name())))
                .collect();
            let frag = g
                .extract_expression_fragment(&roots, None, Vec::new())
                .map_err(|e| format!("{e:?}"))?;
            let resolved = analyze_scoped_merge_expr_batch(
                &mut parent_op,
                MergeExpressionBatchRequest {
                    fragment: &frag,
                    scopes: &scopes,
                    required_flags: None,
                    target_schema: &target_schema,
                    source_schema: &wide_source,
                    source_column_aliases: &wide_aliases,
                    target_alias: Some("t"),
                    source_alias: Some("s"),
                    source_plan_id: None,
                },
            )
            .await?;
            assert_eq!(resolved.len(), width);
        }

        Ok(())
    }
}
