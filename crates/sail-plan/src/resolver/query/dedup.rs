// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_expr::{Distinct, DistinctOn, Expr, LogicalPlan};
use sail_common::spec;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_deduplicate(
        &self,
        deduplicate: spec::Deduplicate,
        dataframe: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Deduplicate {
            input,
            column_names,
            all_columns_as_keys,
            within_watermark,
        } = deduplicate;
        let input = self
            .resolve_query_plan_with_hidden_fields(*input, state)
            .await?;
        let schema = input.schema();
        if within_watermark {
            return Err(PlanError::todo("deduplicate within watermark"));
        }
        if !column_names.is_empty() && !all_columns_as_keys {
            let on_expr: Vec<Expr> = self
                .resolve_columns(schema, &column_names, state)?
                .into_iter()
                .map(Expr::Column)
                .collect();
            let select_expr: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
            Ok(LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(
                on_expr,
                select_expr,
                None,
                Arc::new(input),
            )?)))
        } else if column_names.is_empty() && all_columns_as_keys {
            // The hidden metadata fields (e.g. `_metadata`) do not identify duplicates,
            // but Spark keeps them for any deduplication, including `SELECT DISTINCT`.
            let metadata_columns = Self::metadata_field_columns(schema, state);
            if (dataframe || !metadata_columns.is_empty()) && !schema.fields().is_empty() {
                let columns = schema
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                let keys = columns
                    .iter()
                    .filter(|column| !metadata_columns.contains(column))
                    .cloned()
                    .collect::<Vec<_>>();
                if keys.is_empty() {
                    return Ok(LogicalPlan::Distinct(Distinct::All(Arc::new(input))));
                }
                let plan = LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(
                    keys,
                    columns,
                    None,
                    Arc::new(input),
                )?));
                if !dataframe {
                    // SQL `SELECT DISTINCT` is a `Distinct::All` in Spark, so a sort above it
                    // must not recover columns outside the select list through it, which the
                    // missing-input resolution would otherwise do for `Distinct::On`.
                    state.register_missing_input_boundary(&plan);
                }
                Ok(plan)
            } else {
                Ok(LogicalPlan::Distinct(Distinct::All(Arc::new(input))))
            }
        } else {
            Err(PlanError::invalid(
                "must either specify deduplicate column names or use all columns as keys",
            ))
        }
    }
}
