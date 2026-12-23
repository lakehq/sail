// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::{Distinct, DistinctOn, Expr, LogicalPlan, lit};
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
            if dataframe && !schema.fields().is_empty() {
                let columns = schema
                    .columns()
                    .into_iter()
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                // DataFrame.distinct() deduplicates on its visible output even
                // when a later projection requests a file metadata column.
                let keys: Vec<Expr> = schema
                    .columns()
                    .into_iter()
                    .filter(|col| {
                        !state
                            .get_field_info(col.name())
                            .is_ok_and(|info| info.is_metadata())
                    })
                    .map(Expr::Column)
                    .collect();
                let keys = if keys.is_empty() {
                    vec![lit(0_i32)]
                } else {
                    keys
                };
                Ok(LogicalPlan::Distinct(Distinct::On(DistinctOn::try_new(
                    keys,
                    columns,
                    None,
                    Arc::new(input),
                )?)))
            } else {
                state.has_metadata_distinct |= schema.fields().iter().any(|field| {
                    state
                        .get_field_info(field.name())
                        .is_ok_and(|info| info.is_metadata())
                });
                Ok(LogicalPlan::Distinct(Distinct::All(Arc::new(input))))
            }
        } else {
            Err(PlanError::invalid(
                "must either specify deduplicate column names or use all columns as keys",
            ))
        }
    }

    /// A metadata hint can bind instead to an alias or another input. SQL
    /// DISTINCT includes a hidden field only when an expression above the
    /// DISTINCT actually refers to it. Track the resolved field IDs, ignoring
    /// the speculative passthrough columns added by projections.
    pub(super) fn resolve_distinct_metadata(
        &self,
        plan: LogicalPlan,
        state: &PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let metadata = |name: &str| {
            state
                .get_field_info(name)
                .is_ok_and(|info| info.is_metadata())
        };
        let mut used = HashSet::new();
        let plan = plan.transform_down(|plan| {
            if let LogicalPlan::Distinct(Distinct::All(input)) = &plan {
                let keys = input
                    .schema()
                    .columns()
                    .into_iter()
                    .filter(|col| !metadata(col.name()) || used.contains(col.name()))
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                if keys.len() < input.schema().fields().len() {
                    let keys = if keys.is_empty() {
                        vec![lit(0_i32)]
                    } else {
                        keys
                    };
                    let columns = input
                        .schema()
                        .columns()
                        .into_iter()
                        .map(Expr::Column)
                        .collect();
                    let distinct = DistinctOn::try_new(keys, columns, None, Arc::clone(input))?;
                    return Ok(Transformed::yes(LogicalPlan::Distinct(Distinct::On(
                        distinct,
                    ))));
                }
            }
            used.extend(Self::bound_metadata_fields(&plan, state)?);
            Ok(Transformed::no(plan))
        })?;
        Ok(plan.data)
    }
}
