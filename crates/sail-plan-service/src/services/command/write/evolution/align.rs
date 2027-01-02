// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::Field;
use arrow_schema::Schema;
use datafusion_common::DFSchema;
use datafusion_expr::{Expr, ExprSchemable};
use sail_common_datafusion::datasource::{
    MergeMatchedAction, MergeMatchedClause, MergeNotMatchedBySourceAction,
    MergeNotMatchedBySourceClause, MergeNotMatchedByTargetAction, MergeNotMatchedByTargetClause,
};
use sail_logical_plan::row_level::{StructFieldAlignment, align_row_level_value};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::services::command::write::assignment::validate_store_assignment_type_with_evolution;
use crate::services::command::write::evolution::validate::{
    MergeAssignmentKind, MergeEvolutionAssignment,
};
use crate::services::command::write::merge::clause::are_merge_names_equal;

pub(crate) struct MergeExplicitAlignmentContext<'a> {
    pub merge_schema: &'a DFSchema,
    pub target_schema: &'a DFSchema,
    pub source_schema: &'a DFSchema,
    pub original_target_arrow: &'a Schema,
    pub evolved: Option<&'a [Field]>,
    pub allow_delta_new_explicit_columns: bool,
    pub config: &'a ServicePlanConfig,
    pub tz_label: &'a str,
}

pub(crate) fn validate_and_align_explicit_merge_assignment_types(
    matched_clauses: &mut [MergeMatchedClause],
    not_matched_by_source_clauses: &mut [MergeNotMatchedBySourceClause],
    not_matched_by_target_clauses: &mut [MergeNotMatchedByTargetClause],
    ctx: &MergeExplicitAlignmentContext<'_>,
) -> PlanServiceResult<()> {
    let align_assignment =
        |column: &str, value: &mut Expr, value_schema: &DFSchema| -> PlanServiceResult<()> {
            let field = match ctx.evolved {
                Some(fields) => fields
                    .iter()
                    .find(|f| are_merge_names_equal(f.name(), column, ctx.config.case_sensitive)),
                None => ctx
                    .original_target_arrow
                    .fields()
                    .iter()
                    .find(|f| are_merge_names_equal(f.name(), column, ctx.config.case_sensitive))
                    .map(Arc::as_ref),
            };
            let Some(field) = field else {
                if ctx.allow_delta_new_explicit_columns {
                    return Ok(());
                }
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot resolve MERGE target column `{column}`"
                )));
            };
            let write_type = value.get_type(value_schema)?;
            validate_store_assignment_type_with_evolution(
                &write_type,
                field.data_type(),
                column,
                ctx.config,
                ctx.evolved.map(|_| MergeEvolutionAssignment {
                    kind: MergeAssignmentKind::Explicit,
                    allow_missing_fields: ctx.config.merge_nested_type_coercion,
                }),
            )?;
            *value = align_row_level_value(
                value.clone(),
                &write_type,
                field.data_type(),
                ctx.config.case_sensitive,
                if ctx.evolved.is_some() {
                    StructFieldAlignment::Evolve
                } else {
                    StructFieldAlignment::Exact
                },
                ctx.tz_label,
            )?;
            Ok(())
        };

    for clause in matched_clauses {
        if let MergeMatchedAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, ctx.merge_schema)?;
            }
        }
    }
    for clause in not_matched_by_source_clauses {
        if let MergeNotMatchedBySourceAction::UpdateSet(assignments) = &mut clause.action {
            for assignment in assignments {
                align_assignment(&assignment.column, &mut assignment.value, ctx.target_schema)?;
            }
        }
    }
    for clause in not_matched_by_target_clauses {
        if let MergeNotMatchedByTargetAction::InsertColumns { columns, values } = &mut clause.action
        {
            for (column, value) in columns.iter().zip(values.iter_mut()) {
                align_assignment(column, value, ctx.source_schema)?;
            }
        }
    }
    Ok(())
}
