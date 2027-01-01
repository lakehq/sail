// SPDX-License-Identifier: Apache-2.0

mod align;
mod cast;
mod types;
mod validate;

use std::sync::Arc;

use arrow_schema::{FieldRef, Schema};
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::Result;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{CatalogPartitionField, TableColumnStatus};
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSource;

use crate::config::ServicePlanConfig;
use crate::services::command::write::replace::align::{
    align_replace_matching_columns, extend_replace_matching_schema,
};
use crate::services::command::write::replace::types::replace_matching_nested_type;
pub(crate) use crate::services::command::write::replace::types::same_delta_column_type;
use crate::services::command::write::replace::validate::validate_replace_matching;

pub(crate) struct ReplaceMatchingContext<'a> {
    pub session_ctx: &'a SessionContext,
    pub state: &'a SessionState,
    pub config: &'a ServicePlanConfig,
    pub format: &'a str,
    pub target_columns: &'a [TableColumnStatus],
    pub table_properties: &'a [(String, String)],
    pub partition_by: &'a [CatalogPartitionField],
    pub columns: &'a [String],
    pub by_name: bool,
    pub sql_insert: bool,
    pub merge_schema: bool,
}

pub(crate) fn prepare_replace_matching_input(
    ctx: &ReplaceMatchingContext<'_>,
    input: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Vec<TableColumnStatus>)> {
    validate_replace_matching(ctx, input.schema().as_ref())?;
    let aligned = align_replace_matching_columns(ctx, input)?;
    let type_widening = ctx
        .session_ctx
        .extension::<DataSourceRegistry>()?
        .get_lake_source(ctx.format)
        .ok()
        .is_some_and(|src| src.type_widening_enabled(ctx.table_properties));
    let extended = if ctx.merge_schema || type_widening {
        extend_replace_matching_schema(ctx, aligned.schema().as_ref())?
    } else {
        ctx.target_columns.to_vec()
    };
    Ok((aligned, extended))
}

pub(crate) fn capture_replace_using_source_keys_aligned(
    columns: &[String],
    original_schema: &Schema,
    resolved_schema: &Schema,
    case_sensitive: bool,
) -> Result<Vec<FieldRef>> {
    let matches =
        |a: &str, b: &str| a == b || (!case_sensitive && spark_case_insensitive_name_eq(a, b));
    let mut source_keys = Vec::new();
    for field in original_schema.fields() {
        if !field.data_type().is_nested() || !columns.iter().any(|key| matches(field.name(), key)) {
            continue;
        }
        if let Some(target) = resolved_schema
            .fields()
            .iter()
            .find(|f| matches(field.name(), f.name()))
        {
            let key_type = replace_matching_nested_type(
                target.as_ref(),
                field.as_ref(),
                true,
                true,
                true,
                false,
                None,
            )?;
            source_keys.push(Arc::new(field.as_ref().clone().with_data_type(key_type)));
        }
    }
    Ok(source_keys)
}

pub(in crate::services::command::write::replace) fn delta_write_widening(
    session_context: &SessionContext,
    format: &str,
    properties: &[(String, String)],
    merge_schema: bool,
) -> Result<Option<Arc<dyn LakeSource>>> {
    if !merge_schema {
        return Ok(None);
    }
    let lake_source = session_context
        .extension::<DataSourceRegistry>()?
        .get_lake_source(format)
        .ok();
    Ok(lake_source.filter(|src| src.type_widening_enabled(properties)))
}
