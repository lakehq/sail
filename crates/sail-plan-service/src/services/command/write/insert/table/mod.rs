// SPDX-License-Identifier: Apache-2.0

mod existing_save;
mod format_path;
mod name_aligned;
mod positional;
mod sql_insert;

use std::sync::Arc;

use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::Result as DataFusionResult;

use crate::config::ServicePlanConfig;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::insert::sink::{PreparedTableDataWrite, TableDataSemantics};
use crate::services::command::write::insert::table::existing_save::execute_existing_table_save;
use crate::services::command::write::insert::table::name_aligned::execute_name_aligned_table_write;
use crate::services::command::write::insert::table::positional::execute_positional_insert_table;
use crate::services::command::write::insert::table::sql_insert::execute_sql_insert_table;

/// Executes a data write targeting an existing catalog table, temporary view source, or
/// format-qualified path using pre-analyzed write metadata and zero runtime re-parsing.
pub(crate) async fn execute_table_data_write(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    match plan.semantics {
        TableDataSemantics::SqlInsert => {
            execute_sql_insert_table(context, config, task_ctx, state, input, plan, pre_analyzed)
                .await
        }
        TableDataSemantics::PositionalInsert => {
            execute_positional_insert_table(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                pre_analyzed,
            )
            .await
        }
        TableDataSemantics::NameAlignedWrite => {
            execute_name_aligned_table_write(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                pre_analyzed,
            )
            .await
        }
        TableDataSemantics::ExistingTableSave { ref save_mode } => {
            let save_mode = save_mode.clone();
            execute_existing_table_save(
                context,
                config,
                task_ctx,
                state,
                input,
                plan,
                save_mode,
                pre_analyzed,
            )
            .await
        }
    }
}
