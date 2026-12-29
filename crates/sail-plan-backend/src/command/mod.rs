// SPDX-License-Identifier: Apache-2.0

pub mod display;

use std::sync::Arc;

use datafusion::arrow::array::{BooleanArray, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use sail_plan_core::graph::{Command, CommandId, CommandKind, CommandResultProduction, Deferred};

use crate::error::{PlanBackendError, PlanBackendResult};
use crate::registry::ExecutionLease;

/// Builds a non-mutating result producer matching `command.result` and `output_schema` when a
/// command is a `Noop` or resolved to a skipped outcome.
pub(crate) fn build_skipped_or_noop_plan(
    command: &Command,
    output_schema: Arc<arrow_schema::Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let contract = match command.result {
        Deferred::Ready(contract) => contract,
        Deferred::Pending(()) => {
            return Err(PlanBackendError::Admission(
                "command result contract is pending".to_string(),
            ));
        }
    };
    let production = if command.skipped {
        contract.skipped_production
    } else {
        contract.production
    };
    match production {
        CommandResultProduction::Empty => Ok(Arc::new(EmptyExec::new(output_schema))),
        CommandResultProduction::ConstantBool(value) => {
            if output_schema.fields().len() != 1
                || output_schema.field(0).data_type() != &arrow_schema::DataType::Boolean
            {
                return Err(PlanBackendError::Admission(
                    "ConstantBool command result requires a single Boolean output field"
                        .to_string(),
                ));
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&output_schema),
                vec![Arc::new(BooleanArray::from(vec![value]))],
            )?;
            Ok(MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                output_schema,
                None,
            )?)
        }
        CommandResultProduction::AffectedRows
            if output_schema.fields().len() == 1
                && output_schema.field(0).data_type() == &arrow_schema::DataType::Int64 =>
        {
            let batch = RecordBatch::try_new(
                Arc::clone(&output_schema),
                vec![Arc::new(Int64Array::from(vec![0i64]))],
            )?;
            Ok(MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                output_schema,
                None,
            )?)
        }
        _ => Ok(Arc::new(EmptyExec::new(output_schema))),
    }
}

/// Builds an executable `ExecutionPlan` for any command node from its planned ordered
/// `child_plans`, `output_schema`, and pinned execution `lease`.
pub(crate) async fn build_command_execution_plan(
    command_id: CommandId,
    command: &Command,
    child_plans: Vec<Arc<dyn ExecutionPlan>>,
    output_schema: Arc<arrow_schema::Schema>,
    lease: &ExecutionLease,
    state: &SessionState,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if command.skipped || matches!(command.kind, CommandKind::Noop) {
        return build_skipped_or_noop_plan(command, output_schema);
    }
    match &command.kind {
        CommandKind::Display(display_cmd) => {
            display::build_display_execution_plan(display_cmd, child_plans)
        }
        CommandKind::Explain(_) => Err(PlanBackendError::Unsupported(
            "Explain command should be handled by sail-plan-service".to_string(),
        )),
        CommandKind::Noop => build_skipped_or_noop_plan(command, output_schema),
        CommandKind::Catalog(_)
        | CommandKind::Write(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Procedure(_)
        | CommandKind::Streaming(_) => {
            let site = command.site().ok_or_else(|| {
                PlanBackendError::Admission(format!("missing site for command {}", command_id.0))
            })?;
            let builder = lease.site_builder(site.0).ok_or_else(|| {
                PlanBackendError::MissingBinding(format!(
                    "missing pinned builder for command site {}",
                    site.0
                ))
            })?;
            builder.build(child_plans, state).await
        }
    }
}
