// SPDX-License-Identifier: Apache-2.0

//! Native Delta Spark commands reuse the shared procedure execution machinery.
//!
//! TODO: Consider Sail-only `CALL delta.describe_detail(...)`, `CALL delta.describe_history(...)`,
//! `CALL delta.optimize(...)`, and `CALL delta.vacuum(...)` aliases for the native SQL commands.
//! TODO: Consider `CALL delta.checkpoint(...)` and `CALL delta.compact_log(...)` for explicit
//! log maintenance, `CALL delta.upgrade_table_protocol(...)` for validated protocol upgrades,
//! and `CALL delta.add_feature_support(...)` / `CALL delta.drop_feature(...)` for feature changes.
//! TODO: Consider `CALL delta.restore(...)`, `CALL delta.convert_to_delta(...)`,
//! `CALL delta.generate(...)`, `CALL delta.clone(...)`, and `CALL delta.reorg(...)` aliases.
//! All CALL aliases above are intentionally deferred and are not registered.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{Column, Result, not_impl_err, plan_err};
use datafusion_expr::{Expr, Extension, LogicalPlan, LogicalPlanBuilder, col};
use sail_common_datafusion::lakeprocedure::{
    LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureDataType,
    LakeProcedureEffects, LakeProcedureField, LakeProcedureParameter, LakeProcedurePlan,
    LakeProcedurePlanningTarget, LakeProcedureProvider, LakeProcedureResolution,
    LakeProcedureTarget, LakeProcedureValue,
};

use crate::DeltaLakeSource;
use crate::inspection::{load_state, memory_source, record_batch};
use crate::spec::inspection::{
    DeltaCommandType, DeltaInspectionType, detail_schema, history_schema, optimize_schema,
    restore_schema, vacuum_schema,
};

mod drop_feature;
mod generate;
mod maintenance;
mod managed;
pub(crate) mod optimize;
mod reorg;
mod restore;
mod rewrite_exec;
mod vacuum;
pub(crate) use maintenance::DeltaMaintenanceNode;
pub use maintenance::{DeltaMaintenanceExec, DeltaMaintenancePredicate};
pub use optimize::DeltaOptimizePlan;
pub use rewrite_exec::DeltaOptimizeRewriteExec;

#[async_trait]
impl LakeProcedureProvider for DeltaLakeSource {
    fn get_procedure(&self, name: &str) -> LakeProcedureResolution {
        let Some(kind) = DeltaCommandType::parse(name) else {
            return LakeProcedureResolution::Unrecognized;
        };
        LakeProcedureResolution::Supported(descriptor(kind))
    }

    async fn plan_procedure(
        &self,
        session: &dyn Session,
        target: LakeProcedurePlanningTarget,
        call: &LakeProcedureCall,
    ) -> Result<LakeProcedurePlan> {
        call.validate()?;
        if matches!(
            call.invocation.procedure.name.as_str(),
            "optimize" | "reorg" | "drop_feature" | "vacuum" | "restore" | "generate"
        ) {
            if call.invocation.procedure.name == "generate" {
                generate::validate_mode(&call.invocation)?;
            }
            let LakeProcedurePlanningTarget::Table {
                info, predicates, ..
            } = target
            else {
                return plan_err!("Delta maintenance requires a table");
            };
            return Ok(LakeProcedurePlan::coordinator(LogicalPlan::Extension(
                Extension {
                    node: Arc::new(DeltaMaintenanceNode::try_new(
                        call.clone(),
                        *info,
                        predicates,
                    )?),
                },
            )));
        }
        let kind = match DeltaCommandType::parse(&call.invocation.procedure.name) {
            Some(DeltaCommandType::DescribeDetail) => DeltaInspectionType::Detail,
            Some(DeltaCommandType::DescribeHistory) => DeltaInspectionType::History,
            _ => {
                return not_impl_err!(
                    "Delta procedure '{}' is not implemented",
                    call.invocation.procedure.name
                );
            }
        };
        let limit = match call.invocation.argument("limit") {
            None | Some(LakeProcedureValue::Null) => None,
            Some(LakeProcedureValue::Int32(limit)) if *limit >= 0 => Some(*limit as usize),
            _ => return plan_err!("Delta history limit must be a non-negative integer"),
        };
        let LakeProcedurePlanningTarget::Table { info, .. } = target else {
            return plan_err!("Delta inspection procedures require a table target");
        };
        let state = load_state(session, *info, kind).await?;
        let source = memory_source(record_batch(&state, kind, limit).await?)?;
        let mut builder = LogicalPlanBuilder::scan("delta_inspection", source, None)?;
        if kind == DeltaInspectionType::History {
            builder = builder.sort(vec![col("version").sort(false, false)])?;
        }
        // The scan qualifier is internal; a procedure's result has unqualified fields.
        builder = builder.project(
            call.invocation
                .procedure
                .output
                .iter()
                .map(|field| Expr::Column(Column::from_name(&field.name)).alias(&field.name))
                .collect::<Vec<_>>(),
        )?;
        Ok(LakeProcedurePlan::distributed(builder.build()?))
    }
}

fn descriptor(kind: DeltaCommandType) -> LakeProcedure {
    let mut parameters = vec![LakeProcedureParameter::required(
        "table",
        LakeProcedureDataType::Utf8,
    )];
    let schema = match kind {
        DeltaCommandType::DescribeDetail => detail_schema(),
        DeltaCommandType::DescribeHistory => {
            parameters.push(LakeProcedureParameter::optional(
                "limit",
                LakeProcedureDataType::Int32,
            ));
            history_schema()
        }
        DeltaCommandType::Optimize => {
            parameters.extend([
                LakeProcedureParameter::optional("predicate", LakeProcedureDataType::SqlPredicate),
                LakeProcedureParameter::optional("full", LakeProcedureDataType::Boolean),
                LakeProcedureParameter::optional("zorder", LakeProcedureDataType::Utf8),
            ]);
            optimize_schema()
        }
        DeltaCommandType::DropFeature => {
            parameters.extend([
                LakeProcedureParameter::required("feature", LakeProcedureDataType::Utf8),
                LakeProcedureParameter::required(
                    "truncate_history",
                    LakeProcedureDataType::Boolean,
                ),
            ]);
            Arc::new(datafusion::arrow::datatypes::Schema::empty())
        }
        DeltaCommandType::Reorg => {
            parameters.push(LakeProcedureParameter::optional(
                "predicate",
                LakeProcedureDataType::SqlPredicate,
            ));
            optimize_schema()
        }
        DeltaCommandType::Vacuum => {
            parameters.extend([
                LakeProcedureParameter::optional("retention_hours", LakeProcedureDataType::Utf8),
                LakeProcedureParameter::optional("dry_run", LakeProcedureDataType::Boolean),
                LakeProcedureParameter::optional("mode", LakeProcedureDataType::Utf8),
            ]);
            vacuum_schema()
        }
        DeltaCommandType::Restore => {
            parameters.extend([
                LakeProcedureParameter::optional("version", LakeProcedureDataType::Int64),
                LakeProcedureParameter::optional(
                    "timestamp",
                    LakeProcedureDataType::TimestampMicros,
                ),
            ]);
            restore_schema()
        }
        DeltaCommandType::Generate => {
            parameters.push(LakeProcedureParameter::required(
                "mode",
                LakeProcedureDataType::Utf8,
            ));
            Arc::new(datafusion::arrow::datatypes::Schema::empty())
        }
    };
    let access = if matches!(
        kind,
        DeltaCommandType::Optimize
            | DeltaCommandType::Reorg
            | DeltaCommandType::DropFeature
            | DeltaCommandType::Vacuum
            | DeltaCommandType::Restore
            | DeltaCommandType::Generate
    ) {
        LakeProcedureAccess::MetadataCommit
    } else {
        LakeProcedureAccess::MetadataRead
    };
    let target = LakeProcedureTarget::TableOrPath {
        parameter: "table".to_string(),
    };
    let effects = LakeProcedureEffects::from_access_and_target(access, &target);
    LakeProcedure {
        name: kind.name().to_string(),
        parameters,
        output: schema
            .fields()
            .iter()
            .map(|field| {
                LakeProcedureField::new(
                    field.name(),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect(),
        access,
        target,
        effects,
    }
}

fn optional_string<'a>(
    invocation: &'a sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    name: &str,
) -> Result<Option<&'a str>> {
    match invocation.argument(name) {
        None | Some(LakeProcedureValue::Null) => Ok(None),
        Some(LakeProcedureValue::Utf8(value)) => Ok(Some(value)),
        _ => plan_err!("Delta procedure argument '{name}' must be a string"),
    }
}
fn optional_bool(
    invocation: &sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    name: &str,
) -> Result<Option<bool>> {
    match invocation.argument(name) {
        None | Some(LakeProcedureValue::Null) => Ok(None),
        Some(LakeProcedureValue::Boolean(value)) => Ok(Some(*value)),
        _ => plan_err!("Delta procedure argument '{name}' must be a boolean"),
    }
}

fn optional_i64(
    invocation: &sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i64>> {
    match invocation.argument(name) {
        None | Some(LakeProcedureValue::Null) => Ok(None),
        Some(LakeProcedureValue::Int64(value)) => Ok(Some(*value)),
        _ => plan_err!("Delta procedure argument '{name}' must be an integer"),
    }
}

fn optional_timestamp_micros(
    invocation: &sail_common_datafusion::lakeprocedure::LakeProcedureInvocation,
    name: &str,
) -> Result<Option<i64>> {
    match invocation.argument(name) {
        None | Some(LakeProcedureValue::Null) => Ok(None),
        Some(LakeProcedureValue::TimestampMicros(value)) => Ok(Some(*value)),
        _ => plan_err!("Delta procedure argument '{name}' must be a timestamp"),
    }
}
