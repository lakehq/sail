// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_common::{Result, exec_err, internal_err};
use sail_common_datafusion::extension::{EagerShuffleRead, task_context_with_extension};
use sail_common_datafusion::lakeprocedure::{LakeProcedureAccess, LakeProcedureCall};
use sail_physical_plan::lake_procedure::prepare_lake_procedure_execution;

use crate::datasource::predicate::Predicate;
use crate::procedure::table::ProcedureTable;
use crate::procedure::{RewriteDataFilesPlan, TableStatsPlan, execute_iceberg_procedure};

/// Provider-owned leaf implementation of Iceberg procedures.
///
/// Metadata reads carry a planned table to workers. Metadata commits omit it and reacquire the
/// table in the coordinator immediately before execution.
#[derive(Debug, Clone)]
pub struct IcebergProcedureExec {
    call: LakeProcedureCall,
    planned_table: Option<ProcedureTable>,
    input: Option<Arc<dyn ExecutionPlan>>,
    rewrite_data_files: Option<RewriteDataFilesPlan>,
    table_stats: Option<TableStatsPlan>,
    predicate: Option<Predicate>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl IcebergProcedureExec {
    pub(crate) fn try_new(
        call: LakeProcedureCall,
        planned_table: Option<ProcedureTable>,
    ) -> Result<Self> {
        Self::try_new_with_predicate(call, planned_table, None)
    }

    pub(crate) fn try_new_with_predicate(
        call: LakeProcedureCall,
        planned_table: Option<ProcedureTable>,
        predicate: Option<Predicate>,
    ) -> Result<Self> {
        call.validate()?;
        let schema = call.invocation.procedure.schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let procedure = Self {
            call,
            planned_table,
            input: None,
            rewrite_data_files: None,
            table_stats: None,
            predicate,
            schema,
            properties,
        };
        procedure.validate()?;
        Ok(procedure)
    }

    pub(crate) fn try_new_with_input(
        call: LakeProcedureCall,
        input: Arc<dyn ExecutionPlan>,
        rewrite_data_files: Option<RewriteDataFilesPlan>,
        table_stats: Option<TableStatsPlan>,
    ) -> Result<Self> {
        call.validate()?;
        let schema = call.invocation.procedure.schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        let procedure = Self {
            call,
            planned_table: None,
            input: Some(input),
            rewrite_data_files,
            table_stats,
            predicate: None,
            schema,
            properties,
        };
        procedure.validate()?;
        Ok(procedure)
    }

    pub fn try_new_from_serialized_table(
        call: LakeProcedureCall,
        planned_table: &str,
    ) -> Result<Self> {
        let planned_table = if planned_table.is_empty() {
            None
        } else {
            Some(serde_json::from_str(planned_table).map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "failed to decode Iceberg procedure table: {error}"
                ))
            })?)
        };
        Self::try_new(call, planned_table)
    }

    pub fn try_new_from_serialized(
        call: LakeProcedureCall,
        planned_table: &str,
        rewrite_data_files: &str,
        table_stats: &str,
        predicate: &str,
        input: Option<Arc<dyn ExecutionPlan>>,
    ) -> Result<Self> {
        let predicate = if predicate.is_empty() {
            None
        } else {
            Some(serde_json::from_str(predicate).map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "failed to decode Iceberg procedure predicate: {error}"
                ))
            })?)
        };
        let Some(input) = input else {
            if !rewrite_data_files.is_empty() {
                return internal_err!("rewrite_data_files is missing its physical input");
            }
            if !table_stats.is_empty() {
                return internal_err!("compute_table_stats is missing its physical input");
            }
            let planned_table = if planned_table.is_empty() {
                None
            } else {
                Some(serde_json::from_str(planned_table).map_err(|error| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "failed to decode Iceberg procedure table: {error}"
                    ))
                })?)
            };
            return Self::try_new_with_predicate(call, planned_table, predicate);
        };
        if !planned_table.is_empty() {
            return internal_err!("Iceberg procedure input cannot carry a planned table");
        }
        if predicate.is_some() {
            return internal_err!("Iceberg procedure input cannot carry a serialized predicate");
        }
        let rewrite_data_files = if rewrite_data_files.is_empty() {
            None
        } else {
            Some(serde_json::from_str(rewrite_data_files).map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "failed to decode Iceberg rewrite_data_files plan: {error}"
                ))
            })?)
        };
        let table_stats = if table_stats.is_empty() {
            None
        } else {
            Some(serde_json::from_str(table_stats).map_err(|error| {
                datafusion_common::DataFusionError::Plan(format!(
                    "failed to decode Iceberg compute_table_stats plan: {error}"
                ))
            })?)
        };
        Self::try_new_with_input(call, input, rewrite_data_files, table_stats)
    }

    pub fn serialized_table(&self) -> Result<String> {
        self.planned_table
            .as_ref()
            .map(|table| {
                serde_json::to_string(table).map_err(|error| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "failed to encode Iceberg procedure table: {error}"
                    ))
                })
            })
            .unwrap_or_else(|| Ok(String::new()))
    }

    pub fn serialized_rewrite_data_files(&self) -> Result<String> {
        self.rewrite_data_files
            .as_ref()
            .map(|plan| {
                serde_json::to_string(plan).map_err(|error| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "failed to encode Iceberg rewrite_data_files plan: {error}"
                    ))
                })
            })
            .unwrap_or_else(|| Ok(String::new()))
    }

    pub fn serialized_table_stats(&self) -> Result<String> {
        self.table_stats
            .as_ref()
            .map(|plan| {
                serde_json::to_string(plan).map_err(|error| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "failed to encode Iceberg compute_table_stats plan: {error}"
                    ))
                })
            })
            .unwrap_or_else(|| Ok(String::new()))
    }

    pub fn serialized_predicate(&self) -> Result<String> {
        self.predicate
            .as_ref()
            .map(|predicate| {
                serde_json::to_string(predicate).map_err(|error| {
                    datafusion_common::DataFusionError::Plan(format!(
                        "failed to encode Iceberg procedure predicate: {error}"
                    ))
                })
            })
            .unwrap_or_else(|| Ok(String::new()))
    }

    pub fn input(&self) -> Option<&Arc<dyn ExecutionPlan>> {
        self.input.as_ref()
    }

    pub fn call(&self) -> &LakeProcedureCall {
        &self.call
    }

    pub fn validate(&self) -> Result<()> {
        self.call.validate()?;
        if self.schema.as_ref() != self.call.invocation.procedure.schema().as_ref() {
            return internal_err!("Iceberg procedure schema does not match its descriptor");
        }
        match (
            self.call.invocation.procedure.access,
            &self.planned_table,
            &self.input,
            &self.rewrite_data_files,
            &self.table_stats,
        ) {
            (LakeProcedureAccess::MetadataRead, Some(table), None, None, None) => {
                table.validate_for_call(&self.call)?;
            }
            (LakeProcedureAccess::MetadataRead, _, _, _, _) => {
                return internal_err!(
                    "distributed Iceberg metadata procedure is missing its planned table"
                );
            }
            (LakeProcedureAccess::MetadataCommit, None, input, None, None) => {
                let needs_input = self
                    .call
                    .invocation
                    .procedure
                    .name
                    .eq_ignore_ascii_case("remove_orphan_files")
                    && matches!(
                        self.call.invocation.argument("file_list_view"),
                        Some(sail_common_datafusion::lakeprocedure::LakeProcedureValue::Utf8(_))
                    );
                if input.is_some() != needs_input {
                    return internal_err!("Iceberg procedure input does not match file_list_view");
                }
            }
            (LakeProcedureAccess::MetadataCommit, None, Some(_), Some(_), None)
                if self
                    .call
                    .invocation
                    .procedure
                    .name
                    .eq_ignore_ascii_case("rewrite_data_files") => {}
            (LakeProcedureAccess::MetadataCommit, None, Some(_), None, Some(_))
                if self
                    .call
                    .invocation
                    .procedure
                    .name
                    .eq_ignore_ascii_case("compute_table_stats") => {}
            (LakeProcedureAccess::MetadataCommit, Some(_), _, _, _) => {
                return internal_err!(
                    "Iceberg metadata commit must reacquire its table at execution time"
                );
            }
            (LakeProcedureAccess::MetadataCommit, None, _, _, _) => {
                return internal_err!(
                    "Iceberg procedure input does not match its commit operation"
                );
            }
        }
        Ok(())
    }
}

pub fn validate_iceberg_procedure_call_identity(
    implementation: &Arc<dyn ExecutionPlan>,
    expected: &LakeProcedureCall,
) -> Result<()> {
    if let Some(procedure) = implementation.downcast_ref::<IcebergProcedureExec>()
        && procedure.call() != expected
    {
        return internal_err!(
            "Iceberg procedure implementation call does not match its engine boundary"
        );
    }
    for child in implementation.children() {
        validate_iceberg_procedure_call_identity(child, expected)?;
    }
    Ok(())
}

impl DisplayAs for IcebergProcedureExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "IcebergProcedureExec: procedure={}, invocation_id={}",
            self.call.invocation.procedure.name, self.call.invocation_id.0
        )
    }
}

impl ExecutionPlan for IcebergProcedureExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.input.iter().collect()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (&self.input, children.as_slice()) {
            (None, []) => Ok(self),
            (Some(_), [input]) => Ok(Arc::new(Self::try_new_with_input(
                self.call.clone(),
                Arc::clone(input),
                self.rewrite_data_files.clone(),
                self.table_stats.clone(),
            )?)),
            _ => internal_err!("{} child count does not match its operation", self.name()),
        }
    }

    fn required_input_distribution(&self) -> Vec<datafusion::physical_expr::Distribution> {
        self.input
            .as_ref()
            .map(|_| vec![datafusion::physical_expr::Distribution::SinglePartition])
            .unwrap_or_default()
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.validate()?;
        if partition != 0 {
            return exec_err!(
                "{} expects only partition 0 but got {}",
                self.name(),
                partition
            );
        }
        let call = self.call.clone();
        let planned_table = self.planned_table.clone();
        let input = self.input.clone();
        let rewrite_data_files = self.rewrite_data_files.clone();
        let table_stats = self.table_stats.clone();
        let predicate = self.predicate.clone();
        let schema = self.schema.clone();
        let execution_schema = schema.clone();
        let stream = futures::stream::once(async move {
            let table = match planned_table {
                Some(table) => table,
                None => {
                    let target = prepare_lake_procedure_execution(context.as_ref(), &call).await?;
                    if matches!(target, sail_common_datafusion::lakeprocedure::LakeProcedureExecutionTarget::Catalog { .. }) {
                        return crate::procedure::execute_catalog_procedure(&context, &call).await;
                    }
                    ProcedureTable::from_execution_target(target).await?
                }
            };
            table.validate_for_call(&call)?;
            if let Some(rewrite_data_files) = rewrite_data_files {
                let input = input.ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "rewrite_data_files is missing its writer input".to_string(),
                    )
                })?;
                return rewrite_data_files
                    .execute(context, table, input, execution_schema)
                    .await;
            }
            let input = input
                .map(|input| {
                    // A single sketch can be tens of KiB. Merge worker batches as they arrive.
                    let input_context = if table_stats.is_some() {
                        task_context_with_extension(&context, Arc::new(EagerShuffleRead))
                    } else {
                        Arc::clone(&context)
                    };
                    input.execute(0, input_context)
                })
                .transpose()?;
            let batch = execute_iceberg_procedure(
                context.as_ref(),
                table,
                call.invocation,
                predicate,
                input,
                table_stats,
            )
            .await?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
