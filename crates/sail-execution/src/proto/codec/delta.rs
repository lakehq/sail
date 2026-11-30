// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_delta_lake::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
    DeltaCommitContext, DeltaCommitExec, DeltaDiscoveryExec, DeltaLogReplayExec,
    DeltaLogReplayMode, DeltaMaintenanceExec, DeltaMetadataStatsExec, DeltaOptimizeRewriteExec,
    DeltaRemoveActionsExec, DeltaScanByAddsExec, DeltaSnapshotContext, DeltaWriteContext,
    DeltaWriterExec,
};
use sail_delta_lake::schema::PhysicalPartitionColumn;
use sail_delta_lake::spec::{Action, ColumnMappingMode, DeltaOperation, StructType};
use url::Url;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_expr, decode_plan,
    encode_expr, encode_plan, try_decode_projection, try_decode_schema, try_encode_projection,
    try_encode_schema,
};
use super::lakehouse::{
    encode_command_output, try_decode_command_output, try_decode_json, try_decode_lakehouse_table,
    try_decode_physical_sink_mode, try_encode_json, try_encode_lakehouse_table,
    try_encode_physical_sink_mode,
};
use super::plan_properties::{
    try_decode_physical_projection_exprs, try_encode_physical_projection_exprs,
};
use super::values::{try_decode_statistics, try_encode_statistics};
use crate::plan::r#gen as wire;

impl PlanPayload for DeltaWriterExec {
    super::extension::plan_variant!(DeltaWriterExec, DeltaWriter);
    type Payload = Box<wire::DeltaWriterExecNode>;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let sink_mode = try_encode_physical_sink_mode(self.sink_mode())?;
        Ok(Box::new(wire::DeltaWriterExecNode {
            input,
            table_url: self.table_url().to_string(),
            options: serde_json::to_string(self.options())
                .map_err(|e| plan_datafusion_err!("{e}"))?,
            sink_schema: try_encode_schema(self.sink_schema())?,
            partition_columns: self.partition_columns().to_vec(),
            table_exists: self.table_exists(),
            sink_mode: Some(sink_mode),
            metadata_configuration: self.metadata_configuration().clone(),
            write_context: Some(try_encode_delta_write_context(self.write_context())?),
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
        }))
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaWriterExecNode {
            input,
            table_url,
            options,
            sink_schema,
            partition_columns,
            table_exists,
            sink_mode,
            metadata_configuration,
            write_context,
            lakehouse_table_json,
        } = *payload;
        let input = decode_plan(ctx, &input)?;
        let sink_schema = try_decode_schema(&sink_schema)?;
        let sink_mode = match sink_mode {
            Some(mode) => mode,
            None => return plan_err!("Missing sink_mode"),
        };
        let sink_mode = try_decode_physical_sink_mode(&sink_mode)?;

        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let options = serde_json::from_str(&options).map_err(|e| plan_datafusion_err!("{e}"))?;
        let write_context = match write_context {
            Some(write_context) => try_decode_delta_write_context(&write_context)?,
            None => return plan_err!("Missing write_context for DeltaWriterExec"),
        };
        let lakehouse_table = try_decode_lakehouse_table(&lakehouse_table_json)?;

        Ok(Arc::new(DeltaWriterExec::new(
            input,
            table_url,
            options,
            metadata_configuration,
            partition_columns,
            sink_mode,
            table_exists,
            Arc::new(sink_schema),
            write_context,
            lakehouse_table,
        )?))
    }
}

impl PlanPayload for DeltaCommitExec {
    super::extension::plan_variant!(DeltaCommitExec, DeltaCommit);
    type Payload = wire::DeltaCommitExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let sink_mode = try_encode_physical_sink_mode(self.sink_mode())?;
        Ok(wire::DeltaCommitExecNode {
            input,
            table_url: self.table_url().to_string(),
            partition_columns: self.partition_columns().to_vec(),
            table_exists: self.table_exists(),
            output: encode_command_output(self.output()),
            sink_schema: try_encode_schema(self.sink_schema())?,
            sink_mode: Some(sink_mode),
            user_metadata: self.user_metadata().map(str::to_owned),
            commit_context: Some(try_encode_delta_commit_context(self.commit_context())?),
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaCommitExecNode {
            input,
            table_url,
            partition_columns,
            table_exists,
            sink_schema,
            sink_mode,
            user_metadata,
            commit_context,
            lakehouse_table_json,
            output,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let sink_schema = try_decode_schema(&sink_schema)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;

        let sink_mode = if let Some(sink_mode) = sink_mode {
            try_decode_physical_sink_mode(&sink_mode)?
        } else {
            return plan_err!("Missing sink_mode for DeltaCommitExec");
        };
        let commit_context = match commit_context {
            Some(commit_context) => try_decode_delta_commit_context(&commit_context)?,
            None => return plan_err!("Missing commit_context for DeltaCommitExec"),
        };

        let lakehouse_table = try_decode_lakehouse_table(&lakehouse_table_json)?;
        Ok(Arc::new(
            DeltaCommitExec::new(
                input,
                table_url,
                partition_columns,
                table_exists,
                Arc::new(sink_schema),
                sink_mode,
                user_metadata,
                commit_context,
                lakehouse_table,
            )
            .with_output(try_decode_command_output(output)?),
        ))
    }
}

impl PlanPayload for DeltaScanByAddsExec {
    super::extension::plan_variant!(DeltaScanByAddsExec, DeltaScanByAdds);
    type Payload = wire::DeltaScanByAddsExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let table_schema = try_encode_schema(self.table_schema())?;
        let output_schema = try_encode_schema(self.scan_output_schema())?;
        let scan_config_json = serde_json::to_string(self.scan_config())
            .map_err(|e| plan_datafusion_err!("failed to encode Delta scan config: {e}"))?;
        let projection = self
            .projection()
            .map(|p| try_encode_projection(p).map(|columns| wire::PhysicalProjection { columns }))
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid projection for DeltaScanByAddsExec"))?;
        let limit = self
            .limit()
            .map(u64::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
        let pushdown_filter = if let Some(pred) = self.pushdown_filter() {
            Some(encode_expr(ctx, pred)?)
        } else {
            None
        };
        let statistics = Some(try_encode_statistics(self.statistics())?);
        let input_file_projection =
            try_encode_physical_projection_exprs(self.input_file_projection(), ctx)?;
        let catalog_managed_commits_json = self
            .catalog_managed_commits()
            .map(|value| try_encode_json(value, "Delta catalog-managed commit set"))
            .unwrap_or_else(|| Ok(String::new()))?;
        Ok(wire::DeltaScanByAddsExecNode {
            input,
            table_url: self.table_url().to_string(),
            table_schema,
            output_schema: Some(output_schema),
            scan_config_json,
            projection,
            limit,
            pushdown_filter,
            version: self.version(),
            preserve_file_groups: self.preserves_file_groups(),
            statistics,
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
            catalog_managed_commits_json,
            input_file_projection,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaScanByAddsExecNode {
            input,
            table_url,
            table_schema,
            output_schema,
            scan_config_json,
            projection,
            limit,
            pushdown_filter,
            version,
            statistics,
            lakehouse_table_json,
            catalog_managed_commits_json,
            input_file_projection,
            preserve_file_groups,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let table_schema = Arc::new(try_decode_schema(&table_schema)?);
        let output_schema = if let Some(schema_bytes) = output_schema {
            Arc::new(try_decode_schema(&schema_bytes)?)
        } else {
            Arc::clone(&table_schema)
        };
        let scan_config: sail_delta_lake::datasource::DeltaScanConfig =
            if scan_config_json.is_empty() {
                sail_delta_lake::datasource::DeltaScanConfig::default()
            } else {
                serde_json::from_str(&scan_config_json)
                    .map_err(|e| plan_datafusion_err!("failed to decode Delta scan config: {e}"))?
            };
        let projection = projection
            .map(|p| try_decode_projection(&p.columns))
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid projection for DeltaScanByAddsExec"))?;
        let limit = limit
            .map(usize::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
        let pushdown_filter = if let Some(pred_bytes) = pushdown_filter {
            let predicate = decode_expr(ctx, &pred_bytes, &output_schema)?;
            Some(predicate)
        } else {
            None
        };
        let input_file_projection =
            try_decode_physical_projection_exprs(&input_file_projection, &output_schema, ctx)?;
        let statistics = statistics
            .as_deref()
            .map(try_decode_statistics)
            .transpose()?;
        let lakehouse_table = try_decode_lakehouse_table(&lakehouse_table_json)?;
        let catalog_managed_commits = if catalog_managed_commits_json.is_empty() {
            None
        } else {
            Some(try_decode_json(
                &catalog_managed_commits_json,
                "Delta catalog-managed commit set",
            )?)
        };
        let scan = DeltaScanByAddsExec::new(
            input,
            table_url,
            version,
            table_schema,
            output_schema,
            scan_config,
            projection,
            limit,
            pushdown_filter,
            lakehouse_table,
            catalog_managed_commits,
        )
        .with_input_file_projection(input_file_projection)?
        .with_output_statistics(statistics);
        Ok(Arc::new(if preserve_file_groups {
            scan.preserve_file_groups()
        } else {
            scan
        }))
    }
}

impl PlanPayload for DeltaDiscoveryExec {
    super::extension::plan_variant!(DeltaDiscoveryExec, DeltaDiscovery);
    type Payload = wire::DeltaDiscoveryExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = Some(encode_plan(ctx, self.input())?);
        Ok(wire::DeltaDiscoveryExecNode {
            table_url: self.table_url().to_string(),
            version: self.version(),
            input,
            input_partition_columns: self.input_partition_columns().to_vec(),
            input_partition_scan: self.input_partition_scan(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaDiscoveryExecNode {
            table_url,
            version,
            input,
            input_partition_columns,
            input_partition_scan,
        } = payload;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let input =
            input.ok_or_else(|| plan_datafusion_err!("Missing input for DeltaDiscoveryExec"))?;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(DeltaDiscoveryExec::new(
            input,
            table_url,
            version,
            input_partition_columns,
            input_partition_scan,
        )?))
    }
}

impl PlanPayload for DeltaMetadataStatsExec {
    super::extension::plan_variant!(DeltaMetadataStatsExec, DeltaMetadataStats);
    type Payload = wire::DeltaMetadataStatsExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::DeltaMetadataStatsExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            stats_schema: try_encode_schema(self.stats_schema())?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaMetadataStatsExecNode {
            input,
            stats_schema,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let stats_schema = Arc::new(try_decode_schema(&stats_schema)?);
        Ok(Arc::new(DeltaMetadataStatsExec::new(input, stats_schema)))
    }
}

impl PlanPayload for DeltaRemoveActionsExec {
    super::extension::plan_variant!(DeltaRemoveActionsExec, DeltaRemoveActions);
    type Payload = wire::DeltaRemoveActionsExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.children()[0].clone())?;
        let partition_value_columns_json = self
            .partition_value_columns()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        Ok(wire::DeltaRemoveActionsExecNode {
            input,
            partition_value_columns_json,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaRemoveActionsExecNode {
            input,
            partition_value_columns_json,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let partition_value_columns = partition_value_columns_json
            .as_deref()
            .map(serde_json::from_str::<Vec<PhysicalPartitionColumn>>)
            .transpose()
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        Ok(Arc::new(DeltaRemoveActionsExec::try_new(
            input,
            partition_value_columns,
        )?))
    }
}

impl PlanPayload for DeltaLogReplayExec {
    super::extension::plan_variant!(DeltaLogReplayExec, DeltaLogReplay);
    type Payload = wire::DeltaLogReplayExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let children = self.children();
        let replay_input = match (self.mode(), children.as_slice()) {
            (DeltaLogReplayMode::Sort, [input]) => {
                wire::delta_log_replay_exec_node::ReplayInput::SortInput(encode_plan(
                    ctx,
                    (*input).clone(),
                )?)
            }
            (DeltaLogReplayMode::Hash, [checkpoint_input, commits_input]) => {
                wire::delta_log_replay_exec_node::ReplayInput::HashInputs(
                    wire::DeltaLogReplayHashInputs {
                        checkpoint_input: encode_plan(ctx, (*checkpoint_input).clone())?,
                        commits_input: encode_plan(ctx, (*commits_input).clone())?,
                    },
                )
            }
            (DeltaLogReplayMode::HashCommits, [commits]) => {
                wire::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(encode_plan(
                    ctx,
                    (*commits).clone(),
                )?)
            }
            _ => {
                return plan_err!("DeltaLogReplayExec children do not match its replay mode");
            }
        };
        Ok(wire::DeltaLogReplayExecNode {
            table_url: self.table_url().to_string(),
            version: self.version(),
            checkpoint_files: self.checkpoint_files().to_vec(),
            commit_files: self.commit_files().to_vec(),
            replay_input: Some(replay_input),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaLogReplayExecNode {
            table_url,
            version,
            checkpoint_files,
            commit_files,
            replay_input,
        } = payload;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        match replay_input
            .ok_or_else(|| plan_datafusion_err!("Delta log replay requires a replay input"))?
        {
            wire::delta_log_replay_exec_node::ReplayInput::HashInputs(inputs) => {
                let checkpoint_input = decode_plan(ctx, &inputs.checkpoint_input)?;
                let commits_input = decode_plan(ctx, &inputs.commits_input)?;
                Ok(Arc::new(DeltaLogReplayExec::try_new_hash(
                    checkpoint_input,
                    commits_input,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )?))
            }
            wire::delta_log_replay_exec_node::ReplayInput::SortInput(input) => {
                let input = decode_plan(ctx, &input)?;
                Ok(Arc::new(DeltaLogReplayExec::new(
                    input,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )))
            }
            wire::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(input) => {
                let commits = decode_plan(ctx, &input)?;
                Ok(Arc::new(DeltaLogReplayExec::new_hash_commits(
                    commits,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )))
            }
        }
    }
}

impl PlanPayload for DeletionVectorRowsWriterExec {
    super::extension::plan_variant!(DeletionVectorRowsWriterExec, DeletionVectorRowsWriter);
    type Payload = wire::DeletionVectorRowsWriterExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let adds_input = encode_plan(ctx, self.adds_input().clone())?;
        let operation_json = if let Some(op) = self.operation() {
            Some(serde_json::to_string(op).map_err(|e| plan_datafusion_err!("{e}"))?)
        } else {
            None
        };
        Ok(wire::DeletionVectorRowsWriterExecNode {
            input,
            adds_input,
            table_url: self.table_url().to_string(),
            path_column: self.path_column().to_string(),
            row_index_column: self.row_index_column().to_string(),
            version: self.version(),
            operation_json,
            partition_value_columns_json: self
                .partition_value_columns()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| plan_datafusion_err!("{e}"))?,
            operation_mode: try_encode_deletion_vector_row_operation_mode(self.operation_mode()),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeletionVectorRowsWriterExecNode {
            input,
            adds_input,
            table_url,
            path_column,
            row_index_column,
            version,
            operation_json,
            partition_value_columns_json,
            operation_mode,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let adds_input = decode_plan(ctx, &adds_input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let operation = if let Some(s) = operation_json.as_ref() {
            Some(
                serde_json::from_str::<DeltaOperation>(s)
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
            )
        } else {
            None
        };
        let partition_value_columns = partition_value_columns_json
            .as_deref()
            .map(serde_json::from_str::<Vec<PhysicalPartitionColumn>>)
            .transpose()
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        let operation_mode = try_decode_deletion_vector_row_operation_mode(operation_mode)?;
        Ok(Arc::new(DeletionVectorRowsWriterExec::new(
            input,
            adds_input,
            table_url,
            DeletionVectorRowsWriterConfig::new(
                path_column,
                row_index_column,
                operation_mode,
                version,
                partition_value_columns,
                operation,
            ),
        )?))
    }
}

impl PlanPayload for DeltaOptimizeRewriteExec {
    super::extension::plan_variant!(DeltaOptimizeRewriteExec, DeltaOptimizeRewrite);
    type Payload = wire::DeltaOptimizeRewriteExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::DeltaOptimizeRewriteExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            assignments: self
                .assignments()
                .iter()
                .map(|groups| wire::DeltaOptimizeGroupAssignment {
                    groups: groups.iter().map(|group| *group as u64).collect(),
                })
                .collect(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaOptimizeRewriteExecNode { input, assignments } = payload;
        let input = decode_plan(ctx, &input)?;
        let assignments = assignments
            .into_iter()
            .map(|assignment| {
                assignment
                    .groups
                    .into_iter()
                    .map(|group| {
                        usize::try_from(group).map_err(|error| {
                            plan_datafusion_err!("Invalid Delta OPTIMIZE rewrite group: {error}")
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(
            sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec::try_new(input, assignments)?,
        ))
    }
}

impl PlanPayload for DeltaMaintenanceExec {
    super::extension::plan_variant!(DeltaMaintenanceExec, DeltaMaintenance);
    type Payload = wire::DeltaMaintenanceExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::DeltaMaintenanceExecNode {
            input: self
                .input()
                .map(|input| encode_plan(ctx, input.clone()))
                .transpose()?
                .unwrap_or_default(),
            optimize_plan: self
                .optimize_plan()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| plan_datafusion_err!("failed to encode Delta OPTIMIZE plan: {e}"))?
                .unwrap_or_default(),
            call: serde_json::to_string(self.call()).map_err(|e| {
                plan_datafusion_err!("failed to encode Delta maintenance call: {e}")
            })?,
            options: self
                .options()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            predicate: self
                .predicate()
                .map(|predicate| encode_expr(ctx, &predicate.expr))
                .transpose()?,
            predicate_schema: self
                .predicate()
                .map(|predicate| try_encode_schema(&predicate.schema))
                .transpose()?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::DeltaMaintenanceExecNode {
            call,
            options,
            predicate,
            predicate_schema,
            input,
            optimize_plan,
        } = payload;
        let call = serde_json::from_str(&call)
            .map_err(|e| plan_datafusion_err!("failed to decode Delta maintenance call: {e}"))?;
        let predicate = match (predicate, predicate_schema) {
            (None, None) => None,
            (Some(predicate), Some(schema)) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let expr = decode_expr(ctx, &predicate, &schema)?;
                Some(sail_delta_lake::physical_plan::DeltaMaintenancePredicate { schema, expr })
            }
            _ => return plan_err!("Delta maintenance predicate is missing its schema"),
        };
        let mut exec = sail_delta_lake::physical_plan::DeltaMaintenanceExec::try_new(
            call,
            options.into_iter().collect(),
            predicate,
        )?;
        match (input.is_empty(), optimize_plan.is_empty()) {
            (true, true) => {}
            (false, false) => {
                let input = decode_plan(ctx, &input)?;
                let plan = serde_json::from_str(&optimize_plan).map_err(|e| {
                    plan_datafusion_err!("failed to decode Delta OPTIMIZE plan: {e}")
                })?;
                exec = exec.with_optimize(input, plan)?;
            }
            _ => return plan_err!("Delta OPTIMIZE input and plan must appear together"),
        }
        Ok(Arc::new(exec))
    }
}

pub(super) fn try_decode_deletion_vector_row_operation_mode(
    operation_mode: i32,
) -> Result<DeletionVectorRowOperationMode> {
    match wire::DeletionVectorRowOperationMode::try_from(operation_mode).map_err(|_| {
        plan_datafusion_err!("invalid deletion-vector row operation mode value: {operation_mode}")
    })? {
        wire::DeletionVectorRowOperationMode::Unspecified => {
            plan_err!("deletion-vector row operation mode is unspecified")
        }
        wire::DeletionVectorRowOperationMode::Update => Ok(DeletionVectorRowOperationMode::Update),
        wire::DeletionVectorRowOperationMode::Delete => Ok(DeletionVectorRowOperationMode::Delete),
        wire::DeletionVectorRowOperationMode::Mixed => Ok(DeletionVectorRowOperationMode::Mixed),
    }
}

fn try_encode_deletion_vector_row_operation_mode(
    operation_mode: DeletionVectorRowOperationMode,
) -> i32 {
    (match operation_mode {
        DeletionVectorRowOperationMode::Update => wire::DeletionVectorRowOperationMode::Update,
        DeletionVectorRowOperationMode::Delete => wire::DeletionVectorRowOperationMode::Delete,
        DeletionVectorRowOperationMode::Mixed => wire::DeletionVectorRowOperationMode::Mixed,
    }) as i32
}

fn try_decode_delta_snapshot_context(
    context: &wire::DeltaSnapshotContext,
) -> Result<DeltaSnapshotContext> {
    Ok(DeltaSnapshotContext {
        version: context.version,
        protocol: try_decode_json(&context.protocol_json, "Delta protocol")?,
        metadata: try_decode_json(&context.metadata_json, "Delta metadata")?,
        txns: try_decode_json(&context.txns_json, "Delta transactions")?,
        domain_metadata: try_decode_json(&context.domain_metadata_json, "Delta domain metadata")?,
        commit_timestamps: try_decode_json(
            &context.commit_timestamps_json,
            "Delta commit timestamps",
        )?,
    })
}

fn try_encode_delta_snapshot_context(
    context: &DeltaSnapshotContext,
) -> Result<wire::DeltaSnapshotContext> {
    Ok(wire::DeltaSnapshotContext {
        version: context.version,
        protocol_json: try_encode_json(&context.protocol, "Delta protocol")?,
        metadata_json: try_encode_json(&context.metadata, "Delta metadata")?,
        txns_json: try_encode_json(&context.txns, "Delta transactions")?,
        domain_metadata_json: try_encode_json(&context.domain_metadata, "Delta domain metadata")?,
        commit_timestamps_json: try_encode_json(
            &context.commit_timestamps,
            "Delta commit timestamps",
        )?,
    })
}

pub(super) fn try_decode_delta_commit_context(
    context: &wire::DeltaCommitContext,
) -> Result<DeltaCommitContext> {
    let base_snapshot = context
        .base_snapshot
        .as_ref()
        .map(try_decode_delta_snapshot_context)
        .transpose()?;
    Ok(DeltaCommitContext {
        base_snapshot,
        transaction: context
            .transaction_json
            .as_deref()
            .map(|s| try_decode_json(s, "Delta transaction"))
            .transpose()?,
        identity_columns_to_track: context.identity_columns_to_track.clone(),
        identity_writer_partitions: context
            .identity_writer_partitions
            .map(usize::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("identity writer partition count is too large"))?,
    })
}

pub(super) fn try_encode_delta_commit_context(
    context: &DeltaCommitContext,
) -> Result<wire::DeltaCommitContext> {
    let base_snapshot = context
        .base_snapshot
        .as_ref()
        .map(try_encode_delta_snapshot_context)
        .transpose()?;
    Ok(wire::DeltaCommitContext {
        base_snapshot,
        transaction_json: context
            .transaction
            .as_ref()
            .map(|txn| try_encode_json(txn, "Delta transaction"))
            .transpose()?,
        identity_columns_to_track: context.identity_columns_to_track.clone(),
        identity_writer_partitions: context.identity_writer_partitions.map(|count| count as u64),
    })
}

fn try_decode_delta_write_context(context: &wire::DeltaWriteContext) -> Result<DeltaWriteContext> {
    let commit_context = match context.commit_context {
        Some(ref context) => try_decode_delta_commit_context(context)?,
        None => return plan_err!("Missing commit_context for DeltaWriteContext"),
    };
    let initial_actions = context
        .initial_actions_json
        .iter()
        .map(|action| try_decode_json::<Action>(action, "Delta initial action"))
        .collect::<Result<Vec<_>>>()?;
    let schema_actions = context
        .schema_actions_json
        .iter()
        .map(|action| try_decode_json::<Action>(action, "Delta schema action"))
        .collect::<Result<Vec<_>>>()?;
    let operation = context
        .operation_json
        .as_deref()
        .map(|operation| try_decode_json::<DeltaOperation>(operation, "Delta operation"))
        .transpose()?;
    let logical_kernel_for_mapping = context
        .logical_kernel_for_mapping_json
        .as_deref()
        .map(|schema| try_decode_json::<StructType>(schema, "Delta logical schema"))
        .transpose()?;

    Ok(DeltaWriteContext {
        commit_context,
        final_schema: try_decode_json(&context.final_schema_json, "Delta final schema")?,
        effective_column_mapping_mode: try_decode_delta_column_mapping_mode(
            context.effective_column_mapping_mode,
        )?,
        initial_actions,
        schema_actions,
        operation,
        logical_kernel_for_mapping,
        physical_partition_columns: context.physical_partition_columns.clone(),
    })
}

fn try_encode_delta_write_context(context: &DeltaWriteContext) -> Result<wire::DeltaWriteContext> {
    let initial_actions_json = context
        .initial_actions
        .iter()
        .map(|action| try_encode_json(action, "Delta initial action"))
        .collect::<Result<Vec<_>>>()?;
    let schema_actions_json = context
        .schema_actions
        .iter()
        .map(|action| try_encode_json(action, "Delta schema action"))
        .collect::<Result<Vec<_>>>()?;
    let operation_json = context
        .operation
        .as_ref()
        .map(|operation| try_encode_json(operation, "Delta operation"))
        .transpose()?;
    let logical_kernel_for_mapping_json = context
        .logical_kernel_for_mapping
        .as_ref()
        .map(|schema| try_encode_json(schema, "Delta logical schema"))
        .transpose()?;

    Ok(wire::DeltaWriteContext {
        commit_context: Some(try_encode_delta_commit_context(&context.commit_context)?),
        final_schema_json: try_encode_json(&context.final_schema, "Delta final schema")?,
        effective_column_mapping_mode: try_encode_delta_column_mapping_mode(
            context.effective_column_mapping_mode,
        )?,
        initial_actions_json,
        schema_actions_json,
        operation_json,
        logical_kernel_for_mapping_json,
        physical_partition_columns: context.physical_partition_columns.clone(),
    })
}

fn try_decode_delta_column_mapping_mode(mode: i32) -> Result<ColumnMappingMode> {
    match wire::DeltaColumnMappingMode::try_from(mode)
        .map_err(|_| plan_datafusion_err!("invalid Delta column mapping mode"))?
    {
        wire::DeltaColumnMappingMode::None => Ok(ColumnMappingMode::None),
        wire::DeltaColumnMappingMode::Name => Ok(ColumnMappingMode::Name),
        wire::DeltaColumnMappingMode::Id => Ok(ColumnMappingMode::Id),
    }
}

fn try_encode_delta_column_mapping_mode(mode: ColumnMappingMode) -> Result<i32> {
    Ok((match mode {
        ColumnMappingMode::None => wire::DeltaColumnMappingMode::None,
        ColumnMappingMode::Name => wire::DeltaColumnMappingMode::Name,
        ColumnMappingMode::Id => wire::DeltaColumnMappingMode::Id,
    }) as i32)
}
