// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::PhysicalProtoConverterExtension;
use sail_delta_lake::physical_plan::{
    DeletionVectorRowOperationMode, DeletionVectorRowsWriterConfig, DeletionVectorRowsWriterExec,
    DeltaCommitContext, DeltaCommitExec, DeltaDiscoveryExec, DeltaLogReplayExec,
    DeltaLogReplayMode, DeltaMetadataStatsExec, DeltaRemoveActionsExec, DeltaScanByAddsExec,
    DeltaSnapshotContext, DeltaWriteContext, DeltaWriterExec,
};
use sail_delta_lake::schema::PhysicalPartitionColumn;
use sail_delta_lake::spec::{Action, ColumnMappingMode, DeltaOperation, StructType};
use url::Url;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::proto::decode::{
    try_decode_physical_expr_with_converter, try_decode_physical_plan_with_converter,
    try_decode_schema,
};
use crate::proto::encode::{
    try_encode_physical_expr_with_converter, try_encode_physical_plan_with_converter,
    try_encode_schema,
};

impl RemoteExecutionCodec {
    pub(super) fn decode_delta_writer(
        &self,
        node: r#gen::DeltaWriterExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaWriterExecNode {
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
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let sink_schema = try_decode_schema(&sink_schema)?;
        let sink_mode = match sink_mode {
            Some(mode) => mode,
            None => return plan_err!("Missing sink_mode"),
        };
        let sink_mode = self.try_decode_physical_sink_mode(&sink_mode)?;

        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let options = serde_json::from_str(&options).map_err(|e| plan_datafusion_err!("{e}"))?;
        let write_context = match write_context {
            Some(write_context) => self.try_decode_delta_write_context(&write_context)?,
            None => return plan_err!("Missing write_context for DeltaWriterExec"),
        };
        let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;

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

    pub(super) fn decode_delta_commit(
        &self,
        node: r#gen::DeltaCommitExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaCommitExecNode {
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
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let sink_schema = try_decode_schema(&sink_schema)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;

        let sink_mode = if let Some(sink_mode) = sink_mode {
            self.try_decode_physical_sink_mode(&sink_mode)?
        } else {
            return plan_err!("Missing sink_mode for DeltaCommitExec");
        };
        let commit_context = match commit_context {
            Some(commit_context) => self.try_decode_delta_commit_context(&commit_context)?,
            None => return plan_err!("Missing commit_context for DeltaCommitExec"),
        };

        let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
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
            .with_output(Self::try_decode_command_output(output)?),
        ))
    }

    pub(super) fn decode_delta_scan_by_adds(
        &self,
        node: r#gen::DeltaScanByAddsExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaScanByAddsExecNode {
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
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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
            .map(|p| self.try_decode_projection(&p.columns))
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid projection for DeltaScanByAddsExec"))?;
        let limit = limit
            .map(usize::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
        let pushdown_filter = if let Some(pred_bytes) = pushdown_filter {
            let predicate = try_decode_physical_expr_with_converter(
                ctx,
                self,
                proto_converter,
                &pred_bytes,
                &output_schema,
            )?;
            Some(predicate)
        } else {
            None
        };
        let input_file_projection = self.try_decode_physical_projection_exprs(
            &input_file_projection,
            &output_schema,
            ctx,
            proto_converter,
        )?;
        let statistics = statistics
            .as_ref()
            .map(|bytes| self.try_decode_statistics(bytes))
            .transpose()?;
        let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
        let catalog_managed_commits = if catalog_managed_commits_json.is_empty() {
            None
        } else {
            Some(self.try_decode_json(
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

    pub(super) fn decode_delta_discovery(
        &self,
        node: r#gen::DeltaDiscoveryExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaDiscoveryExecNode {
            table_url,
            version,
            input,
            input_partition_columns,
            input_partition_scan,
        } = node;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let input =
            input.ok_or_else(|| plan_datafusion_err!("Missing input for DeltaDiscoveryExec"))?;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        Ok(Arc::new(DeltaDiscoveryExec::new(
            input,
            table_url,
            version,
            input_partition_columns,
            input_partition_scan,
        )?))
    }

    pub(super) fn decode_delta_metadata_stats(
        &self,
        node: r#gen::DeltaMetadataStatsExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaMetadataStatsExecNode {
            input,
            stats_schema,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let stats_schema = Arc::new(try_decode_schema(&stats_schema)?);
        Ok(Arc::new(DeltaMetadataStatsExec::new(input, stats_schema)))
    }

    pub(super) fn decode_delta_remove_actions(
        &self,
        node: r#gen::DeltaRemoveActionsExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaRemoveActionsExecNode {
            input,
            partition_value_columns_json,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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

    pub(super) fn decode_delta_log_replay(
        &self,
        node: r#gen::DeltaLogReplayExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaLogReplayExecNode {
            table_url,
            version,
            checkpoint_files,
            commit_files,
            replay_input,
        } = node;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        match replay_input
            .ok_or_else(|| plan_datafusion_err!("Delta log replay requires a replay input"))?
        {
            r#gen::delta_log_replay_exec_node::ReplayInput::HashInputs(inputs) => {
                let checkpoint_input = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &inputs.checkpoint_input,
                )?;
                let commits_input = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &inputs.commits_input,
                )?;
                Ok(Arc::new(DeltaLogReplayExec::try_new_hash(
                    checkpoint_input,
                    commits_input,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )?))
            }
            r#gen::delta_log_replay_exec_node::ReplayInput::SortInput(input) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(DeltaLogReplayExec::new(
                    input,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )))
            }
            r#gen::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(input) => {
                let commits =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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

    pub(super) fn decode_deletion_vector_rows_writer(
        &self,
        node: r#gen::DeletionVectorRowsWriterExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeletionVectorRowsWriterExecNode {
            input,
            adds_input,
            table_url,
            path_column,
            row_index_column,
            version,
            operation_json,
            partition_value_columns_json,
            operation_mode,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let adds_input =
            try_decode_physical_plan_with_converter(ctx, self, proto_converter, &adds_input)?;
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
        let operation_mode = Self::try_decode_deletion_vector_row_operation_mode(operation_mode)?;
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

    pub(super) fn decode_delta_optimize_rewrite(
        &self,
        node: r#gen::DeltaOptimizeRewriteExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaOptimizeRewriteExecNode { input, assignments } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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

    pub(super) fn decode_delta_maintenance(
        &self,
        node: r#gen::DeltaMaintenanceExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::DeltaMaintenanceExecNode {
            call,
            options,
            predicate,
            predicate_schema,
            input,
            optimize_plan,
        } = node;
        let call = serde_json::from_str(&call)
            .map_err(|e| plan_datafusion_err!("failed to decode Delta maintenance call: {e}"))?;
        let predicate = match (predicate, predicate_schema) {
            (None, None) => None,
            (Some(predicate), Some(schema)) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let expr = try_decode_physical_expr_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &predicate,
                    &schema,
                )?;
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
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let plan = serde_json::from_str(&optimize_plan).map_err(|e| {
                    plan_datafusion_err!("failed to decode Delta OPTIMIZE plan: {e}")
                })?;
                exec = exec.with_optimize(input, plan)?;
            }
            _ => return plan_err!("Delta OPTIMIZE input and plan must appear together"),
        }
        Ok(Arc::new(exec))
    }

    pub(super) fn encode_delta_writer(
        &self,
        delta_writer_exec: &DeltaWriterExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delta_writer_exec.input().clone(),
        )?;
        let sink_mode = self.try_encode_physical_sink_mode(delta_writer_exec.sink_mode())?;
        Ok(NodeKind::DeltaWriter(Box::new(
            r#gen::DeltaWriterExecNode {
                input,
                table_url: delta_writer_exec.table_url().to_string(),
                options: serde_json::to_string(delta_writer_exec.options())
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
                sink_schema: try_encode_schema(delta_writer_exec.sink_schema())?,
                partition_columns: delta_writer_exec.partition_columns().to_vec(),
                table_exists: delta_writer_exec.table_exists(),
                sink_mode: Some(sink_mode),
                metadata_configuration: delta_writer_exec.metadata_configuration().clone(),
                write_context: Some(
                    self.try_encode_delta_write_context(delta_writer_exec.write_context())?,
                ),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(delta_writer_exec.lakehouse_table())?,
            },
        )))
    }

    pub(super) fn encode_delta_commit(
        &self,
        delta_commit_exec: &DeltaCommitExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delta_commit_exec.input().clone(),
        )?;
        let sink_mode = self.try_encode_physical_sink_mode(delta_commit_exec.sink_mode())?;
        Ok(NodeKind::DeltaCommit(r#gen::DeltaCommitExecNode {
            input,
            table_url: delta_commit_exec.table_url().to_string(),
            partition_columns: delta_commit_exec.partition_columns().to_vec(),
            table_exists: delta_commit_exec.table_exists(),
            output: Self::encode_command_output(delta_commit_exec.output()),
            sink_schema: try_encode_schema(delta_commit_exec.sink_schema())?,
            sink_mode: Some(sink_mode),
            user_metadata: delta_commit_exec.user_metadata().map(str::to_owned),
            commit_context: Some(
                self.try_encode_delta_commit_context(delta_commit_exec.commit_context())?,
            ),
            lakehouse_table_json: self
                .try_encode_lakehouse_table(delta_commit_exec.lakehouse_table())?,
        }))
    }

    pub(super) fn encode_delta_scan_by_adds(
        &self,
        delta_scan_by_adds_exec: &DeltaScanByAddsExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delta_scan_by_adds_exec.input().clone(),
        )?;
        let table_schema = try_encode_schema(delta_scan_by_adds_exec.table_schema())?;
        let output_schema = try_encode_schema(delta_scan_by_adds_exec.scan_output_schema())?;
        let scan_config_json = serde_json::to_string(delta_scan_by_adds_exec.scan_config())
            .map_err(|e| plan_datafusion_err!("failed to encode Delta scan config: {e}"))?;
        let projection = delta_scan_by_adds_exec
            .projection()
            .map(|p| {
                self.try_encode_projection(p)
                    .map(|columns| r#gen::PhysicalProjection { columns })
            })
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid projection for DeltaScanByAddsExec"))?;
        let limit = delta_scan_by_adds_exec
            .limit()
            .map(u64::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid limit for DeltaScanByAddsExec"))?;
        let pushdown_filter = if let Some(pred) = delta_scan_by_adds_exec.pushdown_filter() {
            Some(try_encode_physical_expr_with_converter(
                self,
                proto_converter,
                pred,
            )?)
        } else {
            None
        };
        let statistics = Some(self.try_encode_statistics(delta_scan_by_adds_exec.statistics())?);
        let input_file_projection = self.try_encode_physical_projection_exprs(
            delta_scan_by_adds_exec.input_file_projection(),
            proto_converter,
        )?;
        let catalog_managed_commits_json = delta_scan_by_adds_exec
            .catalog_managed_commits()
            .map(|value| self.try_encode_json(value, "Delta catalog-managed commit set"))
            .unwrap_or_else(|| Ok(String::new()))?;
        Ok(NodeKind::DeltaScanByAdds(r#gen::DeltaScanByAddsExecNode {
            input,
            table_url: delta_scan_by_adds_exec.table_url().to_string(),
            table_schema,
            output_schema: Some(output_schema),
            scan_config_json,
            projection,
            limit,
            pushdown_filter,
            version: delta_scan_by_adds_exec.version(),
            preserve_file_groups: delta_scan_by_adds_exec.preserves_file_groups(),
            statistics,
            lakehouse_table_json: self
                .try_encode_lakehouse_table(delta_scan_by_adds_exec.lakehouse_table())?,
            catalog_managed_commits_json,
            input_file_projection,
        }))
    }

    pub(super) fn encode_delta_discovery(
        &self,
        delta_discovery_exec: &DeltaDiscoveryExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = Some(try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delta_discovery_exec.input(),
        )?);
        Ok(NodeKind::DeltaDiscovery(r#gen::DeltaDiscoveryExecNode {
            table_url: delta_discovery_exec.table_url().to_string(),
            version: delta_discovery_exec.version(),
            input,
            input_partition_columns: delta_discovery_exec.input_partition_columns().to_vec(),
            input_partition_scan: delta_discovery_exec.input_partition_scan(),
        }))
    }

    pub(super) fn encode_delta_metadata_stats(
        &self,
        delta_metadata_stats_exec: &DeltaMetadataStatsExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        Ok(NodeKind::DeltaMetadataStats(
            r#gen::DeltaMetadataStatsExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    delta_metadata_stats_exec.input().clone(),
                )?,
                stats_schema: try_encode_schema(delta_metadata_stats_exec.stats_schema())?,
            },
        ))
    }

    pub(super) fn encode_delta_remove_actions(
        &self,
        delta_remove_actions_exec: &DeltaRemoveActionsExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delta_remove_actions_exec.children()[0].clone(),
        )?;
        let partition_value_columns_json = delta_remove_actions_exec
            .partition_value_columns()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| plan_datafusion_err!("{e}"))?;
        Ok(NodeKind::DeltaRemoveActions(
            r#gen::DeltaRemoveActionsExecNode {
                input,
                partition_value_columns_json,
            },
        ))
    }

    pub(super) fn encode_delta_log_replay(
        &self,
        delta_log_replay_exec: &DeltaLogReplayExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let children = delta_log_replay_exec.children();
        let replay_input = match (delta_log_replay_exec.mode(), children.as_slice()) {
            (DeltaLogReplayMode::Sort, [input]) => {
                r#gen::delta_log_replay_exec_node::ReplayInput::SortInput(
                    try_encode_physical_plan_with_converter(
                        self,
                        proto_converter,
                        (*input).clone(),
                    )?,
                )
            }
            (DeltaLogReplayMode::Hash, [checkpoint_input, commits_input]) => {
                r#gen::delta_log_replay_exec_node::ReplayInput::HashInputs(
                    r#gen::DeltaLogReplayHashInputs {
                        checkpoint_input: try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            (*checkpoint_input).clone(),
                        )?,
                        commits_input: try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            (*commits_input).clone(),
                        )?,
                    },
                )
            }
            (DeltaLogReplayMode::HashCommits, [commits]) => {
                r#gen::delta_log_replay_exec_node::ReplayInput::HashCommitsInput(
                    try_encode_physical_plan_with_converter(
                        self,
                        proto_converter,
                        (*commits).clone(),
                    )?,
                )
            }
            _ => {
                return plan_err!("DeltaLogReplayExec children do not match its replay mode");
            }
        };
        Ok(NodeKind::DeltaLogReplay(r#gen::DeltaLogReplayExecNode {
            table_url: delta_log_replay_exec.table_url().to_string(),
            version: delta_log_replay_exec.version(),
            checkpoint_files: delta_log_replay_exec.checkpoint_files().to_vec(),
            commit_files: delta_log_replay_exec.commit_files().to_vec(),
            replay_input: Some(replay_input),
        }))
    }

    pub(super) fn encode_deletion_vector_rows_writer(
        &self,
        dv_rows_writer_exec: &DeletionVectorRowsWriterExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            dv_rows_writer_exec.input().clone(),
        )?;
        let adds_input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            dv_rows_writer_exec.adds_input().clone(),
        )?;
        let operation_json = if let Some(op) = dv_rows_writer_exec.operation() {
            Some(serde_json::to_string(op).map_err(|e| plan_datafusion_err!("{e}"))?)
        } else {
            None
        };
        Ok(NodeKind::DeletionVectorRowsWriter(
            r#gen::DeletionVectorRowsWriterExecNode {
                input,
                adds_input,
                table_url: dv_rows_writer_exec.table_url().to_string(),
                path_column: dv_rows_writer_exec.path_column().to_string(),
                row_index_column: dv_rows_writer_exec.row_index_column().to_string(),
                version: dv_rows_writer_exec.version(),
                operation_json,
                partition_value_columns_json: dv_rows_writer_exec
                    .partition_value_columns()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
                operation_mode: Self::try_encode_deletion_vector_row_operation_mode(
                    dv_rows_writer_exec.operation_mode(),
                ),
            },
        ))
    }

    pub(super) fn encode_delta_optimize_rewrite(
        &self,
        rewrite: &sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        Ok(NodeKind::DeltaOptimizeRewrite(
            r#gen::DeltaOptimizeRewriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    rewrite.input().clone(),
                )?,
                assignments: rewrite
                    .assignments()
                    .iter()
                    .map(|groups| r#gen::DeltaOptimizeGroupAssignment {
                        groups: groups.iter().map(|group| *group as u64).collect(),
                    })
                    .collect(),
            },
        ))
    }

    pub(super) fn encode_delta_maintenance(
        &self,
        exec: &sail_delta_lake::physical_plan::DeltaMaintenanceExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        Ok(NodeKind::DeltaMaintenance(
            r#gen::DeltaMaintenanceExecNode {
                input: exec
                    .input()
                    .map(|input| {
                        try_encode_physical_plan_with_converter(
                            self,
                            proto_converter,
                            input.clone(),
                        )
                    })
                    .transpose()?
                    .unwrap_or_default(),
                optimize_plan: exec
                    .optimize_plan()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| plan_datafusion_err!("failed to encode Delta OPTIMIZE plan: {e}"))?
                    .unwrap_or_default(),
                call: serde_json::to_string(exec.call()).map_err(|e| {
                    plan_datafusion_err!("failed to encode Delta maintenance call: {e}")
                })?,
                options: exec
                    .options()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                predicate: exec
                    .predicate()
                    .map(|predicate| {
                        try_encode_physical_expr_with_converter(
                            self,
                            proto_converter,
                            &predicate.expr,
                        )
                    })
                    .transpose()?,
                predicate_schema: exec
                    .predicate()
                    .map(|predicate| try_encode_schema(&predicate.schema))
                    .transpose()?,
            },
        ))
    }

    pub(super) fn try_decode_deletion_vector_row_operation_mode(
        operation_mode: i32,
    ) -> Result<DeletionVectorRowOperationMode> {
        match r#gen::DeletionVectorRowOperationMode::try_from(operation_mode).map_err(|_| {
            plan_datafusion_err!(
                "invalid deletion-vector row operation mode value: {operation_mode}"
            )
        })? {
            r#gen::DeletionVectorRowOperationMode::Unspecified => {
                plan_err!("deletion-vector row operation mode is unspecified")
            }
            r#gen::DeletionVectorRowOperationMode::Update => {
                Ok(DeletionVectorRowOperationMode::Update)
            }
            r#gen::DeletionVectorRowOperationMode::Delete => {
                Ok(DeletionVectorRowOperationMode::Delete)
            }
            r#gen::DeletionVectorRowOperationMode::Mixed => {
                Ok(DeletionVectorRowOperationMode::Mixed)
            }
        }
    }

    fn try_encode_deletion_vector_row_operation_mode(
        operation_mode: DeletionVectorRowOperationMode,
    ) -> i32 {
        (match operation_mode {
            DeletionVectorRowOperationMode::Update => r#gen::DeletionVectorRowOperationMode::Update,
            DeletionVectorRowOperationMode::Delete => r#gen::DeletionVectorRowOperationMode::Delete,
            DeletionVectorRowOperationMode::Mixed => r#gen::DeletionVectorRowOperationMode::Mixed,
        }) as i32
    }

    fn try_decode_delta_snapshot_context(
        &self,
        context: &r#gen::DeltaSnapshotContext,
    ) -> Result<DeltaSnapshotContext> {
        Ok(DeltaSnapshotContext {
            version: context.version,
            protocol: self.try_decode_json(&context.protocol_json, "Delta protocol")?,
            metadata: self.try_decode_json(&context.metadata_json, "Delta metadata")?,
            txns: self.try_decode_json(&context.txns_json, "Delta transactions")?,
            domain_metadata: self
                .try_decode_json(&context.domain_metadata_json, "Delta domain metadata")?,
            commit_timestamps: self
                .try_decode_json(&context.commit_timestamps_json, "Delta commit timestamps")?,
        })
    }

    fn try_encode_delta_snapshot_context(
        &self,
        context: &DeltaSnapshotContext,
    ) -> Result<r#gen::DeltaSnapshotContext> {
        Ok(r#gen::DeltaSnapshotContext {
            version: context.version,
            protocol_json: self.try_encode_json(&context.protocol, "Delta protocol")?,
            metadata_json: self.try_encode_json(&context.metadata, "Delta metadata")?,
            txns_json: self.try_encode_json(&context.txns, "Delta transactions")?,
            domain_metadata_json: self
                .try_encode_json(&context.domain_metadata, "Delta domain metadata")?,
            commit_timestamps_json: self
                .try_encode_json(&context.commit_timestamps, "Delta commit timestamps")?,
        })
    }

    pub(super) fn try_decode_delta_commit_context(
        &self,
        context: &r#gen::DeltaCommitContext,
    ) -> Result<DeltaCommitContext> {
        let base_snapshot = context
            .base_snapshot
            .as_ref()
            .map(|context| self.try_decode_delta_snapshot_context(context))
            .transpose()?;
        Ok(DeltaCommitContext {
            base_snapshot,
            transaction: context
                .transaction_json
                .as_deref()
                .map(|s| self.try_decode_json(s, "Delta transaction"))
                .transpose()?,
            identity_columns_to_track: context.identity_columns_to_track.clone(),
            identity_writer_partitions: context
                .identity_writer_partitions
                .map(usize::try_from)
                .transpose()
                .map_err(|_| {
                    plan_datafusion_err!("identity writer partition count is too large")
                })?,
        })
    }

    pub(super) fn try_encode_delta_commit_context(
        &self,
        context: &DeltaCommitContext,
    ) -> Result<r#gen::DeltaCommitContext> {
        let base_snapshot = context
            .base_snapshot
            .as_ref()
            .map(|context| self.try_encode_delta_snapshot_context(context))
            .transpose()?;
        Ok(r#gen::DeltaCommitContext {
            base_snapshot,
            transaction_json: context
                .transaction
                .as_ref()
                .map(|txn| self.try_encode_json(txn, "Delta transaction"))
                .transpose()?,
            identity_columns_to_track: context.identity_columns_to_track.clone(),
            identity_writer_partitions: context
                .identity_writer_partitions
                .map(|count| count as u64),
        })
    }

    fn try_decode_delta_write_context(
        &self,
        context: &r#gen::DeltaWriteContext,
    ) -> Result<DeltaWriteContext> {
        let commit_context = match context.commit_context {
            Some(ref context) => self.try_decode_delta_commit_context(context)?,
            None => return plan_err!("Missing commit_context for DeltaWriteContext"),
        };
        let initial_actions = context
            .initial_actions_json
            .iter()
            .map(|action| self.try_decode_json::<Action>(action, "Delta initial action"))
            .collect::<Result<Vec<_>>>()?;
        let schema_actions = context
            .schema_actions_json
            .iter()
            .map(|action| self.try_decode_json::<Action>(action, "Delta schema action"))
            .collect::<Result<Vec<_>>>()?;
        let operation = context
            .operation_json
            .as_deref()
            .map(|operation| self.try_decode_json::<DeltaOperation>(operation, "Delta operation"))
            .transpose()?;
        let logical_kernel_for_mapping = context
            .logical_kernel_for_mapping_json
            .as_deref()
            .map(|schema| self.try_decode_json::<StructType>(schema, "Delta logical schema"))
            .transpose()?;

        Ok(DeltaWriteContext {
            commit_context,
            final_schema: self.try_decode_json(&context.final_schema_json, "Delta final schema")?,
            effective_column_mapping_mode: self
                .try_decode_delta_column_mapping_mode(context.effective_column_mapping_mode)?,
            initial_actions,
            schema_actions,
            operation,
            logical_kernel_for_mapping,
            physical_partition_columns: context.physical_partition_columns.clone(),
        })
    }

    fn try_encode_delta_write_context(
        &self,
        context: &DeltaWriteContext,
    ) -> Result<r#gen::DeltaWriteContext> {
        let initial_actions_json = context
            .initial_actions
            .iter()
            .map(|action| self.try_encode_json(action, "Delta initial action"))
            .collect::<Result<Vec<_>>>()?;
        let schema_actions_json = context
            .schema_actions
            .iter()
            .map(|action| self.try_encode_json(action, "Delta schema action"))
            .collect::<Result<Vec<_>>>()?;
        let operation_json = context
            .operation
            .as_ref()
            .map(|operation| self.try_encode_json(operation, "Delta operation"))
            .transpose()?;
        let logical_kernel_for_mapping_json = context
            .logical_kernel_for_mapping
            .as_ref()
            .map(|schema| self.try_encode_json(schema, "Delta logical schema"))
            .transpose()?;

        Ok(r#gen::DeltaWriteContext {
            commit_context: Some(self.try_encode_delta_commit_context(&context.commit_context)?),
            final_schema_json: self.try_encode_json(&context.final_schema, "Delta final schema")?,
            effective_column_mapping_mode: Self::try_encode_delta_column_mapping_mode(
                context.effective_column_mapping_mode,
            )?,
            initial_actions_json,
            schema_actions_json,
            operation_json,
            logical_kernel_for_mapping_json,
            physical_partition_columns: context.physical_partition_columns.clone(),
        })
    }

    fn try_decode_delta_column_mapping_mode(&self, mode: i32) -> Result<ColumnMappingMode> {
        match r#gen::DeltaColumnMappingMode::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid Delta column mapping mode"))?
        {
            r#gen::DeltaColumnMappingMode::None => Ok(ColumnMappingMode::None),
            r#gen::DeltaColumnMappingMode::Name => Ok(ColumnMappingMode::Name),
            r#gen::DeltaColumnMappingMode::Id => Ok(ColumnMappingMode::Id),
        }
    }

    fn try_encode_delta_column_mapping_mode(mode: ColumnMappingMode) -> Result<i32> {
        Ok((match mode {
            ColumnMappingMode::None => r#gen::DeltaColumnMappingMode::None,
            ColumnMappingMode::Name => r#gen::DeltaColumnMappingMode::Name,
            ColumnMappingMode::Id => r#gen::DeltaColumnMappingMode::Id,
        }) as i32)
    }
}
