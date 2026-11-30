// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_iceberg::physical_plan::merge_metadata_exec::UnsupportedIcebergRowScanExec;
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergDiscoveryExec,
    IcebergEqualityDeleteWriterExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergMergeMetadataExec, IcebergMetadataRelationExec, IcebergMetadataScanExec,
    IcebergPartitionTransformExpr, IcebergProcedureExec, IcebergRewriteExec,
    IcebergScanByDataFilesExec, IcebergWriterExec,
};
use sail_iceberg::spec::Transform as IcebergTransform;
use sail_iceberg::{IcebergWriteContext, IcebergWriterExecOptions, SnapshotUpdateKind};
use url::Url;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, ExprPayload, PlanPayload, decode_expr,
    decode_plan, encode_expr, encode_plan, try_decode_schema, try_encode_schema,
};
use super::lakehouse::{
    encode_command_output, try_decode_catalog_partition_field, try_decode_command_output,
    try_decode_json, try_decode_lakehouse_table, try_decode_physical_sink_mode,
    try_encode_catalog_partition_field, try_encode_json, try_encode_lakehouse_table,
    try_encode_physical_sink_mode,
};
use super::plan_properties::{
    try_decode_physical_projection_exprs, try_encode_physical_projection_exprs,
};
use crate::plan::r#gen as wire;

impl PlanPayload for IcebergWriterExec {
    super::extension::plan_variant!(IcebergWriterExec, IcebergWriter);
    type Payload = wire::IcebergWriterExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let sink_mode = try_encode_physical_sink_mode(self.sink_mode())?;
        let options = serde_json::to_string(self.options())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg options: {e}"))?;
        let write_context_json = serde_json::to_string(self.write_context()).map_err(|error| {
            plan_datafusion_err!("failed to encode Iceberg write context: {error}")
        })?;
        Ok(wire::IcebergWriterExecNode {
            input,
            table_url: self.table_url().to_string(),
            partition_columns: self
                .partition_columns()
                .iter()
                .map(try_encode_catalog_partition_field)
                .collect::<Result<Vec<_>>>()?,
            sink_mode: Some(sink_mode),
            table_exists: self.table_exists(),
            options,
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
            row_level_mode: self.row_level_mode().map(|mode| match mode {
                sail_common_datafusion::datasource::RowLevelWriteMode::CopyOnWrite => {
                    wire::IcebergRowLevelWriteMode::CopyOnWrite as i32
                }
                sail_common_datafusion::datasource::RowLevelWriteMode::MergeOnRead => {
                    wire::IcebergRowLevelWriteMode::MergeOnRead as i32
                }
            }),
            write_context_json,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergWriterExecNode {
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            lakehouse_table_json,
            row_level_mode,
            write_context_json,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let sink_mode = match sink_mode {
            Some(mode) => mode,
            None => return plan_err!("Missing sink_mode for IcebergWriterExec"),
        };
        let sink_mode = try_decode_physical_sink_mode(&sink_mode)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let partition_columns = partition_columns
            .into_iter()
            .map(|field| try_decode_catalog_partition_field(&field))
            .collect::<Result<Vec<_>>>()?;
        let mut options = if options.is_empty() {
            IcebergWriterExecOptions::default()
        } else {
            serde_json::from_str(&options)
                .map_err(|e| plan_datafusion_err!("failed to decode Iceberg options: {e}"))?
        };
        if let Some(lakehouse_table) = try_decode_lakehouse_table(&lakehouse_table_json)? {
            options.lakehouse_table = Some(lakehouse_table);
        }
        if write_context_json.is_empty() {
            return plan_err!("Missing write_context for IcebergWriterExec");
        }
        let write_context: IcebergWriteContext = serde_json::from_str(&write_context_json)
            .map_err(|error| {
                plan_datafusion_err!("failed to decode Iceberg write context: {error}")
            })?;

        let mode = row_level_mode
            .map(wire::IcebergRowLevelWriteMode::try_from)
            .transpose()
            .map_err(|error| {
                plan_datafusion_err!("Invalid Iceberg row-level write mode: {error}")
            })?;
        let writer = if mode == Some(wire::IcebergRowLevelWriteMode::CopyOnWrite) {
            if !table_exists || !matches!(sink_mode, PhysicalSinkMode::Append) {
                return plan_err!(
                    "Iceberg COW writer requires an existing table and append sink mode"
                );
            }
            IcebergWriterExec::new_copy_on_write(
                input,
                table_url,
                partition_columns,
                options,
                write_context,
            )?
        } else if mode == Some(wire::IcebergRowLevelWriteMode::MergeOnRead) {
            IcebergWriterExec::new_merge(
                input,
                table_url,
                partition_columns,
                sink_mode,
                table_exists,
                options,
                write_context,
            )?
        } else {
            IcebergWriterExec::new(
                input,
                table_url,
                partition_columns,
                sink_mode,
                table_exists,
                options,
                write_context,
            )?
        };
        Ok(Arc::new(writer))
    }
}

impl PlanPayload for IcebergCommitExec {
    super::extension::plan_variant!(IcebergCommitExec, IcebergCommit);
    type Payload = wire::IcebergCommitExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let expected_snapshot_id = self.expected_snapshot_id();
        Ok(wire::IcebergCommitExecNode {
            input,
            table_url: self.table_url().to_string(),
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
            validate_read_snapshot: expected_snapshot_id.is_some(),
            expected_snapshot_id: expected_snapshot_id.flatten(),
            snapshot_update_kind: try_encode_iceberg_snapshot_update_kind(
                self.snapshot_update_kind(),
            ),
            dynamic_partition_overwrite: self.dynamic_partition_overwrite(),
            removed_data_file_paths: self.removed_data_file_paths().to_vec(),
            table_replacement_json: self
                .table_replacement()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| {
                    plan_datafusion_err!("failed to encode Iceberg replacement: {error}")
                })?,
            output: Some(match self.output() {
                sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::Command(output) => {
                    wire::iceberg_commit_exec_node::Output::CommandOutput(encode_command_output(
                        *output,
                    ))
                }
                sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::RewriteDataFiles {
                    rewritten_data_files_count,
                    rewritten_bytes_count,
                    starting_sequence_number,
                } => wire::iceberg_commit_exec_node::Output::RewriteDataFilesOutput(
                    wire::IcebergRewriteDataFilesOutput {
                        schema: try_encode_schema(&self.schema())?,
                        rewritten_data_files_count: *rewritten_data_files_count,
                        rewritten_bytes_count: *rewritten_bytes_count,
                        starting_sequence_number: *starting_sequence_number,
                    },
                ),
            }),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergCommitExecNode {
            input,
            table_url,
            lakehouse_table_json,
            table_replacement_json,
            validate_read_snapshot,
            expected_snapshot_id,
            snapshot_update_kind,
            dynamic_partition_overwrite,
            removed_data_file_paths,
            output,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let lakehouse_table = try_decode_lakehouse_table(&lakehouse_table_json)?;
        let snapshot_update_kind = try_decode_iceberg_snapshot_update_kind(snapshot_update_kind)?;

        let commit =
            IcebergCommitExec::new(input, table_url, lakehouse_table, snapshot_update_kind)
                .with_expected_snapshot_id(validate_read_snapshot.then_some(expected_snapshot_id))
                .with_dynamic_partition_overwrite(dynamic_partition_overwrite)
                .with_removed_data_file_paths(removed_data_file_paths)
                .with_table_replacement(
                    table_replacement_json
                        .map(|json| {
                            serde_json::from_str(&json).map_err(|error| {
                                plan_datafusion_err!("invalid Iceberg replacement: {error}")
                            })
                        })
                        .transpose()?,
                );
        use wire::iceberg_commit_exec_node::Output;
        let commit = match output {
            Some(Output::CommandOutput(output)) => {
                let output = try_decode_command_output(output)?;
                if !matches!(output, CommandOutput::Empty | CommandOutput::Count) {
                    return plan_err!("unsupported Iceberg command output");
                }
                commit.with_output(output)
            }
            Some(Output::RewriteDataFilesOutput(output)) => commit.with_rewrite_data_files_output(
                Arc::new(try_decode_schema(&output.schema)?),
                output.rewritten_data_files_count,
                output.rewritten_bytes_count,
                output.starting_sequence_number,
            ),
            None => return plan_err!("Missing output for IcebergCommitExec"),
        };
        Ok(Arc::new(commit))
    }
}

impl PlanPayload for IcebergManifestScanExec {
    super::extension::plan_variant!(IcebergManifestScanExec, IcebergManifestScan);
    type Payload = wire::IcebergManifestScanExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let snapshot_json = serde_json::to_string(self.snapshot())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg snapshot: {e}"))?;
        Ok(wire::IcebergManifestScanExecNode {
            table_url: self.table_url().to_string(),
            snapshot_json,
            pruning_json: serde_json::to_string(self.pruning()).map_err(|error| {
                plan_datafusion_err!("failed to encode Iceberg pruning: {error}")
            })?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergManifestScanExecNode {
            table_url,
            snapshot_json,
            pruning_json,
        } = payload;
        let snapshot: sail_iceberg::spec::Snapshot = serde_json::from_str(&snapshot_json)
            .map_err(|e| plan_datafusion_err!("failed to decode Iceberg snapshot: {e}"))?;
        let pruning = serde_json::from_str(&pruning_json)
            .map_err(|error| plan_datafusion_err!("failed to decode Iceberg pruning: {error}"))?;
        Ok(Arc::new(IcebergManifestScanExec::new(
            table_url, snapshot, pruning,
        )))
    }
}

impl PlanPayload for IcebergDiscoveryExec {
    super::extension::plan_variant!(IcebergDiscoveryExec, IcebergDiscovery);
    type Payload = wire::IcebergDiscoveryExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::IcebergDiscoveryExecNode {
            input,
            table_url: self.table_url().to_string(),
            snapshot_id: self.snapshot_id(),
            input_partition_scan: self.input_partition_scan(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergDiscoveryExecNode {
            input,
            table_url,
            snapshot_id,
            input_partition_scan,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(IcebergDiscoveryExec::new(
            input,
            table_url,
            snapshot_id,
            input_partition_scan,
        )?))
    }
}

impl PlanPayload for IcebergScanByDataFilesExec {
    super::extension::plan_variant!(IcebergScanByDataFilesExec, IcebergScanByDataFiles);
    type Payload = wire::IcebergScanByDataFilesExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let file_schema = try_encode_schema(self.file_schema().as_ref())?;
        Ok(wire::IcebergScanByDataFilesExecNode {
            input,
            table_url: self.table_url().to_string(),
            file_schema,
            projection: self
                .projection()
                .map(|projection| projection.iter().map(|index| *index as u64).collect())
                .unwrap_or_default(),
            has_projection: self.projection().is_some(),
            predicate: self
                .predicate()
                .map(|predicate| encode_expr(ctx, predicate))
                .transpose()?,
            limit: self.limit().map(|limit| limit as u64),
            input_file_projection: try_encode_physical_projection_exprs(
                self.input_file_projection(),
                ctx,
            )?,
            preserve_file_groups: self.preserves_file_groups(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergScanByDataFilesExecNode {
            input,
            table_url,
            file_schema,
            projection,
            has_projection,
            predicate,
            limit,
            input_file_projection,
            preserve_file_groups,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let file_schema = Arc::new(try_decode_schema(&file_schema)?);
        let projection = has_projection
            .then(|| {
                projection
                    .into_iter()
                    .map(|index| {
                        usize::try_from(index).map_err(|error| {
                            plan_datafusion_err!("invalid Iceberg projection: {error}")
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        let predicate = predicate
            .map(|predicate| decode_expr(ctx, &predicate, &file_schema))
            .transpose()?;
        let limit = limit
            .map(usize::try_from)
            .transpose()
            .map_err(|error| plan_datafusion_err!("invalid Iceberg limit: {error}"))?;
        let scan = IcebergScanByDataFilesExec::new(
            input,
            table_url,
            file_schema,
            projection,
            predicate,
            limit,
        )?;
        let input_file_projection = try_decode_physical_projection_exprs(
            &input_file_projection,
            scan.scan_output_schema(),
            ctx,
        )?;
        let scan = scan.with_input_file_projection(input_file_projection)?;
        Ok(Arc::new(if preserve_file_groups {
            scan.preserve_file_groups()
        } else {
            scan
        }))
    }
}

impl PlanPayload for IcebergFileTasksExec {
    super::extension::plan_variant!(IcebergFileTasksExec, IcebergFileTasks);
    type Payload = wire::IcebergFileTasksExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::IcebergFileTasksExecNode {
            groups: self.serialized_groups()?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergFileTasksExecNode { groups } = payload;
        Ok(Arc::new(IcebergFileTasksExec::try_from_serialized(
            &groups,
        )?))
    }
}

impl PlanPayload for IcebergRewriteExec {
    super::extension::plan_variant!(IcebergRewriteExec, IcebergRewrite);
    type Payload = wire::IcebergRewriteExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::IcebergRewriteExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            assignments: self
                .assignments()
                .iter()
                .map(|groups| wire::IcebergRewriteGroupAssignment {
                    groups: groups.iter().map(|group| *group as u64).collect(),
                })
                .collect(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergRewriteExecNode { input, assignments } = payload;
        let input = decode_plan(ctx, &input)?;
        let assignments = assignments
            .into_iter()
            .map(|assignment| {
                assignment
                    .groups
                    .into_iter()
                    .map(|group| {
                        usize::try_from(group).map_err(|error| {
                            plan_datafusion_err!("Invalid Iceberg rewrite group: {error}")
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(IcebergRewriteExec::try_new(input, assignments)?))
    }
}

impl PlanPayload for IcebergMetadataRelationExec {
    super::extension::plan_variant!(IcebergMetadataRelationExec, IcebergMetadataRelation);
    type Payload = wire::IcebergMetadataRelationExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::IcebergMetadataRelationExecNode {
            schema: try_encode_schema(self.original_schema().as_ref())?,
            scan: self.serialized_scan()?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergMetadataRelationExecNode { schema, scan } = payload;
        let schema = Arc::new(try_decode_schema(&schema)?);
        Ok(Arc::new(IcebergMetadataRelationExec::try_from_serialized(
            schema, &scan,
        )?))
    }
}

impl PlanPayload for IcebergMetadataScanExec {
    super::extension::plan_variant!(IcebergMetadataScanExec, IcebergMetadataScan);
    type Payload = wire::IcebergMetadataScanExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, Arc::clone(self.input()))?;
        Ok(wire::IcebergMetadataScanExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergMetadataScanExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(IcebergMetadataScanExec::new(input)))
    }
}

impl PlanPayload for IcebergDeleteApplyExec {
    super::extension::plan_variant!(IcebergDeleteApplyExec, IcebergDeleteApply);
    type Payload = wire::IcebergDeleteApplyExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let positional_deletes_json =
            serde_json::to_string(self.positional_deletes()).map_err(|e| {
                plan_datafusion_err!("failed to encode positional delete descriptors: {e}")
            })?;
        let equality_deletes_json =
            serde_json::to_string(self.equality_deletes()).map_err(|e| {
                plan_datafusion_err!("failed to encode equality delete descriptors: {e}")
            })?;
        let iceberg_schema_json = serde_json::to_string(self.iceberg_schema())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg schema: {e}"))?;
        let input_file_projection =
            try_encode_physical_projection_exprs(self.input_file_projection(), ctx)?;
        Ok(wire::IcebergDeleteApplyExecNode {
            input,
            data_file_path: self.data_file_path().to_string(),
            positional_deletes_json,
            equality_deletes_json,
            table_url: self.table_url().to_string(),
            iceberg_schema_json,
            input_file_projection,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergDeleteApplyExecNode {
            input,
            data_file_path,
            positional_deletes_json,
            equality_deletes_json,
            table_url,
            iceberg_schema_json,
            input_file_projection,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let positional_deletes: Vec<sail_iceberg::spec::delete_index::PositionDeleteFile> =
            serde_json::from_str(&positional_deletes_json).map_err(|e| {
                plan_datafusion_err!("failed to decode positional delete descriptors: {e}")
            })?;
        let equality_deletes: Vec<sail_iceberg::spec::delete_index::EqualityDeleteFile> =
            serde_json::from_str(&equality_deletes_json).map_err(|e| {
                plan_datafusion_err!("failed to decode equality delete descriptors: {e}")
            })?;
        let iceberg_schema: sail_iceberg::spec::Schema = serde_json::from_str(&iceberg_schema_json)
            .map_err(|e| plan_datafusion_err!("failed to decode Iceberg schema: {e}"))?;
        let input_file_projection = try_decode_physical_projection_exprs(
            &input_file_projection,
            input.schema().as_ref(),
            ctx,
        )?;
        Ok(Arc::new(
            IcebergDeleteApplyExec::new(
                input,
                data_file_path,
                positional_deletes,
                equality_deletes,
                table_url,
                iceberg_schema,
            )
            .with_input_file_projection(input_file_projection)?,
        ))
    }
}

impl PlanPayload for IcebergMergeMetadataExec {
    super::extension::plan_variant!(IcebergMergeMetadataExec, IcebergMergeMetadata);
    type Payload = wire::IcebergMergeMetadataExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::IcebergMergeMetadataExecNode {
            input,
            file_lineage: self
                .file_lineage()
                .iter()
                .map(|(path, lineage)| {
                    (
                        path.clone(),
                        wire::IcebergRowLineage {
                            first_row_id: lineage.first_row_id,
                            data_sequence_number: lineage.data_sequence_number,
                        },
                    )
                })
                .collect(),
            data_file_path: self.data_file_path().unwrap_or_default().to_string(),
            file_column_name: self.file_column_name().map(ToString::to_string),
            row_index_column_name: self.row_index_column_name().map(ToString::to_string),
            row_lineage: self.row_lineage().map(|lineage| wire::IcebergRowLineage {
                first_row_id: lineage.first_row_id,
                data_sequence_number: lineage.data_sequence_number,
            }),
            data_file_partition_spec_id: self.data_file_partition_spec_id(),
            data_file_metadata_json: self.data_file_metadata_json().map(ToString::to_string),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergMergeMetadataExecNode {
            input,
            data_file_path,
            file_column_name,
            row_index_column_name,
            data_file_partition_spec_id,
            data_file_metadata_json,
            row_lineage,
            file_lineage,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let merge_metadata = if data_file_path.is_empty() {
            IcebergMergeMetadataExec::try_new_partitioned_files(
                input,
                file_column_name.ok_or_else(|| {
                    plan_datafusion_err!(
                        "partitioned Iceberg merge metadata plan is missing file column"
                    )
                })?,
                row_index_column_name,
                file_lineage
                    .into_iter()
                    .map(|(path, lineage)| {
                        (
                            path,
                            sail_iceberg::physical_plan::RowLineage {
                                first_row_id: lineage.first_row_id,
                                data_sequence_number: lineage.data_sequence_number,
                            },
                        )
                    })
                    .collect(),
            )?
        } else {
            IcebergMergeMetadataExec::try_new(
                input,
                data_file_path,
                data_file_partition_spec_id.ok_or_else(|| {
                    plan_datafusion_err!("Iceberg merge metadata plan is missing partition spec id")
                })?,
                data_file_metadata_json.ok_or_else(|| {
                    plan_datafusion_err!("Iceberg merge metadata plan is missing partition values")
                })?,
                file_column_name,
                row_index_column_name,
                row_lineage.map(|lineage| sail_iceberg::physical_plan::RowLineage {
                    first_row_id: lineage.first_row_id,
                    data_sequence_number: lineage.data_sequence_number,
                }),
            )?
        };
        Ok(Arc::new(merge_metadata))
    }
}

impl PlanPayload for IcebergEqualityDeleteWriterExec {
    super::extension::plan_variant!(IcebergEqualityDeleteWriterExec, IcebergEqualityDeleteWriter);
    type Payload = wire::IcebergEqualityDeleteWriterExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let table_properties_json =
            try_encode_json(self.table_properties(), "Iceberg table properties")?;
        let write_context_json = serde_json::to_string(self.write_context()).map_err(|error| {
            plan_datafusion_err!("failed to encode Iceberg write context: {error}")
        })?;
        Ok(wire::IcebergEqualityDeleteWriterExecNode {
            input,
            table_url: self.table_url().to_string(),
            table_properties_json,
            write_data_path: self.write_data_path().map(ToString::to_string),
            write_folder_storage_path: self.write_folder_storage_path().map(ToString::to_string),
            lakehouse_table_json: try_encode_lakehouse_table(self.lakehouse_table())?,
            write_context_json,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergEqualityDeleteWriterExecNode {
            input,
            table_url,
            table_properties_json,
            write_data_path,
            write_folder_storage_path,
            lakehouse_table_json,
            write_context_json,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let table_properties = try_decode_json(&table_properties_json, "Iceberg table properties")?;
        let lakehouse_table = try_decode_lakehouse_table(&lakehouse_table_json)?;
        if write_context_json.is_empty() {
            return plan_err!("Missing write_context for IcebergEqualityDeleteWriterExec");
        }
        let write_context: IcebergWriteContext = serde_json::from_str(&write_context_json)
            .map_err(|error| {
                plan_datafusion_err!("failed to decode Iceberg write context: {error}")
            })?;
        Ok(Arc::new(IcebergEqualityDeleteWriterExec::new(
            input,
            table_url,
            table_properties,
            write_data_path,
            write_folder_storage_path,
            write_context,
            lakehouse_table,
        )?))
    }
}

impl PlanPayload for IcebergProcedureExec {
    super::extension::plan_variant!(IcebergProcedureExec, IcebergProcedure);
    type Payload = wire::IcebergProcedureExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        self.validate()?;
        let call = serde_json::to_string(self.call())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg LakeProcedureCall: {e}"))?;
        let planned_table = self.serialized_table()?;
        let rewrite_data_files = self.serialized_rewrite_data_files()?;
        let input = self
            .input()
            .map(|input| encode_plan(ctx, Arc::clone(input)))
            .transpose()?
            .unwrap_or_default();
        Ok(wire::IcebergProcedureExecNode {
            call,
            planned_table,
            input,
            rewrite_data_files,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IcebergProcedureExecNode {
            call,
            planned_table,
            input,
            rewrite_data_files,
        } = payload;
        let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
            serde_json::from_str(&call).map_err(|e| {
                plan_datafusion_err!("failed to decode Iceberg LakeProcedureCall: {e}")
            })?;
        let input = if input.is_empty() {
            None
        } else {
            Some(decode_plan(ctx, &input)?)
        };
        let procedure = IcebergProcedureExec::try_new_from_serialized(
            call,
            &planned_table,
            &rewrite_data_files,
            input,
        )?;
        procedure.validate()?;
        Ok(Arc::new(procedure))
    }
}

impl PlanPayload for UnsupportedIcebergRowScanExec {
    super::extension::plan_variant!(
        UnsupportedIcebergRowScanExec,
        UnsupportedIcebergRowScanSchema
    );
    type Payload = Vec<u8>;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        try_encode_schema(self.schema().as_ref())
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(UnsupportedIcebergRowScanExec::new(Arc::new(
            try_decode_schema(&payload)?,
        ))))
    }
}

fn try_decode_iceberg_snapshot_update_kind(kind: i32) -> Result<SnapshotUpdateKind> {
    match wire::IcebergSnapshotUpdateKind::try_from(kind)
        .map_err(|_| plan_datafusion_err!("invalid Iceberg snapshot update kind"))?
    {
        wire::IcebergSnapshotUpdateKind::FastAppend => Ok(SnapshotUpdateKind::FastAppend),
        wire::IcebergSnapshotUpdateKind::FullOverwrite => Ok(SnapshotUpdateKind::FullOverwrite),
        wire::IcebergSnapshotUpdateKind::RowDelta => Ok(SnapshotUpdateKind::RowDelta),
        wire::IcebergSnapshotUpdateKind::CopyOnWrite => Ok(SnapshotUpdateKind::CopyOnWrite),
        wire::IcebergSnapshotUpdateKind::RewriteDataFiles => {
            Ok(SnapshotUpdateKind::RewriteDataFiles)
        }
        wire::IcebergSnapshotUpdateKind::RowLevelRewrite => Ok(SnapshotUpdateKind::RowLevelRewrite),
        wire::IcebergSnapshotUpdateKind::Truncate => Ok(SnapshotUpdateKind::Truncate),
        wire::IcebergSnapshotUpdateKind::Unspecified => {
            plan_err!("Iceberg snapshot update kind is unspecified")
        }
    }
}

fn try_encode_iceberg_snapshot_update_kind(kind: SnapshotUpdateKind) -> i32 {
    (match kind {
        SnapshotUpdateKind::Truncate => wire::IcebergSnapshotUpdateKind::Truncate,
        SnapshotUpdateKind::FastAppend => wire::IcebergSnapshotUpdateKind::FastAppend,
        SnapshotUpdateKind::FullOverwrite => wire::IcebergSnapshotUpdateKind::FullOverwrite,
        SnapshotUpdateKind::RowDelta => wire::IcebergSnapshotUpdateKind::RowDelta,
        SnapshotUpdateKind::CopyOnWrite => wire::IcebergSnapshotUpdateKind::CopyOnWrite,
        SnapshotUpdateKind::RewriteDataFiles => wire::IcebergSnapshotUpdateKind::RewriteDataFiles,
        SnapshotUpdateKind::RowLevelRewrite => wire::IcebergSnapshotUpdateKind::RowLevelRewrite,
    }) as i32
}

impl ExprPayload for IcebergPartitionTransformExpr {
    super::extension::expr_variant!(IcebergPartitionTransformExpr, IcebergPartitionTransform);
    type Payload = wire::IcebergPartitionTransformExprNode;
    fn encode_payload(&self) -> Result<Self::Payload> {
        if self.transform() == IcebergTransform::Unknown {
            return plan_err!("cannot encode unknown Iceberg partition transform");
        }
        Ok(wire::IcebergPartitionTransformExprNode {
            transform: self.transform().to_string(),
        })
    }
    fn decode_payload(
        node: Self::Payload,
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if inputs.len() != 1 {
            return plan_err!(
                "IcebergPartitionTransformExpr expects exactly one input, got {}",
                inputs.len()
            );
        }
        let transform = node
            .transform
            .parse::<IcebergTransform>()
            .map_err(|error| {
                plan_datafusion_err!("failed to decode Iceberg partition transform: {error}")
            })?;
        if transform == IcebergTransform::Unknown {
            return plan_err!(
                "unsupported Iceberg partition transform: {}",
                node.transform
            );
        }
        Ok(Arc::new(IcebergPartitionTransformExpr::new(
            Arc::clone(&inputs[0]),
            transform,
        )))
    }
}
