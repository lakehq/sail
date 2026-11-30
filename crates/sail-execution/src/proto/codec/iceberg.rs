// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::PhysicalProtoConverterExtension;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergDiscoveryExec,
    IcebergEqualityDeleteWriterExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergMergeMetadataExec, IcebergMetadataRelationExec, IcebergMetadataScanExec,
    IcebergProcedureExec, IcebergRewriteExec, IcebergScanByDataFilesExec, IcebergWriterExec,
};
use sail_iceberg::{IcebergWriteContext, IcebergWriterExecOptions, SnapshotUpdateKind};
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
    pub(super) fn decode_iceberg_writer(
        &self,
        node: r#gen::IcebergWriterExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergWriterExecNode {
            input,
            table_url,
            partition_columns,
            sink_mode,
            table_exists,
            options,
            lakehouse_table_json,
            row_level_mode,
            write_context_json,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let sink_mode = match sink_mode {
            Some(mode) => mode,
            None => return plan_err!("Missing sink_mode for IcebergWriterExec"),
        };
        let sink_mode = self.try_decode_physical_sink_mode(&sink_mode)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let partition_columns = partition_columns
            .into_iter()
            .map(|field| self.try_decode_catalog_partition_field(&field))
            .collect::<Result<Vec<_>>>()?;
        let mut options = if options.is_empty() {
            IcebergWriterExecOptions::default()
        } else {
            serde_json::from_str(&options)
                .map_err(|e| plan_datafusion_err!("failed to decode Iceberg options: {e}"))?
        };
        if let Some(lakehouse_table) = self.try_decode_lakehouse_table(&lakehouse_table_json)? {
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
            .map(r#gen::IcebergRowLevelWriteMode::try_from)
            .transpose()
            .map_err(|error| {
                plan_datafusion_err!("Invalid Iceberg row-level write mode: {error}")
            })?;
        let writer = if mode == Some(r#gen::IcebergRowLevelWriteMode::CopyOnWrite) {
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
        } else if mode == Some(r#gen::IcebergRowLevelWriteMode::MergeOnRead) {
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

    pub(super) fn decode_iceberg_commit(
        &self,
        node: r#gen::IcebergCommitExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergCommitExecNode {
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
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
        let snapshot_update_kind =
            Self::try_decode_iceberg_snapshot_update_kind(snapshot_update_kind)?;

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
        use r#gen::iceberg_commit_exec_node::Output;
        let commit = match output {
            Some(Output::CommandOutput(output)) => {
                let output = Self::try_decode_command_output(output)?;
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

    pub(super) fn decode_iceberg_manifest_scan(
        &self,
        node: r#gen::IcebergManifestScanExecNode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergManifestScanExecNode {
            table_url,
            snapshot_json,
            pruning_json,
        } = node;
        let snapshot: sail_iceberg::spec::Snapshot = serde_json::from_str(&snapshot_json)
            .map_err(|e| plan_datafusion_err!("failed to decode Iceberg snapshot: {e}"))?;
        let pruning = serde_json::from_str(&pruning_json)
            .map_err(|error| plan_datafusion_err!("failed to decode Iceberg pruning: {error}"))?;
        Ok(Arc::new(IcebergManifestScanExec::new(
            table_url, snapshot, pruning,
        )))
    }

    pub(super) fn decode_iceberg_discovery(
        &self,
        node: r#gen::IcebergDiscoveryExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergDiscoveryExecNode {
            input,
            table_url,
            snapshot_id,
            input_partition_scan,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        Ok(Arc::new(IcebergDiscoveryExec::new(
            input,
            table_url,
            snapshot_id,
            input_partition_scan,
        )?))
    }

    pub(super) fn decode_iceberg_scan_by_data_files(
        &self,
        node: r#gen::IcebergScanByDataFilesExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergScanByDataFilesExecNode {
            input,
            table_url,
            file_schema,
            projection,
            has_projection,
            predicate,
            limit,
            input_file_projection,
            preserve_file_groups,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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
            .map(|predicate| {
                try_decode_physical_expr_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &predicate,
                    &file_schema,
                )
            })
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
        let input_file_projection = self.try_decode_physical_projection_exprs(
            &input_file_projection,
            scan.scan_output_schema(),
            ctx,
            proto_converter,
        )?;
        let scan = scan.with_input_file_projection(input_file_projection)?;
        Ok(Arc::new(if preserve_file_groups {
            scan.preserve_file_groups()
        } else {
            scan
        }))
    }

    pub(super) fn decode_iceberg_file_tasks(
        &self,
        node: r#gen::IcebergFileTasksExecNode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergFileTasksExecNode { groups } = node;
        Ok(Arc::new(IcebergFileTasksExec::try_from_serialized(
            &groups,
        )?))
    }

    pub(super) fn decode_iceberg_rewrite(
        &self,
        node: r#gen::IcebergRewriteExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergRewriteExecNode { input, assignments } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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

    pub(super) fn decode_iceberg_metadata_relation(
        &self,
        node: r#gen::IcebergMetadataRelationExecNode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergMetadataRelationExecNode { schema, scan } = node;
        let schema = Arc::new(try_decode_schema(&schema)?);
        Ok(Arc::new(IcebergMetadataRelationExec::try_from_serialized(
            schema, &scan,
        )?))
    }

    pub(super) fn decode_iceberg_metadata_scan(
        &self,
        node: r#gen::IcebergMetadataScanExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergMetadataScanExecNode { input } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        Ok(Arc::new(IcebergMetadataScanExec::new(input)))
    }

    pub(super) fn decode_iceberg_delete_apply(
        &self,
        node: r#gen::IcebergDeleteApplyExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergDeleteApplyExecNode {
            input,
            data_file_path,
            positional_deletes_json,
            equality_deletes_json,
            table_url,
            iceberg_schema_json,
            input_file_projection,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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
        let input_file_projection = self.try_decode_physical_projection_exprs(
            &input_file_projection,
            input.schema().as_ref(),
            ctx,
            proto_converter,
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

    pub(super) fn decode_iceberg_merge_metadata(
        &self,
        node: r#gen::IcebergMergeMetadataExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergMergeMetadataExecNode {
            input,
            data_file_path,
            file_column_name,
            row_index_column_name,
            data_file_partition_spec_id,
            data_file_metadata_json,
            row_lineage,
            file_lineage,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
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

    pub(super) fn decode_iceberg_equality_delete_writer(
        &self,
        node: r#gen::IcebergEqualityDeleteWriterExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergEqualityDeleteWriterExecNode {
            input,
            table_url,
            table_properties_json,
            write_data_path,
            write_folder_storage_path,
            lakehouse_table_json,
            write_context_json,
        } = node;
        let input = try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
        let table_url = Url::parse(&table_url)
            .map_err(|e| plan_datafusion_err!("failed to parse table URL: {e}"))?;
        let table_properties =
            self.try_decode_json(&table_properties_json, "Iceberg table properties")?;
        let lakehouse_table = self.try_decode_lakehouse_table(&lakehouse_table_json)?;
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

    pub(super) fn decode_iceberg_procedure(
        &self,
        node: r#gen::IcebergProcedureExecNode,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::IcebergProcedureExecNode {
            call,
            planned_table,
            input,
            rewrite_data_files,
        } = node;
        let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
            serde_json::from_str(&call).map_err(|e| {
                plan_datafusion_err!("failed to decode Iceberg LakeProcedureCall: {e}")
            })?;
        let input = if input.is_empty() {
            None
        } else {
            Some(try_decode_physical_plan_with_converter(
                ctx,
                self,
                proto_converter,
                &input,
            )?)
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

    pub(super) fn encode_iceberg_writer(
        &self,
        iceberg_writer_exec: &IcebergWriterExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            iceberg_writer_exec.input().clone(),
        )?;
        let sink_mode = self.try_encode_physical_sink_mode(iceberg_writer_exec.sink_mode())?;
        let options = serde_json::to_string(iceberg_writer_exec.options())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg options: {e}"))?;
        let write_context_json = serde_json::to_string(iceberg_writer_exec.write_context())
            .map_err(|error| {
                plan_datafusion_err!("failed to encode Iceberg write context: {error}")
            })?;
        Ok(NodeKind::IcebergWriter(r#gen::IcebergWriterExecNode {
            input,
            table_url: iceberg_writer_exec.table_url().to_string(),
            partition_columns: iceberg_writer_exec
                .partition_columns()
                .iter()
                .map(|field| self.try_encode_catalog_partition_field(field))
                .collect::<Result<Vec<_>>>()?,
            sink_mode: Some(sink_mode),
            table_exists: iceberg_writer_exec.table_exists(),
            options,
            lakehouse_table_json: self
                .try_encode_lakehouse_table(iceberg_writer_exec.lakehouse_table())?,
            row_level_mode: iceberg_writer_exec.row_level_mode().map(|mode| match mode {
                sail_common_datafusion::datasource::RowLevelWriteMode::CopyOnWrite => {
                    r#gen::IcebergRowLevelWriteMode::CopyOnWrite as i32
                }
                sail_common_datafusion::datasource::RowLevelWriteMode::MergeOnRead => {
                    r#gen::IcebergRowLevelWriteMode::MergeOnRead as i32
                }
            }),
            write_context_json,
        }))
    }

    pub(super) fn encode_iceberg_commit(
        &self,
        iceberg_commit_exec: &IcebergCommitExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            iceberg_commit_exec.input().clone(),
        )?;
        let expected_snapshot_id = iceberg_commit_exec.expected_snapshot_id();
        Ok(NodeKind::IcebergCommit(r#gen::IcebergCommitExecNode {
                input,
                table_url: iceberg_commit_exec.table_url().to_string(),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(iceberg_commit_exec.lakehouse_table())?,
                validate_read_snapshot: expected_snapshot_id.is_some(),
                expected_snapshot_id: expected_snapshot_id.flatten(),
                snapshot_update_kind: Self::try_encode_iceberg_snapshot_update_kind(
                    iceberg_commit_exec.snapshot_update_kind(),
                ),
                dynamic_partition_overwrite: iceberg_commit_exec.dynamic_partition_overwrite(),
                removed_data_file_paths: iceberg_commit_exec.removed_data_file_paths().to_vec(),
                table_replacement_json: iceberg_commit_exec.table_replacement().map(serde_json::to_string)
                    .transpose().map_err(|error| plan_datafusion_err!("failed to encode Iceberg replacement: {error}"))?,
                output: Some(match iceberg_commit_exec.output() {
                    sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::Command(output) =>
                        r#gen::iceberg_commit_exec_node::Output::CommandOutput(Self::encode_command_output(*output)),
                    sail_iceberg::physical_plan::commit::commit_exec::CommitOutput::RewriteDataFiles {
                        rewritten_data_files_count, rewritten_bytes_count, starting_sequence_number,
                    } => r#gen::iceberg_commit_exec_node::Output::RewriteDataFilesOutput(r#gen::IcebergRewriteDataFilesOutput {
                        schema: try_encode_schema(&iceberg_commit_exec.schema())?,
                        rewritten_data_files_count: *rewritten_data_files_count,
                        rewritten_bytes_count: *rewritten_bytes_count,
                        starting_sequence_number: *starting_sequence_number,
                    }),
                }),
            }))
    }

    pub(super) fn encode_iceberg_manifest_scan(
        &self,
        manifest_scan: &IcebergManifestScanExec,
    ) -> Result<NodeKind> {
        let snapshot_json = serde_json::to_string(manifest_scan.snapshot())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg snapshot: {e}"))?;
        Ok(NodeKind::IcebergManifestScan(
            r#gen::IcebergManifestScanExecNode {
                table_url: manifest_scan.table_url().to_string(),
                snapshot_json,
                pruning_json: serde_json::to_string(manifest_scan.pruning()).map_err(|error| {
                    plan_datafusion_err!("failed to encode Iceberg pruning: {error}")
                })?,
            },
        ))
    }

    pub(super) fn encode_iceberg_discovery(
        &self,
        discovery: &IcebergDiscoveryExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            discovery.input().clone(),
        )?;
        Ok(NodeKind::IcebergDiscovery(
            r#gen::IcebergDiscoveryExecNode {
                input,
                table_url: discovery.table_url().to_string(),
                snapshot_id: discovery.snapshot_id(),
                input_partition_scan: discovery.input_partition_scan(),
            },
        ))
    }

    pub(super) fn encode_iceberg_scan_by_data_files(
        &self,
        scan_by_files: &IcebergScanByDataFilesExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            scan_by_files.input().clone(),
        )?;
        let file_schema = try_encode_schema(scan_by_files.file_schema().as_ref())?;
        Ok(NodeKind::IcebergScanByDataFiles(
            r#gen::IcebergScanByDataFilesExecNode {
                input,
                table_url: scan_by_files.table_url().to_string(),
                file_schema,
                projection: scan_by_files
                    .projection()
                    .map(|projection| projection.iter().map(|index| *index as u64).collect())
                    .unwrap_or_default(),
                has_projection: scan_by_files.projection().is_some(),
                predicate: scan_by_files
                    .predicate()
                    .map(|predicate| {
                        try_encode_physical_expr_with_converter(self, proto_converter, predicate)
                    })
                    .transpose()?,
                limit: scan_by_files.limit().map(|limit| limit as u64),
                input_file_projection: self.try_encode_physical_projection_exprs(
                    scan_by_files.input_file_projection(),
                    proto_converter,
                )?,
                preserve_file_groups: scan_by_files.preserves_file_groups(),
            },
        ))
    }

    pub(super) fn encode_iceberg_file_tasks(
        &self,
        tasks: &IcebergFileTasksExec,
    ) -> Result<NodeKind> {
        Ok(NodeKind::IcebergFileTasks(
            r#gen::IcebergFileTasksExecNode {
                groups: tasks.serialized_groups()?,
            },
        ))
    }

    pub(super) fn encode_iceberg_rewrite(
        &self,
        rewrite: &IcebergRewriteExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        Ok(NodeKind::IcebergRewrite(r#gen::IcebergRewriteExecNode {
            input: try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                rewrite.input().clone(),
            )?,
            assignments: rewrite
                .assignments()
                .iter()
                .map(|groups| r#gen::IcebergRewriteGroupAssignment {
                    groups: groups.iter().map(|group| *group as u64).collect(),
                })
                .collect(),
        }))
    }

    pub(super) fn encode_iceberg_metadata_relation(
        &self,
        relation: &IcebergMetadataRelationExec,
    ) -> Result<NodeKind> {
        Ok(NodeKind::IcebergMetadataRelation(
            r#gen::IcebergMetadataRelationExecNode {
                schema: try_encode_schema(relation.original_schema().as_ref())?,
                scan: relation.serialized_scan()?,
            },
        ))
    }

    pub(super) fn encode_iceberg_metadata_scan(
        &self,
        metadata_scan: &IcebergMetadataScanExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            Arc::clone(metadata_scan.input()),
        )?;
        Ok(NodeKind::IcebergMetadataScan(
            r#gen::IcebergMetadataScanExecNode { input },
        ))
    }

    pub(super) fn encode_iceberg_delete_apply(
        &self,
        delete_apply: &IcebergDeleteApplyExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            delete_apply.input().clone(),
        )?;
        let positional_deletes_json = serde_json::to_string(delete_apply.positional_deletes())
            .map_err(|e| {
                plan_datafusion_err!("failed to encode positional delete descriptors: {e}")
            })?;
        let equality_deletes_json = serde_json::to_string(delete_apply.equality_deletes())
            .map_err(|e| {
                plan_datafusion_err!("failed to encode equality delete descriptors: {e}")
            })?;
        let iceberg_schema_json = serde_json::to_string(delete_apply.iceberg_schema())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg schema: {e}"))?;
        let input_file_projection = self.try_encode_physical_projection_exprs(
            delete_apply.input_file_projection(),
            proto_converter,
        )?;
        Ok(NodeKind::IcebergDeleteApply(
            r#gen::IcebergDeleteApplyExecNode {
                input,
                data_file_path: delete_apply.data_file_path().to_string(),
                positional_deletes_json,
                equality_deletes_json,
                table_url: delete_apply.table_url().to_string(),
                iceberg_schema_json,
                input_file_projection,
            },
        ))
    }

    pub(super) fn encode_iceberg_merge_metadata(
        &self,
        merge_metadata: &IcebergMergeMetadataExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            merge_metadata.input().clone(),
        )?;
        Ok(NodeKind::IcebergMergeMetadata(
            r#gen::IcebergMergeMetadataExecNode {
                input,
                file_lineage: merge_metadata
                    .file_lineage()
                    .iter()
                    .map(|(path, lineage)| {
                        (
                            path.clone(),
                            r#gen::IcebergRowLineage {
                                first_row_id: lineage.first_row_id,
                                data_sequence_number: lineage.data_sequence_number,
                            },
                        )
                    })
                    .collect(),
                data_file_path: merge_metadata
                    .data_file_path()
                    .unwrap_or_default()
                    .to_string(),
                file_column_name: merge_metadata.file_column_name().map(ToString::to_string),
                row_index_column_name: merge_metadata
                    .row_index_column_name()
                    .map(ToString::to_string),
                row_lineage: merge_metadata
                    .row_lineage()
                    .map(|lineage| r#gen::IcebergRowLineage {
                        first_row_id: lineage.first_row_id,
                        data_sequence_number: lineage.data_sequence_number,
                    }),
                data_file_partition_spec_id: merge_metadata.data_file_partition_spec_id(),
                data_file_metadata_json: merge_metadata
                    .data_file_metadata_json()
                    .map(ToString::to_string),
            },
        ))
    }

    pub(super) fn encode_iceberg_equality_delete_writer(
        &self,
        equality_writer: &IcebergEqualityDeleteWriterExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        let input = try_encode_physical_plan_with_converter(
            self,
            proto_converter,
            equality_writer.input().clone(),
        )?;
        let table_properties_json = self.try_encode_json(
            equality_writer.table_properties(),
            "Iceberg table properties",
        )?;
        let write_context_json =
            serde_json::to_string(equality_writer.write_context()).map_err(|error| {
                plan_datafusion_err!("failed to encode Iceberg write context: {error}")
            })?;
        Ok(NodeKind::IcebergEqualityDeleteWriter(
            r#gen::IcebergEqualityDeleteWriterExecNode {
                input,
                table_url: equality_writer.table_url().to_string(),
                table_properties_json,
                write_data_path: equality_writer.write_data_path().map(ToString::to_string),
                write_folder_storage_path: equality_writer
                    .write_folder_storage_path()
                    .map(ToString::to_string),
                lakehouse_table_json: self
                    .try_encode_lakehouse_table(equality_writer.lakehouse_table())?,
                write_context_json,
            },
        ))
    }

    pub(super) fn encode_iceberg_procedure(
        &self,
        procedure_exec: &IcebergProcedureExec,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<NodeKind> {
        procedure_exec.validate()?;
        let call = serde_json::to_string(procedure_exec.call())
            .map_err(|e| plan_datafusion_err!("failed to encode Iceberg LakeProcedureCall: {e}"))?;
        let planned_table = procedure_exec.serialized_table()?;
        let rewrite_data_files = procedure_exec.serialized_rewrite_data_files()?;
        let input = procedure_exec
            .input()
            .map(|input| {
                try_encode_physical_plan_with_converter(self, proto_converter, Arc::clone(input))
            })
            .transpose()?
            .unwrap_or_default();
        Ok(NodeKind::IcebergProcedure(
            r#gen::IcebergProcedureExecNode {
                call,
                planned_table,
                input,
                rewrite_data_files,
            },
        ))
    }

    fn try_decode_iceberg_snapshot_update_kind(kind: i32) -> Result<SnapshotUpdateKind> {
        match r#gen::IcebergSnapshotUpdateKind::try_from(kind)
            .map_err(|_| plan_datafusion_err!("invalid Iceberg snapshot update kind"))?
        {
            r#gen::IcebergSnapshotUpdateKind::FastAppend => Ok(SnapshotUpdateKind::FastAppend),
            r#gen::IcebergSnapshotUpdateKind::FullOverwrite => {
                Ok(SnapshotUpdateKind::FullOverwrite)
            }
            r#gen::IcebergSnapshotUpdateKind::RowDelta => Ok(SnapshotUpdateKind::RowDelta),
            r#gen::IcebergSnapshotUpdateKind::CopyOnWrite => Ok(SnapshotUpdateKind::CopyOnWrite),
            r#gen::IcebergSnapshotUpdateKind::RewriteDataFiles => {
                Ok(SnapshotUpdateKind::RewriteDataFiles)
            }
            r#gen::IcebergSnapshotUpdateKind::RowLevelRewrite => {
                Ok(SnapshotUpdateKind::RowLevelRewrite)
            }
            r#gen::IcebergSnapshotUpdateKind::Truncate => Ok(SnapshotUpdateKind::Truncate),
            r#gen::IcebergSnapshotUpdateKind::Unspecified => {
                plan_err!("Iceberg snapshot update kind is unspecified")
            }
        }
    }

    fn try_encode_iceberg_snapshot_update_kind(kind: SnapshotUpdateKind) -> i32 {
        (match kind {
            SnapshotUpdateKind::Truncate => r#gen::IcebergSnapshotUpdateKind::Truncate,
            SnapshotUpdateKind::FastAppend => r#gen::IcebergSnapshotUpdateKind::FastAppend,
            SnapshotUpdateKind::FullOverwrite => r#gen::IcebergSnapshotUpdateKind::FullOverwrite,
            SnapshotUpdateKind::RowDelta => r#gen::IcebergSnapshotUpdateKind::RowDelta,
            SnapshotUpdateKind::CopyOnWrite => r#gen::IcebergSnapshotUpdateKind::CopyOnWrite,
            SnapshotUpdateKind::RewriteDataFiles => {
                r#gen::IcebergSnapshotUpdateKind::RewriteDataFiles
            }
            SnapshotUpdateKind::RowLevelRewrite => {
                r#gen::IcebergSnapshotUpdateKind::RowLevelRewrite
            }
        }) as i32
    }
}
