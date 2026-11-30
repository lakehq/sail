// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::datasource::physical_plan::FileSink;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_expr::{Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::PhysicalProtoConverterExtension;
use datafusion_proto::protobuf::{JoinType as ProtoJoinType, PhysicalSortExprNode};
use prost::Message;
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_common_datafusion::lakeprocedure::LakeProcedureRootPlacement;
use sail_data_source::formats::console::ConsoleSinkExec;
use sail_data_source::formats::noop::NoopSinkExec;
use sail_data_source::formats::python::{
    PythonDataSourceExec, PythonDataSourceWriteCommitExec, PythonDataSourceWriteExec,
};
use sail_data_source::formats::rate::RateSourceExec;
use sail_data_source::formats::socket::SocketSourceExec;
use sail_data_source::formats::text::writer::TextSink;
use sail_data_source::listing::delete::FileDeleteExec;
use sail_data_source::listing::partition_write::HivePartitionWriteExec;
use sail_delta_lake::physical_plan::{
    DeletionVectorRowsWriterExec, DeltaCommitExec, DeltaDiscoveryExec, DeltaLogReplayExec,
    DeltaMetadataStatsExec, DeltaRemoveActionsExec, DeltaScanByAddsExec, DeltaWriterExec,
};
use sail_iceberg::physical_plan::merge_metadata_exec::UnsupportedIcebergRowScanExec;
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergDiscoveryExec,
    IcebergEqualityDeleteWriterExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergMergeMetadataExec, IcebergMetadataRelationExec, IcebergMetadataScanExec,
    IcebergProcedureExec, IcebergRewriteExec, IcebergScanByDataFilesExec, IcebergWriterExec,
};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::data_source::RemoteDataSourceExec;
use sail_physical_plan::lake_procedure::LakeProcedureExec;
use sail_physical_plan::map_partitions::MapPartitionsExec;
use sail_physical_plan::merge_cardinality_check::MergeCardinalityCheckExec;
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::range_sample::{RangePartitionResampleExec, RangePartitionSampleExec};
use sail_physical_plan::range_split::{
    RangeChannelExec, RangeResampleDecisionExec, RangeResampleExec, RangeSplitPointsExec,
};
use sail_physical_plan::remote_checkpoint::{
    RemoteCheckpointCommitExec, RemoteCheckpointWriteExec,
};
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::seeded_random::SeededRandomExec;
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_physical_plan::streaming::collector::StreamCollectorExec;
use sail_physical_plan::streaming::filter::StreamFilterExec;
use sail_physical_plan::streaming::limit::StreamLimitExec;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;
use sail_physical_plan::tail::TailExec;

use super::RemoteExecutionCodec;
use super::plan_properties::{encode_range_sample_options, uses_stage_scalar};
use crate::plan::r#gen::ExtendedPhysicalPlanNode;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::{StageInputExec, r#gen};
use crate::proto::encode::{
    physical_expr_to_proto_with_converter, try_encode_field_ref, try_encode_message,
    try_encode_physical_expr_with_converter, try_encode_physical_plan_with_converter,
    try_encode_schema,
};

impl RemoteExecutionCodec {
    pub(super) fn encode_plan(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let node_kind = if let Some(range) = node.downcast_ref::<RangeExec>() {
            let schema = try_encode_schema(range.original_schema().as_ref())?;
            let projection = self.try_encode_projection(range.projection())?;
            NodeKind::Range(r#gen::RangeExecNode {
                start: range.range().start,
                end: range.range().end,
                step: range.range().step,
                num_partitions: range.num_partitions() as u64,
                schema,
                projection,
            })
        } else if let Some(show_string) = node.downcast_ref::<ShowStringExec>() {
            let schema = try_encode_schema(show_string.schema().as_ref())?;
            NodeKind::ShowString(r#gen::ShowStringExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    show_string.input().clone(),
                )?,
                names: show_string.names().to_vec(),
                limit: show_string.limit() as u64,
                style: self.try_encode_show_string_style(show_string.format().style())?,
                truncate: show_string.format().truncate() as u64,
                schema,
                timezone: show_string.format().timezone().map(|x| x.to_string()),
            })
        } else if let Some(stage_input) = node.downcast_ref::<StageInputExec<usize>>() {
            let eq_properties = self.try_encode_equivalence_properties(
                stage_input.properties().equivalence_properties(),
                proto_converter,
            )?;
            let partitioning = stage_input.properties().output_partitioning();
            let partitioning = match partitioning {
                Partitioning::Hash(exprs, count) if exprs.iter().any(uses_stage_scalar) => self
                    .try_encode_partitioning(
                        &Partitioning::UnknownPartitioning(*count),
                        proto_converter,
                    )?,
                _ => self.try_encode_partitioning(partitioning, proto_converter)?,
            };
            let bounded = match stage_input.properties().boundedness {
                Boundedness::Bounded => true,
                Boundedness::Unbounded {
                    requires_infinite_memory: _,
                } => false,
            };
            NodeKind::StageInput(r#gen::StageInputExecNode {
                input: *stage_input.input() as u64,
                eq_properties: Some(eq_properties),
                partitioning,
                bounded,
            })
        } else if let Some(system_table) = node.downcast_ref::<SystemTableExec>() {
            let table = serde_json::to_string(&system_table.table())
                .map_err(|e| plan_datafusion_err!("{e}"))?;
            let projection = system_table
                .projection()
                .map(|x| r#gen::PhysicalProjection {
                    columns: x.iter().map(|c| *c as u64).collect(),
                });
            let filters = system_table
                .filters()
                .iter()
                .map(|expr| try_encode_physical_expr_with_converter(self, proto_converter, expr))
                .collect::<Result<_>>()?;
            let fetch = system_table.fetch().map(|f| f as u64);
            NodeKind::SystemTable(r#gen::SystemTableExecNode {
                table,
                projection,
                filters,
                fetch,
            })
        } else if let Some(tail) = node.downcast_ref::<TailExec>() {
            NodeKind::Tail(r#gen::TailExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    tail.input().clone(),
                )?,
                fetch: tail.fetch() as u64,
            })
        } else if let Some(schema_pivot) = node.downcast_ref::<SchemaPivotExec>() {
            let schema = try_encode_schema(schema_pivot.schema().as_ref())?;
            NodeKind::SchemaPivot(r#gen::SchemaPivotExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    schema_pivot.input().clone(),
                )?,
                names: schema_pivot.names().to_vec(),
                schema,
            })
        } else if let Some(map_partitions) = node.downcast_ref::<MapPartitionsExec>() {
            let udf = self.try_encode_stream_udf(map_partitions.udf().as_ref())?;
            let schema = try_encode_schema(map_partitions.schema().as_ref())?;
            NodeKind::MapPartitions(r#gen::MapPartitionsExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    map_partitions.input().clone(),
                )?,
                udf: Some(udf),
                schema,
            })
        } else if let Some(checkpoint) = node.downcast_ref::<RemoteCheckpointWriteExec>() {
            NodeKind::RemoteCheckpointWrite(r#gen::RemoteCheckpointWriteExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    checkpoint.input().clone(),
                )?,
                object_store_url: checkpoint.object_store_url().as_str().to_string(),
                prefix: checkpoint.prefix().to_string(),
                storage_schema: try_encode_schema(checkpoint.storage_schema().as_ref())?,
                input_ordering: checkpoint
                    .input_ordering()
                    .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
                    .transpose()?,
            })
        } else if let Some(checkpoint) = node.downcast_ref::<RemoteCheckpointCommitExec>() {
            NodeKind::RemoteCheckpointCommit(r#gen::RemoteCheckpointCommitExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    checkpoint.input().clone(),
                )?,
                relation_id: checkpoint.relation_id().to_string(),
                object_store_url: checkpoint.object_store_url().as_str().to_string(),
                prefix: checkpoint.prefix().to_string(),
                logical_schema: try_encode_schema(checkpoint.logical_schema().as_ref())?,
                storage_schema: try_encode_schema(checkpoint.storage_schema().as_ref())?,
                output_partitioning: self.try_encode_partitioning(
                    checkpoint.checkpoint_partitioning(),
                    proto_converter,
                )?,
                output_ordering: checkpoint
                    .checkpoint_ordering()
                    .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
                    .transpose()?,
            })
        } else if let Some(work_table) = node.downcast_ref::<WorkTableExec>() {
            let name = work_table.name().to_string();
            let schema = try_encode_schema(work_table.schema().as_ref())?;
            NodeKind::WorkTable(r#gen::WorkTableExecNode { name, schema })
        } else if let Some(recursive_query) = node.downcast_ref::<RecursiveQueryExec>() {
            let name = recursive_query.name().to_string();
            let static_term = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                recursive_query.static_term().clone(),
            )?;
            let recursive_term = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                recursive_query.recursive_term().clone(),
            )?;
            let is_distinct = recursive_query.is_distinct();
            let output_schema = try_encode_schema(recursive_query.schema().as_ref())?;
            NodeKind::RecursiveQuery(r#gen::RecursiveQueryExecNode {
                name,
                static_term,
                recursive_term,
                is_distinct,
                output_schema,
            })
        } else if let Some(sort_merge_join) = node.downcast_ref::<SortMergeJoinExec>() {
            let left = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sort_merge_join.left().clone(),
            )?;
            let right = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sort_merge_join.right().clone(),
            )?;
            let on: Vec<r#gen::JoinOn> = sort_merge_join
                .on()
                .iter()
                .map(|(left, right)| {
                    let left =
                        try_encode_physical_expr_with_converter(self, proto_converter, left)?;
                    let right =
                        try_encode_physical_expr_with_converter(self, proto_converter, right)?;
                    Ok(r#gen::JoinOn { left, right })
                })
                .collect::<Result<_>>()?;
            let filter = sort_merge_join
                .filter()
                .as_ref()
                .map(|join_filter| {
                    let expression = try_encode_physical_expr_with_converter(
                        self,
                        proto_converter,
                        join_filter.expression(),
                    )?;
                    let column_indices = join_filter
                        .column_indices()
                        .iter()
                        .map(|i| {
                            let index = i.index as u32;
                            let side: gen_datafusion_common::JoinSide = i.side.into();
                            let side = side.as_str_name().to_string();
                            r#gen::ColumnIndex { index, side }
                        })
                        .collect();
                    let schema = try_encode_schema(join_filter.schema())?;
                    Ok(r#gen::JoinFilter {
                        expression,
                        column_indices,
                        schema,
                    })
                })
                .map_or(Ok(None), |v: Result<r#gen::JoinFilter>| v.map(Some))?;
            let join_type = ProtoJoinType::from(sort_merge_join.join_type());
            let join_type = join_type.as_str_name().to_string();
            let sort_options = sort_merge_join
                .sort_options()
                .iter()
                .map(|x| r#gen::SortOptions {
                    descending: x.descending,
                    nulls_first: x.nulls_first,
                })
                .collect();
            let null_equals_null = match sort_merge_join.null_equality() {
                datafusion::common::NullEquality::NullEqualsNull => true,
                datafusion::common::NullEquality::NullEqualsNothing => false,
            };
            NodeKind::SortMergeJoin(r#gen::SortMergeJoinExecNode {
                left,
                right,
                on,
                filter,
                join_type,
                sort_options,
                null_equals_null,
            })
        } else if let Some(partial_sort) = node.downcast_ref::<PartialSortExec>() {
            let expr = Some(self.try_encode_lex_ordering(partial_sort.expr(), proto_converter)?);
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                partial_sort.input().clone(),
            )?;
            let common_prefix_length = partial_sort.common_prefix_length() as u64;
            NodeKind::PartialSort(r#gen::PartialSortExecNode {
                expr,
                input,
                common_prefix_length,
            })
        } else if let Some(top_k) = node.downcast_ref::<PartitionedTopKExec>() {
            let expr = Some(self.try_encode_lex_ordering(top_k.expr(), proto_converter)?);
            let partition_prefix_len =
                u64::try_from(top_k.partition_prefix_len()).map_err(|_| {
                    plan_datafusion_err!(
                        "PartitionedTopKExec partition prefix length is too large: {}",
                        top_k.partition_prefix_len()
                    )
                })?;
            let fetch = u64::try_from(top_k.fetch()).map_err(|_| {
                plan_datafusion_err!("PartitionedTopKExec fetch is too large: {}", top_k.fetch())
            })?;
            NodeKind::PartitionedTopK(r#gen::PartitionedTopKExecNode {
                expr,
                partition_prefix_len,
                fetch,
                window_fn_kind: Self::try_encode_partitioned_top_k_window_fn_kind(top_k.fn_kind()),
                ranking_field: top_k
                    .ranking_field()
                    .map(try_encode_field_ref)
                    .transpose()?,
            })
        } else if let Some(data_source) = node.downcast_ref::<RemoteDataSourceExec>() {
            self.encode_remote_data_source(data_source, proto_converter)?
        } else if let Some(delta_writer_exec) = node.downcast_ref::<DeltaWriterExec>() {
            self.encode_delta_writer(delta_writer_exec, proto_converter)?
        } else if let Some(delta_commit_exec) = node.downcast_ref::<DeltaCommitExec>() {
            self.encode_delta_commit(delta_commit_exec, proto_converter)?
        } else if let Some(delta_scan_by_adds_exec) = node.downcast_ref::<DeltaScanByAddsExec>() {
            self.encode_delta_scan_by_adds(delta_scan_by_adds_exec, proto_converter)?
        } else if let Some(delta_discovery_exec) = node.downcast_ref::<DeltaDiscoveryExec>() {
            self.encode_delta_discovery(delta_discovery_exec, proto_converter)?
        } else if let Some(delta_metadata_stats_exec) =
            node.downcast_ref::<DeltaMetadataStatsExec>()
        {
            self.encode_delta_metadata_stats(delta_metadata_stats_exec, proto_converter)?
        } else if let Some(delta_remove_actions_exec) =
            node.downcast_ref::<DeltaRemoveActionsExec>()
        {
            self.encode_delta_remove_actions(delta_remove_actions_exec, proto_converter)?
        } else if let Some(delta_log_replay_exec) = node.downcast_ref::<DeltaLogReplayExec>() {
            self.encode_delta_log_replay(delta_log_replay_exec, proto_converter)?
        } else if let Some(console_sink) = node.downcast_ref::<ConsoleSinkExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                console_sink.input().clone(),
            )?;
            NodeKind::ConsoleSink(r#gen::ConsoleSinkExecNode { input })
        } else if let Some(noop_sink) = node.downcast_ref::<NoopSinkExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                noop_sink.input().clone(),
            )?;
            NodeKind::NoopSink(r#gen::NoopSinkExecNode { input })
        } else if let Some(socket_source) = node.downcast_ref::<SocketSourceExec>() {
            let options = socket_source.options();
            let max_batch_size = u64::try_from(options.max_batch_size).map_err(|_| {
                plan_datafusion_err!("cannot encode max batch size for socket source")
            })?;
            let schema = try_encode_schema(socket_source.original_schema())?;
            let projection = self.try_encode_projection(socket_source.projection())?;
            NodeKind::SocketSource(r#gen::SocketSourceExecNode {
                host: options.host.clone(),
                port: options.port as u32,
                max_batch_size,
                timeout_sec: options.timeout_sec,
                schema,
                projection,
            })
        } else if let Some(rate_source) = node.downcast_ref::<RateSourceExec>() {
            let options = rate_source.options();
            let rows_per_second = u64::try_from(options.rows_per_second).map_err(|_| {
                plan_datafusion_err!("cannot encode rows per second for rate source")
            })?;
            let num_partitions = u64::try_from(options.num_partitions).map_err(|_| {
                plan_datafusion_err!("cannot encode number of partitions for rate source")
            })?;
            let schema = try_encode_schema(rate_source.original_schema())?;
            let projection = self.try_encode_projection(rate_source.projection())?;
            NodeKind::RateSource(r#gen::RateSourceExecNode {
                rows_per_second,
                num_partitions,
                schema,
                projection,
            })
        } else if let Some(data_sink) = node.downcast_ref::<DataSinkExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                data_sink.input().clone(),
            )?;
            let sort_order = match data_sink.sort_order() {
                Some(requirements) => {
                    let expr = requirements
                        .iter()
                        .map(|requirement| {
                            let expr: PhysicalSortExpr = requirement.to_owned().into();
                            let sort_expr = PhysicalSortExprNode {
                                expr: Some(Box::new(physical_expr_to_proto_with_converter(
                                    self,
                                    proto_converter,
                                    &expr.expr,
                                )?)),
                                asc: !expr.options.descending,
                                nulls_first: expr.options.nulls_first,
                            };
                            Ok(sort_expr)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Some(datafusion_proto::protobuf::PhysicalSortExprNodeCollection {
                        physical_sort_expr_nodes: expr,
                    })
                }
                None => None,
            };
            let sort_order = if let Some(sort_order) = sort_order {
                let physical_sort_expr_nodes = sort_order
                    .physical_sort_expr_nodes
                    .into_iter()
                    .map(try_encode_message)
                    .collect::<Result<_>>()?;
                Some(r#gen::PhysicalSortExprNodeCollection {
                    physical_sort_expr_nodes,
                })
            } else {
                None
            };
            if let Some(sink) = data_sink.sink().downcast_ref::<TextSink>() {
                let base_config = try_encode_message(
                    datafusion_proto::protobuf::FileSinkConfig::try_from(sink.config())
                        .map_err(|e| plan_datafusion_err!("failed to encode text sink: {e}"))?,
                )?;
                let writer_options = sink.writer_options();
                let compression_type_variant =
                    self.try_encode_compression_type_variant(writer_options.compression)?;
                let line_sep = vec![writer_options.line_sep];
                let schema = try_encode_schema(data_sink.schema().as_ref())?;
                NodeKind::TextSink(r#gen::TextSinkExecNode {
                    input,
                    base_config,
                    schema,
                    line_sep,
                    compression_type_variant,
                    sort_order,
                })
            } else {
                return plan_err!("unsupported data sink node: {data_sink:?}");
            }
        } else if let Some(stream_collector) = node.downcast_ref::<StreamCollectorExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_collector.input().clone(),
            )?;
            NodeKind::StreamCollector(r#gen::StreamCollectorExecNode { input })
        } else if let Some(stream_limit) = node.downcast_ref::<StreamLimitExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_limit.input().clone(),
            )?;
            let skip = u64::try_from(stream_limit.skip()).map_err(|_| {
                plan_datafusion_err!("cannot encode skip value for StreamLimitExec")
            })?;
            let fetch = stream_limit
                .fetch()
                .map(u64::try_from)
                .transpose()
                .map_err(|_| {
                    plan_datafusion_err!("cannot encode fetch value for StreamLimitExec")
                })?;
            NodeKind::StreamLimit(r#gen::StreamLimitExecNode { input, skip, fetch })
        } else if let Some(stream_filter) = node.downcast_ref::<StreamFilterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_filter.input().clone(),
            )?;
            let predicate = try_encode_physical_expr_with_converter(
                self,
                proto_converter,
                stream_filter.predicate(),
            )?;
            NodeKind::StreamFilter(r#gen::StreamFilterExecNode { input, predicate })
        } else if let Some(stream_source_adapter) = node.downcast_ref::<StreamSourceAdapterExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                stream_source_adapter.input().clone(),
            )?;
            NodeKind::StreamSourceAdapter(r#gen::StreamSourceAdapterExecNode { input })
        } else if let Some(cardinality_check) = node.downcast_ref::<MergeCardinalityCheckExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                cardinality_check.input().clone(),
            )?;
            NodeKind::MergeCardinalityCheck(r#gen::MergeCardinalityCheckExecNode {
                input,
                target_row_id_col: cardinality_check.target_row_id_col().to_string(),
                target_present_col: cardinality_check.target_present_col().to_string(),
                source_present_col: cardinality_check.source_present_col().to_string(),
            })
        } else if let Some(generator) =
            node.downcast_ref::<sail_physical_plan::identity_generate::IdentityGenerateExec>()
        {
            NodeKind::IdentityGenerate(r#gen::IdentityGenerateExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    generator.input().clone(),
                )?,
                allocation_partitions: generator.allocation_partitions() as u64,
                columns: generator
                    .columns()
                    .iter()
                    .map(|column| r#gen::IdentityGenerateColumn {
                        output: column.output.clone(),
                        column_name: column.column_name.clone(),
                        mask_index: column.mask.map(|index| index as u64),
                        start: column.start,
                        step: column.step,
                        high_water_mark: column.high_water_mark,
                    })
                    .collect(),
            })
        } else if let Some(monotonic_id) = node.downcast_ref::<MonotonicIdExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                monotonic_id.input().clone(),
            )?;
            let schema = try_encode_schema(monotonic_id.schema().as_ref())?;
            NodeKind::MonotonicId(r#gen::MonotonicIdExecNode {
                input,
                column_name: monotonic_id.column_name().to_string(),
                schema,
            })
        } else if let Some(seeded_random) = node.downcast_ref::<SeededRandomExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                seeded_random.input().clone(),
            )?;
            let columns = seeded_random
                .columns()
                .iter()
                .map(|column| {
                    Ok(r#gen::SeededRandomColumn {
                        name: column.name.clone(),
                        expr: try_encode_physical_expr_with_converter(
                            self,
                            proto_converter,
                            &column.expr,
                        )?,
                        seed: self.try_encode_partition_seed(column.seed)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let schema = try_encode_schema(seeded_random.schema().as_ref())?;
            NodeKind::SeededRandom(r#gen::SeededRandomExecNode {
                input,
                columns,
                schema,
            })
        } else if let Some(spark_partition_id) = node.downcast_ref::<SparkPartitionIdExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                spark_partition_id.input().clone(),
            )?;
            let schema = try_encode_schema(spark_partition_id.schema().as_ref())?;
            NodeKind::SparkPartitionId(r#gen::SparkPartitionIdExecNode {
                input,
                column_name: spark_partition_id.column_name().to_string(),
                schema,
            })
        } else if let Some(resample) = node.downcast_ref::<RangePartitionResampleExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                resample.input().clone(),
            )?;
            NodeKind::RangePartitionResample(r#gen::RangePartitionResampleExecNode {
                input,
                fraction: resample.fraction(),
                partitions: resample.partitions().iter().map(|&p| p as u64).collect(),
            })
        } else if let Some(sample) = node.downcast_ref::<RangePartitionSampleExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                sample.input().clone(),
            )?;
            NodeKind::RangePartitionSample(r#gen::RangePartitionSampleExecNode {
                input,
                sample_size: sample.sample_size() as u64,
            })
        } else if let Some(split_points) = node.downcast_ref::<RangeSplitPointsExec>() {
            NodeKind::RangeSplitPoints(r#gen::RangeSplitPointsExecNode {
                sample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    split_points.sample().clone(),
                )?,
                resample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    split_points.resample().clone(),
                )?,
                options: Some(encode_range_sample_options(split_points.options())),
            })
        } else if let Some(decision) = node.downcast_ref::<RangeResampleDecisionExec>() {
            NodeKind::RangeResampleDecision(r#gen::RangeResampleDecisionExecNode {
                sample: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    decision.sample().clone(),
                )?,
                options: Some(encode_range_sample_options(decision.options())),
            })
        } else if let Some(resample) = node.downcast_ref::<RangeResampleExec>() {
            NodeKind::RangeResample(r#gen::RangeResampleExecNode {
                input: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    resample.input().clone(),
                )?,
                decisions: try_encode_physical_plan_with_converter(
                    self,
                    proto_converter,
                    resample.decisions().clone(),
                )?,
            })
        } else if let Some(channel) = node.downcast_ref::<RangeChannelExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                channel.input().clone(),
            )?;
            let split_points = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                channel.split_points().clone(),
            )?;
            NodeKind::RangeChannel(r#gen::RangeChannelExecNode {
                input,
                split_points,
                ordering: Some(self.try_encode_lex_ordering(channel.ordering(), proto_converter)?),
            })
        } else if let Some(coalesce) = node.downcast_ref::<CoalesceExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                coalesce.input().clone(),
            )?;
            NodeKind::Coalesce(r#gen::CoalesceExecNode {
                input,
                output_partitions: u64::try_from(coalesce.output_partitions())
                    .map_err(|e| plan_datafusion_err!("{e}"))?,
            })
        } else if let Some(dv_rows_writer_exec) =
            node.downcast_ref::<DeletionVectorRowsWriterExec>()
        {
            self.encode_deletion_vector_rows_writer(dv_rows_writer_exec, proto_converter)?
        } else if let Some(iceberg_writer_exec) = node.downcast_ref::<IcebergWriterExec>() {
            self.encode_iceberg_writer(iceberg_writer_exec, proto_converter)?
        } else if let Some(iceberg_commit_exec) = node.downcast_ref::<IcebergCommitExec>() {
            self.encode_iceberg_commit(iceberg_commit_exec, proto_converter)?
        } else if let Some(manifest_scan) = node.downcast_ref::<IcebergManifestScanExec>() {
            self.encode_iceberg_manifest_scan(manifest_scan)?
        } else if let Some(discovery) = node.downcast_ref::<IcebergDiscoveryExec>() {
            self.encode_iceberg_discovery(discovery, proto_converter)?
        } else if let Some(scan_by_files) = node.downcast_ref::<IcebergScanByDataFilesExec>() {
            self.encode_iceberg_scan_by_data_files(scan_by_files, proto_converter)?
        } else if let Some(tasks) = node.downcast_ref::<IcebergFileTasksExec>() {
            self.encode_iceberg_file_tasks(tasks)?
        } else if let Some(rewrite) =
            node.downcast_ref::<sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec>()
        {
            self.encode_delta_optimize_rewrite(rewrite, proto_converter)?
        } else if let Some(rewrite) = node.downcast_ref::<IcebergRewriteExec>() {
            self.encode_iceberg_rewrite(rewrite, proto_converter)?
        } else if let Some(relation) = node.downcast_ref::<IcebergMetadataRelationExec>() {
            self.encode_iceberg_metadata_relation(relation)?
        } else if let Some(metadata_scan) = node.downcast_ref::<IcebergMetadataScanExec>() {
            self.encode_iceberg_metadata_scan(metadata_scan, proto_converter)?
        } else if let Some(delete_apply) = node.downcast_ref::<IcebergDeleteApplyExec>() {
            self.encode_iceberg_delete_apply(delete_apply, proto_converter)?
        } else if node.is::<UnsupportedIcebergRowScanExec>() {
            NodeKind::UnsupportedIcebergRowScanSchema(try_encode_schema(node.schema().as_ref())?)
        } else if let Some(merge_metadata) = node.downcast_ref::<IcebergMergeMetadataExec>() {
            self.encode_iceberg_merge_metadata(merge_metadata, proto_converter)?
        } else if let Some(equality_writer) = node.downcast_ref::<IcebergEqualityDeleteWriterExec>()
        {
            self.encode_iceberg_equality_delete_writer(equality_writer, proto_converter)?
        } else if let Some(python_exec) = node.downcast_ref::<PythonDataSourceExec>() {
            let schema = try_encode_schema(python_exec.schema().as_ref())?;
            let partitions = python_exec
                .partitions()
                .iter()
                .map(|p| r#gen::PythonDataSourceInputPartition {
                    partition_id: p.partition_id as u64,
                    data: p.data.clone(),
                })
                .collect();
            NodeKind::PythonDataSource(r#gen::PythonDataSourceExecNode {
                pickled_reader: python_exec.pickled_reader().to_vec(),
                schema,
                partitions,
            })
        } else if let Some(python_write_exec) = node.downcast_ref::<PythonDataSourceWriteExec>() {
            let schema = try_encode_schema(python_write_exec.input().schema().as_ref())?;
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                python_write_exec.input().clone(),
            )?;
            NodeKind::PythonDataSourceWrite(r#gen::PythonDataSourceWriteExecNode {
                pickled_writer: python_write_exec.pickled_writer().to_vec(),
                schema,
                is_arrow: python_write_exec.is_arrow(),
                input,
            })
        } else if let Some(python_commit_exec) =
            node.downcast_ref::<PythonDataSourceWriteCommitExec>()
        {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                python_commit_exec.input().clone(),
            )?;
            NodeKind::PythonDataSourceWriteCommit(r#gen::PythonDataSourceWriteCommitExecNode {
                pickled_writer: python_commit_exec.pickled_writer().to_vec(),
                expected_partitions: python_commit_exec.expected_partitions() as u64,
                input,
            })
        } else if let Some(catalog_command_exec) = node.downcast_ref::<CatalogCommandExec>() {
            let schema = try_encode_schema(catalog_command_exec.schema().as_ref())?;
            let command = serde_json::to_string(catalog_command_exec.command())
                .map_err(|e| plan_datafusion_err!("failed to encode CatalogCommand: {e}"))?;
            NodeKind::CatalogCommand(r#gen::CatalogCommandExecNode { schema, command })
        } else if let Some(procedure_exec) = node.downcast_ref::<LakeProcedureExec>() {
            procedure_exec.validate()?;
            sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
                procedure_exec.input(),
                procedure_exec.call(),
            )?;
            let schema = try_encode_schema(procedure_exec.schema_ref().as_ref())?;
            let call = serde_json::to_string(procedure_exec.call())
                .map_err(|e| plan_datafusion_err!("failed to encode LakeProcedureCall: {e}"))?;
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                procedure_exec.input().clone(),
            )?;
            let root_placement = match procedure_exec.root_placement() {
                LakeProcedureRootPlacement::Coordinator => 0,
                LakeProcedureRootPlacement::Distributed => 1,
            };
            NodeKind::LakeProcedure(r#gen::LakeProcedureExecNode {
                schema,
                call,
                input,
                root_placement,
            })
        } else if let Some(exec) =
            node.downcast_ref::<sail_delta_lake::physical_plan::DeltaMaintenanceExec>()
        {
            self.encode_delta_maintenance(exec, proto_converter)?
        } else if let Some(procedure_exec) = node.downcast_ref::<IcebergProcedureExec>() {
            self.encode_iceberg_procedure(procedure_exec, proto_converter)?
        } else if let Some(write) = node.downcast_ref::<HivePartitionWriteExec>() {
            let input = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                Arc::clone(write.input()),
            )?;
            NodeKind::HivePartitionWrite(r#gen::HivePartitionWriteExecNode { input })
        } else if let Some(file_delete_exec) = node.downcast_ref::<FileDeleteExec>() {
            NodeKind::FileDelete(r#gen::FileDeleteExecNode {
                object_store_url: file_delete_exec.object_store_url().as_str().to_string(),
                path: file_delete_exec.path().to_string(),
            })
        } else if let Some(barrier_exec) = node.downcast_ref::<BarrierExec>() {
            let preconditions = barrier_exec
                .preconditions()
                .iter()
                .map(|child| {
                    try_encode_physical_plan_with_converter(self, proto_converter, child.clone())
                })
                .collect::<Result<_>>()?;
            let plan = try_encode_physical_plan_with_converter(
                self,
                proto_converter,
                barrier_exec.plan().clone(),
            )?;
            NodeKind::Barrier(r#gen::BarrierExecNode {
                preconditions,
                plan,
            })
        } else {
            return plan_err!("unsupported physical plan node: {node:?}");
        };
        let node = ExtendedPhysicalPlanNode {
            node_kind: Some(node_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode plan: {e}"))
    }
}
