// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::{JoinSide, Result, plan_datafusion_err, plan_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::FileSinkConfig;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::LexRequirement;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partitioned_topk::PartitionedTopKExec;
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::parse_physical_sort_exprs;
use datafusion_proto::physical_plan::{PhysicalPlanDecodeContext, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::{JoinType as ProtoJoinType, PhysicalSortExprNode};
use prost::Message;
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_common_datafusion::array::record_batch::read_record_batches;
use sail_common_datafusion::lakeprocedure::LakeProcedureRootPlacement;
use sail_data_source::formats::console::ConsoleSinkExec;
use sail_data_source::formats::noop::NoopSinkExec;
use sail_data_source::formats::python::{
    InputPartition, PythonDataSourceExec, PythonDataSourceWriteCommitExec,
    PythonDataSourceWriteExec,
};
use sail_data_source::formats::rate::RateSourceExec;
use sail_data_source::formats::socket::{SocketReadOptions, SocketSourceExec};
use sail_data_source::formats::text::writer::{TextSink, TextWriterOptions};
use sail_data_source::listing::delete::FileDeleteExec;
use sail_data_source::listing::partition_write::HivePartitionWriteExec;
use sail_data_source::options::r#gen::RateReadOptions;
use sail_iceberg::physical_plan::merge_metadata_exec::UnsupportedIcebergRowScanExec;
use sail_logical_plan::range::Range;
use sail_logical_plan::show_string::ShowStringFormat;
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::coalesce::CoalesceExec;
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
use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_physical_plan::streaming::collector::StreamCollectorExec;
use sail_physical_plan::streaming::filter::StreamFilterExec;
use sail_physical_plan::streaming::limit::StreamLimitExec;
use sail_physical_plan::streaming::source_adapter::StreamSourceAdapterExec;
use sail_physical_plan::tail::TailExec;
use sail_system_store::catalog::SystemTable;

use super::RemoteExecutionCodec;
use super::plan_properties::decode_range_sample_options;
use crate::plan::r#gen::ExtendedPhysicalPlanNode;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::{StageInputExec, r#gen};
use crate::proto::decode::{
    try_decode_field_ref, try_decode_message, try_decode_physical_expr_with_converter,
    try_decode_physical_plan_with_converter, try_decode_schema,
};

impl RemoteExecutionCodec {
    pub(super) fn decode_plan(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let node = ExtendedPhysicalPlanNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode plan: {e}"))?;
        let ExtendedPhysicalPlanNode { node_kind } = node;
        let node_kind = match node_kind {
            Some(x) => x,
            None => return plan_err!("no physical plan node found"),
        };
        match node_kind {
            NodeKind::Range(r#gen::RangeExecNode {
                start,
                end,
                step,
                num_partitions,
                schema,
                projection,
            }) => {
                let schema = try_decode_schema(&schema)?;
                let projection = self.try_decode_projection(&projection)?;
                Ok(Arc::new(RangeExec::try_new(
                    Range { start, end, step },
                    num_partitions as usize,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::ShowString(r#gen::ShowStringExecNode {
                input,
                names,
                limit,
                style,
                truncate,
                schema,
                timezone,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(ShowStringExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    names,
                    limit as usize,
                    ShowStringFormat::new(
                        self.try_decode_show_string_style(style)?,
                        truncate as usize,
                    )
                    .with_timezone(timezone.map(Arc::from)),
                    Arc::new(schema),
                )))
            }
            NodeKind::StageInput(r#gen::StageInputExecNode {
                input,
                eq_properties,
                partitioning,
                bounded,
            }) => {
                let eq_properties = match eq_properties {
                    Some(x) => self.try_decode_equivalence_properties(&x, ctx, proto_converter)?,
                    None => return plan_err!("no equivalence properties found for stage input"),
                };
                let partitioning = self.try_decode_partitioning(
                    &partitioning,
                    eq_properties.schema(),
                    ctx,
                    proto_converter,
                )?;
                let boundedness = if bounded {
                    Boundedness::Bounded
                } else {
                    Boundedness::Unbounded {
                        requires_infinite_memory: false,
                    }
                };
                let properties = Arc::new(PlanProperties::new(
                    eq_properties,
                    partitioning,
                    EmissionType::Both,
                    boundedness,
                ));
                let node = StageInputExec::new(input as usize, properties);
                Ok(Arc::new(node))
            }
            NodeKind::SystemTable(r#gen::SystemTableExecNode {
                table,
                projection,
                filters,
                fetch,
            }) => {
                let table: SystemTable =
                    serde_json::from_str(&table).map_err(|e| plan_datafusion_err!("{e}"))?;
                let schema = table.schema();
                let projection =
                    projection.map(|x| x.columns.into_iter().map(|c| c as usize).collect());
                let filters = filters
                    .iter()
                    .map(|expr| {
                        try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            expr,
                            &schema,
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                let fetch = fetch.map(|x| x as usize);
                let node = SystemTableExec::try_new(table, projection, filters, fetch)?;
                Ok(Arc::new(node))
            }
            NodeKind::Tail(r#gen::TailExecNode { input, fetch }) => Ok(Arc::new(TailExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                fetch as usize,
            ))),
            NodeKind::SchemaPivot(r#gen::SchemaPivotExecNode {
                input,
                names,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(SchemaPivotExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    names,
                    Arc::new(schema),
                )))
            }
            NodeKind::MapPartitions(r#gen::MapPartitionsExecNode { input, udf, schema }) => {
                let Some(udf) = udf else {
                    return plan_err!("no UDF found for MapPartitionsExec");
                };
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(MapPartitionsExec::new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    self.try_decode_stream_udf(&udf)?,
                    Arc::new(schema),
                )))
            }
            NodeKind::Memory(node) => self.decode_memory(node, ctx, proto_converter),
            NodeKind::RemoteCheckpointWrite(r#gen::RemoteCheckpointWriteExecNode {
                input,
                object_store_url,
                prefix,
                storage_schema,
                input_ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let prefix = object_store::path::Path::parse(prefix)
                    .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
                let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
                let input_ordering = input_ordering
                    .map(|ordering| {
                        self.try_decode_lex_ordering(
                            &ordering,
                            &input.schema(),
                            ctx,
                            proto_converter,
                        )
                    })
                    .transpose()?;
                Ok(Arc::new(RemoteCheckpointWriteExec::try_new(
                    input,
                    object_store_url,
                    prefix,
                    storage_schema,
                    input_ordering,
                )?))
            }
            NodeKind::RemoteCheckpointCommit(r#gen::RemoteCheckpointCommitExecNode {
                input,
                relation_id,
                object_store_url,
                prefix,
                logical_schema,
                storage_schema,
                output_partitioning,
                output_ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let prefix = object_store::path::Path::parse(prefix)
                    .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
                let logical_schema = Arc::new(try_decode_schema(&logical_schema)?);
                let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
                let output_partitioning = self.try_decode_partitioning(
                    &output_partitioning,
                    &storage_schema,
                    ctx,
                    proto_converter,
                )?;
                let output_ordering = output_ordering
                    .map(|ordering| {
                        self.try_decode_lex_ordering(
                            &ordering,
                            &storage_schema,
                            ctx,
                            proto_converter,
                        )
                    })
                    .transpose()?;
                Ok(Arc::new(RemoteCheckpointCommitExec::new(
                    input,
                    relation_id,
                    object_store_url,
                    prefix,
                    logical_schema,
                    storage_schema,
                    output_partitioning,
                    output_ordering,
                )))
            }
            NodeKind::Values(r#gen::ValuesExecNode { data, schema }) => {
                let schema = try_decode_schema(&schema)?;
                let data = read_record_batches(&data)?;
                let source = MemorySourceConfig::try_new_from_batches(Arc::new(schema), data)?;
                Ok(source)
            }
            NodeKind::NdJson(node) => self.decode_nd_json(node, ctx, proto_converter),
            NodeKind::Csv(node) => self.decode_csv(node, ctx, proto_converter),
            NodeKind::Parquet(node) => self.decode_parquet(node, ctx, proto_converter),
            NodeKind::Arrow(node) => self.decode_arrow(node, ctx, proto_converter),
            NodeKind::Text(node) => self.decode_text(node, ctx, proto_converter),
            NodeKind::BinarySource(node) => self.decode_binary_source(node, ctx, proto_converter),
            NodeKind::IcebergImported(node) => {
                self.decode_iceberg_imported(node, ctx, proto_converter)
            }
            NodeKind::Avro(node) => self.decode_avro(node, ctx, proto_converter),
            NodeKind::WorkTable(r#gen::WorkTableExecNode { name, schema }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(WorkTableExec::new(name, Arc::new(schema), None)?))
            }
            NodeKind::RecursiveQuery(r#gen::RecursiveQueryExecNode {
                name,
                static_term,
                recursive_term,
                is_distinct,
                output_schema,
            }) => {
                let static_term = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &static_term,
                )?;
                let recursive_term = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &recursive_term,
                )?;
                let output_schema = Arc::new(try_decode_schema(&output_schema)?);
                Ok(Arc::new(RecursiveQueryExec::try_new(
                    name,
                    output_schema,
                    static_term,
                    recursive_term,
                    is_distinct,
                )?))
            }
            NodeKind::SortMergeJoin(r#gen::SortMergeJoinExecNode {
                left,
                right,
                on,
                filter,
                join_type,
                sort_options,
                null_equals_null,
            }) => {
                let left =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &left)?;
                let right =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &right)?;
                let on = on
                    .into_iter()
                    .map(|join_on| {
                        let left = try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &join_on.left,
                            &left.schema(),
                        )?;
                        let right = try_decode_physical_expr_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &join_on.right,
                            &right.schema(),
                        )?;
                        Ok((left, right))
                    })
                    .collect::<Result<_>>()?;
                let filter = if let Some(join_filter) = filter {
                    let schema = try_decode_schema(&join_filter.schema)?;
                    let expression = try_decode_physical_expr_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &join_filter.expression,
                        &schema,
                    )?;
                    let column_indices = join_filter
                        .column_indices
                        .into_iter()
                        .map(|idx| {
                            let side = gen_datafusion_common::JoinSide::from_str_name(&idx.side)
                                .ok_or_else(|| {
                                    plan_datafusion_err!("invalid join side: {}", idx.side)
                                })?;
                            let side: JoinSide = side.into();
                            Ok(ColumnIndex {
                                index: idx.index as usize,
                                side,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    Some(JoinFilter::new(
                        expression,
                        column_indices,
                        Arc::new(schema),
                    ))
                } else {
                    None
                };
                let join_type = ProtoJoinType::from_str_name(&join_type)
                    .ok_or_else(|| plan_datafusion_err!("invalid join type: {}", join_type))?;
                let join_type = datafusion::common::JoinType::from(join_type);
                let sort_options: Vec<SortOptions> = sort_options
                    .into_iter()
                    .map(|opt| SortOptions {
                        descending: opt.descending,
                        nulls_first: opt.nulls_first,
                    })
                    .collect();
                let null_equality = if null_equals_null {
                    datafusion::common::NullEquality::NullEqualsNull
                } else {
                    datafusion::common::NullEquality::NullEqualsNothing
                };
                Ok(Arc::new(SortMergeJoinExec::try_new(
                    left,
                    right,
                    on,
                    filter,
                    join_type,
                    sort_options,
                    null_equality,
                )?))
            }
            NodeKind::PartitionedTopK(r#gen::PartitionedTopKExecNode {
                expr,
                partition_prefix_len,
                fetch,
                window_fn_kind,
                ranking_field,
            }) => {
                let [input] = inputs else {
                    return plan_err!(
                        "PartitionedTopKExec requires exactly one input, got {}",
                        inputs.len()
                    );
                };
                let expr = expr.ok_or_else(|| {
                    plan_datafusion_err!("PartitionedTopKExec is missing its sort ordering")
                })?;
                let expr = self.try_decode_lex_ordering(
                    &expr,
                    input.schema().as_ref(),
                    ctx,
                    proto_converter,
                )?;
                let window_fn_kind =
                    Self::try_decode_partitioned_top_k_window_fn_kind(window_fn_kind)?;
                let partition_prefix_len = usize::try_from(partition_prefix_len).map_err(|_| {
                    plan_datafusion_err!(
                        "PartitionedTopKExec partition prefix length is too large: {partition_prefix_len}"
                    )
                })?;
                let fetch = usize::try_from(fetch).map_err(|_| {
                    plan_datafusion_err!("PartitionedTopKExec fetch is too large: {fetch}")
                })?;
                if fetch == 0 {
                    return plan_err!("PartitionedTopKExec fetch must be greater than zero");
                }
                if partition_prefix_len == 0 || partition_prefix_len >= expr.len() {
                    return plan_err!(
                        "PartitionedTopKExec partition prefix length must be between 1 and {}, got {partition_prefix_len}",
                        expr.len().saturating_sub(1)
                    );
                }
                let mut top_k = PartitionedTopKExec::try_new(
                    Arc::clone(input),
                    expr,
                    partition_prefix_len,
                    fetch,
                    window_fn_kind,
                )?;
                if let Some(ranking_field) = ranking_field {
                    top_k = top_k.with_ranking_field(try_decode_field_ref(&ranking_field)?)?;
                }
                Ok(Arc::new(top_k))
            }
            NodeKind::DeltaWriter(node) => self.decode_delta_writer(*node, ctx, proto_converter),
            NodeKind::DeltaCommit(node) => self.decode_delta_commit(node, ctx, proto_converter),
            NodeKind::DeltaScanByAdds(node) => {
                self.decode_delta_scan_by_adds(node, ctx, proto_converter)
            }
            NodeKind::DeltaDiscovery(node) => {
                self.decode_delta_discovery(node, ctx, proto_converter)
            }
            NodeKind::DeltaMetadataStats(node) => {
                self.decode_delta_metadata_stats(node, ctx, proto_converter)
            }
            NodeKind::DeltaRemoveActions(node) => {
                self.decode_delta_remove_actions(node, ctx, proto_converter)
            }
            NodeKind::DeltaLogReplay(node) => {
                self.decode_delta_log_replay(node, ctx, proto_converter)
            }
            NodeKind::ConsoleSink(r#gen::ConsoleSinkExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(ConsoleSinkExec::new(input)))
            }
            NodeKind::NoopSink(r#gen::NoopSinkExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(NoopSinkExec::new(input)))
            }
            NodeKind::SocketSource(r#gen::SocketSourceExecNode {
                host,
                port,
                max_batch_size,
                timeout_sec,
                schema,
                projection,
            }) => {
                let options = SocketReadOptions {
                    host,
                    port: u16::try_from(port)
                        .map_err(|_| plan_datafusion_err!("invalid port for socket source"))?,
                    max_batch_size: usize::try_from(max_batch_size).map_err(|_| {
                        plan_datafusion_err!("invalid max batch size for socket source")
                    })?,
                    timeout_sec,
                };
                let schema = try_decode_schema(&schema)?;
                let projection = self.try_decode_projection(&projection)?;
                Ok(Arc::new(SocketSourceExec::try_new(
                    options,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::RateSource(r#gen::RateSourceExecNode {
                rows_per_second,
                num_partitions,
                schema,
                projection,
            }) => {
                let options = RateReadOptions {
                    rows_per_second: usize::try_from(rows_per_second).map_err(|_| {
                        plan_datafusion_err!("invalid rows per second for rate source")
                    })?,
                    num_partitions: usize::try_from(num_partitions).map_err(|_| {
                        plan_datafusion_err!("invalid number of partitions for rate source")
                    })?,
                };
                let projection = self.try_decode_projection(&projection)?;
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(RateSourceExec::try_new(
                    options,
                    Arc::new(schema),
                    projection,
                )?))
            }
            NodeKind::TextSink(r#gen::TextSinkExecNode {
                input,
                base_config,
                schema,
                line_sep,
                compression_type_variant,
                sort_order,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let schema = try_decode_schema(&schema)?;
                let compression_type_variant =
                    self.try_decode_compression_type_variant(compression_type_variant)?;
                let line_sep = if line_sep.len() == 1 {
                    line_sep[0]
                } else {
                    return plan_err!(
                        "try_decode: line separator must be a single byte, got: {line_sep:?}"
                    );
                };
                let file_sink_config: datafusion_proto::protobuf::FileSinkConfig =
                    try_decode_message(&base_config)?;
                let file_sink_config = FileSinkConfig::try_from(&file_sink_config)?;
                let writer_options = TextWriterOptions::new(line_sep, compression_type_variant);
                let data_sink = TextSink::new(file_sink_config, writer_options);
                let physical_sort_expr_nodes = if let Some(sort_order) = sort_order {
                    let physical_sort_expr_nodes: Vec<PhysicalSortExprNode> = sort_order
                        .physical_sort_expr_nodes
                        .iter()
                        .map(|x| try_decode_message(x))
                        .collect::<Result<Vec<_>>>()?;
                    Some(physical_sort_expr_nodes)
                } else {
                    None
                };
                let sort_order = physical_sort_expr_nodes
                    .as_ref()
                    .map(|physical_sort_expr_nodes| {
                        parse_physical_sort_exprs(
                            physical_sort_expr_nodes,
                            &PhysicalPlanDecodeContext::new(ctx, self),
                            &schema,
                            proto_converter,
                        )
                        .map(|sort_exprs| {
                            LexRequirement::new(sort_exprs.into_iter().map(Into::into))
                        })
                    })
                    .transpose()?
                    .flatten();
                Ok(Arc::new(DataSinkExec::new(
                    input,
                    Arc::new(data_sink),
                    sort_order,
                )))
            }
            NodeKind::FileDelete(r#gen::FileDeleteExecNode {
                object_store_url,
                path,
            }) => {
                let object_store_url =
                    datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
                let path = object_store::path::Path::parse(path)
                    .map_err(|e| plan_datafusion_err!("invalid file delete path: {e}"))?;
                Ok(Arc::new(FileDeleteExec::new(object_store_url, path)))
            }
            NodeKind::HivePartitionWrite(r#gen::HivePartitionWriteExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(HivePartitionWriteExec::new(input)))
            }
            NodeKind::StreamCollector(r#gen::StreamCollectorExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(StreamCollectorExec::try_new(input)?))
            }
            NodeKind::StreamLimit(r#gen::StreamLimitExecNode { input, skip, fetch }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let skip = usize::try_from(skip)
                    .map_err(|_| plan_datafusion_err!("invalid skip value for StreamLimitExec"))?;
                let fetch = fetch
                    .map(usize::try_from)
                    .transpose()
                    .map_err(|_| plan_datafusion_err!("invalid fetch value for StreamLimitExec"))?;
                Ok(Arc::new(StreamLimitExec::try_new(input, skip, fetch)?))
            }
            NodeKind::StreamFilter(r#gen::StreamFilterExecNode { input, predicate }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let predicate = try_decode_physical_expr_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &predicate,
                    &input.schema(),
                )?;
                Ok(Arc::new(StreamFilterExec::try_new(input, predicate)?))
            }
            NodeKind::StreamSourceAdapter(r#gen::StreamSourceAdapterExecNode { input }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(StreamSourceAdapterExec::new(input)))
            }
            NodeKind::MergeCardinalityCheck(r#gen::MergeCardinalityCheckExecNode {
                input,
                target_row_id_col,
                target_present_col,
                source_present_col,
            }) => Ok(Arc::new(MergeCardinalityCheckExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                target_row_id_col,
                target_present_col,
                source_present_col,
            )?)),
            NodeKind::IdentityGenerate(r#gen::IdentityGenerateExecNode {
                input,
                columns,
                allocation_partitions,
            }) => {
                let columns = columns
                    .into_iter()
                    .map(|column| {
                        Ok(
                            sail_physical_plan::identity_generate::IdentityGenerateColumn {
                                output: column.output,
                                column_name: column.column_name,
                                mask: column.mask_index.map(usize::try_from).transpose().map_err(
                                    |_| plan_datafusion_err!("identity mask index too large"),
                                )?,
                                start: column.start,
                                step: column.step,
                                high_water_mark: column.high_water_mark,
                            },
                        )
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(
                    sail_physical_plan::identity_generate::IdentityGenerateExec::try_new(
                        try_decode_physical_plan_with_converter(
                            ctx,
                            self,
                            proto_converter,
                            &input,
                        )?,
                        columns,
                        Some(usize::try_from(allocation_partitions).map_err(|_| {
                            plan_datafusion_err!("identity partition count too large")
                        })?),
                    )?,
                ))
            }
            NodeKind::MonotonicId(r#gen::MonotonicIdExecNode {
                input,
                column_name,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(MonotonicIdExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    column_name,
                    Arc::new(schema),
                )?))
            }
            NodeKind::SparkPartitionId(r#gen::SparkPartitionIdExecNode {
                input,
                column_name,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                Ok(Arc::new(SparkPartitionIdExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    column_name,
                    Arc::new(schema),
                )?))
            }
            NodeKind::RangePartitionResample(r#gen::RangePartitionResampleExecNode {
                input,
                fraction,
                partitions,
            }) => Ok(Arc::new(RangePartitionResampleExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                fraction,
                partitions
                    .into_iter()
                    .map(|p| usize::try_from(p).map_err(|e| plan_datafusion_err!("{e}")))
                    .collect::<Result<Vec<_>>>()?,
            )?)),
            NodeKind::RangePartitionSample(r#gen::RangePartitionSampleExecNode {
                input,
                sample_size,
            }) => Ok(Arc::new(RangePartitionSampleExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                usize::try_from(sample_size).map_err(|e| plan_datafusion_err!("{e}"))?,
            )?)),
            NodeKind::RangeSplitPoints(r#gen::RangeSplitPointsExecNode {
                sample,
                resample,
                options,
            }) => Ok(Arc::new(RangeSplitPointsExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &sample)?,
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &resample)?,
                decode_range_sample_options(options)?,
            )?)),
            NodeKind::RangeResample(r#gen::RangeResampleExecNode { input, decisions }) => {
                Ok(Arc::new(RangeResampleExec::try_new(
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                    try_decode_physical_plan_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &decisions,
                    )?,
                )?))
            }
            NodeKind::RangeResampleDecision(r#gen::RangeResampleDecisionExecNode {
                sample,
                options,
            }) => Ok(Arc::new(RangeResampleDecisionExec::try_new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &sample)?,
                decode_range_sample_options(options)?,
            )?)),
            NodeKind::RangeChannel(r#gen::RangeChannelExecNode {
                input,
                split_points,
                ordering,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let split_points = try_decode_physical_plan_with_converter(
                    ctx,
                    self,
                    proto_converter,
                    &split_points,
                )?;
                let ordering = ordering.ok_or_else(|| {
                    plan_datafusion_err!("RangeChannelExec is missing its ordering")
                })?;
                let ordering = self.try_decode_lex_ordering(
                    &ordering,
                    input.schema().as_ref(),
                    ctx,
                    proto_converter,
                )?;
                Ok(Arc::new(RangeChannelExec::try_new(
                    input,
                    split_points,
                    ordering,
                )?))
            }
            NodeKind::SeededRandom(r#gen::SeededRandomExecNode {
                input,
                columns,
                schema,
            }) => {
                let schema = try_decode_schema(&schema)?;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let input_schema = input.schema();
                let columns = columns
                    .into_iter()
                    .map(|column| {
                        let r#gen::SeededRandomColumn { name, expr, seed } = column;
                        Ok(SeededRandomExprColumn {
                            name,
                            expr: try_decode_physical_expr_with_converter(
                                ctx,
                                self,
                                proto_converter,
                                &expr,
                                &input_schema,
                            )?,
                            seed: self.try_decode_partition_seed(seed)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Arc::new(SeededRandomExec::try_new(
                    input,
                    columns,
                    Arc::new(schema),
                )?))
            }
            NodeKind::Coalesce(r#gen::CoalesceExecNode {
                input,
                output_partitions,
            }) => Ok(Arc::new(CoalesceExec::new(
                try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?,
                usize::try_from(output_partitions).map_err(|e| plan_datafusion_err!("{e}"))?,
            ))),
            NodeKind::DeletionVectorRowsWriter(node) => {
                self.decode_deletion_vector_rows_writer(node, ctx, proto_converter)
            }
            NodeKind::IcebergWriter(node) => self.decode_iceberg_writer(node, ctx, proto_converter),
            NodeKind::IcebergCommit(node) => self.decode_iceberg_commit(node, ctx, proto_converter),
            NodeKind::IcebergManifestScan(node) => self.decode_iceberg_manifest_scan(node),
            NodeKind::IcebergDiscovery(node) => {
                self.decode_iceberg_discovery(node, ctx, proto_converter)
            }
            NodeKind::IcebergScanByDataFiles(node) => {
                self.decode_iceberg_scan_by_data_files(node, ctx, proto_converter)
            }
            NodeKind::IcebergFileTasks(node) => self.decode_iceberg_file_tasks(node),
            NodeKind::DeltaOptimizeRewrite(node) => {
                self.decode_delta_optimize_rewrite(node, ctx, proto_converter)
            }
            NodeKind::IcebergRewrite(node) => {
                self.decode_iceberg_rewrite(node, ctx, proto_converter)
            }
            NodeKind::IcebergMetadataRelation(node) => self.decode_iceberg_metadata_relation(node),
            NodeKind::UnsupportedIcebergRowScanSchema(schema) => Ok(Arc::new(
                UnsupportedIcebergRowScanExec::new(Arc::new(try_decode_schema(&schema)?)),
            )),
            NodeKind::IcebergMetadataScan(node) => {
                self.decode_iceberg_metadata_scan(node, ctx, proto_converter)
            }
            NodeKind::IcebergDeleteApply(node) => {
                self.decode_iceberg_delete_apply(node, ctx, proto_converter)
            }
            NodeKind::IcebergMergeMetadata(node) => {
                self.decode_iceberg_merge_metadata(node, ctx, proto_converter)
            }
            NodeKind::IcebergEqualityDeleteWriter(node) => {
                self.decode_iceberg_equality_delete_writer(node, ctx, proto_converter)
            }
            NodeKind::PythonDataSource(r#gen::PythonDataSourceExecNode {
                pickled_reader,
                schema,
                partitions,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let partitions = partitions
                    .into_iter()
                    .map(|p| InputPartition {
                        partition_id: p.partition_id as usize,
                        data: p.data,
                    })
                    .collect();
                // Note: executor is created lazily in execute() on the worker
                Ok(Arc::new(PythonDataSourceExec::new(
                    pickled_reader,
                    schema,
                    partitions,
                )))
            }
            NodeKind::PythonDataSourceWrite(r#gen::PythonDataSourceWriteExecNode {
                pickled_writer,
                schema,
                is_arrow,
                input,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                if schema.as_ref() != input.schema().as_ref() {
                    return plan_err!(
                        "PythonDataSourceWriteExec schema mismatch: encoded schema does not match input schema"
                    );
                }
                Ok(Arc::new(PythonDataSourceWriteExec::new(
                    input,
                    pickled_writer,
                    is_arrow,
                )))
            }
            NodeKind::PythonDataSourceWriteCommit(r#gen::PythonDataSourceWriteCommitExecNode {
                pickled_writer,
                expected_partitions,
                input,
            }) => {
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                Ok(Arc::new(PythonDataSourceWriteCommitExec::new(
                    input,
                    pickled_writer,
                    expected_partitions as usize,
                )))
            }
            NodeKind::CatalogCommand(r#gen::CatalogCommandExecNode { schema, command }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let command: sail_catalog::command::CatalogCommand = serde_json::from_str(&command)
                    .map_err(|e| plan_datafusion_err!("failed to decode CatalogCommand: {e}"))?;
                Ok(Arc::new(CatalogCommandExec::new(command, schema)))
            }
            NodeKind::LakeProcedure(r#gen::LakeProcedureExecNode {
                schema,
                call,
                input,
                root_placement,
            }) => {
                let schema = Arc::new(try_decode_schema(&schema)?);
                let call: sail_common_datafusion::lakeprocedure::LakeProcedureCall =
                    serde_json::from_str(&call).map_err(|e| {
                        plan_datafusion_err!("failed to decode LakeProcedureCall: {e}")
                    })?;
                let input =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &input)?;
                let root_placement = match root_placement {
                    0 => LakeProcedureRootPlacement::Coordinator,
                    1 => LakeProcedureRootPlacement::Distributed,
                    value => {
                        return plan_err!("invalid lake procedure root placement: {value}");
                    }
                };
                sail_iceberg::physical_plan::validate_iceberg_procedure_call_identity(
                    &input, &call,
                )?;
                let mut pending = vec![&input];
                while let Some(node) = pending.pop() {
                    if let Some(exec) =
                        node.downcast_ref::<sail_delta_lake::physical_plan::DeltaMaintenanceExec>()
                        && exec.call() != &call
                    {
                        return plan_err!(
                            "Delta maintenance call does not match its procedure boundary"
                        );
                    }
                    pending.extend(node.children());
                }
                let procedure = LakeProcedureExec::try_new(call, input, root_placement)?;
                if procedure.schema_ref().as_ref() != schema.as_ref() {
                    return plan_err!(
                        "decoded lake procedure schema does not match its descriptor"
                    );
                }
                Ok(Arc::new(procedure))
            }
            NodeKind::DeltaMaintenance(node) => {
                self.decode_delta_maintenance(node, ctx, proto_converter)
            }
            NodeKind::IcebergProcedure(node) => {
                self.decode_iceberg_procedure(node, ctx, proto_converter)
            }
            NodeKind::Barrier(r#gen::BarrierExecNode {
                preconditions,
                plan,
            }) => {
                let preconditions = preconditions
                    .into_iter()
                    .map(|i| {
                        try_decode_physical_plan_with_converter(ctx, self, proto_converter, &i)
                    })
                    .collect::<Result<_>>()?;
                let plan =
                    try_decode_physical_plan_with_converter(ctx, self, proto_converter, &plan)?;
                Ok(Arc::new(BarrierExec::new(preconditions, plan)))
            }
            NodeKind::InputFileMetadata(node) => {
                self.decode_input_file_metadata(node, ctx, proto_converter)
            }
            _ => plan_err!("unsupported physical plan node: {node_kind:?}"),
        }
    }
}
