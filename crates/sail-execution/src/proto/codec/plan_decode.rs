// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::{JoinSide, Result, plan_datafusion_err, plan_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::from_proto::parse_physical_sort_exprs;
use datafusion_proto::physical_plan::{PhysicalPlanDecodeContext, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::{JoinType as ProtoJoinType, PhysicalSortExprNode};
use prost::Message;
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_common_datafusion::array::record_batch::read_record_batches;
use sail_data_source::formats::console::ConsoleSinkExec;
use sail_data_source::formats::noop::NoopSinkExec;
use sail_data_source::formats::python::{
    PythonDataSourceExec, PythonDataSourceWriteCommitExec, PythonDataSourceWriteExec,
};
use sail_data_source::formats::rate::RateSourceExec;
use sail_data_source::formats::socket::SocketSourceExec;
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
use super::extension::{ExecutionPlanDecodeCtx, PlanPayload, try_decode_schema};
use crate::plan::r#gen::ExtendedPhysicalPlanNode;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::plan::{StageInputExec, r#gen};
use crate::proto::decode::{
    try_decode_field_ref, try_decode_message, try_decode_physical_expr_with_converter,
    try_decode_physical_plan_with_converter,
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
        let legacy = super::legacy::LegacyPlanDecoder::new(ctx, self, proto_converter);
        let decode_ctx = ExecutionPlanDecodeCtx::new(&legacy);
        match node_kind {
            NodeKind::Range(payload) => RangeExec::decode_payload(payload, &decode_ctx),
            NodeKind::ShowString(payload) => ShowStringExec::decode_payload(payload, &decode_ctx),
            NodeKind::StageInput(payload) => {
                StageInputExec::<usize>::decode_payload(payload, &decode_ctx)
            }
            NodeKind::SystemTable(payload) => SystemTableExec::decode_payload(payload, &decode_ctx),
            NodeKind::Tail(payload) => TailExec::decode_payload(payload, &decode_ctx),
            NodeKind::SchemaPivot(payload) => SchemaPivotExec::decode_payload(payload, &decode_ctx),
            NodeKind::MapPartitions(payload) => {
                MapPartitionsExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RemoteCheckpointWrite(payload) => {
                RemoteCheckpointWriteExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RemoteCheckpointCommit(payload) => {
                RemoteCheckpointCommitExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::Values(r#gen::ValuesExecNode { data, schema }) => {
                let schema = try_decode_schema(&schema)?;
                let data = read_record_batches(&data)?;
                let source = MemorySourceConfig::try_new_from_batches(Arc::new(schema), data)?;
                Ok(source)
            }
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
            NodeKind::DeltaWriter(payload) => DeltaWriterExec::decode_payload(payload, &decode_ctx),
            NodeKind::DeltaCommit(payload) => DeltaCommitExec::decode_payload(payload, &decode_ctx),
            NodeKind::DeltaScanByAdds(payload) => {
                DeltaScanByAddsExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaDiscovery(payload) => {
                DeltaDiscoveryExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaMetadataStats(payload) => {
                DeltaMetadataStatsExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaRemoveActions(payload) => {
                DeltaRemoveActionsExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaLogReplay(payload) => {
                DeltaLogReplayExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::ConsoleSink(payload) => ConsoleSinkExec::decode_payload(payload, &decode_ctx),
            NodeKind::NoopSink(payload) => NoopSinkExec::decode_payload(payload, &decode_ctx),
            NodeKind::SocketSource(payload) => {
                SocketSourceExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RateSource(payload) => RateSourceExec::decode_payload(payload, &decode_ctx),
            NodeKind::TextSink(payload) => DataSinkExec::decode_payload(payload, &decode_ctx),
            NodeKind::FileDelete(payload) => FileDeleteExec::decode_payload(payload, &decode_ctx),
            NodeKind::HivePartitionWrite(payload) => {
                HivePartitionWriteExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::StreamCollector(payload) => {
                StreamCollectorExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::StreamLimit(payload) => StreamLimitExec::decode_payload(payload, &decode_ctx),
            NodeKind::StreamFilter(payload) => {
                StreamFilterExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::StreamSourceAdapter(payload) => {
                StreamSourceAdapterExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::MergeCardinalityCheck(payload) => {
                MergeCardinalityCheckExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IdentityGenerate(payload) => {
                sail_physical_plan::identity_generate::IdentityGenerateExec::decode_payload(
                    payload,
                    &decode_ctx,
                )
            }
            NodeKind::MonotonicId(payload) => MonotonicIdExec::decode_payload(payload, &decode_ctx),
            NodeKind::SparkPartitionId(payload) => {
                SparkPartitionIdExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangePartitionResample(payload) => {
                RangePartitionResampleExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangePartitionSample(payload) => {
                RangePartitionSampleExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangeSplitPoints(payload) => {
                RangeSplitPointsExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangeResample(payload) => {
                RangeResampleExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangeResampleDecision(payload) => {
                RangeResampleDecisionExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::RangeChannel(payload) => {
                RangeChannelExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::SeededRandom(payload) => {
                SeededRandomExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::Coalesce(payload) => CoalesceExec::decode_payload(payload, &decode_ctx),
            NodeKind::DeletionVectorRowsWriter(payload) => {
                DeletionVectorRowsWriterExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergWriter(payload) => {
                IcebergWriterExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergCommit(payload) => {
                IcebergCommitExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergManifestScan(payload) => {
                IcebergManifestScanExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergDiscovery(payload) => {
                IcebergDiscoveryExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergScanByDataFiles(payload) => {
                IcebergScanByDataFilesExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergFileTasks(payload) => {
                IcebergFileTasksExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaOptimizeRewrite(payload) => {
                sail_delta_lake::physical_plan::DeltaOptimizeRewriteExec::decode_payload(
                    payload,
                    &decode_ctx,
                )
            }
            NodeKind::IcebergRewrite(payload) => {
                IcebergRewriteExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergMetadataRelation(payload) => {
                IcebergMetadataRelationExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::UnsupportedIcebergRowScanSchema(payload) => {
                UnsupportedIcebergRowScanExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergMetadataScan(payload) => {
                IcebergMetadataScanExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergDeleteApply(payload) => {
                IcebergDeleteApplyExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergMergeMetadata(payload) => {
                IcebergMergeMetadataExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::IcebergEqualityDeleteWriter(payload) => {
                IcebergEqualityDeleteWriterExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::PythonDataSource(payload) => {
                PythonDataSourceExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::PythonDataSourceWrite(payload) => {
                PythonDataSourceWriteExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::PythonDataSourceWriteCommit(payload) => {
                PythonDataSourceWriteCommitExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::CatalogCommand(payload) => {
                CatalogCommandExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::LakeProcedure(payload) => {
                LakeProcedureExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::DeltaMaintenance(payload) => {
                sail_delta_lake::physical_plan::DeltaMaintenanceExec::decode_payload(
                    payload,
                    &decode_ctx,
                )
            }
            NodeKind::IcebergProcedure(payload) => {
                IcebergProcedureExec::decode_payload(payload, &decode_ctx)
            }
            NodeKind::Barrier(payload) => BarrierExec::decode_payload(payload, &decode_ctx),
            kind @ (NodeKind::InputFileMetadata(..)
            | NodeKind::Text(..)
            | NodeKind::BinarySource(..)
            | NodeKind::Csv(..)
            | NodeKind::Parquet(..)
            | NodeKind::NdJson(..)
            | NodeKind::Arrow(..)
            | NodeKind::IcebergImported(..)
            | NodeKind::Avro(..)
            | NodeKind::Memory(..)) => RemoteDataSourceExec::decode_payload(kind, &decode_ctx),
            // Newly registered nodes can be named-only. This fallback reads historical tags.
            _ => plan_err!("unsupported physical plan node: {node_kind:?}"),
        }
    }

    fn try_decode_lex_ordering(
        &self,
        lex_ordering: &r#gen::LexOrdering,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<LexOrdering> {
        let lex_ordering: Vec<PhysicalSortExprNode> = lex_ordering
            .values
            .iter()
            .map(|x| try_decode_message(x))
            .collect::<Result<_>>()?;
        let lex_ordering = LexOrdering::new(
            parse_physical_sort_exprs(
                &lex_ordering,
                &PhysicalPlanDecodeContext::new(ctx, self),
                schema,
                proto_converter,
            )
            .map_err(|e| plan_datafusion_err!("failed to decode lex ordering: {e}"))?,
        );
        match lex_ordering {
            Some(lex_ordering) => Ok(lex_ordering),
            None => plan_err!("failed to decode lex ordering: invalid sort expressions"),
        }
    }

    pub(super) fn try_decode_partitioned_top_k_window_fn_kind(kind: i32) -> Result<WindowFnKind> {
        match r#gen::PartitionedTopKWindowFnKind::try_from(kind).map_err(|_| {
            plan_datafusion_err!("invalid PartitionedTopKExec window function kind: {kind}")
        })? {
            r#gen::PartitionedTopKWindowFnKind::Unspecified => {
                plan_err!("PartitionedTopKExec window function kind is unspecified")
            }
            r#gen::PartitionedTopKWindowFnKind::RowNumber => Ok(WindowFnKind::RowNumber),
            r#gen::PartitionedTopKWindowFnKind::Rank => Ok(WindowFnKind::Rank),
            r#gen::PartitionedTopKWindowFnKind::DenseRank => Ok(WindowFnKind::DenseRank),
        }
    }
}
