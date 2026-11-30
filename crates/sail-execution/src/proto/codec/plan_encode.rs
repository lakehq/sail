// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::partitioned_topk::{PartitionedTopKExec, WindowFnKind};
use datafusion::physical_plan::work_table::WorkTableExec;
use datafusion_proto::generated::datafusion_common as gen_datafusion_common;
use datafusion_proto::physical_plan::PhysicalProtoConverterExtension;
use datafusion_proto::physical_plan::to_proto::serialize_physical_sort_exprs;
use datafusion_proto::protobuf::JoinType as ProtoJoinType;
use prost::Message;

use super::RemoteExecutionCodec;
use super::extension::try_encode_schema;
use crate::plan::r#gen;
use crate::plan::r#gen::ExtendedPhysicalPlanNode;
use crate::plan::r#gen::extended_physical_plan_node::NodeKind;
use crate::proto::encode::{
    try_encode_field_ref, try_encode_message, try_encode_physical_expr_with_converter,
    try_encode_physical_plan_with_converter,
};
impl RemoteExecutionCodec {
    pub(super) fn encode_plan(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        if let Some(adapter) = super::registry::adapt_plan(&node) {
            let proto = proto_converter.execution_plan_to_proto(&adapter, self)?;
            let Some(datafusion_proto::protobuf::physical_plan_node::PhysicalPlanType::Extension(
                ext,
            )) = proto.physical_plan_type
            else {
                return plan_err!("expected Sail extension plan");
            };
            buf.extend_from_slice(&ext.node);
            return Ok(());
        }
        let node_kind = if let Some(work_table) = node.downcast_ref::<WorkTableExec>() {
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
        } else {
            return plan_err!("unsupported physical plan node: {node:?}");
        };
        let node = ExtendedPhysicalPlanNode {
            node_kind: Some(node_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode plan: {e}"))
    }

    fn try_encode_lex_ordering(
        &self,
        lex_ordering: &LexOrdering,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::LexOrdering> {
        let lex_ordering =
            serialize_physical_sort_exprs(lex_ordering.to_vec(), self, proto_converter)?;
        let lex_ordering = lex_ordering
            .into_iter()
            .map(try_encode_message)
            .collect::<Result<_>>()?;
        Ok(r#gen::LexOrdering {
            values: lex_ordering,
        })
    }

    fn try_encode_partitioned_top_k_window_fn_kind(kind: WindowFnKind) -> i32 {
        (match kind {
            WindowFnKind::RowNumber => r#gen::PartitionedTopKWindowFnKind::RowNumber,
            WindowFnKind::Rank => r#gen::PartitionedTopKWindowFnKind::Rank,
            WindowFnKind::DenseRank => r#gen::PartitionedTopKWindowFnKind::DenseRank,
        }) as i32
    }
}
