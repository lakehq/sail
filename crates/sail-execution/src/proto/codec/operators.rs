// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_function::scalar::math::utils::partition_random::PartitionSeed;
use sail_logical_plan::range::Range;
use sail_logical_plan::show_string::{ShowStringFormat, ShowStringStyle};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::identity_generate::IdentityGenerateExec;
use sail_physical_plan::merge_cardinality_check::MergeCardinalityCheckExec;
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::range_sample::{RangePartitionResampleExec, RangePartitionSampleExec};
use sail_physical_plan::range_split::{
    RangeChannelExec, RangeResampleDecisionExec, RangeResampleExec, RangeSampleOptions,
    RangeSplitPointsExec,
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

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_expr, decode_plan,
    encode_expr, encode_plan, try_decode_projection, try_decode_schema, try_encode_projection,
    try_encode_schema,
};
use super::plan_properties::{
    try_decode_lex_ordering, try_decode_partitioning, try_encode_lex_ordering,
    try_encode_partitioning,
};
use crate::plan::r#gen as wire;

impl PlanPayload for ShowStringExec {
    super::extension::plan_variant!(ShowStringExec, ShowString);
    type Payload = wire::ShowStringExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(wire::ShowStringExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            names: self.names().to_vec(),
            limit: self.limit() as u64,
            style: try_encode_show_string_style(self.format().style())?,
            truncate: self.format().truncate() as u64,
            schema,
            timezone: self.format().timezone().map(|x| x.to_string()),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::ShowStringExecNode {
            input,
            names,
            limit,
            style,
            truncate,
            schema,
            timezone,
        } = payload;
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(ShowStringExec::new(
            decode_plan(ctx, &input)?,
            names,
            limit as usize,
            ShowStringFormat::new(try_decode_show_string_style(style)?, truncate as usize)
                .with_timezone(timezone.map(Arc::from)),
            Arc::new(schema),
        )))
    }
}

impl PlanPayload for TailExec {
    super::extension::plan_variant!(TailExec, Tail);
    type Payload = wire::TailExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::TailExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            fetch: self.fetch() as u64,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::TailExecNode { input, fetch } = payload;
        Ok(Arc::new(TailExec::new(
            decode_plan(ctx, &input)?,
            fetch as usize,
        )))
    }
}

impl PlanPayload for SchemaPivotExec {
    super::extension::plan_variant!(SchemaPivotExec, SchemaPivot);
    type Payload = wire::SchemaPivotExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(wire::SchemaPivotExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            names: self.names().to_vec(),
            schema,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::SchemaPivotExecNode {
            input,
            names,
            schema,
        } = payload;
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(SchemaPivotExec::new(
            decode_plan(ctx, &input)?,
            names,
            Arc::new(schema),
        )))
    }
}

impl PlanPayload for RemoteCheckpointWriteExec {
    super::extension::plan_variant!(RemoteCheckpointWriteExec, RemoteCheckpointWrite);
    type Payload = wire::RemoteCheckpointWriteExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RemoteCheckpointWriteExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            object_store_url: self.object_store_url().as_str().to_string(),
            prefix: self.prefix().to_string(),
            storage_schema: try_encode_schema(self.storage_schema().as_ref())?,
            input_ordering: self
                .input_ordering()
                .map(|ordering| try_encode_lex_ordering(ordering, ctx))
                .transpose()?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RemoteCheckpointWriteExecNode {
            input,
            object_store_url,
            prefix,
            storage_schema,
            input_ordering,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let object_store_url =
            datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
        let prefix = object_store::path::Path::parse(prefix)
            .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
        let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
        let input_ordering = input_ordering
            .map(|ordering| try_decode_lex_ordering(&ordering, &input.schema(), ctx))
            .transpose()?;
        Ok(Arc::new(RemoteCheckpointWriteExec::try_new(
            input,
            object_store_url,
            prefix,
            storage_schema,
            input_ordering,
        )?))
    }
}

impl PlanPayload for RemoteCheckpointCommitExec {
    super::extension::plan_variant!(RemoteCheckpointCommitExec, RemoteCheckpointCommit);
    type Payload = wire::RemoteCheckpointCommitExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RemoteCheckpointCommitExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            relation_id: self.relation_id().to_string(),
            object_store_url: self.object_store_url().as_str().to_string(),
            prefix: self.prefix().to_string(),
            logical_schema: try_encode_schema(self.logical_schema().as_ref())?,
            storage_schema: try_encode_schema(self.storage_schema().as_ref())?,
            output_partitioning: try_encode_partitioning(self.checkpoint_partitioning(), ctx)?,
            output_ordering: self
                .checkpoint_ordering()
                .map(|ordering| try_encode_lex_ordering(ordering, ctx))
                .transpose()?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RemoteCheckpointCommitExecNode {
            input,
            relation_id,
            object_store_url,
            prefix,
            logical_schema,
            storage_schema,
            output_partitioning,
            output_ordering,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let object_store_url =
            datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
        let prefix = object_store::path::Path::parse(prefix)
            .map_err(|error| plan_datafusion_err!("invalid checkpoint prefix: {error}"))?;
        let logical_schema = Arc::new(try_decode_schema(&logical_schema)?);
        let storage_schema = Arc::new(try_decode_schema(&storage_schema)?);
        let output_partitioning =
            try_decode_partitioning(&output_partitioning, &storage_schema, ctx)?;
        let output_ordering = output_ordering
            .map(|ordering| try_decode_lex_ordering(&ordering, &storage_schema, ctx))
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
}

impl PlanPayload for StreamCollectorExec {
    super::extension::plan_variant!(StreamCollectorExec, StreamCollector);
    type Payload = wire::StreamCollectorExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::StreamCollectorExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::StreamCollectorExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(StreamCollectorExec::try_new(input)?))
    }
}

impl PlanPayload for StreamLimitExec {
    super::extension::plan_variant!(StreamLimitExec, StreamLimit);
    type Payload = wire::StreamLimitExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let skip = u64::try_from(self.skip())
            .map_err(|_| plan_datafusion_err!("cannot encode skip value for StreamLimitExec"))?;
        let fetch =
            self.fetch().map(u64::try_from).transpose().map_err(|_| {
                plan_datafusion_err!("cannot encode fetch value for StreamLimitExec")
            })?;
        Ok(wire::StreamLimitExecNode { input, skip, fetch })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::StreamLimitExecNode { input, skip, fetch } = payload;
        let input = decode_plan(ctx, &input)?;
        let skip = usize::try_from(skip)
            .map_err(|_| plan_datafusion_err!("invalid skip value for StreamLimitExec"))?;
        let fetch = fetch
            .map(usize::try_from)
            .transpose()
            .map_err(|_| plan_datafusion_err!("invalid fetch value for StreamLimitExec"))?;
        Ok(Arc::new(StreamLimitExec::try_new(input, skip, fetch)?))
    }
}

impl PlanPayload for StreamFilterExec {
    super::extension::plan_variant!(StreamFilterExec, StreamFilter);
    type Payload = wire::StreamFilterExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let predicate = encode_expr(ctx, self.predicate())?;
        Ok(wire::StreamFilterExecNode { input, predicate })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::StreamFilterExecNode { input, predicate } = payload;
        let input = decode_plan(ctx, &input)?;
        let predicate = decode_expr(ctx, &predicate, &input.schema())?;
        Ok(Arc::new(StreamFilterExec::try_new(input, predicate)?))
    }
}

impl PlanPayload for StreamSourceAdapterExec {
    super::extension::plan_variant!(StreamSourceAdapterExec, StreamSourceAdapter);
    type Payload = wire::StreamSourceAdapterExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::StreamSourceAdapterExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::StreamSourceAdapterExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(StreamSourceAdapterExec::new(input)))
    }
}

impl PlanPayload for MergeCardinalityCheckExec {
    super::extension::plan_variant!(MergeCardinalityCheckExec, MergeCardinalityCheck);
    type Payload = wire::MergeCardinalityCheckExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::MergeCardinalityCheckExecNode {
            input,
            target_row_id_col: self.target_row_id_col().to_string(),
            target_present_col: self.target_present_col().to_string(),
            source_present_col: self.source_present_col().to_string(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::MergeCardinalityCheckExecNode {
            input,
            target_row_id_col,
            target_present_col,
            source_present_col,
        } = payload;
        Ok(Arc::new(MergeCardinalityCheckExec::new(
            decode_plan(ctx, &input)?,
            target_row_id_col,
            target_present_col,
            source_present_col,
        )?))
    }
}

impl PlanPayload for IdentityGenerateExec {
    super::extension::plan_variant!(IdentityGenerateExec, IdentityGenerate);
    type Payload = wire::IdentityGenerateExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::IdentityGenerateExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            allocation_partitions: self.allocation_partitions() as u64,
            columns: self
                .columns()
                .iter()
                .map(|column| wire::IdentityGenerateColumn {
                    output: column.output.clone(),
                    column_name: column.column_name.clone(),
                    mask_index: column.mask.map(|index| index as u64),
                    start: column.start,
                    step: column.step,
                    high_water_mark: column.high_water_mark,
                })
                .collect(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::IdentityGenerateExecNode {
            input,
            columns,
            allocation_partitions,
        } = payload;
        let columns =
            columns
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
                decode_plan(ctx, &input)?,
                columns,
                Some(
                    usize::try_from(allocation_partitions)
                        .map_err(|_| plan_datafusion_err!("identity partition count too large"))?,
                ),
            )?,
        ))
    }
}

impl PlanPayload for MonotonicIdExec {
    super::extension::plan_variant!(MonotonicIdExec, MonotonicId);
    type Payload = wire::MonotonicIdExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(wire::MonotonicIdExecNode {
            input,
            column_name: self.column_name().to_string(),
            schema,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::MonotonicIdExecNode {
            input,
            column_name,
            schema,
        } = payload;
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(MonotonicIdExec::try_new(
            decode_plan(ctx, &input)?,
            column_name,
            Arc::new(schema),
        )?))
    }
}

impl PlanPayload for SeededRandomExec {
    super::extension::plan_variant!(SeededRandomExec, SeededRandom);
    type Payload = wire::SeededRandomExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let columns = self
            .columns()
            .iter()
            .map(|column| {
                Ok(wire::SeededRandomColumn {
                    name: column.name.clone(),
                    expr: encode_expr(ctx, &column.expr)?,
                    seed: try_encode_partition_seed(column.seed)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(wire::SeededRandomExecNode {
            input,
            columns,
            schema,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::SeededRandomExecNode {
            input,
            columns,
            schema,
        } = payload;
        let schema = try_decode_schema(&schema)?;
        let input = decode_plan(ctx, &input)?;
        let input_schema = input.schema();
        let columns = columns
            .into_iter()
            .map(|column| {
                let wire::SeededRandomColumn { name, expr, seed } = column;
                Ok(SeededRandomExprColumn {
                    name,
                    expr: decode_expr(ctx, &expr, &input_schema)?,
                    seed: try_decode_partition_seed(seed)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(SeededRandomExec::try_new(
            input,
            columns,
            Arc::new(schema),
        )?))
    }
}

impl PlanPayload for SparkPartitionIdExec {
    super::extension::plan_variant!(SparkPartitionIdExec, SparkPartitionId);
    type Payload = wire::SparkPartitionIdExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let schema = try_encode_schema(self.schema().as_ref())?;
        Ok(wire::SparkPartitionIdExecNode {
            input,
            column_name: self.column_name().to_string(),
            schema,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::SparkPartitionIdExecNode {
            input,
            column_name,
            schema,
        } = payload;
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(SparkPartitionIdExec::try_new(
            decode_plan(ctx, &input)?,
            column_name,
            Arc::new(schema),
        )?))
    }
}

impl PlanPayload for RangePartitionResampleExec {
    super::extension::plan_variant!(RangePartitionResampleExec, RangePartitionResample);
    type Payload = wire::RangePartitionResampleExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::RangePartitionResampleExecNode {
            input,
            fraction: self.fraction(),
            partitions: self.partitions().iter().map(|&p| p as u64).collect(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangePartitionResampleExecNode {
            input,
            fraction,
            partitions,
        } = payload;
        Ok(Arc::new(RangePartitionResampleExec::try_new(
            decode_plan(ctx, &input)?,
            fraction,
            partitions
                .into_iter()
                .map(|p| usize::try_from(p).map_err(|e| plan_datafusion_err!("{e}")))
                .collect::<Result<Vec<_>>>()?,
        )?))
    }
}

impl PlanPayload for RangePartitionSampleExec {
    super::extension::plan_variant!(RangePartitionSampleExec, RangePartitionSample);
    type Payload = wire::RangePartitionSampleExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::RangePartitionSampleExecNode {
            input,
            sample_size: self.sample_size() as u64,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangePartitionSampleExecNode { input, sample_size } = payload;
        Ok(Arc::new(RangePartitionSampleExec::try_new(
            decode_plan(ctx, &input)?,
            usize::try_from(sample_size).map_err(|e| plan_datafusion_err!("{e}"))?,
        )?))
    }
}

impl PlanPayload for RangeSplitPointsExec {
    super::extension::plan_variant!(RangeSplitPointsExec, RangeSplitPoints);
    type Payload = wire::RangeSplitPointsExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RangeSplitPointsExecNode {
            sample: encode_plan(ctx, self.sample().clone())?,
            resample: encode_plan(ctx, self.resample().clone())?,
            options: Some(encode_range_sample_options(self.options())),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangeSplitPointsExecNode {
            sample,
            resample,
            options,
        } = payload;
        Ok(Arc::new(RangeSplitPointsExec::try_new(
            decode_plan(ctx, &sample)?,
            decode_plan(ctx, &resample)?,
            decode_range_sample_options(options)?,
        )?))
    }
}

impl PlanPayload for RangeResampleDecisionExec {
    super::extension::plan_variant!(RangeResampleDecisionExec, RangeResampleDecision);
    type Payload = wire::RangeResampleDecisionExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RangeResampleDecisionExecNode {
            sample: encode_plan(ctx, self.sample().clone())?,
            options: Some(encode_range_sample_options(self.options())),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangeResampleDecisionExecNode { sample, options } = payload;
        Ok(Arc::new(RangeResampleDecisionExec::try_new(
            decode_plan(ctx, &sample)?,
            decode_range_sample_options(options)?,
        )?))
    }
}

impl PlanPayload for RangeResampleExec {
    super::extension::plan_variant!(RangeResampleExec, RangeResample);
    type Payload = wire::RangeResampleExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RangeResampleExecNode {
            input: encode_plan(ctx, self.input().clone())?,
            decisions: encode_plan(ctx, self.decisions().clone())?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangeResampleExecNode { input, decisions } = payload;
        Ok(Arc::new(RangeResampleExec::try_new(
            decode_plan(ctx, &input)?,
            decode_plan(ctx, &decisions)?,
        )?))
    }
}

impl PlanPayload for RangeChannelExec {
    super::extension::plan_variant!(RangeChannelExec, RangeChannel);
    type Payload = wire::RangeChannelExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        let split_points = encode_plan(ctx, self.split_points().clone())?;
        Ok(wire::RangeChannelExecNode {
            input,
            split_points,
            ordering: Some(try_encode_lex_ordering(self.ordering(), ctx)?),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RangeChannelExecNode {
            input,
            split_points,
            ordering,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        let split_points = decode_plan(ctx, &split_points)?;
        let ordering = ordering
            .ok_or_else(|| plan_datafusion_err!("RangeChannelExec is missing its ordering"))?;
        let ordering = try_decode_lex_ordering(&ordering, input.schema().as_ref(), ctx)?;
        Ok(Arc::new(RangeChannelExec::try_new(
            input,
            split_points,
            ordering,
        )?))
    }
}

impl PlanPayload for CoalesceExec {
    super::extension::plan_variant!(CoalesceExec, Coalesce);
    type Payload = wire::CoalesceExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::CoalesceExecNode {
            input,
            output_partitions: u64::try_from(self.output_partitions())
                .map_err(|e| plan_datafusion_err!("{e}"))?,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::CoalesceExecNode {
            input,
            output_partitions,
        } = payload;
        Ok(Arc::new(CoalesceExec::new(
            decode_plan(ctx, &input)?,
            usize::try_from(output_partitions).map_err(|e| plan_datafusion_err!("{e}"))?,
        )))
    }
}

impl PlanPayload for CatalogCommandExec {
    super::extension::plan_variant!(CatalogCommandExec, CatalogCommand);
    type Payload = wire::CatalogCommandExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let schema = try_encode_schema(self.schema().as_ref())?;
        let command = serde_json::to_string(self.command())
            .map_err(|e| plan_datafusion_err!("failed to encode CatalogCommand: {e}"))?;
        Ok(wire::CatalogCommandExecNode { schema, command })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::CatalogCommandExecNode { schema, command } = payload;
        let schema = Arc::new(try_decode_schema(&schema)?);
        let command: sail_catalog::command::CatalogCommand = serde_json::from_str(&command)
            .map_err(|e| plan_datafusion_err!("failed to decode CatalogCommand: {e}"))?;
        Ok(Arc::new(CatalogCommandExec::new(command, schema)))
    }
}

impl PlanPayload for BarrierExec {
    super::extension::plan_variant!(BarrierExec, Barrier);
    type Payload = wire::BarrierExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let preconditions = self
            .preconditions()
            .iter()
            .map(|child| encode_plan(ctx, child.clone()))
            .collect::<Result<_>>()?;
        let plan = encode_plan(ctx, self.plan().clone())?;
        Ok(wire::BarrierExecNode {
            preconditions,
            plan,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::BarrierExecNode {
            preconditions,
            plan,
        } = payload;
        let preconditions = preconditions
            .into_iter()
            .map(|i| decode_plan(ctx, &i))
            .collect::<Result<_>>()?;
        let plan = decode_plan(ctx, &plan)?;
        Ok(Arc::new(BarrierExec::new(preconditions, plan)))
    }
}

fn encode_range_sample_options(options: &RangeSampleOptions) -> wire::RangeSampleOptions {
    wire::RangeSampleOptions {
        sort_options: options
            .sort_options
            .iter()
            .map(|x| wire::SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: options.num_partitions as u64,
        sample_size: options.sample_size,
        partition_sample_size: options.partition_sample_size as u64,
    }
}

fn decode_range_sample_options(
    options: Option<wire::RangeSampleOptions>,
) -> Result<RangeSampleOptions> {
    let Some(options) = options else {
        return plan_err!("range sample options are missing");
    };
    Ok(RangeSampleOptions {
        sort_options: options
            .sort_options
            .into_iter()
            .map(|x| SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: usize::try_from(options.num_partitions)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
        sample_size: options.sample_size,
        partition_sample_size: usize::try_from(options.partition_sample_size)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
    })
}

fn try_decode_show_string_style(style: i32) -> Result<ShowStringStyle> {
    let style = wire::ShowStringStyle::try_from(style)
        .map_err(|e| plan_datafusion_err!("failed to decode style: {e}"))?;
    let style = match style {
        wire::ShowStringStyle::Default => ShowStringStyle::Default,
        wire::ShowStringStyle::Vertical => ShowStringStyle::Vertical,
        wire::ShowStringStyle::Html => ShowStringStyle::Html,
    };
    Ok(style)
}

fn try_encode_show_string_style(style: ShowStringStyle) -> Result<i32> {
    let style = match style {
        ShowStringStyle::Default => wire::ShowStringStyle::Default,
        ShowStringStyle::Vertical => wire::ShowStringStyle::Vertical,
        ShowStringStyle::Html => wire::ShowStringStyle::Html,
    };
    Ok(style as i32)
}

fn try_decode_partition_seed(seed: i32) -> Result<PartitionSeed> {
    let seed = wire::PartitionSeed::try_from(seed)
        .map_err(|e| plan_datafusion_err!("failed to decode partition seed: {e}"))?;
    let seed = match seed {
        wire::PartitionSeed::Offset => PartitionSeed::Offset,
        wire::PartitionSeed::JavaRandom => PartitionSeed::JavaRandom,
    };
    Ok(seed)
}

fn try_encode_partition_seed(seed: PartitionSeed) -> Result<i32> {
    let seed = match seed {
        PartitionSeed::Offset => wire::PartitionSeed::Offset,
        PartitionSeed::JavaRandom => wire::PartitionSeed::JavaRandom,
    };
    Ok(seed as i32)
}

impl PlanPayload for RangeExec {
    super::extension::plan_variant!(RangeExec, Range);
    type Payload = wire::RangeExecNode;
    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::RangeExecNode {
            start: self.range().start,
            end: self.range().end,
            step: self.range().step,
            num_partitions: self.num_partitions() as u64,
            schema: try_encode_schema(self.original_schema())?,
            projection: try_encode_projection(self.projection())?,
        })
    }
    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::try_new(
            Range {
                start: payload.start,
                end: payload.end,
                step: payload.step,
            },
            usize::try_from(payload.num_partitions).map_err(|_| {
                plan_datafusion_err!(
                    "invalid RangeExec partition count: {}",
                    payload.num_partitions
                )
            })?,
            Arc::new(try_decode_schema(&payload.schema)?),
            try_decode_projection(&payload.projection)?,
        )?))
    }
}
