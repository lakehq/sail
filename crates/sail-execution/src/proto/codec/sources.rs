// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_plan::ExecutionPlan;
use sail_data_source::formats::console::ConsoleSinkExec;
use sail_data_source::formats::noop::NoopSinkExec;
use sail_data_source::formats::python::{
    InputPartition, PythonDataSourceExec, PythonDataSourceWriteCommitExec,
    PythonDataSourceWriteExec,
};
use sail_data_source::formats::rate::RateSourceExec;
use sail_data_source::formats::socket::{SocketReadOptions, SocketSourceExec};
use sail_data_source::listing::delete::FileDeleteExec;
use sail_data_source::listing::partition_write::HivePartitionWriteExec;
use sail_data_source::options::r#gen::RateReadOptions;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_plan, encode_plan,
    try_decode_projection, try_decode_schema, try_encode_projection, try_encode_schema,
};
use crate::plan::r#gen as wire;

impl PlanPayload for ConsoleSinkExec {
    super::extension::plan_variant!(ConsoleSinkExec, ConsoleSink);
    type Payload = wire::ConsoleSinkExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::ConsoleSinkExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::ConsoleSinkExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(ConsoleSinkExec::new(input)))
    }
}

impl PlanPayload for NoopSinkExec {
    super::extension::plan_variant!(NoopSinkExec, NoopSink);
    type Payload = wire::NoopSinkExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::NoopSinkExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::NoopSinkExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(NoopSinkExec::new(input)))
    }
}

impl PlanPayload for SocketSourceExec {
    super::extension::plan_variant!(SocketSourceExec, SocketSource);
    type Payload = wire::SocketSourceExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let options = self.options();
        let max_batch_size = u64::try_from(options.max_batch_size)
            .map_err(|_| plan_datafusion_err!("cannot encode max batch size for socket source"))?;
        let schema = try_encode_schema(self.original_schema())?;
        let projection = try_encode_projection(self.projection())?;
        Ok(wire::SocketSourceExecNode {
            host: options.host.clone(),
            port: options.port as u32,
            max_batch_size,
            timeout_sec: options.timeout_sec,
            schema,
            projection,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::SocketSourceExecNode {
            host,
            port,
            max_batch_size,
            timeout_sec,
            schema,
            projection,
        } = payload;
        let options = SocketReadOptions {
            host,
            port: u16::try_from(port)
                .map_err(|_| plan_datafusion_err!("invalid port for socket source"))?,
            max_batch_size: usize::try_from(max_batch_size)
                .map_err(|_| plan_datafusion_err!("invalid max batch size for socket source"))?,
            timeout_sec,
        };
        let schema = try_decode_schema(&schema)?;
        let projection = try_decode_projection(&projection)?;
        Ok(Arc::new(SocketSourceExec::try_new(
            options,
            Arc::new(schema),
            projection,
        )?))
    }
}

impl PlanPayload for RateSourceExec {
    super::extension::plan_variant!(RateSourceExec, RateSource);
    type Payload = wire::RateSourceExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let options = self.options();
        let rows_per_second = u64::try_from(options.rows_per_second)
            .map_err(|_| plan_datafusion_err!("cannot encode rows per second for rate source"))?;
        let num_partitions = u64::try_from(options.num_partitions).map_err(|_| {
            plan_datafusion_err!("cannot encode number of partitions for rate source")
        })?;
        let schema = try_encode_schema(self.original_schema())?;
        let projection = try_encode_projection(self.projection())?;
        Ok(wire::RateSourceExecNode {
            rows_per_second,
            num_partitions,
            schema,
            projection,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::RateSourceExecNode {
            rows_per_second,
            num_partitions,
            schema,
            projection,
        } = payload;
        let options = RateReadOptions {
            rows_per_second: usize::try_from(rows_per_second)
                .map_err(|_| plan_datafusion_err!("invalid rows per second for rate source"))?,
            num_partitions: usize::try_from(num_partitions).map_err(|_| {
                plan_datafusion_err!("invalid number of partitions for rate source")
            })?,
        };
        let projection = try_decode_projection(&projection)?;
        let schema = try_decode_schema(&schema)?;
        Ok(Arc::new(RateSourceExec::try_new(
            options,
            Arc::new(schema),
            projection,
        )?))
    }
}

impl PlanPayload for PythonDataSourceExec {
    super::extension::plan_variant!(PythonDataSourceExec, PythonDataSource);
    type Payload = wire::PythonDataSourceExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let schema = try_encode_schema(self.schema().as_ref())?;
        let partitions = self
            .partitions()
            .iter()
            .map(|p| wire::PythonDataSourceInputPartition {
                partition_id: p.partition_id as u64,
                data: p.data.clone(),
            })
            .collect();
        Ok(wire::PythonDataSourceExecNode {
            pickled_reader: self.pickled_reader().to_vec(),
            schema,
            partitions,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::PythonDataSourceExecNode {
            pickled_reader,
            schema,
            partitions,
        } = payload;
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
}

impl PlanPayload for PythonDataSourceWriteExec {
    super::extension::plan_variant!(PythonDataSourceWriteExec, PythonDataSourceWrite);
    type Payload = wire::PythonDataSourceWriteExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let schema = try_encode_schema(self.input().schema().as_ref())?;
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::PythonDataSourceWriteExecNode {
            pickled_writer: self.pickled_writer().to_vec(),
            schema,
            is_arrow: self.is_arrow(),
            input,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::PythonDataSourceWriteExecNode {
            pickled_writer,
            schema,
            is_arrow,
            input,
        } = payload;
        let schema = Arc::new(try_decode_schema(&schema)?);
        let input = decode_plan(ctx, &input)?;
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
}

impl PlanPayload for PythonDataSourceWriteCommitExec {
    super::extension::plan_variant!(PythonDataSourceWriteCommitExec, PythonDataSourceWriteCommit);
    type Payload = wire::PythonDataSourceWriteCommitExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, self.input().clone())?;
        Ok(wire::PythonDataSourceWriteCommitExecNode {
            pickled_writer: self.pickled_writer().to_vec(),
            expected_partitions: self.expected_partitions() as u64,
            input,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::PythonDataSourceWriteCommitExecNode {
            pickled_writer,
            expected_partitions,
            input,
        } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(PythonDataSourceWriteCommitExec::new(
            input,
            pickled_writer,
            expected_partitions as usize,
        )))
    }
}

impl PlanPayload for HivePartitionWriteExec {
    super::extension::plan_variant!(HivePartitionWriteExec, HivePartitionWrite);
    type Payload = wire::HivePartitionWriteExecNode;

    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let input = encode_plan(ctx, Arc::clone(self.input()))?;
        Ok(wire::HivePartitionWriteExecNode { input })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::HivePartitionWriteExecNode { input } = payload;
        let input = decode_plan(ctx, &input)?;
        Ok(Arc::new(HivePartitionWriteExec::new(input)))
    }
}

impl PlanPayload for FileDeleteExec {
    super::extension::plan_variant!(FileDeleteExec, FileDelete);
    type Payload = wire::FileDeleteExecNode;

    fn encode_payload(&self, _ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        Ok(wire::FileDeleteExecNode {
            object_store_url: self.object_store_url().as_str().to_string(),
            path: self.path().to_string(),
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        _ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let wire::FileDeleteExecNode {
            object_store_url,
            path,
        } = payload;
        let object_store_url =
            datafusion::execution::object_store::ObjectStoreUrl::parse(object_store_url)?;
        let path = object_store::path::Path::parse(path)
            .map_err(|e| plan_datafusion_err!("invalid file delete path: {e}"))?;
        Ok(Arc::new(FileDeleteExec::new(object_store_url, path)))
    }
}
