// SPDX-License-Identifier: Apache-2.0

use std::any::TypeId;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use datafusion::common::Result;
use datafusion::datasource::sink::DataSinkExec;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::proto::{
    ExtensionExprFromProto, ExtensionPlanFromProto, ProtoDecoderRegistry,
};
use sail_catalog_system::physical_plan::SystemTableExec;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionDefaultExpr,
};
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
    DeltaMaintenanceExec, DeltaMetadataStatsExec, DeltaOptimizeRewriteExec, DeltaRemoveActionsExec,
    DeltaScanByAddsExec, DeltaWriterExec,
};
use sail_iceberg::physical_plan::merge_metadata_exec::UnsupportedIcebergRowScanExec;
use sail_iceberg::physical_plan::{
    IcebergCommitExec, IcebergDeleteApplyExec, IcebergDiscoveryExec,
    IcebergEqualityDeleteWriterExec, IcebergFileTasksExec, IcebergManifestScanExec,
    IcebergMergeMetadataExec, IcebergMetadataRelationExec, IcebergMetadataScanExec,
    IcebergPartitionTransformExpr, IcebergProcedureExec, IcebergRewriteExec,
    IcebergScanByDataFilesExec, IcebergWriterExec,
};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_physical_plan::coalesce::CoalesceExec;
use sail_physical_plan::data_source::RemoteDataSourceExec;
use sail_physical_plan::identity_generate::IdentityGenerateExec;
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

use super::extension::{NamedExpr, NamedPlan, PlanPayload};
use crate::plan::StageInputExec;

struct PlanCodec {
    adapt: fn(&Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>,
    register: fn(&mut ProtoDecoderRegistry) -> Result<()>,
}
impl PlanCodec {
    fn of<T: PlanPayload>() -> (TypeId, Self) {
        (
            TypeId::of::<T>(),
            Self {
                adapt: NamedPlan::<T>::adapt,
                register: NamedPlan::<T>::register_proto,
            },
        )
    }
}
static PLANS: LazyLock<HashMap<TypeId, PlanCodec>> = LazyLock::new(|| {
    HashMap::from([
        PlanCodec::of::<ShowStringExec>(),
        PlanCodec::of::<TailExec>(),
        PlanCodec::of::<SchemaPivotExec>(),
        PlanCodec::of::<RemoteCheckpointWriteExec>(),
        PlanCodec::of::<RemoteCheckpointCommitExec>(),
        PlanCodec::of::<StreamCollectorExec>(),
        PlanCodec::of::<StreamLimitExec>(),
        PlanCodec::of::<StreamFilterExec>(),
        PlanCodec::of::<StreamSourceAdapterExec>(),
        PlanCodec::of::<MergeCardinalityCheckExec>(),
        PlanCodec::of::<IdentityGenerateExec>(),
        PlanCodec::of::<MonotonicIdExec>(),
        PlanCodec::of::<SeededRandomExec>(),
        PlanCodec::of::<SparkPartitionIdExec>(),
        PlanCodec::of::<RangePartitionResampleExec>(),
        PlanCodec::of::<RangePartitionSampleExec>(),
        PlanCodec::of::<RangeSplitPointsExec>(),
        PlanCodec::of::<RangeResampleDecisionExec>(),
        PlanCodec::of::<RangeResampleExec>(),
        PlanCodec::of::<RangeChannelExec>(),
        PlanCodec::of::<CoalesceExec>(),
        PlanCodec::of::<CatalogCommandExec>(),
        PlanCodec::of::<BarrierExec>(),
        PlanCodec::of::<RangeExec>(),
        PlanCodec::of::<DeltaWriterExec>(),
        PlanCodec::of::<DeltaCommitExec>(),
        PlanCodec::of::<DeltaScanByAddsExec>(),
        PlanCodec::of::<DeltaDiscoveryExec>(),
        PlanCodec::of::<DeltaMetadataStatsExec>(),
        PlanCodec::of::<DeltaRemoveActionsExec>(),
        PlanCodec::of::<DeltaLogReplayExec>(),
        PlanCodec::of::<DeletionVectorRowsWriterExec>(),
        PlanCodec::of::<DeltaOptimizeRewriteExec>(),
        PlanCodec::of::<DeltaMaintenanceExec>(),
        PlanCodec::of::<IcebergWriterExec>(),
        PlanCodec::of::<IcebergCommitExec>(),
        PlanCodec::of::<IcebergManifestScanExec>(),
        PlanCodec::of::<IcebergDiscoveryExec>(),
        PlanCodec::of::<IcebergScanByDataFilesExec>(),
        PlanCodec::of::<IcebergFileTasksExec>(),
        PlanCodec::of::<IcebergRewriteExec>(),
        PlanCodec::of::<IcebergMetadataRelationExec>(),
        PlanCodec::of::<IcebergMetadataScanExec>(),
        PlanCodec::of::<IcebergDeleteApplyExec>(),
        PlanCodec::of::<IcebergMergeMetadataExec>(),
        PlanCodec::of::<IcebergEqualityDeleteWriterExec>(),
        PlanCodec::of::<IcebergProcedureExec>(),
        PlanCodec::of::<UnsupportedIcebergRowScanExec>(),
        PlanCodec::of::<ConsoleSinkExec>(),
        PlanCodec::of::<NoopSinkExec>(),
        PlanCodec::of::<SocketSourceExec>(),
        PlanCodec::of::<RateSourceExec>(),
        PlanCodec::of::<PythonDataSourceExec>(),
        PlanCodec::of::<PythonDataSourceWriteExec>(),
        PlanCodec::of::<PythonDataSourceWriteCommitExec>(),
        PlanCodec::of::<HivePartitionWriteExec>(),
        PlanCodec::of::<FileDeleteExec>(),
        PlanCodec::of::<SystemTableExec>(),
        PlanCodec::of::<StageInputExec<usize>>(),
        PlanCodec::of::<MapPartitionsExec>(),
        PlanCodec::of::<LakeProcedureExec>(),
        PlanCodec::of::<RemoteDataSourceExec>(),
        PlanCodec::of::<DataSinkExec>(),
    ])
});

pub(crate) fn adapt_plan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let mut inner = plan.as_ref();
    while let Some(delegate) = inner.downcast_delegate() {
        inner = delegate;
    }
    if let Some(sink) = inner.downcast_ref::<DataSinkExec>()
        && !sink.sink().is::<TextSink>()
    {
        return None;
    }
    PLANS.get(&inner.type_id()).map(|codec| (codec.adapt)(plan))
}

pub(crate) fn adapt_expr(expr: &Arc<dyn PhysicalExpr>) -> Option<Arc<dyn PhysicalExpr>> {
    if let Some(cast) = expr.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
        Some(Arc::new(NamedExpr(cast.clone())))
    } else if let Some(default) = expr.downcast_ref::<SchemaEvolutionDefaultExpr>() {
        Some(Arc::new(NamedExpr(default.clone())))
    } else {
        expr.downcast_ref::<IcebergPartitionTransformExpr>()
            .map(|expr| Arc::new(NamedExpr(expr.clone())) as Arc<dyn PhysicalExpr>)
    }
}

/// Add Sail's named physical plan and expression decoders to a DataFusion session.
pub fn register_proto(registry: &mut ProtoDecoderRegistry) -> Result<()> {
    for codec in PLANS.values() {
        (codec.register)(registry)?;
    }
    NamedExpr::<SchemaEvolutionCastColumnExpr>::register_proto(registry)?;
    NamedExpr::<SchemaEvolutionDefaultExpr>::register_proto(registry)?;
    NamedExpr::<IcebergPartitionTransformExpr>::register_proto(registry)
}
