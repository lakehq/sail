// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, plan_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::TryStreamExt;

use crate::procedure::stats::table::{
    TableStatsColumnSpec, TableStatsPartitionAccumulator, table_stats_sketch_schema,
};

/// Partition-parallel worker operator that computes compacted DataSketches
/// AlphaSketch blobs for each target column of an Iceberg table scan partition.
#[derive(Debug, Clone)]
pub struct IcebergTableStatsExec {
    input: Arc<dyn ExecutionPlan>,
    columns: Vec<TableStatsColumnSpec>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl IcebergTableStatsExec {
    pub fn try_new(
        input: Arc<dyn ExecutionPlan>,
        columns: Vec<TableStatsColumnSpec>,
    ) -> Result<Self> {
        if columns.is_empty() {
            return plan_err!("IcebergTableStatsExec requires at least one column");
        }
        let input_schema = input.schema();
        for col in &columns {
            input_schema.index_of(&col.root_column)?;
        }
        let schema = table_stats_sketch_schema();
        let partitions = input.output_partitioning().partition_count();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Ok(Self {
            input,
            columns,
            schema,
            properties,
        })
    }

    pub fn try_new_from_serialized(input: Arc<dyn ExecutionPlan>, columns: &str) -> Result<Self> {
        let columns: Vec<TableStatsColumnSpec> =
            serde_json::from_str(columns).map_err(|error| {
                DataFusionError::Plan(format!(
                    "failed to decode Iceberg table stats columns: {error}"
                ))
            })?;
        Self::try_new(input, columns)
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn columns(&self) -> &[TableStatsColumnSpec] {
        &self.columns
    }

    pub fn serialized_columns(&self) -> Result<String> {
        serde_json::to_string(&self.columns).map_err(|error| {
            DataFusionError::Plan(format!(
                "failed to encode Iceberg table stats columns: {error}"
            ))
        })
    }
}

impl DisplayAs for IcebergTableStatsExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "IcebergTableStatsExec: columns={}", self.columns.len())
    }
}

impl ExecutionPlan for IcebergTableStatsExec {
    fn name(&self) -> &'static str {
        Self::static_name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    #[expect(deprecated)]
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: datafusion::physical_plan::ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.with_new_children(children)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input]: [_; 1] = children.try_into().map_err(|_| {
            internal_datafusion_err!("IcebergTableStatsExec requires exactly one child")
        })?;
        Ok(Arc::new(Self::try_new(input, self.columns.clone())?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut accumulator =
            TableStatsPartitionAccumulator::try_new(self.input.schema().as_ref(), &self.columns)?;
        let mut input_stream = self.input.execute(partition, context)?;
        let schema = Arc::clone(&self.schema);
        let stream = futures::stream::once(async move {
            while let Some(batch) = input_stream.try_next().await? {
                accumulator.update(&batch)?;
            }
            accumulator.finish()
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}
