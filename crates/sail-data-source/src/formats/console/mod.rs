// SPDX-License-Identifier: Apache-2.0

mod options;
mod writer;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Extension, LogicalPlan, TableSource, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err, not_impl_err, plan_err};
use datafusion_expr::{Expr, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common_datafusion::datasource::{DataSource, SinkInfo, SinkMode, SourceInfo};
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_common_datafusion::utils::items::ItemTaker;

pub use crate::formats::console::writer::ConsoleSinkExec;
use crate::options::ResolveOptions;
use crate::options::r#gen::ConsoleWriteOptions;

/// Write data to stdout for testing purposes.
#[derive(Debug)]
pub struct ConsoleDataSource;

#[async_trait]
impl DataSource for ConsoleDataSource {
    fn name(&self) -> &str {
        "console"
    }

    async fn create_source(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        not_impl_err!("console data source does not support reading")
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let SinkInfo {
            input,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by: _,
            options,
            lakehouse_table: _,
            sql_insert: _,
            metadata_only: _,
            identity_columns_to_track: _,
            delta_append_predicate: _,
            delta_retry_validation_error: _,
            snapshot_pins: _,
            overwrite_static_partition: _,
            catalog_commit: _,
        } = info;
        if !matches!(mode, SinkMode::Append) {
            return not_impl_err!("the console data source only supports append mode");
        }
        if !partition_by.is_empty() {
            return not_impl_err!("the console data source does not support partitioning");
        }
        if bucket_by.is_some() || !sort_order.is_empty() {
            return not_impl_err!("the console data source does not support bucketing");
        }
        let ConsoleWriteOptions {} = ConsoleWriteOptions::resolve(ctx, options)?;
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(ConsoleWriteNode::new(Arc::new(input))),
        }))
    }

    async fn create_physical_writer(
        &self,
        ctx: &dyn Session,
        info: sail_common_datafusion::datasource::PhysicalSinkInfo,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !matches!(info.mode, SinkMode::Append) {
            return not_impl_err!("the console data source only supports append mode");
        }
        if !info.partition_by.is_empty() {
            return not_impl_err!("the console data source does not support partitioning");
        }
        if info.bucket_by.is_some() || !info.sort_order.is_empty() {
            return not_impl_err!("the console data source does not support bucketing");
        }
        let ConsoleWriteOptions {} = ConsoleWriteOptions::resolve(ctx, info.options)?;
        if !is_flow_event_schema(info.input.schema().as_ref()) {
            return plan_err!("the console data source only supports streaming data");
        }
        Ok(Arc::new(ConsoleSinkExec::new(info.input)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct ConsoleWriteNode {
    input: Arc<LogicalPlan>,
    #[educe(PartialOrd(ignore))]
    schema: DFSchemaRef,
}

impl ConsoleWriteNode {
    pub fn new(input: Arc<LogicalPlan>) -> Self {
        Self {
            input,
            schema: Arc::new(DFSchema::empty()),
        }
    }

    pub fn name(&self) -> &str {
        "ConsoleWrite"
    }
}

impl UserDefinedLogicalNodeCore for ConsoleWriteNode {
    fn name(&self) -> &str {
        self.name()
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self::new(Arc::new(inputs.one()?)))
    }
}

#[derive(Debug, Default)]
pub struct ConsolePhysicalPlanner;

#[async_trait]
impl ExtensionPlanner for ConsolePhysicalPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !node.as_any().is::<ConsoleWriteNode>() {
            return Ok(None);
        }
        let [input] = physical_inputs else {
            return internal_err!("ConsoleWriteNode requires exactly one physical input");
        };
        if !is_flow_event_schema(input.schema().as_ref()) {
            return plan_err!("the console data source only supports streaming data");
        }
        Ok(Some(Arc::new(ConsoleSinkExec::new(input.clone()))))
    }
}
