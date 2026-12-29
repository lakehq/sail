// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use datafusion_common::tree_node::TreeNodeRecursion;
use futures::TryStreamExt;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::{CatalogPartitionField, LakehouseExecutionContext};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, PhysicalSinkInfo, SinkMode,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::WriteOutputKind;
use sail_common_datafusion::session::job::JobService;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;

use crate::config::ServicePlanConfig;
use crate::execute::optimize_physical_plan;
use crate::operation::parse_multipart_identifier;
use crate::services::command::catalog::table::create::PlannedTableDefinition;
use crate::services::command::write::insert::path::execute_path_write;
use crate::services::command::write::insert::publish::execute_table_publication;
use crate::services::command::write::insert::table::execute_table_data_write;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, lake_output_schema, lake_source_for_format,
};

/// Column mapping and replacement policy for table data writes.
#[derive(Debug, Clone)]
pub(crate) enum PlannedInsertMode {
    InsertByPosition {
        overwrite: bool,
    },
    InsertByName {
        overwrite: bool,
    },
    InsertByColumns {
        columns: Vec<String>,
        overwrite: bool,
    },
    Replace,
    ReplaceOn {
        by_name: bool,
    },
    ReplaceUsing {
        columns: Vec<String>,
        by_name: bool,
    },
}

/// Prepared path or sink data write plan.
#[derive(Debug, Clone)]
pub(crate) struct PreparedPathWrite {
    pub path: String,
    pub is_sink: bool,
    pub format: String,
    pub base_sink_mode: SinkMode,
    pub options: Vec<(String, String)>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub clustering_columns: Vec<String>,
    pub sql_insert: bool,
    pub is_directory_insert: bool,
}

/// Semantic table-data write behavior distinguishing SQL inserts, positional inserts,
/// name-aligned table writes, and existing-table DataFrame saves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TableDataSemantics {
    SqlInsert,
    PositionalInsert,
    NameAlignedWrite,
    ExistingTableSave { save_mode: Option<SaveMode> },
}

/// Prepared data write into an existing table or format-qualified path target.
#[derive(Debug, Clone)]
pub(crate) struct PreparedTableDataWrite {
    pub table: Vec<String>,
    pub mode: PlannedInsertMode,
    pub base_sink_mode: SinkMode,
    pub semantics: TableDataSemantics,
    pub partition_by: Vec<CatalogPartitionField>,
    pub clustering_columns: Vec<String>,
    pub options: Vec<(String, String)>,
    pub table_properties: Vec<(String, String)>,
    pub defer_until_execute: bool,
}

/// Prepared table creation or replacement with query data publication.
#[derive(Debug, Clone)]
pub(crate) struct PreparedTablePublication {
    pub table: Vec<String>,
    pub definition: PlannedTableDefinition,
    pub empty_result: bool,
}

/// Semantic physical write plan consumed by `DeferredWriteBuilder` and `DeferredWriteExec`
/// without any frontend-specific variants or nested planner dependencies.
#[derive(Debug, Clone)]
pub(crate) enum PreparedWritePlan {
    Path(PreparedPathWrite),
    TableData(PreparedTableDataWrite),
    TablePublication(PreparedTablePublication),
}

impl PreparedWritePlan {
    fn is_direct_serializable(&self) -> bool {
        match self {
            Self::Path(_) => true,
            Self::TableData(plan) => !plan.defer_until_execute,
            Self::TablePublication(_) => false,
        }
    }
}

pub(crate) struct DeferredWriteBuilder {
    pub plan: PreparedWritePlan,
    pub pre_analyzed: Arc<PreAnalyzedWriteMetadata>,
    pub config: ServicePlanConfig,
    pub context: SessionContext,
}

#[async_trait]
impl PinnedPlanBuilder for DeferredWriteBuilder {
    fn requires_driver_handle(&self) -> bool {
        !self.plan.is_direct_serializable()
    }

    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(input) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "Write command requires one input plan".to_string(),
            ));
        };
        if self.plan.is_direct_serializable() {
            let task_ctx = self.context.task_ctx();
            let writer = prepare_physical_writer(
                &self.context,
                &self.config,
                &task_ctx,
                input,
                self.plan.clone(),
                self.pre_analyzed.as_ref(),
            )
            .await?;
            return Ok(writer);
        }
        Ok(Arc::new(DeferredWriteExec::new(
            input,
            self.plan.clone(),
            Arc::clone(&self.pre_analyzed),
            self.config.clone(),
            self.context.clone(),
        )))
    }
}

/// Streams `input` directly into a format `DataSource::create_physical_writer` when executed.
///
/// Building this plan (including for `EXPLAIN`) performs zero catalog mutations, zero storage
/// writes, zero semantic re-parsing, and zero `MemTable` buffering.
struct DeferredWriteExec {
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedWritePlan,
    pre_analyzed: Arc<PreAnalyzedWriteMetadata>,
    config: ServicePlanConfig,
    context: SessionContext,
    properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for DeferredWriteExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeferredWriteExec")
            .field("plan", &self.plan)
            .finish()
    }
}

fn deferred_write_output_schema(
    context: &SessionContext,
    plan: &PreparedWritePlan,
    config: &ServicePlanConfig,
) -> Arc<arrow_schema::Schema> {
    if let PreparedWritePlan::TablePublication(pub_plan) = plan
        && !pub_plan.empty_result
    {
        let format = pub_plan
            .definition
            .file_format
            .as_deref()
            .unwrap_or(&config.default_table_file_format);
        return lake_output_schema(context, format, WriteOutputKind::CreateTableAsSelect);
    }
    Arc::new(arrow_schema::Schema::empty())
}

impl DeferredWriteExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        plan: PreparedWritePlan,
        pre_analyzed: Arc<PreAnalyzedWriteMetadata>,
        config: ServicePlanConfig,
        context: SessionContext,
    ) -> Self {
        let schema = deferred_write_output_schema(&context, &plan, &config);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            plan,
            pre_analyzed,
            config,
            context,
            properties,
        }
    }
}

impl DisplayAs for DeferredWriteExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match &self.plan {
            PreparedWritePlan::Path(p) => format!("Path({})", p.format),
            PreparedWritePlan::TableData(_) => "TableData".to_string(),
            PreparedWritePlan::TablePublication(_) => "TablePublication".to_string(),
        };
        write!(f, "DeferredWriteExec: {label}")
    }
}

impl ExecutionPlan for DeferredWriteExec {
    fn name(&self) -> &str {
        "DeferredWriteExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let child = children.into_iter().next().ok_or_else(|| {
            DataFusionError::Plan("DeferredWriteExec requires 1 child".to_string())
        })?;
        Ok(Arc::new(Self::new(
            child,
            self.plan.clone(),
            Arc::clone(&self.pre_analyzed),
            self.config.clone(),
            self.context.clone(),
        )))
    }

    fn execute(
        &self,
        _partition: usize,
        task_ctx: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let plan = self.plan.clone();
        let pre_analyzed = Arc::clone(&self.pre_analyzed);
        let config = self.config.clone();
        let session_ctx = self.context.clone();
        let output_schema = Arc::clone(self.properties.equivalence_properties().schema());
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            let writer_plan = prepare_physical_writer(
                &session_ctx,
                &config,
                &task_ctx,
                input,
                plan,
                pre_analyzed.as_ref(),
            )
            .await?;
            let writer_plan = optimize_physical_plan(writer_plan, &session_ctx.state())?;
            let mut writer_stream = if let Ok(job_service) = session_ctx.extension::<JobService>() {
                job_service
                    .runner()
                    .execute(&session_ctx, writer_plan)
                    .await?
            } else {
                execute_stream(writer_plan, task_ctx)?
            };
            if output_schema.fields().is_empty() {
                while writer_stream.try_next().await?.is_some() {}
                Ok(RecordBatch::new_empty(output_schema))
            } else {
                let mut batches = Vec::new();
                while let Some(batch) = writer_stream.try_next().await? {
                    if batch.num_rows() > 0 && batch.schema() == output_schema {
                        batches.push(batch);
                    }
                }
                if batches.is_empty() {
                    Ok(RecordBatch::new_empty(output_schema))
                } else {
                    arrow::compute::concat_batches(&output_schema, &batches)
                        .map_err(DataFusionError::from)
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

async fn prepare_physical_writer(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedWritePlan,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let state = context.state();
    match plan {
        PreparedWritePlan::Path(path_plan) => {
            execute_path_write(context, config, &state, input, path_plan, pre_analyzed).await
        }
        PreparedWritePlan::TableData(table_plan) => {
            execute_table_data_write(
                context,
                config,
                task_ctx,
                &state,
                input,
                table_plan,
                pre_analyzed,
            )
            .await
        }
        PreparedWritePlan::TablePublication(pub_plan) => {
            execute_table_publication(context, config, task_ctx, &state, input, pub_plan).await
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming writer construction forwards sink layout and lakehouse options to PhysicalSinkInfo"
)]
pub(crate) async fn build_streaming_writer(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        Vec::new(),
        Vec::new(),
        None,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming writer construction forwards sink layout and lakehouse options to PhysicalSinkInfo"
)]
pub(crate) async fn build_streaming_writer_with_cluster(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    cluster_by: Option<Vec<Vec<String>>>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        Vec::new(),
        Vec::new(),
        cluster_by,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming writer construction forwards sink layout and lakehouse options to PhysicalSinkInfo"
)]
pub(crate) async fn build_streaming_writer_with_identities(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    identity_columns_to_track: Vec<String>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    build_streaming_writer_full(
        context,
        state,
        config,
        input,
        format,
        path,
        mode,
        table_properties,
        options,
        partition_by,
        lakehouse_table,
        sql_insert,
        identity_columns_to_track,
        Vec::new(),
        None,
    )
    .await
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming writer construction forwards sink layout and lakehouse options to PhysicalSinkInfo"
)]
pub(crate) async fn build_streaming_writer_metadata_only(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    mut options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(&format)?;
    if !options.iter().any(|(k, _)| k.eq_ignore_ascii_case("path")) {
        options.push(("path".to_string(), path.clone()));
    }
    let mut option_layers = vec![OptionLayer::TableLocation { value: path }];
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties,
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    option_layers.push(OptionLayer::OptionList { items: options });
    let sink_info = PhysicalSinkInfo {
        input,
        identity_columns_to_track: Vec::new(),
        sql_insert,
        metadata_only: true,
        mode,
        delta_append_predicate: None,
        partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by: None,
        options: option_layers,
        lakehouse_table,
        snapshot_pins: None,
        overwrite_static_partition: Vec::new(),
        catalog_commit: None,
    };
    data_source.create_physical_writer(state, sink_info).await
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming writer construction forwards sink layout and lakehouse options to PhysicalSinkInfo"
)]
pub(crate) async fn build_streaming_writer_full(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    input: Arc<dyn ExecutionPlan>,
    format: String,
    path: String,
    mode: SinkMode,
    table_properties: Vec<(String, String)>,
    mut options: Vec<(String, String)>,
    partition_by: Vec<CatalogPartitionField>,
    lakehouse_table: Option<LakehouseExecutionContext>,
    sql_insert: bool,
    identity_columns_to_track: Vec<String>,
    overwrite_static_partition: Vec<(String, String)>,
    cluster_by: Option<Vec<Vec<String>>>,
) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(&format)?;
    if !options.iter().any(|(k, _)| k.eq_ignore_ascii_case("path")) {
        options.push(("path".to_string(), path.clone()));
    }
    let mut option_layers = vec![OptionLayer::TableLocation { value: path }];
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties,
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    option_layers.push(OptionLayer::OptionList { items: options });
    let sink_info = PhysicalSinkInfo {
        input,
        identity_columns_to_track,
        sql_insert,
        metadata_only: false,
        mode,
        delta_append_predicate: None,
        partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by,
        options: option_layers,
        lakehouse_table,
        snapshot_pins: None,
        overwrite_static_partition,
        catalog_commit: None,
    };
    data_source.create_physical_writer(state, sink_info).await
}

pub(crate) fn filter_create_table_properties(
    context: &SessionContext,
    format: &str,
    base_properties: Vec<(String, String)>,
    options: &[(String, String)],
) -> Vec<(String, String)> {
    let lake_source = lake_source_for_format(context, format);
    base_properties
        .into_iter()
        .chain(options.iter().filter_map(|(k, v)| {
            if k.eq_ignore_ascii_case("path")
                || k.eq_ignore_ascii_case("location")
                || k.eq_ignore_ascii_case("partitionOverwriteMode")
                || k.eq_ignore_ascii_case("partition_overwrite_mode")
                || lake_source
                    .as_ref()
                    .is_some_and(|src| src.is_ephemeral_write_option(k))
            {
                None
            } else {
                Some((format!("option.{k}"), v.clone()))
            }
        }))
        .collect()
}

pub(crate) fn validate_write_options_before_create(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    format: &str,
    table_properties: &[(String, String)],
    options: &[(String, String)],
    is_replace: bool,
) -> datafusion_common::Result<()> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let Some(data_source) = registry.get_data_source_if_registered(format)? else {
        return Ok(());
    };
    let mut option_layers = Vec::new();
    if !table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: table_properties.to_vec(),
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    if !options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: options.to_vec(),
        });
    }
    data_source.validate_write_options(state, &option_layers, is_replace)
}

pub(crate) fn parse_cluster_by_identifiers(
    columns: &[String],
) -> datafusion_common::Result<Option<Vec<Vec<String>>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let parsed = columns
        .iter()
        .map(|ident| {
            parse_multipart_identifier(ident).map_err(|e| DataFusionError::Plan(e.to_string()))
        })
        .collect::<datafusion_common::Result<Vec<Vec<String>>>>()?;
    Ok(Some(parsed))
}

pub(crate) fn normalize_cluster_by_paths(
    cluster_by: Option<Vec<Vec<String>>>,
) -> datafusion_common::Result<Option<Vec<Vec<String>>>> {
    let Some(cols) = cluster_by else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(cols.len());
    for parts in cols {
        if parts.len() == 1 && (parts[0].contains('.') || parts[0].contains('`')) {
            out.push(
                parse_multipart_identifier(&parts[0])
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?,
            );
        } else {
            out.push(parts);
        }
    }
    Ok(Some(out))
}

pub(crate) fn save_mode_to_sink_mode(mode: Option<&SaveMode>) -> SinkMode {
    match mode.unwrap_or(&SaveMode::ErrorIfExists) {
        SaveMode::Append => SinkMode::Append,
        SaveMode::Overwrite => SinkMode::Overwrite,
        SaveMode::ErrorIfExists => SinkMode::ErrorIfExists,
        SaveMode::IgnoreIfExists => SinkMode::IgnoreIfExists,
    }
}
