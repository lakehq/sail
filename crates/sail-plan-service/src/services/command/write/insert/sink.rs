// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow::record_batch::RecordBatch;
use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result as DataFusionResult, plan_datafusion_err};
use educe::Educe;
use futures::{TryStreamExt, stream};
use sail_catalog::manager::CatalogManager;
use sail_common::table::SaveMode;
use sail_common_datafusion::catalog::{CatalogPartitionField, LakehouseExecutionContext};
use sail_common_datafusion::datasource::{
    CatalogFileCommit, DataSourceRegistry, DeltaAppendPredicate, LakeSnapshotPins, OptionLayer,
    PhysicalSinkInfo, SinkMode,
};
use sail_common_datafusion::error::WriteValidationError;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::WriteOutputKind;
use sail_common_datafusion::session::job::JobService;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::finalize::finalize_provider_execution_plan;
use sail_plan_backend::registry::PinnedPlanBuilder;

use crate::config::ServicePlanConfig;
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

/// Cached target table lookup captured during insert resolution so execution does not
/// repeat catalog `GetTable` requests for the same statement.
#[derive(Debug, Clone)]
pub(crate) struct CachedWriteTableTarget {
    pub status: sail_common_datafusion::catalog::TableStatus,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub effective_parts: Vec<String>,
    pub lake_relation_options: Vec<(String, String)>,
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
    pub cached_target: Option<CachedWriteTableTarget>,
}

/// Prepared table creation or replacement with query data publication.
#[derive(Debug, Clone)]
pub(crate) struct PreparedTablePublication {
    pub table: Vec<String>,
    pub definition: PlannedTableDefinition,
    pub empty_result: bool,
    pub from_append: bool,
    pub from_v1_save: bool,
}

/// Semantic physical write plan consumed by `DeferredWriteBuilder` and `DeferredWriteExec`
/// without any frontend-specific variants or nested planner dependencies.
#[derive(Debug, Clone)]
#[expect(clippy::large_enum_variant)]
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
            Self::TablePublication(_) => true,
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
        state: &SessionState,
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
            let writer = finalize_provider_execution_plan(writer, state.config_options().as_ref())?;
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

pub(crate) struct StreamingWriterRequest {
    pub input: Arc<dyn ExecutionPlan>,
    pub format: String,
    pub path: String,
    pub mode: SinkMode,
    pub table_properties: Vec<(String, String)>,
    pub options: Vec<(String, String)>,
    pub partition_by: Vec<CatalogPartitionField>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub sql_insert: bool,
    pub identity_columns_to_track: Vec<String>,
    pub overwrite_static_partition: Vec<(String, String)>,
    pub cluster_by: Option<Vec<Vec<String>>>,
    pub metadata_only: bool,
    pub catalog_commit: Option<CatalogFileCommit>,
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
    pub delta_retry_validation_error: Option<WriteValidationError>,
}

pub(crate) async fn build_streaming_writer(
    context: &SessionContext,
    state: &SessionState,
    config: &ServicePlanConfig,
    mut request: StreamingWriterRequest,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(&request.format)?;
    if !request
        .options
        .iter()
        .any(|(k, _)| k.eq_ignore_ascii_case("path"))
    {
        request
            .options
            .push(("path".to_string(), request.path.clone()));
    }
    let mut option_layers = vec![OptionLayer::TableLocation {
        value: request.path,
    }];
    if !request.table_properties.is_empty() {
        option_layers.push(OptionLayer::TablePropertyList {
            items: request.table_properties,
        });
    }
    if !config.lakehouse_options.is_empty() {
        option_layers.push(OptionLayer::OptionList {
            items: config.lakehouse_options.clone(),
        });
    }
    let delta_append_predicate = compute_delta_append_predicate(
        &request.format,
        &request.mode,
        &request.options,
        config.case_sensitive,
    );
    option_layers.push(OptionLayer::OptionList {
        items: request.options,
    });
    let sink_info = PhysicalSinkInfo {
        input: request.input,
        identity_columns_to_track: request.identity_columns_to_track,
        sql_insert: request.sql_insert,
        metadata_only: request.metadata_only,
        mode: request.mode,
        delta_append_predicate,
        delta_retry_validation_error: request.delta_retry_validation_error,
        partition_by: request.partition_by,
        bucket_by: None,
        sort_order: Vec::new(),
        cluster_by: request.cluster_by,
        options: option_layers,
        lakehouse_table: request.lakehouse_table,
        snapshot_pins: request.snapshot_pins,
        overwrite_static_partition: request.overwrite_static_partition,
        catalog_commit: request.catalog_commit,
    };
    data_source.create_physical_writer(state, sink_info).await
}

#[expect(
    clippy::too_many_arguments,
    reason = "catalog file commit construction requires table identity, partition layout, and deferred replace metadata"
)]
pub(crate) fn build_catalog_file_commit(
    context: &SessionContext,
    manager: &CatalogManager,
    catalog_table: &[String],
    format: &str,
    path: &str,
    partition_by: &[CatalogPartitionField],
    is_existing_table: bool,
    static_partition: Vec<Option<String>>,
    replace_table_json: Option<String>,
) -> DataFusionResult<Option<CatalogFileCommit>> {
    let registry = context.extension::<DataSourceRegistry>()?;
    let data_source = registry.get_data_source(format)?;
    if !data_source.supports_registered_partitions() {
        return Ok(None);
    }
    if partition_by.is_empty() && replace_table_json.is_none() && !is_existing_table {
        return Ok(None);
    }
    let fqn = manager
        .resolve_fully_qualified_object_name(catalog_table)
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    if !manager
        .tracks_file_partitions(&fqn)
        .map_err(|e| plan_datafusion_err!("{e}"))?
    {
        return Ok(None);
    }
    let partition_columns: Vec<String> = partition_by
        .iter()
        .map(|field| field.column.clone())
        .collect();
    let static_partition = if static_partition.len() == partition_columns.len() {
        static_partition
    } else {
        vec![None; partition_columns.len()]
    };
    let table_url = sail_data_source::resolve_catalog_writer_url(path.to_string())?.to_string();
    Ok(Some(CatalogFileCommit {
        catalog_table: fqn,
        table_url,
        write_format: data_source.name().to_string(),
        write_options: vec![],
        table_options: vec![],
        is_existing_table,
        partition_columns,
        static_partition,
        replace_table_json,
        path_glob_filter: None,
    }))
}

fn compute_delta_append_predicate(
    format: &str,
    mode: &SinkMode,
    options: &[(String, String)],
    case_sensitive: bool,
) -> Option<DeltaAppendPredicate> {
    if !format.eq_ignore_ascii_case("delta") || !matches!(mode, SinkMode::Append) {
        return None;
    }
    let data_change_false = options
        .iter()
        .rev()
        .find(|(k, _)| {
            k.eq_ignore_ascii_case("dataChange") || k.eq_ignore_ascii_case("data_change")
        })
        .is_some_and(|(_, v)| v.eq_ignore_ascii_case("false"));
    if !data_change_false {
        return None;
    }
    let sql = options
        .iter()
        .rev()
        .find(|(k, _)| {
            k.eq_ignore_ascii_case("replaceWhere") || k.eq_ignore_ascii_case("replace_where")
        })
        .map(|(_, v)| v.as_str())?;
    let target_alias = options
        .iter()
        .rev()
        .find(|(k, _)| {
            k.eq_ignore_ascii_case("targetAlias") || k.eq_ignore_ascii_case("target_alias")
        })
        .map(|(_, v)| v.as_str());
    Some(analyze_delta_append_predicate(
        sql,
        target_alias,
        case_sensitive,
    ))
}

fn analyze_delta_append_predicate(
    sql: &str,
    target_alias: Option<&str>,
    case_sensitive: bool,
) -> DeltaAppendPredicate {
    use sail_sql_analyzer::parser::{SqlExprOutline, parse_sql_expr_outline};

    let expr = match parse_sql_expr_outline(sql) {
        Ok(expr) => expr,
        Err(error) => return DeltaAppendPredicate::Invalid(error.to_string()),
    };
    let matches_alias = |alias: &str| {
        target_alias.is_some_and(|target| {
            target == alias
                || (!case_sensitive
                    && sail_common::utils::string::spark_case_insensitive_name_eq(target, alias))
        })
    };
    let mut names = Vec::new();
    let mut data_filter = false;
    fn walk(
        expr: &SqlExprOutline,
        in_lambda: bool,
        matches_alias: &impl Fn(&str) -> bool,
        names: &mut Vec<String>,
        data_filter: &mut bool,
    ) {
        match expr {
            SqlExprOutline::Attribute(parts) if !in_lambda => match parts.as_slice() {
                [column] => names.push(column.clone()),
                [alias, column] if matches_alias(alias) => names.push(column.clone()),
                _ => *data_filter = true,
            },
            SqlExprOutline::Subquery => {
                *data_filter = true;
            }
            SqlExprOutline::Lambda { body, .. } => {
                walk(body, true, matches_alias, names, data_filter);
            }
            SqlExprOutline::ExtractValue { child, .. } => {
                walk(child, in_lambda, matches_alias, names, data_filter);
            }
            SqlExprOutline::Compound(children) => {
                for child in children {
                    walk(child, in_lambda, matches_alias, names, data_filter);
                }
            }
            SqlExprOutline::Attribute(_) => {}
        }
    }
    walk(&expr, false, &matches_alias, &mut names, &mut data_filter);
    if data_filter {
        DeltaAppendPredicate::DataFilter
    } else {
        DeltaAppendPredicate::Columns {
            names,
            case_sensitive,
        }
    }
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
) -> DataFusionResult<()> {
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
) -> DataFusionResult<Option<Vec<Vec<String>>>> {
    if columns.is_empty() {
        return Ok(None);
    }
    let parsed = columns
        .iter()
        .map(|ident| parse_multipart_identifier(ident).map_err(|e| plan_datafusion_err!("{e}")))
        .collect::<DataFusionResult<Vec<Vec<String>>>>()?;
    Ok(Some(parsed))
}

pub(crate) fn normalize_cluster_by_paths(
    cluster_by: Option<Vec<Vec<String>>>,
) -> DataFusionResult<Option<Vec<Vec<String>>>> {
    let Some(cols) = cluster_by else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(cols.len());
    for parts in cols {
        if parts.len() == 1 && (parts[0].contains('.') || parts[0].contains('`')) {
            out.push(
                parse_multipart_identifier(&parts[0]).map_err(|e| plan_datafusion_err!("{e}"))?,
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

/// Streams `input` directly into a format `DataSource::create_physical_writer` when executed.
///
/// Building this plan (including for `EXPLAIN`) performs zero catalog mutations, zero storage
/// writes, zero semantic re-parsing, and zero `MemTable` buffering.
#[derive(Educe)]
#[educe(Debug)]
struct DeferredWriteExec {
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedWritePlan,
    pre_analyzed: Arc<PreAnalyzedWriteMetadata>,
    config: ServicePlanConfig,
    #[educe(Debug(ignore))]
    context: SessionContext,
    properties: Arc<PlanProperties>,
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
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let child = children
            .into_iter()
            .next()
            .ok_or_else(|| plan_datafusion_err!("DeferredWriteExec requires 1 child"))?;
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
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let input = Arc::clone(&self.input);
        let plan = self.plan.clone();
        let pre_analyzed = Arc::clone(&self.pre_analyzed);
        let config = self.config.clone();
        let session_ctx = self.context.clone();
        let output_schema = Arc::clone(self.properties.equivalence_properties().schema());
        let stream_schema = Arc::clone(&output_schema);
        let stream = stream::once(async move {
            let writer_plan = prepare_physical_writer(
                &session_ctx,
                &config,
                &task_ctx,
                input,
                plan,
                pre_analyzed.as_ref(),
            )
            .await?;
            let writer_plan = finalize_provider_execution_plan(
                writer_plan,
                session_ctx.state().config_options().as_ref(),
            )
            .map_err(|e| datafusion_common::DataFusionError::Plan(e.to_string()))?;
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
                    concat_batches(&output_schema, &batches).map_err(DataFusionError::from)
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

fn deferred_write_output_schema(
    context: &SessionContext,
    plan: &PreparedWritePlan,
    config: &ServicePlanConfig,
) -> Arc<Schema> {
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
    Arc::new(Schema::empty())
}

async fn prepare_physical_writer(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedWritePlan,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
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
            execute_table_publication(
                context,
                config,
                task_ctx,
                &state,
                input,
                pub_plan,
                pre_analyzed,
            )
            .await
        }
    }
}
