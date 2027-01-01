// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::BooleanArray;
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
use datafusion_common::{
    Result as DataFusionResult, exec_datafusion_err, not_impl_err, plan_datafusion_err, plan_err,
};
use educe::Educe;
use futures::TryStreamExt;
use sail_catalog::command::{self, resolve_table_like_source};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions};
use sail_common::table::{CreateTableMode, has_path_or_location};
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::catalog::display::is_user_table_property;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::options::is_file_table_option;
use sail_plan_analyzer::analysis::ExternalSchemaDescription;
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, CommandResultContract, PlanGraph, TableLike};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::PlannedTableDefinition;
use crate::services::command::catalog::table::create::prepare::{
    CreatePathTableBuilder, resolve_default_table_location_with_reservation,
};
use crate::services::command::write::{
    is_lakehouse_format, lake_source_for_format, lake_write_capabilities,
};
use crate::services::command::{
    bool_result_schema, build_schema_description_with_contract, name_parts,
};

pub(super) async fn resolve_like(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    table_parts: Vec<String>,
    planned_def: PlannedTableDefinition,
    like: &TableLike,
) -> PlanServiceResult<ExternalSchemaDescription> {
    if !planned_def.columns.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "Columns cannot be specified with CREATE TABLE ... LIKE".to_string(),
        ));
    }
    if planned_def.has_constraints {
        return Err(PlanServiceError::InvalidInput(
            "Constraints cannot be specified with CREATE TABLE ... LIKE".to_string(),
        ));
    }
    if !planned_def.partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "PARTITIONED BY cannot be specified with CREATE TABLE ... LIKE".to_string(),
        ));
    }
    if matches!(
        planned_def.mode,
        CreateTableMode::CreateOrReplace | CreateTableMode::Replace
    ) {
        return Err(PlanServiceError::InvalidInput(
            "OR REPLACE is not allowed with CREATE TABLE ... LIKE".to_string(),
        ));
    }
    let source_parts = name_parts(graph, &like.source)?;
    let manager = op.context.extension::<CatalogManager>()?;
    let registry = op.context.extension::<DataSourceRegistry>()?;
    let source_kind = resolve_table_like_source(
        op.context.state().task_ctx().as_ref(),
        manager.as_ref(),
        &source_parts,
        op.config.case_sensitive,
    )
    .await?;
    let effective_format = if let Some(raw) = planned_def.file_format.as_ref() {
        let target_fqn = manager.resolve_fully_qualified_object_name(&table_parts)?;
        if let Some(catalog) = target_fqn.first()
            && manager.session_local_catalog_provider(catalog)?.is_some()
        {
            let ds = registry.get_data_source(raw)?;
            ds.name().to_string()
        } else {
            registry
                .get_data_source_if_registered(raw)?
                .map(|ds| ds.name().to_string())
                .unwrap_or_else(|| raw.clone())
        }
    } else if let Some(source_format) = source_kind.format() {
        registry
            .get_data_source_if_registered(source_format)?
            .map(|ds| ds.name().to_string())
            .unwrap_or_else(|| source_format.to_ascii_lowercase())
    } else {
        op.config.default_table_file_format.to_ascii_lowercase()
    };
    if manager.delta_table_path(&table_parts).await?.is_some() {
        if planned_def.location.is_some() {
            return Err(PlanServiceError::InvalidInput(
                "Cannot specify LOCATION when creating a path-based Delta table".to_string(),
            ));
        }
        if !lake_write_capabilities(&op.context, &effective_format).in_place_table_replace {
            return Err(PlanServiceError::InvalidInput(format!(
                "Path-based Delta table requires USING DELTA, got `{effective_format}`"
            )));
        }
        if matches!(&source_kind, TableKind::Table { constraints, .. } if !constraints.is_empty()) {
            return Err(PlanServiceError::Unsupported(
                "CONSTRAINTS in path-based Delta CREATE TABLE statement".to_string(),
            ));
        }
    }
    let schema = bool_result_schema();
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(CreateTableLikeBuilder {
        context: op.context.clone(),
        table: table_parts,
        source: source_parts,
        definition: planned_def,
        config: op.config.clone(),
    });
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description_with_contract(
        &schema,
        Some(CommandResultContract::status_bool(true)),
        None,
        CommandEffects::catalog_only(),
        req,
    )
}

struct CreateTableLikeBuilder {
    context: SessionContext,
    table: Vec<String>,
    source: Vec<String>,
    definition: PlannedTableDefinition,
    config: ServicePlanConfig,
}

#[async_trait]
impl PinnedPlanBuilder for CreateTableLikeBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(CreateTableLikeExec::new(
            self.context.clone(),
            self.table.clone(),
            self.source.clone(),
            self.definition.clone(),
            self.config.clone(),
        )))
    }
}

#[derive(Educe)]
#[educe(Debug)]
struct CreateTableLikeExec {
    #[educe(Debug(ignore))]
    session_ctx: SessionContext,
    table: Vec<String>,
    source: Vec<String>,
    definition: PlannedTableDefinition,
    config: ServicePlanConfig,
    output_schema: Arc<Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl CreateTableLikeExec {
    fn new(
        session_ctx: SessionContext,
        table: Vec<String>,
        source: Vec<String>,
        definition: PlannedTableDefinition,
        config: ServicePlanConfig,
    ) -> Self {
        let output_schema = bool_result_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&output_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            session_ctx,
            table,
            source,
            definition,
            config,
            output_schema,
            plan_properties,
        }
    }
}

impl DisplayAs for CreateTableLikeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CreateTableLikeExec")
    }
}

impl ExecutionPlan for CreateTableLikeExec {
    fn name(&self) -> &str {
        "CreateTableLikeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let session_ctx = self.session_ctx.clone();
        let table = self.table.clone();
        let source = self.source.clone();
        let definition = self.definition.clone();
        let config = self.config.clone();
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            if !definition.columns.is_empty() {
                return plan_err!("Columns cannot be specified with CREATE TABLE ... LIKE");
            }
            if definition.has_constraints {
                return plan_err!("Constraints cannot be specified with CREATE TABLE ... LIKE");
            }
            if !definition.partition_by.is_empty() {
                return plan_err!("PARTITIONED BY cannot be specified with CREATE TABLE ... LIKE");
            }
            if matches!(
                definition.mode,
                CreateTableMode::CreateOrReplace | CreateTableMode::Replace
            ) {
                return plan_err!("OR REPLACE is not allowed with CREATE TABLE ... LIKE");
            }

            let manager = context.extension::<CatalogManager>()?;
            let registry = context.extension::<DataSourceRegistry>()?;
            let source_kind = resolve_table_like_source(
                context.as_ref(),
                manager.as_ref(),
                &source,
                config.case_sensitive,
            )
            .await
            .map_err(|e| exec_datafusion_err!("{e}"))?;

            let format = if let Some(raw) = definition.file_format.as_ref() {
                let target_fqn = manager
                    .resolve_fully_qualified_object_name(&table)
                    .map_err(|e| plan_datafusion_err!("{e}"))?;
                if let Some(catalog) = target_fqn.first()
                    && manager
                        .session_local_catalog_provider(catalog)
                        .map_err(|e| plan_datafusion_err!("{e}"))?
                        .is_some()
                {
                    let ds = registry.get_data_source(raw)?;
                    ds.name().to_string()
                } else {
                    registry
                        .get_data_source_if_registered(raw)?
                        .map(|ds| ds.name().to_string())
                        .unwrap_or_else(|| raw.clone())
                }
            } else if let Some(source_format) = source_kind.format() {
                registry
                    .get_data_source_if_registered(source_format)?
                    .map(|ds| ds.name().to_string())
                    .unwrap_or_else(|| source_format.to_ascii_lowercase())
            } else {
                config.default_table_file_format.to_ascii_lowercase()
            };

            let mut inherited_properties = Vec::new();
            let mut comment = definition.comment;
            let (
                source_columns,
                source_constraints,
                source_partition_by,
                source_sort_by,
                source_bucket_by,
            ) = match source_kind {
                TableKind::Table {
                    columns,
                    constraints,
                    format: source_format,
                    partition_by,
                    sort_by,
                    bucket_by,
                    properties: source_properties,
                    comment: source_comment,
                    ..
                } => {
                    let target_lake = lake_source_for_format(&session_ctx, &format);
                    if target_lake
                        .as_ref()
                        .is_some_and(|src| src.inherits_table_like_properties())
                        && (source_format.eq_ignore_ascii_case(&format)
                            || !is_lakehouse_format(&session_ctx, &source_format))
                    {
                        comment = comment.or(source_comment);
                        inherited_properties = source_properties;
                        inherited_properties.retain(|(key, _)| {
                            !key.starts_with("option.")
                                && !key.starts_with("__sail.")
                                && !key.eq_ignore_ascii_case("path")
                                && is_user_table_property(key)
                                && target_lake
                                    .as_ref()
                                    .is_some_and(|src| src.inherits_table_like_property(key))
                                && !definition
                                    .properties
                                    .iter()
                                    .any(|(k, _)| k.eq_ignore_ascii_case(key))
                        });
                    } else if let Some(target_ds) =
                        registry.get_data_source_if_registered(&format)?
                        && let Some(source_ds) =
                            registry.get_data_source_if_registered(&source_format)?
                    {
                        inherited_properties = source_properties;
                        inherited_properties.retain(|(key, _)| {
                            is_file_table_option(source_ds.name(), key)
                                && is_file_table_option(target_ds.name(), key)
                                && !definition.options.iter().any(|(k, _)| {
                                    key.strip_prefix("option.")
                                        .is_some_and(|opt| opt.eq_ignore_ascii_case(k))
                                })
                        });
                    }
                    (columns, constraints, partition_by, sort_by, bucket_by)
                }
                TableKind::View { columns, .. }
                | TableKind::TemporaryView { columns, .. }
                | TableKind::GlobalTemporaryView { columns, .. } => {
                    (columns, Vec::new(), Vec::new(), Vec::new(), None)
                }
            };

            let columns: Vec<CreateTableColumnOptions> = source_columns
                .into_iter()
                .map(|c| CreateTableColumnOptions {
                    metadata: c.metadata,
                    name: c.name,
                    data_type: c.data_type,
                    nullable: c.nullable,
                    comment: c.comment,
                    default: c.default,
                    generated_always_as: c.generated_always_as,
                    identity: c.identity,
                })
                .collect();

            let mut properties = inherited_properties;
            properties.extend(definition.properties);
            if let Some(delta_path) = manager
                .delta_table_path(&table)
                .await
                .map_err(|e| exec_datafusion_err!("{e}"))?
            {
                if definition.location.is_some() {
                    return plan_err!(
                        "Cannot specify LOCATION when creating a path-based Delta table"
                    );
                }
                if !lake_write_capabilities(&session_ctx, &format).in_place_table_replace {
                    return plan_err!(
                        "Path-based Delta table requires USING DELTA, got `{format}`"
                    );
                }
                if !source_constraints.is_empty() {
                    return not_impl_err!("CONSTRAINTS in path-based Delta CREATE TABLE statement");
                }
                if let Some(c) = comment {
                    properties.push(("comment".to_string(), c));
                }
                let builder = CreatePathTableBuilder {
                    context: session_ctx.clone(),
                    config: config.clone(),
                    format,
                    path: delta_path.to_string(),
                    columns,
                    comment: None,
                    mode: definition.mode,
                    partition_by: source_partition_by,
                    cluster_by: None,
                    properties,
                    options: definition.options,
                };
                let state = session_ctx.state();
                let writer = builder
                    .build(Vec::new(), &state)
                    .await
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
                let mut stream = execute_stream(writer, Arc::clone(&context))?;
                while stream.try_next().await?.is_some() {}
                let batch = RecordBatch::try_new(
                    output_schema,
                    vec![Arc::new(BooleanArray::from(vec![true]))],
                )?;
                return Ok(batch);
            }
            let is_external = definition.external
                || has_path_or_location(definition.location.as_deref(), &definition.options);
            let (location, _reservation) = if definition.location.is_some()
                || (format.eq_ignore_ascii_case("iceberg")
                    && manager
                        .has_lakehouse_capability(
                            &table,
                            sail_catalog::lakehouse::LakehouseCapability::IcebergRestCommit,
                        )
                        .map_err(|e| plan_datafusion_err!("{e}"))?)
            {
                (definition.location.clone(), None)
            } else {
                let (loc, reservation) = resolve_default_table_location_with_reservation(
                    &session_ctx,
                    manager.as_ref(),
                    &config,
                    &table,
                    true,
                )
                .await
                .map_err(|e| plan_datafusion_err!("{e}"))?;
                (Some(loc), reservation)
            };

            properties.extend(
                definition
                    .options
                    .into_iter()
                    .map(|(k, v)| (format!("option.{k}"), v)),
            );

            let is_lakehouse = is_lakehouse_format(&session_ctx, &format);
            let (target_sort_by, target_bucket_by) = if is_lakehouse {
                (Vec::new(), None)
            } else {
                (source_sort_by, source_bucket_by)
            };
            let cmd = command::CatalogCommand::CreateTable {
                table,
                options: CreateTableOptions {
                    columns,
                    comment,
                    constraints: source_constraints,
                    location: location.clone(),
                    format,
                    partition_by: source_partition_by,
                    sort_by: target_sort_by,
                    bucket_by: target_bucket_by,
                    cluster_by: None,
                    mode: definition.mode,
                    properties,
                    is_external,
                    is_write_precondition: false,
                },
            };
            cmd.execute(context.as_ref(), manager.as_ref())
                .await
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            if !is_lakehouse
                && let Some(loc) = location.as_deref()
                && let Some(fs_path) = loc.strip_prefix("file://")
            {
                let _ = std::fs::create_dir_all(fs_path);
            }
            let batch = RecordBatch::try_new(
                output_schema,
                vec![Arc::new(BooleanArray::from(vec![true]))],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}
