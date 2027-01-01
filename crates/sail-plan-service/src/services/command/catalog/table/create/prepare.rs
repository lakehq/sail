// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_schema::{Field, Schema};
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::plan_datafusion_err;
use sail_catalog::command;
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::lakehouse::LakehouseCapability;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions, Namespace};
use sail_catalog::utils::{normalize_local_table_dir, resolve_local_table_dir};
use sail_common::table::{CreateTableMode, has_path_or_location};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, ManagedLocationReservation, TableKind,
};
use sail_common_datafusion::column_features::ColumnFeaturesBuilder;
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode, TableDefinitionReplace};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceCreateTableColumn;
use sail_data_source::listing::catalog_commit::same_catalog_write_location;
use sail_data_source::{parse_absolute_directory_url, table_location_has_objects};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::finalize::finalize_provider_execution_plan;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, CreateTable, PlanGraph, SiteId, TableContents};
use sail_plan_engine::runtime::CommandPrepareResponse;
use uuid::Uuid;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder_with_reservation;
use crate::services::command::catalog::table::create::convert_table_definition;
use crate::services::command::write::insert::{
    DeferredWriteBuilder, PreparedTablePublication, PreparedWritePlan, StreamingWriterRequest,
    build_streaming_writer,
};
use crate::services::command::write::{PreAnalyzedWriteMetadata, lake_write_capabilities};
use crate::services::command::{name_parts, noop_prepare_response};

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    for_explain: bool,
    cmd: &CreateTable,
) -> PlanServiceResult<CommandPrepareResponse> {
    let table_parts = name_parts(graph, &cmd.name)?;
    let planned_def = convert_table_definition(
        graph,
        &cmd.definition,
        cmd.mode,
        &op.config.default_table_file_format,
    )?;

    match &cmd.contents {
        TableContents::Empty => {
            let context = &op.context;
            let config = &op.config;
            let raw_format = planned_def
                .file_format
                .clone()
                .unwrap_or_else(|| config.default_table_file_format.to_ascii_lowercase());
            let format = context
                .extension::<DataSourceRegistry>()
                .ok()
                .and_then(|reg| reg.get_data_source(&raw_format).ok())
                .map(|ds| ds.name().to_string())
                .unwrap_or(raw_format);
            let mut columns = planned_def.columns;
            let partition_by = planned_def.partition_by;
            for part_col in planned_def.extra_partition_columns {
                if !columns.iter().any(|c| {
                    if config.case_sensitive {
                        c.name == part_col.name
                    } else {
                        spark_case_insensitive_name_eq(&c.name, &part_col.name)
                    }
                }) {
                    columns.push(part_col);
                }
            }
            let properties: Vec<(String, String)> = planned_def
                .properties
                .iter()
                .cloned()
                .chain(
                    planned_def
                        .options
                        .iter()
                        .map(|(k, v)| (format!("option.{k}"), v.clone())),
                )
                .collect();
            let manager = context.extension::<CatalogManager>()?;
            let delta_path = manager
                .delta_table_path(&table_parts)
                .await?
                .map(str::to_string);
            let builder: Arc<dyn PinnedPlanBuilder> = if let Some(delta_path) = delta_path {
                if planned_def.mode == CreateTableMode::CreateOrReplace {
                    let (_, _, builder) = catalog_builder_with_reservation(
                        context,
                        command::CatalogCommand::CreateTable {
                            table: table_parts,
                            options: CreateTableOptions {
                                columns,
                                comment: planned_def.comment,
                                constraints: Vec::new(),
                                location: Some(delta_path),
                                format: "delta".to_string(),
                                partition_by,
                                sort_by: planned_def.sort_by,
                                bucket_by: planned_def.bucket_by,
                                cluster_by: planned_def.cluster_by,
                                mode: planned_def.mode,
                                properties,
                                is_external: true,
                                is_write_precondition: false,
                            },
                        },
                        CommandEffects::catalog_only(),
                        None,
                    )?;
                    builder
                } else {
                    Arc::new(CreatePathTableBuilder {
                        context: context.clone(),
                        config: config.clone(),
                        format,
                        path: delta_path,
                        columns,
                        comment: planned_def.comment,
                        mode: planned_def.mode,
                        partition_by,
                        cluster_by: planned_def.cluster_by,
                        properties,
                        options: planned_def.options,
                    })
                }
            } else {
                let (resolved_loc, reservation) = if planned_def.location.is_some()
                    || (format.eq_ignore_ascii_case("iceberg")
                        && manager.has_lakehouse_capability(
                            &table_parts,
                            LakehouseCapability::IcebergRestCommit,
                        )?) {
                    (planned_def.location.clone(), None)
                } else {
                    let (loc, reservation) = resolve_create_or_replace_location_with_reservation(
                        context,
                        manager.as_ref(),
                        config,
                        &table_parts,
                        planned_def.location.as_deref(),
                        planned_def.mode.is_replace(),
                        !for_explain,
                    )
                    .await?;
                    (Some(loc), reservation)
                };
                let is_external = planned_def.external
                    || has_path_or_location(planned_def.location.as_deref(), &planned_def.options);
                let (_, _, builder) = catalog_builder_with_reservation(
                    context,
                    command::CatalogCommand::CreateTable {
                        table: table_parts,
                        options: CreateTableOptions {
                            columns,
                            comment: planned_def.comment,
                            constraints: Vec::new(),
                            location: resolved_loc,
                            format,
                            partition_by,
                            sort_by: planned_def.sort_by,
                            bucket_by: planned_def.bucket_by,
                            cluster_by: planned_def.cluster_by,
                            mode: planned_def.mode,
                            properties,
                            is_external,
                            is_write_precondition: false,
                        },
                    },
                    CommandEffects::catalog_only(),
                    reservation,
                )?;
                builder
            };
            op.registry.register_site_builder(scope_id, site, builder);
            Ok(noop_prepare_response())
        }
        TableContents::Like(_) => Ok(noop_prepare_response()),
        TableContents::Query(_) => {
            let from_append = op.catalog_state.is_save_as_table_append(SiteId(site));
            let from_v1_save = op.catalog_state.is_save_as_table_v1(SiteId(site));
            let mut pre_analyzed = op
                .catalog_state
                .pre_analyzed_write(SiteId(site))
                .unwrap_or_else(|| Arc::new(PreAnalyzedWriteMetadata::default()));
            if let Some(pins) = op.catalog_state.existing_lake_snapshot_pins() {
                Arc::make_mut(&mut pre_analyzed).snapshot_pins = Some(pins);
            }
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                plan: PreparedWritePlan::TablePublication(PreparedTablePublication {
                    table: table_parts,
                    definition: planned_def,
                    empty_result: cmd.empty_result,
                    from_append,
                    from_v1_save,
                }),
                pre_analyzed,
                config: op.config.clone(),
                context: op.context.clone(),
            });
            op.registry.register_site_builder(scope_id, site, builder);
            Ok(noop_prepare_response())
        }
    }
}

/// Pure, read-only default warehouse location computation for managed tables.
pub(crate) async fn resolve_create_or_replace_location(
    context: &SessionContext,
    manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &[String],
    explicit_location: Option<&str>,
    is_replace: bool,
) -> PlanServiceResult<String> {
    let (loc, _) = resolve_create_or_replace_location_with_reservation(
        context,
        manager,
        config,
        table,
        explicit_location,
        is_replace,
        false,
    )
    .await?;
    Ok(loc)
}

pub(crate) async fn resolve_default_table_location(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table: &[String],
) -> PlanServiceResult<String> {
    let manager = context.extension::<CatalogManager>()?;
    let (loc, _) = resolve_default_table_location_with_reservation(
        context,
        manager.as_ref(),
        config,
        table,
        false,
    )
    .await?;
    Ok(loc)
}

pub(crate) fn normalize_table_location_url(location: &str) -> PlanServiceResult<String> {
    if location.contains("://") {
        return Ok(location.to_string());
    }
    let path = Path::new(location);
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| PlanServiceError::InvalidInput(format!("failed to get cwd: {e}")))?
            .join(path)
    };
    Ok(format!("file://{}", abs.to_string_lossy()))
}

pub(super) async fn resolve_default_table_location_with_reservation(
    context: &SessionContext,
    catalog_manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &[String],
    acquire_reservation: bool,
) -> PlanServiceResult<(String, Option<ManagedLocationReservation>)> {
    let [qualifier @ .., last] = table else {
        return Err(PlanServiceError::InvalidInput(
            "missing table name".to_string(),
        ));
    };
    let name: String = last
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '-' || c == '_' {
                c.to_string()
            } else {
                let v = c as u32;
                if v <= 0xFFFF {
                    format!("u+{v:04X}")
                } else {
                    format!("U+{v:08X}")
                }
            }
        })
        .collect();
    let database = catalog_manager.get_database_by_qualifier(qualifier).await?;
    let base = database
        .location
        .as_deref()
        .unwrap_or(&config.default_warehouse_directory);
    let raw_location = format!("{}/{}", base.trim_end_matches('/'), name);
    let unique_location = || format!("{raw_location}-{}", Uuid::new_v4());
    // A non-staged REST write needs a concrete path before CREATE runs.
    // Multiple namespaces can advertise the same root.
    if database.location.is_none()
        || catalog_manager
            .catalog_capabilities(&database.catalog)?
            .contains(&LakehouseCapability::IcebergRestCommit)
    {
        return Ok((unique_location(), None));
    }
    let provider = catalog_manager.session_local_catalog_provider(&database.catalog)?;
    if provider.is_none()
        && !catalog_manager
            .catalog_capabilities(&database.catalog)?
            .contains(&LakehouseCapability::RequireEmptyManagedLocation)
    {
        return Ok((normalize_table_location_url(&raw_location)?, None));
    }
    match catalog_manager.get_table(table).await {
        Ok(existing) => {
            let loc = match existing.kind {
                TableKind::Table {
                    location: Some(current),
                    is_external,
                    ..
                } if !is_external || provider.is_none() => current,
                _ if provider.is_none() => normalize_table_location_url(&raw_location)?,
                _ => unique_location(),
            };
            return Ok((loc, None));
        }
        Err(CatalogError::NotFound(CatalogObject::Table, _)) => {}
        Err(err) => return Err(err.into()),
    }
    let normalized_location = normalize_table_location_url(&raw_location)?;
    let dir = resolve_local_table_dir(&normalized_location, "CREATE TABLE")?
        .map(normalize_local_table_dir);
    let occupied = match dir.as_deref() {
        Some(dir) => occupied_table_directory(dir)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
        None if provider.is_none() => {
            table_location_has_objects(&context.state(), &normalized_location).await?
        }
        None => false,
    };
    let occupied_error = || {
        PlanServiceError::DataFusion(plan_datafusion_err!(
            "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{name}` at non-empty location '{raw_location}'."
        ))
    };
    let Some(provider) = provider else {
        return if occupied {
            Err(occupied_error())
        } else {
            Ok((normalized_location, None))
        };
    };
    let namespace: Namespace = database.database.try_into()?;
    let empty_dir = dir.as_deref().filter(|_| !occupied);
    let Some(reservation) = provider
        .reserve_managed_table_location(
            &namespace,
            last.as_str(),
            &normalized_location,
            empty_dir,
            acquire_reservation && !occupied,
        )
        .await?
    else {
        return Ok((unique_location(), None));
    };
    if occupied {
        return Err(occupied_error());
    }
    let reservation = if acquire_reservation {
        Some(reservation)
    } else {
        None
    };
    Ok((normalized_location, reservation))
}

async fn resolve_create_or_replace_location_with_reservation(
    context: &SessionContext,
    manager: &CatalogManager,
    config: &ServicePlanConfig,
    table: &[String],
    explicit_location: Option<&str>,
    is_replace: bool,
    acquire_reservation: bool,
) -> PlanServiceResult<(String, Option<ManagedLocationReservation>)> {
    if is_replace {
        let existing = match manager.get_table(table).await {
            Ok(status) => Some(status),
            Err(CatalogError::NotFound(_, _)) => None,
            Err(err) => return Err(err.into()),
        };
        if let Some(loc) = explicit_location {
            if let Some(status) = existing
                && let TableKind::Table {
                    format: existing_format,
                    location: Some(existing_loc),
                    ..
                } = status.kind
                && same_write_location(context, &existing_format, loc, &existing_loc)
                    .unwrap_or(false)
            {
                return Ok((existing_loc, None));
            }
            return Ok((loc.to_string(), None));
        }
        if let Some(status) = existing
            && let TableKind::Table {
                location: Some(existing_loc),
                ..
            } = status.kind
        {
            return Ok((existing_loc, None));
        }
    } else if let Some(loc) = explicit_location {
        return Ok((loc.to_string(), None));
    }
    resolve_default_table_location_with_reservation(
        context,
        manager,
        config,
        table,
        acquire_reservation,
    )
    .await
}

pub(crate) fn same_write_location(
    context: &SessionContext,
    format: &str,
    left: &str,
    right: &str,
) -> PlanServiceResult<bool> {
    if left == right {
        return Ok(true);
    }
    if lake_write_capabilities(context, format).requires_absolute_location_url {
        let left_url = parse_absolute_directory_url(left).ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "Iceberg table location must be an absolute path or URL: {left}"
            ))
        })?;
        let right_url = parse_absolute_directory_url(right).ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "Iceberg table location must be an absolute path or URL: {right}"
            ))
        })?;
        Ok(left_url == right_url)
    } else {
        same_catalog_write_location(left, right)
            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))
    }
}

fn occupied_table_directory(dir: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => Ok(!meta.is_dir() || std::fs::read_dir(dir)?.next().is_some()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

pub(super) struct CreatePathTableBuilder {
    pub(super) context: SessionContext,
    pub(super) config: ServicePlanConfig,
    pub(super) format: String,
    pub(super) path: String,
    pub(super) columns: Vec<CreateTableColumnOptions>,
    pub(super) comment: Option<String>,
    pub(super) mode: CreateTableMode,
    pub(super) partition_by: Vec<CatalogPartitionField>,
    pub(super) cluster_by: Option<Vec<Vec<String>>>,
    pub(super) properties: Vec<(String, String)>,
    pub(super) options: Vec<(String, String)>,
}

#[async_trait]
impl PinnedPlanBuilder for CreatePathTableBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let arrow_fields: Vec<Field> = self
            .columns
            .iter()
            .map(|col| {
                let mut metadata: HashMap<String, String> = col
                    .metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let mut features = ColumnFeaturesBuilder::new();
                if let Some(default) = &col.default {
                    features = features.with_current_default(default);
                }
                if let Some(gen_expr) = &col.generated_always_as {
                    features = features.with_generation_expression(gen_expr);
                }
                if let Some(identity) = &col.identity {
                    features = features.with_identity(identity);
                }
                metadata.extend(features.build());
                if let Some(comment) = &col.comment {
                    metadata.insert("comment".to_string(), comment.clone());
                }
                Field::new(col.name.clone(), col.data_type.clone(), col.nullable)
                    .with_metadata(metadata)
            })
            .collect();
        let empty_schema = Arc::new(Schema::new(arrow_fields));
        let empty_input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(empty_schema));
        let sink_mode = match self.mode {
            CreateTableMode::Create => SinkMode::ErrorIfExists,
            CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace => {
                SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                    columns: self
                        .columns
                        .iter()
                        .map(LakeSourceCreateTableColumn::from)
                        .collect(),
                    comment: self.comment.clone(),
                    properties: self.properties.clone(),
                    partition_by: self.partition_by.clone(),
                    replace_metadata: true,
                    existing_catalog_schema: None,
                }))
            }
        };
        let mut properties = self.properties.clone();
        if !self.mode.is_replace()
            && let Some(comment) = &self.comment
        {
            properties.push(("comment".to_string(), comment.clone()));
        }
        let writer = build_streaming_writer(
            &self.context,
            state,
            &self.config,
            StreamingWriterRequest {
                input: empty_input,
                format: self.format.clone(),
                path: self.path.clone(),
                mode: sink_mode,
                table_properties: properties,
                options: self.options.clone(),
                partition_by: self.partition_by.clone(),
                lakehouse_table: None,
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by: self.cluster_by.clone(),
                metadata_only: true,
                catalog_commit: None,
                snapshot_pins: None,
                delta_retry_validation_error: None,
            },
        )
        .await?;
        finalize_provider_execution_plan(writer, state.config_options().as_ref())
    }
}
