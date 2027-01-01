// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, exec_datafusion_err, plan_datafusion_err,
};
use sail_catalog::command;
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, ResolveLakehouseTableRequest,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions};
use sail_catalog::storage_credentials::install_replacement_storage_credentials;
use sail_common::table::{CreateTableMode, SaveMode, has_path_or_location};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, TableKind, TableReplacement,
};
use sail_common_datafusion::datasource::{SinkMode, TableDefinitionReplace};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{LakeSourceCreateTableColumn, WriteOutputKind};

use crate::config::ServicePlanConfig;
use crate::services::command::catalog::table::create::resolve_create_or_replace_location;
use crate::services::command::write::insert::normalize::find_option_ci;
use crate::services::command::write::insert::sink::{
    PreparedTablePublication, StreamingWriterRequest, build_streaming_writer,
    filter_create_table_properties, normalize_cluster_by_paths,
    validate_write_options_before_create,
};
use crate::services::command::write::target::resolve_write_lakehouse_table;
use crate::services::command::write::{
    is_lakehouse_format, lake_output_schema, lake_write_capabilities,
};

/// Executes unified table creation or replacement with initial query data publication (CTAS,
/// RTAS, `WriteTo.create/replace/createOrReplace`, and rewritten `saveAsTable`).
pub(crate) async fn execute_table_publication(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTablePublication,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    let definition = plan.definition;
    let format = definition
        .file_format
        .as_deref()
        .unwrap_or(&config.default_table_file_format)
        .to_ascii_lowercase();
    let format_caps = lake_write_capabilities(context, &format);

    let manager = task_ctx.extension::<CatalogManager>()?;
    if let Some(delta_path) = manager
        .delta_table_path(&table_parts)
        .await
        .map_err(|e| plan_datafusion_err!("{e}"))?
    {
        let sink_mode = match definition.mode {
            CreateTableMode::Create => SinkMode::ErrorIfExists,
            CreateTableMode::CreateIfNotExists => SinkMode::IgnoreIfExists,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace => SinkMode::Overwrite,
        };
        let path_format = table_parts
            .first()
            .map(|part| part.to_ascii_lowercase())
            .unwrap_or(format);
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format: path_format,
                path: delta_path.to_string(),
                mode: sink_mode,
                table_properties: definition.properties,
                options: definition.options,
                partition_by: definition.partition_by,
                lakehouse_table: None,
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by: None,
                metadata_only: false,
            },
        )
        .await;
    }

    let mut raw_properties = definition.properties;
    let mut explicit_location = definition
        .location
        .clone()
        .or_else(|| find_option_ci(&definition.options, &["path"]).map(str::to_string));
    if let Some(index) = raw_properties.iter().position(|(k, _)| k == "location") {
        let (_, loc) = raw_properties.remove(index);
        if is_lakehouse_format(context, &format) {
            explicit_location.get_or_insert(loc);
        }
    }

    let location = resolve_create_or_replace_location(
        context,
        manager.as_ref(),
        config,
        &table_parts,
        explicit_location.as_deref(),
        definition.mode.is_replace(),
    )
    .await
    .map_err(|e| plan_datafusion_err!("{e}"))?;

    let schema = input.schema();
    let columns: Vec<CreateTableColumnOptions> = schema
        .fields()
        .iter()
        .map(|f| CreateTableColumnOptions {
            metadata: f
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            name: f.name().clone(),
            data_type: f.data_type().clone(),
            nullable: f.is_nullable(),
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        })
        .collect();

    let mut partition_by = definition.partition_by;
    for part in &mut partition_by {
        if let Some(field) = schema.fields().iter().find(|f| {
            if config.case_sensitive {
                f.name() == &part.column
            } else {
                spark_case_insensitive_name_eq(f.name(), &part.column)
            }
        }) {
            part.column = field.name().clone();
        }
    }
    let cluster_by = normalize_cluster_by_paths(definition.cluster_by)?;

    let mut properties =
        filter_create_table_properties(context, &format, raw_properties, &definition.options);
    if format_caps.staged_table_replace
        && let Some(comment) = definition.comment.as_ref()
    {
        properties.retain(|(k, _)| k != "comment");
        properties.push(("comment".to_string(), comment.clone()));
    }
    let mut pub_options = definition.options;
    if definition.location.is_some() {
        pub_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
    }
    validate_write_options_before_create(
        context,
        state,
        config,
        &format,
        &properties,
        &pub_options,
        definition.mode.is_replace(),
    )?;

    if definition.mode == CreateTableMode::CreateIfNotExists {
        match manager.get_table(&table_parts).await {
            Ok(_) => {
                let empty_schema = if plan.empty_result {
                    Arc::new(Schema::empty())
                } else {
                    lake_output_schema(context, &format, WriteOutputKind::CreateTableAsSelect)
                };
                return Ok(Arc::new(EmptyExec::new(empty_schema)));
            }
            Err(CatalogError::NotFound(_, _)) => {}
            Err(err) => return Err(DataFusionError::External(Box::new(err))),
        }
    }

    let create_options = CreateTableOptions {
        columns,
        comment: definition.comment.clone(),
        constraints: Vec::new(),
        location: Some(location.clone()),
        format: format.clone(),
        partition_by: partition_by.clone(),
        sort_by: Vec::new(),
        bucket_by: None,
        cluster_by: cluster_by.clone(),
        mode: definition.mode,
        properties: properties.clone(),
        is_external: if plan.empty_result {
            definition.external || explicit_location.is_some()
        } else {
            definition.external
                || explicit_location.is_some()
                || has_path_or_location(definition.location.as_deref(), &pub_options)
        },
        is_write_precondition: true,
    };

    if format_caps.staged_table_replace
        && definition.mode.is_replace()
        && let Some((replacement, lakehouse_table, out_path)) = stage_iceberg_table_replacement(
            context,
            manager.as_ref(),
            &table_parts,
            create_options.clone(),
        )
        .await?
    {
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format,
                path: out_path,
                mode: SinkMode::ReplaceTable {
                    replacement: Box::new(replacement),
                    mode: SaveMode::Overwrite,
                    replace_metadata: definition.mode.is_replace(),
                    case_sensitive: config.case_sensitive,
                },
                table_properties: properties,
                options: pub_options,
                partition_by,
                lakehouse_table,
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by,
                metadata_only: false,
            },
        )
        .await;
    }

    if format_caps.in_place_table_replace
        && definition.mode.is_replace()
        && let Some((out_path, lakehouse_table, replacement)) = try_prepare_delta_in_place_replace(
            manager.as_ref(),
            &table_parts,
            &format,
            &create_options,
            &properties,
        )
        .await?
    {
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input,
                format,
                path: out_path,
                mode: SinkMode::ReplaceTableDefinition(Box::new(replacement)),
                table_properties: properties,
                options: pub_options,
                partition_by,
                lakehouse_table: Some(lakehouse_table),
                sql_insert: false,
                identity_columns_to_track: Vec::new(),
                overwrite_static_partition: Vec::new(),
                cluster_by,
                metadata_only: false,
            },
        )
        .await;
    }

    let create_cmd = command::CatalogCommand::CreateTable {
        table: table_parts.clone(),
        options: create_options.clone(),
    };
    create_cmd
        .execute(task_ctx.as_ref(), manager.as_ref())
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let status = manager
        .get_table(&table_parts)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let (out_format, out_path, out_parts, out_props) = match status.kind {
        TableKind::Table {
            location: Some(loc),
            format,
            partition_by,
            properties,
            ..
        } => (format.to_ascii_lowercase(), loc, partition_by, properties),
        _ => (format, location, partition_by, properties.clone()),
    };
    let lakehouse_table = resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let out_caps = lake_write_capabilities(context, &out_format);
    let sink_mode = if out_caps.in_place_table_replace
        && (definition.mode.is_replace() || definition.comment.is_some())
    {
        SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
            columns: create_options
                .columns
                .iter()
                .map(LakeSourceCreateTableColumn::from)
                .collect(),
            comment: definition.comment,
            properties: properties.clone(),
            partition_by: out_parts.clone(),
            replace_metadata: true,
            existing_catalog_schema: None,
        }))
    } else if definition.mode.is_replace() {
        SinkMode::Overwrite
    } else {
        SinkMode::Append
    };
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input,
            format: out_format,
            path: out_path,
            mode: sink_mode,
            table_properties: out_props,
            options: pub_options,
            partition_by: out_parts,
            lakehouse_table,
            sql_insert: false,
            identity_columns_to_track: Vec::new(),
            overwrite_static_partition: Vec::new(),
            cluster_by,
            metadata_only: false,
        },
    )
    .await
}

async fn try_prepare_delta_in_place_replace(
    manager: &CatalogManager,
    table_parts: &[String],
    format: &str,
    create_options: &CreateTableOptions,
    replace_properties: &[(String, String)],
) -> DataFusionResult<Option<(String, LakehouseExecutionContext, TableDefinitionReplace)>> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    let status = match manager.get_table(&fqn).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(_, _)) => return Ok(None),
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let resolved = match manager
        .resolve_lakehouse_table(
            &fqn,
            ResolveLakehouseTableRequest {
                catalog_table: fqn.clone(),
                operation: LakehouseOperation::Write,
                requested_format: Some(LakehouseFormat::from_format_name(format)),
                options: Vec::new(),
            },
        )
        .await
    {
        Ok(resolved) => resolved,
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::UnsupportedCapability(_)
            | CatalogError::InvalidNamespace(_),
        ) => return Ok(None),
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    let Some(plan) = manager
        .prepare_delta_in_place_replace(
            &fqn,
            DeltaInPlaceReplaceRequest {
                catalog_table: fqn.clone(),
                options: create_options.clone(),
                existing: Some(ExistingDeltaReplaceTarget {
                    status: Box::new(status),
                    execution: Box::new(resolved.execution),
                }),
            },
        )
        .await
        .map_err(|e| plan_datafusion_err!("{e}"))?
    else {
        return Ok(None);
    };
    let replacement = TableDefinitionReplace {
        columns: create_options
            .columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect(),
        comment: create_options.comment.clone(),
        properties: replace_properties.to_vec(),
        partition_by: create_options.partition_by.clone(),
        replace_metadata: true,
        existing_catalog_schema: plan.existing_catalog_schema,
    };
    Ok(Some((plan.location, plan.execution, replacement)))
}

async fn stage_iceberg_table_replacement(
    session_ctx: &SessionContext,
    manager: &CatalogManager,
    table_parts: &[String],
    create_options: CreateTableOptions,
) -> DataFusionResult<Option<(TableReplacement, Option<LakehouseExecutionContext>, String)>> {
    let fqn = manager
        .resolve_fully_qualified_object_name(table_parts)
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    let Some(mut staged) = manager
        .stage_table_replacement(&fqn, create_options)
        .await
        .map_err(|e| plan_datafusion_err!("{e}"))?
    else {
        return Ok(None);
    };
    let _cleanup = install_replacement_storage_credentials(session_ctx, &fqn, &mut staged)
        .await
        .map_err(|e| exec_datafusion_err!("{e}"))?;
    let replacement = staged.replacement;
    let lakehouse_table = replacement.authority.execution().cloned();
    let out_path = replacement.location.clone();
    Ok(Some((replacement, lakehouse_table, out_path)))
}
