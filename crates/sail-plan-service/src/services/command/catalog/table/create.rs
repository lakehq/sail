// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::BooleanArray;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, execute_stream,
};
use datafusion::prelude::SessionContext;
use datafusion_common::DataFusionError;
use datafusion_common::tree_node::TreeNodeRecursion;
use futures::TryStreamExt;
use sail_catalog::command;
use sail_catalog::command::resolve_table_like_source;
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions, Namespace};
use sail_catalog::utils::{normalize_local_table_dir, resolve_local_table_dir};
use sail_common::table::{CreateTableMode, has_path_or_location};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, ManagedLocationReservation, TableKind,
};
use sail_common_datafusion::column_features::ColumnFeaturesBuilder;
use sail_common_datafusion::datasource::{
    DataSourceRegistry, DeltaConstraintViolation, SinkMode, TableDefinitionReplace,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSourceCreateTableColumn, LakeWriteRequirementsRequest, WriteOutputKind,
};
use sail_data_source::listing::catalog_commit::same_catalog_write_location;
use sail_data_source::parse_absolute_directory_url;
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, CreateTableTargetDisposition, CreateTableTargetFacts,
    ExternalCommandAnalysis, ExternalDynamicExpression, ExternalSchemaDescription,
    classify_create_table_target,
};
use sail_plan_backend::arrow::{data_type_to_arrow, metadata_to_arrow, relation_schema_to_arrow};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    CommandEffects, CommandId, CommandResultContract, CreateTable,
    CreateTableMode as GraphCreateTableMode, DynamicExpressionRole, ExpressionFragment,
    ExpressionScope, ExpressionUseContext, PartitionColumn, PlanGraph, TableColumnDefinition,
    TableContents, TableDefinition, TableFileFormat,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder_with_reservation;
use crate::services::command::write::constraint::{
    validate_check_graph_expr, validate_resolved_delta_check_expression,
};
use crate::services::command::write::insert::normalize::has_replace_matching_options;
use crate::services::command::write::insert::sink::normalize_cluster_by_paths;
use crate::services::command::write::insert::{
    DeferredWriteBuilder, PreparedTablePublication, PreparedWritePlan,
    build_streaming_writer_metadata_only, filter_create_table_properties,
    validate_write_options_before_create,
};
use crate::services::command::write::partition::convert_partition_transform;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_expression_volatile, is_lakehouse_format, lake_source_for_format,
    lake_write_capabilities,
};
use crate::services::command::{
    bool_result_schema, build_schema_description_with_contract, column_path_parts, command_options,
    name_parts, noop_prepare_response, optional_symbol_string, symbol_string,
};

#[derive(Debug, Clone)]
pub(crate) struct PlannedTableDefinition {
    pub external: bool,
    pub columns: Vec<CreateTableColumnOptions>,
    pub extra_partition_columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub has_constraints: bool,
    pub location: Option<String>,
    pub file_format: Option<String>,
    pub has_row_format: bool,
    pub partition_by: Vec<CatalogPartitionField>,
    pub has_sort_by: bool,
    pub has_bucket_by: bool,
    pub cluster_by: Option<Vec<Vec<String>>>,
    pub mode: CreateTableMode,
    pub options: Vec<(String, String)>,
    pub properties: Vec<(String, String)>,
}

pub(crate) fn convert_create_table_mode(mode: GraphCreateTableMode) -> CreateTableMode {
    match mode {
        GraphCreateTableMode::Create => CreateTableMode::Create,
        GraphCreateTableMode::CreateIfNotExists => CreateTableMode::CreateIfNotExists,
        GraphCreateTableMode::Replace => CreateTableMode::Replace,
        GraphCreateTableMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
    }
}

pub(crate) fn convert_table_file_format(
    graph: &PlanGraph,
    format: Option<&TableFileFormat>,
    default_format: &str,
) -> PlanServiceResult<String> {
    match format {
        Some(TableFileFormat::General { format }) => {
            Ok(symbol_string(graph, *format)?.to_ascii_lowercase())
        }
        Some(TableFileFormat::Table { output_format, .. }) => {
            Ok(symbol_string(graph, *output_format)?.to_ascii_lowercase())
        }
        None => Ok(default_format.to_ascii_lowercase()),
    }
}

pub(crate) fn convert_table_column(
    graph: &PlanGraph,
    col: &TableColumnDefinition,
) -> PlanServiceResult<CreateTableColumnOptions> {
    let name = symbol_string(graph, col.name)?;
    let data_type = data_type_to_arrow(graph.symbols(), graph.data_types(), col.data_type)?;
    let arrow_meta = metadata_to_arrow(graph.symbols(), &col.metadata)?;
    let metadata: std::collections::BTreeMap<String, String> = arrow_meta.into_iter().collect();
    let identity = col.identity.map(|id| CatalogTableColumnIdentity {
        start: id.start.unwrap_or(1),
        step: id.step.unwrap_or(1),
        allow_explicit_insert: id.allow_explicit_insert,
        high_water_mark: None,
    });
    Ok(CreateTableColumnOptions {
        metadata,
        name,
        data_type,
        nullable: col.nullable,
        comment: optional_symbol_string(graph, col.comment)?,
        default: optional_symbol_string(graph, col.default_sql)?,
        generated_always_as: optional_symbol_string(graph, col.generated_always_as)?,
        identity,
    })
}

pub(crate) fn convert_table_columns(
    graph: &PlanGraph,
    columns: &[TableColumnDefinition],
) -> PlanServiceResult<Vec<CreateTableColumnOptions>> {
    columns
        .iter()
        .map(|col| convert_table_column(graph, col))
        .collect()
}

pub(crate) fn convert_partition_columns(
    graph: &PlanGraph,
    partition_by: &[PartitionColumn],
) -> PlanServiceResult<(Vec<CatalogPartitionField>, Vec<CreateTableColumnOptions>)> {
    let mut fields = Vec::with_capacity(partition_by.len());
    let mut extra_columns = Vec::new();
    for p in partition_by {
        match p {
            PartitionColumn::Definition(col_def) => {
                let col_opt = convert_table_column(graph, col_def)?;
                fields.push(CatalogPartitionField {
                    column: col_opt.name.clone(),
                    transform: None,
                });
                extra_columns.push(col_opt);
            }
            PartitionColumn::Transform(transform) => {
                fields.push(convert_partition_transform(graph, transform)?);
            }
        }
    }
    Ok((fields, extra_columns))
}

pub(crate) fn convert_table_definition(
    graph: &PlanGraph,
    def: &TableDefinition,
    mode: GraphCreateTableMode,
    default_format: &str,
) -> PlanServiceResult<PlannedTableDefinition> {
    let columns = convert_table_columns(graph, &def.columns)?;
    let (partition_by, extra_part_cols) = convert_partition_columns(graph, &def.partition_by)?;
    let cluster_by = match &def.cluster_by {
        Some(cols) => Some(
            cols.iter()
                .map(|c| column_path_parts(graph, c))
                .collect::<PlanServiceResult<Vec<_>>>()?,
        ),
        None => None,
    };
    let explicit_format = def
        .file_format
        .as_ref()
        .map(|f| convert_table_file_format(graph, Some(f), default_format))
        .transpose()?;
    Ok(PlannedTableDefinition {
        external: def.external,
        columns,
        extra_partition_columns: extra_part_cols,
        comment: optional_symbol_string(graph, def.comment)?,
        has_constraints: !def.constraints.is_empty(),
        location: optional_symbol_string(graph, def.location)?,
        file_format: explicit_format,
        has_row_format: def.row_format.is_some(),
        partition_by,
        has_sort_by: !def.sort_by.is_empty(),
        has_bucket_by: def.bucket_by.is_some(),
        cluster_by,
        mode: convert_create_table_mode(mode),
        options: command_options(graph, &def.options)?,
        properties: command_options(graph, &def.properties)?,
    })
}

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &CreateTable,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let table_parts = name_parts(graph, &cmd.name)?;
    let planned_def = convert_table_definition(
        graph,
        &cmd.definition,
        cmd.mode,
        &op.config.default_table_file_format,
    )?;

    match &cmd.contents {
        TableContents::Empty => resolve_empty_create_table(op, &table_parts, planned_def).await,
        TableContents::Like(like) => {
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
                        "Cannot specify LOCATION when creating a path-based Delta table"
                            .to_string(),
                    ));
                }
                if !lake_write_capabilities(&op.context, &effective_format).in_place_table_replace {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Path-based Delta table requires USING DELTA, got `{effective_format}`"
                    )));
                }
                if matches!(&source_kind, TableKind::Table { constraints, .. } if !constraints.is_empty())
                {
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
        TableContents::Query(_) => {
            // Check two-part `<format>.<path>` resolution when allowed (for example `writeTo`),
            // delegating the classification policy to portable `sail-plan-analyzer`.
            if let [format_part, path_part] = table_parts.as_slice() {
                let fmt = format_part.to_ascii_lowercase();
                let is_registered_format_path = op
                    .context
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .is_some_and(|registry| registry.get_data_source(&fmt).is_ok());
                if let CreateTableTargetDisposition::RewriteToPathInsert {
                    mode,
                    existence,
                    effects,
                } = classify_create_table_target(
                    cmd,
                    CreateTableTargetFacts {
                        is_registered_format_path,
                    },
                ) {
                    let schema = Arc::new(arrow_schema::Schema::empty());
                    let mut desc = build_schema_description_with_contract(
                        &schema,
                        Some(CommandResultContract::empty()),
                        None,
                        effects,
                        true,
                    )?;
                    let fmt_sym = desc.symbols.intern(&fmt).map_err(PlanBackendError::from)?;
                    let path_sym = desc
                        .symbols
                        .intern(path_part)
                        .map_err(PlanBackendError::from)?;
                    desc.action = CommandResolutionAction::RewriteCreateTableToPathInsert {
                        format: fmt_sym,
                        path: path_sym,
                        mode,
                        existence,
                    };
                    return Ok(desc);
                }
            }

            if !cmd.empty_result {
                if !planned_def.columns.is_empty() {
                    return Err(PlanServiceError::InvalidInput(
                        "Schema may not be specified in a Create Table As Select".to_string(),
                    ));
                }
                if planned_def.has_row_format {
                    return Err(PlanServiceError::InvalidInput(
                        "ROW FORMAT in CREATE TABLE AS SELECT statement is not supported"
                            .to_string(),
                    ));
                }
                if planned_def.has_sort_by {
                    return Err(PlanServiceError::InvalidInput(
                        "SORT_BY in CREATE TABLE AS SELECT statement is not supported".to_string(),
                    ));
                }
                if planned_def.has_bucket_by {
                    return Err(PlanServiceError::InvalidInput(
                        "BUCKET_BY in CREATE TABLE AS SELECT statement is not supported"
                            .to_string(),
                    ));
                }
            }
            let format = planned_def
                .file_format
                .clone()
                .unwrap_or_else(|| op.config.default_table_file_format.to_ascii_lowercase());
            let format_caps = lake_write_capabilities(&op.context, &format);
            if (format_caps.replace_on || format_caps.replace_using)
                && has_replace_matching_options(&planned_def.options)
            {
                return Err(PlanServiceError::InvalidInput(
                    "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine create or replace table with replaceUsing or replaceOn"
                        .to_string(),
                ));
            }
            if !cmd.empty_result
                && planned_def.cluster_by.is_some()
                && !format_caps.liquid_clustering
            {
                return Err(PlanServiceError::InvalidInput(
                    "CLUSTER BY is only supported for Delta Lake tables".to_string(),
                ));
            }
            let _ = normalize_cluster_by_paths(planned_def.cluster_by.clone())?;
            let mut check_options = planned_def.options.clone();
            if planned_def.location.is_some() {
                check_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
            }
            let check_properties = filter_create_table_properties(
                &op.context,
                &format,
                planned_def.properties.clone(),
                &check_options,
            );
            validate_write_options_before_create(
                &op.context,
                &op.context.state(),
                &op.config,
                &format,
                &check_properties,
                &check_options,
                planned_def.mode.is_replace(),
            )?;
            let schema = if cmd.empty_result {
                Arc::new(arrow_schema::Schema::empty())
            } else {
                op.context
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .and_then(|reg| reg.get_lake_source(&format).ok())
                    .map(|src| src.write_output_schema(WriteOutputKind::CreateTableAsSelect))
                    .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()))
            };
            let result = if schema.fields().is_empty() {
                CommandResultContract::empty()
            } else {
                CommandResultContract::affected_rows()
            };
            build_schema_description_with_contract(
                &schema,
                Some(result),
                None,
                CommandEffects::catalog_and_data(),
                true,
            )
        }
    }
}

async fn resolve_empty_create_table(
    op: &mut PlanningOperation,
    table_parts: &[String],
    planned_def: PlannedTableDefinition,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = op.context.clone();
    let config = op.config.clone();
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
        if let Some(existing) = columns.iter().find(|c| {
            if config.case_sensitive {
                c.name == part_col.name
            } else {
                spark_case_insensitive_name_eq(&c.name, &part_col.name)
            }
        }) {
            if existing.data_type != part_col.data_type {
                return Err(PlanServiceError::InvalidInput(format!(
                    "partition column '{}' has incompatible type",
                    part_col.name
                )));
            }
        } else {
            columns.push(part_col);
        }
    }
    for col in &columns {
        if let Some(identity) = &col.identity {
            if col.data_type != arrow_schema::DataType::Int64 {
                return Err(PlanServiceError::InvalidInput(format!(
                    "identity column `{}` must be BIGINT, got {:?}",
                    col.name, col.data_type
                )));
            }
            if identity.step == 0 {
                return Err(PlanServiceError::InvalidInput(format!(
                    "INCREMENT BY value for identity column cannot be 0 (column `{}`)",
                    col.name
                )));
            }
            if partition_by.iter().any(|p| {
                if config.case_sensitive {
                    p.column == col.name
                } else {
                    spark_case_insensitive_name_eq(&p.column, &col.name)
                }
            }) {
                return Err(PlanServiceError::InvalidInput(format!(
                    "PARTITIONED BY IDENTITY column `{}` is not supported",
                    col.name
                )));
            }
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
    let mut pending_check_schema: Option<Arc<arrow_schema::Schema>> = None;
    let mut pending_check_frags: Vec<(String, String, ExpressionFragment)> = Vec::new();
    let caps = lake_write_capabilities(&context, &format);
    if caps.check_constraints && !columns.is_empty() {
        let skip_if_exists = if planned_def.mode == CreateTableMode::CreateIfNotExists {
            match manager.get_table(table_parts).await {
                Ok(_) => true,
                Err(CatalogError::NotFound(_, _) | CatalogError::InvalidNamespace(_)) => false,
                Err(err) => return Err(err.into()),
            }
        } else {
            false
        };
        let check_constraints: Vec<_> =
            if let Some(lake_source) = lake_source_for_format(&context, &format) {
                lake_source
                    .write_requirements(
                        &context.state(),
                        LakeWriteRequirementsRequest {
                            table_properties: properties.clone(),
                            write_options: planned_def.options.clone(),
                            schema: Arc::new(arrow_schema::Schema::new(
                                columns
                                    .iter()
                                    .map(|c| {
                                        arrow_schema::Field::new(
                                            c.name.clone(),
                                            c.data_type.clone(),
                                            c.nullable,
                                        )
                                    })
                                    .collect::<Vec<_>>(),
                            )),
                            kind: WriteOutputKind::Insert,
                            is_replace: planned_def.mode.is_replace(),
                        },
                    )
                    .await?
                    .check_constraints
                    .into_iter()
                    .filter(|c| matches!(c.violation, DeltaConstraintViolation::Check))
                    .collect()
            } else {
                Vec::new()
            };
        if !skip_if_exists && !check_constraints.is_empty() {
            let check_schema = Arc::new(arrow_schema::Schema::new(
                columns
                    .iter()
                    .map(|c| {
                        arrow_schema::Field::new(c.name.clone(), c.data_type.clone(), c.nullable)
                    })
                    .collect::<Vec<_>>(),
            ));
            let col_names: Vec<String> = check_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            let frontend = op.require_sql_frontend_arc()?;
            for constraint in check_constraints {
                let fragment = frontend
                    .translate_sql_expr(
                        &constraint.expression,
                        op.plan_context(),
                        &mut op.catalog_state,
                    )
                    .map_err(|e| {
                        let msg = e.to_string();
                        if msg.to_ascii_lowercase().contains("subquery")
                            || msg.to_ascii_lowercase().contains("subqueries")
                        {
                            PlanServiceError::InvalidInput(format!(
                                "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] CHECK constraint `{}` cannot use windows or subqueries",
                                constraint.name
                            ))
                        } else {
                            PlanServiceError::InvalidInput(format!(
                                "failed to analyze Delta CHECK constraint `{}` expression `{}`: {msg}",
                                constraint.name, constraint.expression
                            ))
                        }
                    })?;
                let preview = fragment.to_eval_graph().map_err(PlanBackendError::from)?;
                if let Some(&root_expr) = fragment.roots.first() {
                    validate_check_graph_expr(
                        &op.context,
                        &preview,
                        root_expr,
                        &constraint.name,
                        &col_names,
                        &[],
                        op.config.case_sensitive,
                    )?;
                }
                pending_check_frags.push((constraint.name, constraint.expression, fragment));
            }
            pending_check_schema = Some(check_schema);
        }
    }
    let mut desc = if manager.delta_table_path(table_parts).await?.is_some() {
        if planned_def.location.is_some() {
            return Err(PlanServiceError::InvalidInput(
                "Cannot specify LOCATION when creating a path-based Delta table".to_string(),
            ));
        }
        if !caps.in_place_table_replace {
            return Err(PlanServiceError::InvalidInput(format!(
                "Path-based Delta table requires USING DELTA, got `{format}`"
            )));
        }
        let schema = Arc::new(arrow_schema::Schema::empty());
        build_schema_description_with_contract(
            &schema,
            Some(CommandResultContract::empty()),
            pending_check_schema.as_deref(),
            CommandEffects::catalog_and_data(),
            false,
        )?
    } else {
        let schema = command::CatalogCommand::CreateTable {
            table: table_parts.to_vec(),
            options: CreateTableOptions {
                columns: Vec::new(),
                comment: None,
                constraints: Vec::new(),
                location: None,
                format,
                partition_by: Vec::new(),
                sort_by: Vec::new(),
                bucket_by: None,
                cluster_by: None,
                mode: planned_def.mode,
                properties: Vec::new(),
                is_external: false,
                is_write_precondition: false,
            },
        }
        .schema(&context)?;
        build_schema_description_with_contract(
            &schema,
            Some(CommandResultContract::status_bool(true)),
            pending_check_schema.as_deref(),
            CommandEffects::catalog_only(),
            true,
        )?
    };
    for (name, source, fragment) in pending_check_frags {
        let label_str = format!("{name}\0{source}");
        let label = desc
            .symbols
            .intern(&label_str)
            .map_err(PlanBackendError::from)?;
        desc.dynamic_expressions.push(ExternalDynamicExpression {
            fragment,
            root_index: 0,
            role: DynamicExpressionRole::CheckConstraint,
            label: Some(label),
            scope: ExpressionScope::schema(0, None),
            context: ExpressionUseContext::predicate(),
        });
    }
    Ok(desc)
}

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    _round: u8,
    cmd: &CreateTable,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if matches!(cmd.contents, TableContents::Query(_)) {
        let planned_def = convert_table_definition(
            graph,
            &cmd.definition,
            cmd.mode,
            &op.config.default_table_file_format,
        )?;
        let format = planned_def
            .file_format
            .as_deref()
            .unwrap_or(&op.config.default_table_file_format)
            .to_ascii_lowercase();
        let mut pub_options = planned_def.options.clone();
        if planned_def.location.is_some() {
            pub_options.retain(|(k, _)| !k.eq_ignore_ascii_case("path"));
        }
        validate_write_options_before_create(
            &op.context,
            &op.context.state(),
            &op.config,
            &format,
            &planned_def.properties,
            &pub_options,
            planned_def.mode.is_replace(),
        )?;
        return Ok(ExternalCommandAnalysis::done());
    }
    if !matches!(cmd.contents, TableContents::Empty) {
        return Ok(ExternalCommandAnalysis::done());
    }
    let Some(command) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    if command.dynamic_expressions.is_empty() {
        return Ok(ExternalCommandAnalysis::done());
    }
    let Some(binding) = graph.command_schema_binding(command_id, 0) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let arrow_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        &binding.schema,
    )?);
    for dyn_expr in &command.dynamic_expressions {
        if !matches!(dyn_expr.role, DynamicExpressionRole::CheckConstraint) {
            continue;
        }
        let label = dyn_expr
            .label
            .and_then(|s| graph.symbols().get(s))
            .unwrap_or("");
        let (name, source) = label.split_once('\0').unwrap_or((label, ""));
        if is_expression_volatile(graph, dyn_expr.expression) {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
            )));
        }
        let df_expr = build_datafusion_expression_for_schema(
            graph,
            dyn_expr.expression,
            &arrow_schema,
            Some(&binding.schema),
            op.kernels.as_ref(),
            &op.registry,
        )?
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "[DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES] CHECK constraint `{name}`: failed to build expression"
            ))
        })?;
        if df_expr.is_volatile() {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use a nondeterministic expression"
            )));
        }
        validate_resolved_delta_check_expression(name, source, &df_expr, &arrow_schema)?;
    }
    Ok(ExternalCommandAnalysis::done())
}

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
            let builder: Arc<dyn PinnedPlanBuilder> = if let Some(delta_path) =
                manager.delta_table_path(&table_parts).await?
            {
                Arc::new(CreatePathTableBuilder {
                    context: context.clone(),
                    config: config.clone(),
                    format,
                    path: delta_path.to_string(),
                    columns,
                    comment: planned_def.comment,
                    mode: planned_def.mode,
                    partition_by,
                    properties,
                    options: planned_def.options,
                })
            } else {
                let (resolved_loc, reservation) =
                    resolve_create_or_replace_location_with_reservation(
                        context,
                        manager.as_ref(),
                        config,
                        &table_parts,
                        planned_def.location.as_deref(),
                        planned_def.mode.is_replace(),
                        !for_explain,
                    )
                    .await?;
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
                            location: Some(resolved_loc),
                            format,
                            partition_by,
                            sort_by: Vec::new(),
                            bucket_by: None,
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
            let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(DeferredWriteBuilder {
                plan: PreparedWritePlan::TablePublication(PreparedTablePublication {
                    table: table_parts,
                    definition: planned_def,
                    empty_result: cmd.empty_result,
                }),
                pre_analyzed: Arc::new(PreAnalyzedWriteMetadata::default()),
                config: op.config.clone(),
                context: op.context.clone(),
            });
            op.registry.register_site_builder(scope_id, site, builder);
            Ok(noop_prepare_response())
        }
    }
}

fn occupied_table_directory(dir: &std::path::Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => Ok(!meta.is_dir() || std::fs::read_dir(dir)?.next().is_some()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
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

async fn resolve_create_or_replace_location_with_reservation(
    _context: &SessionContext,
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
                && same_write_location(_context, &existing_format, loc, &existing_loc)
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
    resolve_default_table_location_with_reservation(manager, config, table, acquire_reservation)
        .await
}

fn same_write_location(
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

pub(crate) async fn resolve_default_table_location(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table: &[String],
) -> PlanServiceResult<String> {
    let manager = context.extension::<CatalogManager>()?;
    let (loc, _) =
        resolve_default_table_location_with_reservation(manager.as_ref(), config, table, false)
            .await?;
    Ok(loc)
}

async fn resolve_default_table_location_with_reservation(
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
    let unique_location = || {
        let raw = format!("{raw_location}-{}", uuid::Uuid::new_v4());
        normalize_table_location_url(&raw)
    };
    if database.location.is_none() {
        return Ok((unique_location()?, None));
    }
    let Some(provider) = catalog_manager.session_local_catalog_provider(&database.catalog)? else {
        return Ok((normalize_table_location_url(&raw_location)?, None));
    };
    let namespace: Namespace = database.database.try_into()?;
    match provider.get_table(&namespace, last.as_str()).await {
        Ok(existing) => {
            let loc = match existing.kind {
                TableKind::Table {
                    location: Some(current),
                    is_external: false,
                    ..
                } => current,
                _ => unique_location()?,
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
        None => false,
    };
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
        return Ok((unique_location()?, None));
    };
    if occupied {
        return Err(PlanServiceError::DataFusion(DataFusionError::Plan(
            format!(
                "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{name}` at non-empty location '{raw_location}'."
            ),
        )));
    }
    let reservation = if acquire_reservation {
        Some(reservation)
    } else {
        None
    };
    Ok((normalized_location, reservation))
}

pub(crate) fn normalize_table_location_url(location: &str) -> PlanServiceResult<String> {
    if location.contains("://") {
        return Ok(location.to_string());
    }
    let path = std::path::Path::new(location);
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| PlanServiceError::InvalidInput(format!("failed to get cwd: {e}")))?
            .join(path)
    };
    Ok(format!("file://{}", abs.to_string_lossy()))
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

struct CreateTableLikeExec {
    session_ctx: SessionContext,
    table: Vec<String>,
    source: Vec<String>,
    definition: PlannedTableDefinition,
    config: ServicePlanConfig,
    output_schema: Arc<arrow_schema::Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl std::fmt::Debug for CreateTableLikeExec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateTableLikeExec")
            .field("table", &self.table)
            .field("source", &self.source)
            .finish()
    }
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
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion_common::Result<TreeNodeRecursion>,
    ) -> datafusion_common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion_common::Result<SendableRecordBatchStream> {
        let session_ctx = self.session_ctx.clone();
        let table = self.table.clone();
        let source = self.source.clone();
        let definition = self.definition.clone();
        let config = self.config.clone();
        let output_schema = Arc::clone(&self.output_schema);
        let stream_schema = Arc::clone(&output_schema);
        let stream = futures::stream::once(async move {
            use sail_common_datafusion::catalog::display::is_user_table_property;

            if !definition.columns.is_empty() {
                return Err(DataFusionError::Plan(
                    "Columns cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if definition.has_constraints {
                return Err(DataFusionError::Plan(
                    "Constraints cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if !definition.partition_by.is_empty() {
                return Err(DataFusionError::Plan(
                    "PARTITIONED BY cannot be specified with CREATE TABLE ... LIKE".to_string(),
                ));
            }
            if matches!(
                definition.mode,
                CreateTableMode::CreateOrReplace | CreateTableMode::Replace
            ) {
                return Err(DataFusionError::Plan(
                    "OR REPLACE is not allowed with CREATE TABLE ... LIKE".to_string(),
                ));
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
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

            let format = if let Some(raw) = definition.file_format.as_ref() {
                let target_fqn = manager
                    .resolve_fully_qualified_object_name(&table)
                    .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                if let Some(catalog) = target_fqn.first()
                    && manager
                        .session_local_catalog_provider(catalog)
                        .map_err(|e| DataFusionError::Plan(e.to_string()))?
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
                            sail_data_source::options::is_file_table_option(source_ds.name(), key)
                                && sail_data_source::options::is_file_table_option(
                                    target_ds.name(),
                                    key,
                                )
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
                .map_err(|e| DataFusionError::Execution(e.to_string()))?
            {
                if definition.location.is_some() {
                    return Err(DataFusionError::Plan(
                        "Cannot specify LOCATION when creating a path-based Delta table"
                            .to_string(),
                    ));
                }
                if !lake_write_capabilities(&session_ctx, &format).in_place_table_replace {
                    return Err(DataFusionError::Plan(format!(
                        "Path-based Delta table requires USING DELTA, got `{format}`"
                    )));
                }
                if !source_constraints.is_empty() {
                    return Err(DataFusionError::NotImplemented(
                        "CONSTRAINTS in path-based Delta CREATE TABLE statement".to_string(),
                    ));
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
                    properties,
                    options: definition.options,
                };
                let state = session_ctx.state();
                let writer = builder
                    .build(Vec::new(), &state)
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))?;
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
            let (resolved_loc, _reservation) = match definition.location.clone() {
                Some(loc) => (loc, None),
                None => resolve_default_table_location_with_reservation(
                    manager.as_ref(),
                    &config,
                    &table,
                    true,
                )
                .await
                .map_err(|e| DataFusionError::Plan(e.to_string()))?,
            };
            let location = Some(resolved_loc);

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
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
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

// ---------------------------------------------------------------------------
// Streaming, Lazy Physical Writes (zero MemTable, zero LogicalPlan, pure EXPLAIN)

struct CreatePathTableBuilder {
    context: SessionContext,
    config: ServicePlanConfig,
    format: String,
    path: String,
    columns: Vec<CreateTableColumnOptions>,
    comment: Option<String>,
    mode: CreateTableMode,
    partition_by: Vec<CatalogPartitionField>,
    properties: Vec<(String, String)>,
    options: Vec<(String, String)>,
}

#[async_trait]
impl PinnedPlanBuilder for CreatePathTableBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let arrow_fields: Vec<arrow_schema::Field> = self
            .columns
            .iter()
            .map(|col| {
                let mut metadata: std::collections::HashMap<String, String> = col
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
                arrow_schema::Field::new(col.name.clone(), col.data_type.clone(), col.nullable)
                    .with_metadata(metadata)
            })
            .collect();
        let empty_schema = Arc::new(arrow_schema::Schema::new(arrow_fields));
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
        let writer = build_streaming_writer_metadata_only(
            &self.context,
            state,
            &self.config,
            empty_input,
            self.format.clone(),
            self.path.clone(),
            sink_mode,
            properties,
            self.options.clone(),
            self.partition_by.clone(),
            None,
            false,
        )
        .await?;
        Ok(writer)
    }
}
