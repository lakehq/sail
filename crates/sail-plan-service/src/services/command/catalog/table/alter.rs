// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::Schema;
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_expr::Expr;
use sail_catalog::command;
use sail_catalog::error::CatalogError;
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::AlterTableOptions;
use sail_common::table::{
    ColumnChange, ColumnPosition, SnapshotReferenceCreateMode, SnapshotReferenceOperation,
    SnapshotReferenceType,
};
use sail_common_datafusion::catalog::{CatalogSortField, TableKind};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSource, LakeWriteRequirementsRequest, WriteOutputKind,
};
use sail_physical_plan::barrier::BarrierExec;
use sail_physical_plan::catalog_command::CatalogCommandExec;
use sail_plan_analyzer::analysis::{
    ExternalCommandAnalysis, ExternalDynamicExpression, ExternalSchemaDescription,
};
use sail_plan_backend::arrow::{data_type_to_arrow, metadata_to_arrow, relation_schema_to_arrow};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    AlterTable, AlterTableOperation, ColumnChange as GraphColumnChange,
    ColumnPosition as GraphColumnPosition, Command, CommandEffects, CommandId,
    CommandResultContract, Deferred, DynamicExpressionRole, ExpressionId, ExpressionScope,
    ExpressionUseContext, PlanGraph,
    SnapshotReferenceCreateMode as GraphSnapshotReferenceCreateMode,
    SnapshotReferenceOperation as GraphSnapshotReferenceOp,
    SnapshotReferenceType as GraphSnapshotReferenceType,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::config::ServicePlanConfig;
use crate::diagnostics::{DiagnosticContext, OriginMap};
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::catalog::table::create::normalize_table_location_url;
use crate::services::command::write::constraint::{
    are_delta_constraint_names_equal, build_raise_error_expr,
    validate_analyzed_delta_check_expression, validate_check_expression,
    validate_resolved_delta_check_expression,
};
use crate::services::command::write::partition::convert_partition_transform;
use crate::services::command::write::replace::same_delta_column_type;
use crate::services::command::write::target::resolve_write_lakehouse_table;
use crate::services::command::write::{is_expression_volatile, lake_write_capabilities};
use crate::services::command::{
    build_schema_description, build_schema_description_with_contract, column_path_parts,
    command_options, name_parts, noop_prepare_response, optional_symbol_string, symbol_string,
    symbol_strings,
};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    origins: &mut OriginMap,
    site: u32,
    scope_id: u32,
    cmd: &AlterTable,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let config = &op.config;
    let table_parts = name_parts(graph, &cmd.table)?;
    match &cmd.operation {
        AlterTableOperation::RenameTable { name } => {
            let (schema, effects, builder) = catalog_builder(
                context,
                command::CatalogCommand::RenameTable {
                    table: table_parts,
                    destination: name_parts(graph, name)?,
                    if_exists: cmd.if_exists,
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
        AlterTableOperation::AddCheckConstraint {
            name,
            expression,
            source,
        } => {
            let name_str = symbol_string(graph, *name)?;
            origins.attach_expression_tree_context(
                graph,
                *expression,
                DiagnosticContext::CheckConstraint {
                    name: name_str.clone(),
                },
            );
            let source_str = optional_symbol_string(graph, *source)?;
            let target_schema = validate_delta_add_check_constraint(
                context,
                config,
                graph,
                &table_parts,
                cmd.if_exists,
                &name_str,
                *expression,
                source_str.as_deref(),
            )
            .await?;
            let output_schema = Arc::new(Schema::empty());
            let mut desc = build_schema_description_with_contract(
                &output_schema,
                Some(CommandResultContract::empty()),
                target_schema.as_deref(),
                if target_schema.is_some() {
                    CommandEffects::catalog_only()
                } else {
                    CommandEffects::read_only()
                },
                target_schema.is_some(),
            )?;
            if let Some(binding) = desc.schema_bindings.first_mut()
                && let Some(leaf) = table_parts.last()
            {
                binding.qualifier =
                    Some(desc.symbols.intern(leaf).map_err(PlanBackendError::from)?);
            }
            if target_schema.is_none() {
                desc.skipped = true;
                desc.executable_inputs = Some(Vec::new());
            }
            Ok(desc)
        }
        AlterTableOperation::ReplaceColumns { columns } => {
            let alter_options = convert_alter_table_op(
                graph,
                &AlterTableOperation::ReplaceColumns {
                    columns: columns.clone(),
                },
                config.case_sensitive,
            )?;
            let requested_fields = match &alter_options {
                AlterTableOptions::ReplaceColumns { fields, .. } => fields.clone(),
                _ => unreachable!(),
            };
            let (gen_input_schema, gen_frags) =
                collect_delta_replace_generated_column_frags(op, &table_parts, &requested_fields)
                    .await?;
            let (schema, effects, builder) = catalog_builder(
                &op.context,
                command::CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: cmd.if_exists,
                    options: alter_options,
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            let mut desc = build_schema_description_with_contract(
                &schema,
                None,
                gen_input_schema.as_deref(),
                effects,
                req,
            )?;
            for (col_name, fragment) in gen_frags {
                let label = desc
                    .symbols
                    .intern(&col_name)
                    .map_err(PlanBackendError::from)?;
                desc.dynamic_expressions.push(ExternalDynamicExpression {
                    fragment,
                    root_index: 0,
                    role: DynamicExpressionRole::GeneratedColumn,
                    label: Some(label),
                    scope: ExpressionScope::schema(0, None),
                    context: ExpressionUseContext::scalar(),
                });
            }
            Ok(desc)
        }
        other => {
            let alter_options = convert_alter_table_op(graph, other, config.case_sensitive)?;
            let (schema, effects, builder) = catalog_builder(
                &op.context,
                command::CatalogCommand::AlterTable {
                    table: table_parts,
                    if_exists: cmd.if_exists,
                    options: alter_options,
                },
                CommandEffects::catalog_only(),
            )?;
            let req = builder.requires_driver_handle();
            op.registry.register_site_builder(scope_id, site, builder);
            build_schema_description(&schema, None, effects, req)
        }
    }
}

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    cmd: &AlterTable,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    match &cmd.operation {
        AlterTableOperation::AddCheckConstraint {
            name,
            expression,
            source,
        } => {
            let Some(command) = graph.command(command_id) else {
                return Ok(ExternalCommandAnalysis::done());
            };
            if command.skipped {
                return Ok(ExternalCommandAnalysis::done());
            }
            let name_str = symbol_string(graph, *name)?;
            let source_str = optional_symbol_string(graph, *source)?.ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "ALTER TABLE ADD CONSTRAINT `{name_str}` requires SQL source text for the CHECK expression"
                ))
            })?;
            validate_analyzed_delta_check_expression(
                op,
                graph,
                &name_str,
                &source_str,
                *expression,
            )?;
            Ok(ExternalCommandAnalysis::done())
        }
        AlterTableOperation::ReplaceColumns { columns } => {
            let Some(command) = graph.command(command_id) else {
                return Ok(ExternalCommandAnalysis::done());
            };
            if command.dynamic_expressions.is_empty() {
                return Ok(ExternalCommandAnalysis::done());
            }
            let alter_options = convert_alter_table_op(
                graph,
                &AlterTableOperation::ReplaceColumns {
                    columns: columns.clone(),
                },
                op.config.case_sensitive,
            )?;
            let AlterTableOptions::ReplaceColumns { fields, .. } = alter_options else {
                return Ok(ExternalCommandAnalysis::done());
            };
            for dyn_expr in &command.dynamic_expressions {
                if dyn_expr.role != DynamicExpressionRole::GeneratedColumn {
                    continue;
                }
                let Some(label_sym) = dyn_expr.label else {
                    continue;
                };
                let Some(col_name) = graph.symbols().get(label_sym) else {
                    continue;
                };
                let Some(expected_field) = fields
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(col_name))
                else {
                    continue;
                };
                let Some(expr_node) = graph.expression(dyn_expr.expression) else {
                    continue;
                };
                if let Deferred::Ready(actual_field) = &expr_node.field {
                    let actual_dt = data_type_to_arrow(
                        graph.symbols(),
                        graph.data_types(),
                        actual_field.data_type,
                    )?;
                    if !same_delta_column_type(expected_field.data_type(), &actual_dt) {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH] Generated column '{}' has type {}, but its expression has type {}",
                            expected_field.name(),
                            expected_field.data_type(),
                            actual_dt,
                        )));
                    }
                }
            }
            Ok(ExternalCommandAnalysis::done())
        }
        _ => Ok(ExternalCommandAnalysis::done()),
    }
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    cmd: &AlterTable,
) -> PlanServiceResult<CommandPrepareResponse> {
    let AlterTableOperation::AddCheckConstraint {
        name,
        expression,
        source,
    } = &cmd.operation
    else {
        return Ok(noop_prepare_response());
    };
    let Some(command) = graph.command(command_id) else {
        return Err(PlanServiceError::InvalidInput(format!(
            "missing ALTER TABLE command {}",
            command_id.0
        )));
    };
    if command.skipped || command.schema_bindings.is_empty() {
        return Ok(noop_prepare_response());
    }
    let table_parts = name_parts(graph, &cmd.table)?;
    let name_str = symbol_string(graph, *name)?;
    let source_str = optional_symbol_string(graph, *source)?;
    let builder = build_delta_add_check_constraint(
        op,
        graph,
        command,
        &table_parts,
        cmd.if_exists,
        name_str,
        *expression,
        source_str,
    )
    .await?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

async fn validate_delta_add_check_constraint(
    context: &SessionContext,
    config: &ServicePlanConfig,
    graph: &PlanGraph,
    table_parts: &[String],
    if_exists: bool,
    name: &str,
    expression: ExpressionId,
    source: Option<&str>,
) -> PlanServiceResult<Option<Arc<Schema>>> {
    if name.eq_ignore_ascii_case("__CHAR_VARCHAR_STRING_LENGTH_CHECK__") {
        return Err(PlanServiceError::InvalidInput(
            "Cannot use reserved constraint name `__CHAR_VARCHAR_STRING_LENGTH_CHECK__`"
                .to_string(),
        ));
    }
    let manager = context.extension::<CatalogManager>()?;
    let status = match manager.get_table(table_parts).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(_, _)) if if_exists => {
            return Ok(None);
        }
        Err(CatalogError::NotFound(_, _)) => {
            return Err(PlanServiceError::InvalidInput(format!(
                "table does not exist: {}",
                table_parts.join(".")
            )));
        }
        Err(e) => return Err(e.into()),
    };
    let TableKind::Table {
        columns,
        location,
        format,
        properties,
        ..
    } = &status.kind
    else {
        return Err(PlanServiceError::InvalidInput(
            "ALTER TABLE ADD CONSTRAINT is only supported for tables".to_string(),
        ));
    };
    let caps = lake_write_capabilities(context, format);
    if !caps.check_constraints {
        return Err(PlanServiceError::Unsupported(
            "ALTER TABLE ADD CONSTRAINT is only supported for Delta Lake tables".to_string(),
        ));
    }
    let Some(location) = location.as_deref() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Delta table `{}` does not have a storage location",
            table_parts.join(".")
        )));
    };
    if source.is_none() {
        return Err(PlanServiceError::InvalidInput(format!(
            "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
        )));
    }
    let lakehouse_table =
        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts).await?;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(format)?;
    let probe_source_info = SourceInfo {
        paths: vec![location.to_string()],
        lakehouse_table,
        schema: None,
        constraints: Default::default(),
        partition_by: Vec::new(),
        bucket_by: None,
        sort_order: Vec::new(),
        options: vec![OptionLayer::TablePropertyList {
            items: properties.clone(),
        }],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let effective_properties = match lake_source
        .table_properties(&context.state(), probe_source_info.clone())
        .await
    {
        Ok(props) => props,
        Err(_) => properties.clone(),
    };
    let existing_req = lake_source
        .write_requirements(
            &context.state(),
            LakeWriteRequirementsRequest {
                table_properties: effective_properties.clone(),
                write_options: Vec::new(),
                schema: Arc::new(Schema::empty()),
                kind: WriteOutputKind::Insert,
                is_replace: false,
            },
        )
        .await?;
    if existing_req
        .check_constraints
        .iter()
        .any(|c| are_delta_constraint_names_equal(&c.name, name))
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_CONSTRAINT_ALREADY_EXISTS] Delta constraint `{name}` already exists"
        )));
    }
    let live_schema = match lake_source
        .infer_metadata(&context.state(), probe_source_info)
        .await
    {
        Ok(meta) => meta.schema,
        Err(_) => Arc::new(Schema::new(
            columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
        )),
    };
    let table_columns: Vec<String> = live_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    validate_check_expression(
        context,
        graph,
        expression,
        name,
        &table_columns,
        &[],
        config.case_sensitive,
    )?;
    Ok(Some(live_schema))
}

async fn build_delta_add_check_constraint(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command: &Command,
    table_parts: &[String],
    if_exists: bool,
    name: String,
    expression: ExpressionId,
    source: Option<String>,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let context = op.context.clone();
    let config = op.config.clone();
    let manager = context.extension::<CatalogManager>()?;
    let status = manager.get_table(table_parts).await?;
    let TableKind::Table {
        location,
        format,
        properties,
        ..
    } = &status.kind
    else {
        return Err(PlanServiceError::InvalidInput(
            "ALTER TABLE ADD CONSTRAINT is only supported for tables".to_string(),
        ));
    };
    let Some(location) = location.as_deref() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "Delta table `{}` does not have a storage location",
            table_parts.join(".")
        )));
    };
    let (expression_source, resolved_expr) = build_and_validate_add_check_expr(
        op,
        graph,
        command,
        &name,
        expression,
        source.as_deref(),
    )?;
    let lakehouse_table =
        resolve_write_lakehouse_table(&context, manager.as_ref(), table_parts).await?;
    let registry = context.extension::<DataSourceRegistry>()?;
    let lake_source = registry.get_lake_source(format)?;
    let probe_source_info = SourceInfo {
        paths: vec![location.to_string()],
        lakehouse_table,
        schema: None,
        constraints: Default::default(),
        partition_by: Vec::new(),
        bucket_by: None,
        sort_order: Vec::new(),
        options: vec![OptionLayer::TablePropertyList {
            items: properties.clone(),
        }],
        read_case_sensitive: config.case_sensitive,
        snapshot_pins: None,
    };
    let validated_version = lake_source
        .current_table_version(&context.state(), probe_source_info.clone())
        .await
        .ok()
        .flatten();
    let raise_msg = format!(
        "[DELTA_NEW_CHECK_CONSTRAINT_VIOLATION] CHECK constraint `{name}` (expression: {expression_source}) would be violated by existing data."
    );
    let validation_error_expr = build_raise_error_expr(&raise_msg);
    let catalog_command = command::CatalogCommand::AlterTable {
        table: table_parts.to_vec(),
        if_exists,
        options: AlterTableOptions::AddCheckConstraint {
            name,
            expression: expression_source,
            validated_version,
        },
    };
    let output_schema = Arc::new(Schema::empty());
    Ok(Arc::new(DeltaAddCheckConstraintBuilder {
        lake_source,
        source_info: probe_source_info,
        resolved_expr,
        validation_error_expr,
        command: catalog_command,
        output_schema,
    }))
}

fn build_and_validate_add_check_expr(
    op: &PlanningOperation,
    graph: &PlanGraph,
    command: &Command,
    name: &str,
    expression: ExpressionId,
    source: Option<&str>,
) -> PlanServiceResult<(String, Expr)> {
    let expression_source = source.map(ToString::to_string).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "ALTER TABLE ADD CONSTRAINT `{name}` requires SQL source text for the CHECK expression"
        ))
    })?;
    if is_expression_volatile(graph, expression) {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT] CHECK constraint `{name}` cannot use non-deterministic expressions"
        )));
    }
    let relation_schema = command
        .schema_bindings
        .first()
        .map(|b| &b.schema)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(
                "missing target schema for ALTER TABLE ADD CONSTRAINT".to_string(),
            )
        })?;
    let live_schema = Arc::new(relation_schema_to_arrow(
        graph.symbols(),
        graph.data_types(),
        relation_schema,
    )?);
    let resolved_expr = build_datafusion_expression_for_schema(
        graph,
        expression,
        &live_schema,
        Some(relation_schema),
        op.kernels.as_ref(),
        &op.registry,
    )?
    .ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "[DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT] Unable to build CHECK constraint `{name}`"
        ))
    })?;
    validate_resolved_delta_check_expression(
        name,
        &expression_source,
        &resolved_expr,
        &live_schema,
    )?;
    Ok((expression_source, resolved_expr))
}

struct DeltaAddCheckConstraintBuilder {
    lake_source: Arc<dyn LakeSource>,
    source_info: SourceInfo,
    resolved_expr: Expr,
    validation_error_expr: Expr,
    command: command::CatalogCommand,
    output_schema: Arc<Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for DeltaAddCheckConstraintBuilder {
    fn requires_driver_handle(&self) -> bool {
        false
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
        use datafusion::physical_plan::filter::FilterExec;
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

        let table_source = self
            .lake_source
            .create_source(state, self.source_info.clone())
            .await?;
        let scan = self
            .lake_source
            .create_physical_scan(state, table_source, None, &[], None)
            .await?;
        let df_schema = datafusion_common::DFSchema::try_from(scan.schema())?;
        let predicate = state.create_physical_expr(
            Expr::IsNotTrue(Box::new(self.resolved_expr.clone())),
            &df_schema,
        )?;
        let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, scan)?);
        let single_part: Arc<dyn ExecutionPlan> =
            if filtered.output_partitioning().partition_count() > 1 {
                Arc::new(CoalescePartitionsExec::new(filtered))
            } else {
                filtered
            };
        let limited: Arc<dyn ExecutionPlan> =
            Arc::new(GlobalLimitExec::new(single_part, 0, Some(1)));
        let err_expr =
            state.create_physical_expr(self.validation_error_expr.clone(), &df_schema)?;
        let validation_phys: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
            vec![ProjectionExpr::new(
                err_expr,
                "__delta_constraint_validation".to_string(),
            )],
            limited,
        )?);
        let validation_phys = sail_plan_backend::finalize::finalize_provider_execution_plan(
            validation_phys,
            state.config_options().as_ref(),
        )?;
        let cmd_phys: Arc<dyn ExecutionPlan> = Arc::new(CatalogCommandExec::new(
            self.command.clone(),
            Arc::clone(&self.output_schema),
        ));
        Ok(Arc::new(BarrierExec::new(vec![validation_phys], cmd_phys)))
    }
}

fn convert_alter_table_op(
    graph: &PlanGraph,
    operation: &AlterTableOperation,
    case_sensitive: bool,
) -> PlanServiceResult<AlterTableOptions> {
    match operation {
        AlterTableOperation::AlterSnapshotReference { operation } => {
            Ok(AlterTableOptions::AlterSnapshotReference {
                operation: convert_snapshot_reference_op(graph, *operation)?,
            })
        }
        AlterTableOperation::AlterIdentifierFields { names, drop } => {
            let mapped = names
                .iter()
                .map(|n| column_path_parts(graph, n))
                .collect::<PlanServiceResult<Vec<_>>>()?;
            Ok(AlterTableOptions::AlterIdentifierFields {
                names: mapped,
                drop: *drop,
            })
        }
        AlterTableOperation::AlterPartitionSpec { add, drop } => {
            let add_field = add
                .as_ref()
                .map(|(transform, name)| {
                    let field = convert_partition_transform(graph, transform)?;
                    Ok::<_, PlanServiceError>((field, optional_symbol_string(graph, *name)?))
                })
                .transpose()?;
            let drop_field = drop
                .as_ref()
                .map(|transform| convert_partition_transform(graph, transform))
                .transpose()?;
            Ok(AlterTableOptions::AlterPartitionSpec {
                add: add_field,
                drop: drop_field,
            })
        }
        AlterTableOperation::SetWriteOrder {
            order,
            distribution,
        } => {
            let mut sort_fields = Vec::with_capacity(order.len());
            for item in order {
                let field = convert_partition_transform(graph, &item.field)?;
                sort_fields.push(CatalogSortField {
                    field,
                    ascending: item.ascending,
                    nulls_first: item.nulls_first,
                });
            }
            Ok(AlterTableOptions::SetWriteOrder {
                order: sort_fields,
                distribution: optional_symbol_string(graph, *distribution)?,
                case_sensitive,
            })
        }
        AlterTableOperation::SetLocation { location } => Ok(AlterTableOptions::SetLocation {
            location: normalize_table_location_url(&symbol_string(graph, *location)?)?,
        }),
        AlterTableOperation::ReplaceColumns { columns } => {
            let mut mapped = Vec::with_capacity(columns.len());
            for col in columns {
                mapped.push(convert_graph_column_change(graph, col)?);
            }
            let schema = sail_common_datafusion::column_change::replacement_schema(&mapped)
                .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
            Ok(AlterTableOptions::ReplaceColumns {
                fields: schema.fields().clone(),
                case_sensitive,
            })
        }
        AlterTableOperation::AlterColumns { changes } => {
            let mut mapped = Vec::with_capacity(changes.len());
            for change in changes {
                mapped.push(convert_graph_column_change(graph, change)?);
            }
            Ok(AlterTableOptions::AlterColumns {
                changes: mapped,
                case_sensitive,
            })
        }
        AlterTableOperation::SetTableProperties { properties } => {
            Ok(AlterTableOptions::SetTableProperties {
                properties: command_options(graph, properties)?,
            })
        }
        AlterTableOperation::UnsetTableProperties { keys, if_exists } => {
            Ok(AlterTableOptions::UnsetTableProperties {
                keys: symbol_strings(graph, keys)?,
                if_exists: *if_exists,
            })
        }
        AlterTableOperation::AlterColumnType {
            name,
            data_type,
            metadata,
        } => {
            let arrow_dt = data_type_to_arrow(graph.symbols(), graph.data_types(), *data_type)?;
            let arrow_meta = metadata_to_arrow(graph.symbols(), metadata)?;
            let metadata_pairs: Vec<(String, String)> = arrow_meta.into_iter().collect();
            Ok(AlterTableOptions::AlterColumnType {
                name: column_path_parts(graph, name)?,
                data_type: arrow_dt,
                metadata: metadata_pairs,
                case_sensitive,
            })
        }
        AlterTableOperation::AlterColumnDefault { name, default_sql } => {
            Ok(AlterTableOptions::AlterColumnDefault {
                name: column_path_parts(graph, name)?,
                default: optional_symbol_string(graph, *default_sql)?,
            })
        }
        AlterTableOperation::SyncIdentity { name } => Ok(AlterTableOptions::SyncIdentity {
            name: column_path_parts(graph, name)?,
            case_sensitive,
        }),
        AlterTableOperation::DropCheckConstraint { name, if_exists } => {
            Ok(AlterTableOptions::DropCheckConstraint {
                name: symbol_string(graph, *name)?,
                if_exists: *if_exists,
            })
        }
        AlterTableOperation::AddCheckConstraint { name, source, .. } => {
            Ok(AlterTableOptions::AddCheckConstraint {
                name: symbol_string(graph, *name)?,
                expression: optional_symbol_string(graph, *source)?.unwrap_or_default(),
                validated_version: None,
            })
        }
        AlterTableOperation::ClusterBy { columns } => Ok(AlterTableOptions::ClusterBy {
            columns: columns
                .iter()
                .map(|c| column_path_parts(graph, c))
                .collect::<PlanServiceResult<Vec<_>>>()?,
            case_sensitive,
        }),
        AlterTableOperation::RenameTable { .. } => Err(PlanServiceError::InvalidInput(
            "RenameTable handled separately".to_string(),
        )),
        AlterTableOperation::Unknown => Err(PlanServiceError::Unsupported(
            "unknown ALTER TABLE operation".to_string(),
        )),
    }
}

fn convert_snapshot_reference_op(
    graph: &PlanGraph,
    op: GraphSnapshotReferenceOp,
) -> PlanServiceResult<SnapshotReferenceOperation> {
    let conv_type = |t: GraphSnapshotReferenceType| match t {
        GraphSnapshotReferenceType::Branch => SnapshotReferenceType::Branch,
        GraphSnapshotReferenceType::Tag => SnapshotReferenceType::Tag,
    };
    match op {
        GraphSnapshotReferenceOp::Create {
            name,
            reference_type,
            mode,
            snapshot_id,
            max_ref_age_ms,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
        } => Ok(SnapshotReferenceOperation::Create {
            name: symbol_string(graph, name)?,
            kind: conv_type(reference_type),
            mode: match mode {
                GraphSnapshotReferenceCreateMode::Create => SnapshotReferenceCreateMode::Create,
                GraphSnapshotReferenceCreateMode::CreateIfNotExists => {
                    SnapshotReferenceCreateMode::CreateIfNotExists
                }
                GraphSnapshotReferenceCreateMode::CreateOrReplace => {
                    SnapshotReferenceCreateMode::CreateOrReplace
                }
                GraphSnapshotReferenceCreateMode::Replace => SnapshotReferenceCreateMode::Replace,
            },
            snapshot_id,
            max_ref_age_ms,
            min_snapshots_to_keep,
            max_snapshot_age_ms,
        }),
        GraphSnapshotReferenceOp::Drop {
            name,
            reference_type,
            if_exists,
        } => Ok(SnapshotReferenceOperation::Drop {
            name: symbol_string(graph, name)?,
            kind: conv_type(reference_type),
            if_exists,
        }),
    }
}

fn convert_column_position(
    graph: &PlanGraph,
    pos: GraphColumnPosition,
) -> PlanServiceResult<ColumnPosition> {
    match pos {
        GraphColumnPosition::First => Ok(ColumnPosition::First),
        GraphColumnPosition::After(sym) => Ok(ColumnPosition::After(symbol_string(graph, sym)?)),
    }
}

fn convert_graph_column_change(
    graph: &PlanGraph,
    change: &GraphColumnChange,
) -> PlanServiceResult<ColumnChange<arrow_schema::DataType>> {
    match change {
        GraphColumnChange::Add {
            path,
            data_type,
            metadata,
            nullable,
            comment,
            default_sql,
            position,
        } => {
            let arrow_dt = data_type_to_arrow(graph.symbols(), graph.data_types(), *data_type)?;
            let arrow_meta = metadata_to_arrow(graph.symbols(), metadata)?;
            let btree_meta: BTreeMap<String, String> = arrow_meta.into_iter().collect();
            Ok(ColumnChange::Add {
                path: column_path_parts(graph, path)?,
                data_type: arrow_dt,
                metadata: btree_meta,
                nullable: *nullable,
                comment: optional_symbol_string(graph, *comment)?,
                default: optional_symbol_string(graph, *default_sql)?,
                position: position
                    .map(|p| convert_column_position(graph, p))
                    .transpose()?,
            })
        }
        GraphColumnChange::Drop { path, if_exists } => Ok(ColumnChange::Drop {
            path: column_path_parts(graph, path)?,
            if_exists: *if_exists,
        }),
        GraphColumnChange::Rename { path, new_name } => Ok(ColumnChange::Rename {
            path: column_path_parts(graph, path)?,
            name: symbol_string(graph, *new_name)?,
        }),
        GraphColumnChange::UpdateComment { path, comment } => Ok(ColumnChange::Comment {
            path: column_path_parts(graph, path)?,
            comment: optional_symbol_string(graph, *comment)?,
        }),
        GraphColumnChange::UpdateNullability { path, nullable } => Ok(ColumnChange::Nullability {
            path: column_path_parts(graph, path)?,
            nullable: *nullable,
        }),
        GraphColumnChange::UpdatePosition { path, position } => Ok(ColumnChange::Position {
            path: column_path_parts(graph, path)?,
            position: convert_column_position(graph, *position)?,
        }),
        GraphColumnChange::UpdateType { .. } | GraphColumnChange::UpdateDefault { .. } => {
            Err(PlanServiceError::Unsupported(
                "column type or default change inside ALTER COLUMNS".to_string(),
            ))
        }
    }
}

async fn collect_delta_replace_generated_column_frags(
    op: &mut PlanningOperation,
    table_parts: &[String],
    requested: &arrow_schema::Fields,
) -> PlanServiceResult<(
    Option<Arc<Schema>>,
    Vec<(String, sail_plan_core::graph::ExpressionFragment)>,
)> {
    let Ok(manager) = op.context.extension::<CatalogManager>() else {
        return Ok((None, Vec::new()));
    };
    let status = match manager.get_table(table_parts).await {
        Ok(status) => status,
        Err(CatalogError::NotFound(_, _) | CatalogError::InvalidNamespace(_)) => {
            return Ok((None, Vec::new()));
        }
        Err(err) => return Err(err.into()),
    };
    let TableKind::Table {
        format,
        columns,
        location,
        properties,
        ..
    } = &status.kind
    else {
        return Ok((None, Vec::new()));
    };
    if !format.eq_ignore_ascii_case("delta") {
        return Ok((None, Vec::new()));
    }
    let live_cols = if let Some(loc) = location.as_deref() {
        let lakehouse_table =
            resolve_write_lakehouse_table(&op.context, manager.as_ref(), table_parts)
                .await
                .ok()
                .flatten();
        let state = op.context.state();
        if let Some((refreshed, _, _)) =
            crate::services::command::write::target::infer_lake_path_metadata_with_ctx(
                &op.context,
                &state,
                &op.config,
                "delta",
                loc,
                lakehouse_table,
                properties,
            )
            .await
            && !refreshed.is_empty()
        {
            refreshed
        } else {
            columns.clone()
        }
    } else {
        columns.clone()
    };
    let generated: Vec<(&arrow_schema::FieldRef, String)> = requested
        .iter()
        .filter_map(|field| {
            live_cols
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(field.name()))
                .and_then(|c| c.generated_always_as.as_ref())
                .map(|expr| (field, expr.clone()))
        })
        .collect();
    if generated.is_empty() {
        return Ok((None, Vec::new()));
    }
    let input_fields: Vec<arrow_schema::FieldRef> = requested
        .iter()
        .filter(|field| !generated.iter().any(|(g, _)| g.name() == field.name()))
        .cloned()
        .collect();
    let input_schema = Arc::new(Schema::new(input_fields));
    let frontend = op.require_sql_frontend_arc()?;
    let mut frags = Vec::with_capacity(generated.len());
    for (field, expr_sql) in generated {
        let frag =
            frontend.translate_sql_expr(&expr_sql, op.plan_context(), &mut op.catalog_state)?;
        frags.push((field.name().clone(), frag));
    }
    Ok((Some(input_schema), frags))
}
