// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::DataType;
use async_trait::async_trait;
use datafusion::execution::SessionState;
use datafusion::physical_plan::ExecutionPlan;
use sail_catalog::command::CatalogCommand as HostCatalogCommand;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSource, PhysicalDeleteRequest, PhysicalTruncateRequest,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::error::PlanBackendResult;
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{CommandEffects, ExpressionId, PlanGraph, Truncate};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::write::delete::PhysicalDeleteBuilder;
use crate::services::command::write::partition::{
    decode_partition_items, extract_literal_string, resolve_file_truncate_partition,
    resolve_truncate_partition_scalar,
};
use crate::services::command::write::target::resolve_row_level_target;
use crate::services::command::{make_schema_desc, name_parts, noop_prepare_response};

pub(crate) async fn resolve(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    cmd: &Truncate,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let context = &op.context;
    let config = &op.config;
    let table_parts = name_parts(graph, &cmd.table)?;
    let registry = context.extension::<DataSourceRegistry>()?;
    let manager = context.extension::<CatalogManager>()?;
    if let Some(view) = manager
        .find_ddl_temporary_view(&table_parts, config.case_sensitive)
        .await?
    {
        return Err(PlanServiceError::Unsupported(format!(
            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
            view.name
        )));
    }
    let is_lake = match manager.get_table_or_view(&table_parts).await {
        Ok(status) => match &status.kind {
            TableKind::Table { format, .. } => registry
                .get_lake_source(&format.to_ascii_lowercase())
                .is_ok(),
            _ => {
                return Err(PlanServiceError::Unsupported(format!(
                    "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                    status.name
                )));
            }
        },
        Err(
            sail_catalog::error::CatalogError::NotFound(_, _)
            | sail_catalog::error::CatalogError::NotSupported(_)
            | sail_catalog::error::CatalogError::InvalidNamespace(_),
        ) => matches!(
            table_parts.as_slice(),
            [fmt, _] if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
        ),
        Err(err) => return Err(err.into()),
    };
    let schema = if is_lake {
        Arc::new(arrow_schema::Schema::empty())
    } else {
        HostCatalogCommand::TruncateTable {
            table: table_parts,
            partition: Vec::new(),
            case_sensitive: config.case_sensitive,
        }
        .schema(context)?
    };
    let mut desc = make_schema_desc(&schema, None, CommandEffects::data_only(), !is_lake)?;
    desc.executable_inputs = Some(Vec::new());
    Ok(desc)
}

async fn build_truncate_builder(
    op: &PlanningOperation,
    graph: &PlanGraph,
    cmd: &Truncate,
) -> PlanServiceResult<Arc<dyn PinnedPlanBuilder>> {
    let context = &op.context;
    let config = &op.config;
    let table_parts = name_parts(graph, &cmd.table)?;
    let part_items = decode_partition_items(graph, &cmd.partition)?;
    let registry = context.extension::<DataSourceRegistry>()?;
    let manager = context.extension::<CatalogManager>()?;
    let path_is_lake = matches!(
        table_parts.as_slice(),
        [fmt, _] if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
    );
    let (_, _, builder) = match manager.get_table_or_view(&table_parts).await {
        Ok(status) => match &status.kind {
            TableKind::Table {
                format,
                columns,
                partition_by,
                properties,
                is_external,
                ..
            } => {
                if registry
                    .get_lake_source(&format.to_ascii_lowercase())
                    .is_ok()
                {
                    resolve_truncate_lake_table(op, graph, &table_parts, &part_items).await?
                } else {
                    let partition_specs = if part_items.is_empty() {
                        Vec::new()
                    } else {
                        if *is_external {
                            return Err(PlanServiceError::Unsupported(format!(
                                "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: `{}`.",
                                status.name
                            )));
                        }
                        resolve_file_truncate_partition(
                            op,
                            graph,
                            &status.name,
                            columns,
                            partition_by,
                            properties,
                            &part_items,
                        )?
                    };
                    catalog_builder(
                        context,
                        HostCatalogCommand::TruncateTable {
                            table: table_parts,
                            partition: partition_specs,
                            case_sensitive: config.case_sensitive,
                        },
                        CommandEffects::data_only(),
                    )?
                }
            }
            _ => {
                return Err(PlanServiceError::Unsupported(format!(
                    "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                    status.name
                )));
            }
        },
        Err(
            sail_catalog::error::CatalogError::NotFound(_, _)
            | sail_catalog::error::CatalogError::NotSupported(_)
            | sail_catalog::error::CatalogError::InvalidNamespace(_),
        ) if path_is_lake => {
            resolve_truncate_lake_table(op, graph, &table_parts, &part_items).await?
        }
        Err(sail_catalog::error::CatalogError::NotFound(_, _)) => {
            let partition_specs = part_items
                .iter()
                .map(|(col, expr_opt)| {
                    let val = expr_opt.and_then(|eid| extract_literal_string(graph, eid));
                    (col.clone(), val)
                })
                .collect();
            catalog_builder(
                context,
                HostCatalogCommand::TruncateTable {
                    table: table_parts,
                    partition: partition_specs,
                    case_sensitive: config.case_sensitive,
                },
                CommandEffects::data_only(),
            )?
        }
        Err(err) => return Err(err.into()),
    };
    Ok(builder)
}

pub(crate) async fn analyze(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    cmd: &Truncate,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let _ = build_truncate_builder(op, graph, cmd).await?;
    Ok(ExternalCommandAnalysis::done())
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &Truncate,
) -> PlanServiceResult<CommandPrepareResponse> {
    let builder = build_truncate_builder(op, graph, cmd).await?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

pub(crate) async fn resolve_truncate_lake_table(
    op: &PlanningOperation,
    graph: &PlanGraph,
    table: &[String],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    CommandEffects,
    Arc<dyn PinnedPlanBuilder>,
)> {
    let context = &op.context;
    let config = &op.config;
    let resolved = resolve_row_level_target(context, config, table).await?;
    let output_schema = Arc::new(arrow_schema::Schema::empty());
    if partition.is_empty() {
        let request = PhysicalTruncateRequest {
            source_info: resolved.source_info,
            target: resolved.target,
        };
        let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalTruncateBuilder {
            lake_source: resolved.lake_source,
            request,
        });
        return Ok((output_schema, CommandEffects::data_only(), builder));
    }
    let table_name = resolved.target.table_name.join(".");
    let partition_by = if resolved.lake_source.write_capabilities().partition_writes {
        sail_common_datafusion::catalog::identity_partition_fields(&resolved.target.partition_by)
    } else {
        let metadata = resolved
            .lake_source
            .infer_metadata(
                &context.state(),
                SourceInfo {
                    paths: vec![resolved.target.location.clone()],
                    lakehouse_table: resolved.target.lakehouse_table.clone(),
                    schema: None,
                    constraints: Default::default(),
                    partition_by: vec![],
                    bucket_by: None,
                    sort_order: vec![],
                    options: resolved.target.options.clone(),
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                },
            )
            .await?;
        metadata.partition_by.unwrap_or_default()
    };
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{table_name}` with a partition spec."
        )));
    }
    let matches_col = |left: &str, right: &str| {
        left == right
            || (!config.case_sensitive
                && sail_common::utils::string::spark_case_insensitive_name_eq(left, right))
    };
    let mut seen = std::collections::HashSet::new();
    let mut predicates: Vec<datafusion_expr::Expr> = Vec::with_capacity(partition.len());
    for (req_name, value_opt) in partition {
        let mut matched_fields = partition_by
            .iter()
            .filter(|f| matches_col(&f.column, req_name));
        let Some(part_field) = matched_fields.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "`{req_name}` is not a valid partition column in table `{table_name}`."
            )));
        };
        if matched_fields.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{req_name}`"
            )));
        }
        if !seen.insert(part_field.column.as_str()) {
            return Err(PlanServiceError::InvalidInput(format!(
                "duplicate partition column `{}` in TRUNCATE TABLE PARTITION",
                part_field.column
            )));
        }
        if !matches!(
            part_field.transform.unwrap_or_default(),
            sail_common_datafusion::catalog::PartitionTransform::Identity
        ) {
            return Err(PlanServiceError::Unsupported(format!(
                "TRUNCATE TABLE PARTITION is only supported on identity partition columns, but `{}` uses transform {:?}",
                part_field.column, part_field.transform
            )));
        }
        let Some(value_expr) = value_opt else {
            return Err(PlanServiceError::InvalidInput(format!(
                "TRUNCATE TABLE PARTITION requires a value for partition column `{}`",
                part_field.column
            )));
        };
        let (col_expr, leaf_field) = resolve_lakehouse_truncate_partition_column(
            resolved.schema.as_ref(),
            &part_field.column,
            config.case_sensitive,
        )?;
        let scalar =
            resolve_truncate_partition_scalar(op, graph, *value_expr, leaf_field.as_ref(), false)?;
        let pred = if scalar.is_null() {
            col_expr.is_null()
        } else {
            col_expr.eq(datafusion_expr::lit(scalar))
        };
        predicates.push(pred);
    }
    let combined = predicates
        .into_iter()
        .reduce(datafusion_expr::Expr::and)
        .ok_or_else(|| {
            PlanServiceError::InvalidInput(
                "TRUNCATE TABLE PARTITION requires at least one partition column".to_string(),
            )
        })?;
    let request = PhysicalDeleteRequest {
        source_info: resolved.source_info,
        target: resolved.target,
        table_alias: None,
        condition: Some(ExprWithSource::new(combined, None)),
        case_sensitive: config.case_sensitive,
    };
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(PhysicalDeleteBuilder {
        lake_source: resolved.lake_source,
        request,
        empty_output: true,
    });
    Ok((output_schema, CommandEffects::data_only(), builder))
}

fn resolve_lakehouse_truncate_partition_column(
    schema: &arrow_schema::Schema,
    column_name: &str,
    case_sensitive: bool,
) -> PlanServiceResult<(datafusion_expr::Expr, Arc<arrow_schema::Field>)> {
    let matches_col = |left: &str, right: &str| {
        left == right
            || (!case_sensitive
                && sail_common::utils::string::spark_case_insensitive_name_eq(left, right))
    };
    let mut top_matches = schema
        .fields()
        .iter()
        .filter(|f| matches_col(f.name(), column_name));
    if let Some(field) = top_matches.next() {
        if top_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{column_name}`"
            )));
        }
        return Ok((
            datafusion_expr::col(datafusion_common::Column::new_unqualified(field.name())),
            Arc::clone(field),
        ));
    }
    let mut segments = column_name.split('.');
    let Some(root_name) = segments.next() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    };
    let rest: Vec<&str> = segments.collect();
    if rest.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    }
    let mut root_matches = schema
        .fields()
        .iter()
        .filter(|f| matches_col(f.name(), root_name));
    let Some(root_field) = root_matches.next() else {
        return Err(PlanServiceError::InvalidInput(format!(
            "partition column `{column_name}` missing from table schema"
        )));
    };
    if root_matches.next().is_some() {
        return Err(PlanServiceError::InvalidInput(format!(
            "ambiguous partition column `{column_name}`"
        )));
    }
    let mut expr = datafusion_expr::col(datafusion_common::Column::new_unqualified(
        root_field.name(),
    ));
    let mut current_field = Arc::clone(root_field);
    for segment in rest {
        let DataType::Struct(children) = current_field.data_type() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        let mut child_matches = children.iter().filter(|c| matches_col(c.name(), segment));
        let Some(child) = child_matches.next() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "partition column `{column_name}` missing from table schema"
            )));
        };
        if child_matches.next().is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "ambiguous partition column `{column_name}`"
            )));
        }
        expr = datafusion::functions::core::get_field()
            .call(vec![expr, datafusion_expr::lit(child.name().clone())]);
        current_field = Arc::clone(child);
    }
    Ok((expr, current_field))
}

struct PhysicalTruncateBuilder {
    lake_source: Arc<dyn LakeSource>,
    request: PhysicalTruncateRequest,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalTruncateBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let plan = self
            .lake_source
            .plan_physical_truncate(state, self.request.clone())
            .await?;
        let plan =
            crate::execute::optimize_required_physical_plan(plan, state.config_options().as_ref())?;
        Ok(wrap_empty_barrier(plan))
    }
}

pub(crate) fn wrap_empty_barrier(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let empty: Arc<dyn ExecutionPlan> = Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
        Arc::new(arrow_schema::Schema::empty()),
    ));
    Arc::new(sail_physical_plan::barrier::BarrierExec::new(
        vec![plan],
        empty,
    ))
}
