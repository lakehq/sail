// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use sail_catalog::command;
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CreateTableOptions;
use sail_common::table::CreateTableMode;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, DeltaConstraintViolation};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{LakeWriteRequirementsRequest, WriteOutputKind};
use sail_plan_analyzer::analysis::{
    CommandResolutionAction, CreateTableTargetDisposition, CreateTableTargetFacts,
    ExternalDynamicExpression, ExternalSchemaDescription, classify_create_table_target,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandEffects, CommandResultContract, CreateTable, DynamicExpressionRole, ExpressionFragment,
    ExpressionScope, ExpressionUseContext, PlanGraph, SiteId, TableContents,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::table::create::like::resolve_like;
use crate::services::command::catalog::table::create::{
    PlannedTableDefinition, convert_table_definition, plan_service_err_to_retry_validation_error,
    resolve_create_or_replace_location,
};
use crate::services::command::write::constraint::{
    collect_table_dynamic_expressions_with_options, validate_check_expression,
};
use crate::services::command::write::delta_overwrite::has_delta_txn_retry_options;
use crate::services::command::write::insert::normalize::has_replace_matching_options;
use crate::services::command::write::insert::sink::normalize_cluster_by_paths;
use crate::services::command::write::insert::{
    filter_create_table_properties, validate_write_options_before_create,
};
use crate::services::command::write::target::infer_lake_path_metadata;
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, lake_source_for_format, lake_write_capabilities,
};
use crate::services::command::{build_schema_description_with_contract, name_parts};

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
            resolve_like(op, graph, site, scope_id, table_parts, planned_def, like).await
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
                    let schema = Arc::new(Schema::empty());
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
            let mut format_caps = lake_write_capabilities(&op.context, &format);
            if planned_def.file_format.is_none()
                && !format_caps.replace_on
                && !format_caps.replace_using
                && has_replace_matching_options(&planned_def.options)
                && let Ok(manager) = op.context.extension::<CatalogManager>()
                && let Ok(status) = manager.get_table(&table_parts).await
                && let TableKind::Table {
                    format: existing_fmt,
                    ..
                } = status.kind
            {
                format_caps =
                    lake_write_capabilities(&op.context, &existing_fmt.to_ascii_lowercase());
            }
            let from_v1_save = op.catalog_state.is_save_as_table_v1(SiteId(site));
            if (format_caps.replace_on || format_caps.replace_using)
                && has_replace_matching_options(&planned_def.options)
            {
                if from_v1_save {
                    if matches!(planned_def.mode, CreateTableMode::Create)
                        && let Ok(manager) = op.context.extension::<CatalogManager>()
                        && manager.get_table(&table_parts).await.is_ok()
                    {
                        return Err(PlanServiceError::Catalog(CatalogError::AlreadyExists(
                            CatalogObject::Table,
                            table_parts.join("."),
                        )));
                    }
                    validate_v1_create_replace_matching_options(&planned_def.options)?;
                }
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
                planned_def.mode.is_replace() && !from_v1_save,
            )?;
            let schema = if cmd.empty_result {
                Arc::new(Schema::empty())
            } else {
                op.context
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .and_then(|reg| reg.get_lake_source(&format).ok())
                    .map(|src| src.write_output_schema(WriteOutputKind::CreateTableAsSelect))
                    .unwrap_or_else(|| Arc::new(Schema::empty()))
            };
            let result = if schema.fields().is_empty() {
                CommandResultContract::empty()
            } else {
                CommandResultContract::affected_rows()
            };
            if from_v1_save
                && format == "delta"
                && planned_def.mode.is_replace()
                && let Ok(manager) = op.context.extension::<CatalogManager>()
            {
                let explicit_loc = planned_def.location.clone().or_else(|| {
                    planned_def
                        .options
                        .iter()
                        .rev()
                        .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                        .map(|(_, v)| v.clone())
                });
                let probe_loc = if let Some(loc) = explicit_loc {
                    Some(loc)
                } else {
                    resolve_create_or_replace_location(
                        &op.context,
                        manager.as_ref(),
                        &op.config,
                        &table_parts,
                        None,
                        true,
                    )
                    .await
                    .ok()
                };
                if let Some(loc) = probe_loc {
                    let state = op.context.state();
                    if let Some((inferred_cols, inferred_parts, inferred_props)) =
                        infer_lake_path_metadata(&op.context, &state, &op.config, &format, &loc)
                            .await
                        && !inferred_cols.is_empty()
                    {
                        let target_schema = Arc::new(Schema::new(
                            inferred_cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                        ));
                        let mut desc = build_schema_description_with_contract(
                            &schema,
                            Some(result),
                            Some(target_schema.as_ref()),
                            CommandEffects::catalog_and_data(),
                            true,
                        )?;
                        let overwrite_schema = check_options
                            .iter()
                            .rev()
                            .find(|(k, _)| {
                                k.eq_ignore_ascii_case("overwriteSchema")
                                    || k.eq_ignore_ascii_case("overwrite_schema")
                            })
                            .is_some_and(|(_, v)| v.eq_ignore_ascii_case("true"));
                        let merge_schema = check_options
                            .iter()
                            .rev()
                            .find(|(k, _)| {
                                k.eq_ignore_ascii_case("mergeSchema")
                                    || k.eq_ignore_ascii_case("merge_schema")
                            })
                            .is_some_and(|(_, v)| v.eq_ignore_ascii_case("true"));
                        let is_txn_retry = has_delta_txn_retry_options(&check_options);
                        let mut deferred_check_constraints = Vec::new();
                        let mut retry_validation_error = None;
                        if let Some(lake_source) = lake_source_for_format(&op.context, &format) {
                            if overwrite_schema {
                                let req = lake_source
                                    .write_requirements(
                                        &op.context.state(),
                                        LakeWriteRequirementsRequest {
                                            table_properties: inferred_props.clone(),
                                            write_options: check_options.clone(),
                                            schema: Arc::new(Schema::empty()),
                                            kind: WriteOutputKind::Insert,
                                            is_replace: false,
                                        },
                                    )
                                    .await?;
                                deferred_check_constraints = req
                                    .check_constraints
                                    .into_iter()
                                    .filter(|c| {
                                        matches!(c.violation, DeltaConstraintViolation::Check)
                                    })
                                    .collect();
                            } else {
                                match collect_table_dynamic_expressions_with_options(
                                    op,
                                    lake_source.as_ref(),
                                    &target_schema,
                                    &inferred_props,
                                    &check_options,
                                    0,
                                    &mut desc.symbols,
                                )
                                .await
                                {
                                    Ok((dyn_exprs, _)) => {
                                        desc.dynamic_expressions.extend(dyn_exprs)
                                    }
                                    Err(err) if is_txn_retry => {
                                        retry_validation_error =
                                            Some(plan_service_err_to_retry_validation_error(err));
                                    }
                                    Err(err) => return Err(err),
                                }
                            }
                        }
                        op.catalog_state.pin_pre_analyzed_write(
                            SiteId(site),
                            Arc::new(PreAnalyzedWriteMetadata {
                                partition_columns: inferred_parts
                                    .into_iter()
                                    .map(|p| p.column)
                                    .collect(),
                                deferred_check_constraints,
                                overwrite_schema,
                                merge_schema,
                                target_format: format.clone(),
                                target_columns: inferred_cols,
                                target_properties: inferred_props,
                                delta_retry_validation_error: retry_validation_error,
                                ..PreAnalyzedWriteMetadata::default()
                            }),
                        );
                        return Ok(desc);
                    }
                }
            }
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
            if col.data_type != DataType::Int64 {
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
    let mut pending_check_schema: Option<Arc<Schema>> = None;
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
                            schema: Arc::new(Schema::new(
                                columns
                                    .iter()
                                    .map(|c| {
                                        Field::new(c.name.clone(), c.data_type.clone(), c.nullable)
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
            let check_schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|c| Field::new(c.name.clone(), c.data_type.clone(), c.nullable))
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
                    validate_check_expression(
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
        if planned_def.mode == CreateTableMode::CreateOrReplace {
            if columns.is_empty() {
                return Err(PlanServiceError::InvalidInput(
                    "schema is not provided".to_string(),
                ));
            }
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
                    is_external: true,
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
        } else {
            let schema = Arc::new(Schema::empty());
            build_schema_description_with_contract(
                &schema,
                Some(CommandResultContract::empty()),
                pending_check_schema.as_deref(),
                CommandEffects::catalog_and_data(),
                false,
            )?
        }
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

fn validate_v1_create_replace_matching_options(
    options: &[(String, String)],
) -> PlanServiceResult<()> {
    let find = |a: &str, b: &str| {
        options
            .iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case(a) || k.eq_ignore_ascii_case(b))
            .map(|(_, v)| v.as_str())
    };
    let replace_using = find("replaceUsing", "replace_using");
    let replace_on = find("replaceOn", "replace_on");
    if replace_using.is_none() && replace_on.is_none() {
        return Ok(());
    }
    if find("replaceWhere", "replace_where").is_some() {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceWhere and replaceUsing or replaceOn"
                .to_string(),
        ));
    }
    if find("partitionOverwriteMode", "partition_overwrite_mode").is_some() {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn with partitionOverwriteMode"
                .to_string(),
        ));
    }
    if (replace_using.is_some() && replace_on.is_some())
        || find("overwriteSchema", "overwrite_schema")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing, replaceOn or overwriteSchema"
                .to_string(),
        ));
    }
    if find("dataChange", "data_change").is_some_and(|v| v.eq_ignore_ascii_case("false")) {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing or replaceOn with dataChange=false"
                .to_string(),
        ));
    }
    if let Some(raw) = replace_using
        && raw.trim().is_empty()
    {
        return Err(PlanServiceError::InvalidInput(
            "[DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES] replaceUsing requires non-empty column names"
                .to_string(),
        ));
    }
    Ok(())
}
