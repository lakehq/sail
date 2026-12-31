// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::execution::{SessionState, TaskContext};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::prelude::SessionContext;
use datafusion_common::{
    DataFusionError, Result as DataFusionResult, plan_datafusion_err, plan_err,
};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget, LakehouseCapability,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CreateTableColumnOptions, CreateTableOptions};
use sail_common::table::{CreateTableMode, SaveMode};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::datasource::{DataSourceRegistry, SinkMode, TableDefinitionReplace};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::LakeSourceCreateTableColumn;

use crate::config::ServicePlanConfig;
use crate::services::command::write::constraint::{
    DeltaConstraintEnforcementContext, enforce_delta_write_constraints,
};
use crate::services::command::write::delta_overwrite::{
    align_delta_overwrite_structs, validate_delta_v1_full_overwrite,
};
use crate::services::command::write::input::{
    InputAlignmentContext, align_delta_save_as_table_input, align_input_to_table_columns,
};
use crate::services::command::write::insert::find_option_ci;
use crate::services::command::write::insert::normalize::resolve_dataframe_sink_mode;
use crate::services::command::write::insert::sink::{
    PlannedInsertMode, PreparedTableDataWrite, StreamingWriterRequest, build_catalog_file_commit,
    build_streaming_writer, parse_cluster_by_identifiers, validate_write_options_before_create,
};
use crate::services::command::write::insert::table::format_path::{
    FormatPathWriteRequest, execute_format_path_table_write,
};
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::replace::{
    ReplaceMatchingContext, capture_replace_using_source_keys_aligned,
    prepare_replace_matching_input,
};
use crate::services::command::write::target::{
    infer_lake_path_metadata_pinned, infer_lake_path_metadata_with_ctx,
    merge_refreshed_target_columns, resolve_write_lakehouse_table,
};
use crate::services::command::write::{
    PreAnalyzedWriteMetadata, is_lakehouse_format, lake_write_capabilities,
};

pub(crate) async fn execute_existing_table_save(
    context: &SessionContext,
    config: &ServicePlanConfig,
    task_ctx: &Arc<TaskContext>,
    state: &SessionState,
    input: Arc<dyn ExecutionPlan>,
    plan: PreparedTableDataWrite,
    save_mode: Option<SaveMode>,
    pre_analyzed: &PreAnalyzedWriteMetadata,
) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
    let table_parts = plan.table;
    if let [format_part, path_part] = table_parts.as_slice() {
        let format = format_part.to_ascii_lowercase();
        if let Ok(registry) = context.extension::<DataSourceRegistry>()
            && registry.get_data_source(&format).is_ok()
        {
            return execute_format_path_table_write(
                context,
                config,
                state,
                FormatPathWriteRequest {
                    input,
                    format,
                    path_part: path_part.clone(),
                    base_sink_mode: plan.base_sink_mode,
                    partition_by: plan.partition_by,
                    options: plan.options,
                    is_insert: false,
                },
                pre_analyzed,
            )
            .await;
        }
    }

    let manager = task_ctx.extension::<CatalogManager>()?;
    let existing_table = match manager.get_table(&table_parts).await {
        Ok(status) => Some(status),
        Err(CatalogError::NotFound(_, _)) => None,
        Err(err) => return Err(DataFusionError::External(Box::new(err))),
    };
    if matches!(save_mode, Some(SaveMode::IgnoreIfExists)) && existing_table.is_some() {
        return Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))));
    }
    let Some(status) = existing_table.as_ref() else {
        return plan_err!("target table {} does not exist", table_parts.join("."));
    };
    let TableKind::Table {
        columns: existing_cols,
        comment: existing_comment,
        location: Some(existing_loc),
        format: existing_fmt,
        partition_by: existing_parts,
        sort_by: existing_sort_by,
        bucket_by: existing_bucket_by,
        properties: existing_props,
        is_external: existing_is_external,
        ..
    } = &status.kind
    else {
        return plan_err!("target table does not have a writable location");
    };

    let existing_format_lowercase = existing_fmt.to_ascii_lowercase();
    let existing_caps = lake_write_capabilities(context, &existing_format_lowercase);
    let lakehouse_table = resolve_write_lakehouse_table(context, manager.as_ref(), &table_parts)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    if matches!(save_mode, Some(SaveMode::Overwrite)) && existing_caps.in_place_table_replace {
        validate_write_options_before_create(
            context,
            state,
            config,
            &existing_format_lowercase,
            existing_props,
            &plan.options,
            false,
        )?;
        let (has_committed_storage_metadata, live_cols, live_parts, live_props) =
            if let Some((refreshed_cols, refreshed_parts, refreshed_props)) =
                infer_lake_path_metadata_with_ctx(
                    context,
                    state,
                    config,
                    &existing_format_lowercase,
                    existing_loc,
                    lakehouse_table.clone(),
                    existing_props,
                )
                .await
            {
                let mut merged_props = existing_props.clone();
                merged_props.extend(refreshed_props);
                (
                    !refreshed_cols.is_empty(),
                    if refreshed_cols.is_empty() {
                        existing_cols.clone()
                    } else {
                        refreshed_cols
                    },
                    if refreshed_parts.is_empty() {
                        existing_parts.clone()
                    } else {
                        refreshed_parts
                    },
                    merged_props,
                )
            } else {
                (
                    false,
                    existing_cols.clone(),
                    existing_parts.clone(),
                    existing_props.clone(),
                )
            };
        let overwrite_schema = pre_analyzed.overwrite_schema;
        let merge_schema = pre_analyzed.merge_schema;
        let has_selective_overwrite = pre_analyzed.has_selective_overwrite
            || pre_analyzed.replace_where.is_some()
            || pre_analyzed.replace_on.is_some()
            || pre_analyzed.replace_using.is_some();
        let has_ratified_commits = existing_format_lowercase == "delta"
            && manager
                .resolve_fully_qualified_object_name(&table_parts)
                .ok()
                .and_then(|fqn| {
                    manager
                        .has_lakehouse_capability(&fqn, LakehouseCapability::DeltaRatifiedCommits)
                        .ok()
                })
                .unwrap_or(false);
        if existing_format_lowercase == "delta" && overwrite_schema && !has_selective_overwrite {
            let is_dynamic_overwrite = find_option_ci(
                &plan.options,
                &["partitionOverwriteMode", "partition_overwrite_mode"],
            )
            .map(|v| v.eq_ignore_ascii_case("dynamic"))
            .unwrap_or(config.dynamic_partition_overwrite);
            if is_dynamic_overwrite && (!plan.partition_by.is_empty() || !live_parts.is_empty()) {
                return plan_err!(
                    "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite mode"
                );
            }
        }
        let skip_existing_align = (overwrite_schema && !has_selective_overwrite)
            || (existing_format_lowercase == "delta"
                && !has_committed_storage_metadata
                && !has_selective_overwrite
                && (live_cols.is_empty() || has_ratified_commits));
        let raw_input_schema = input.schema();
        let (mut effective_sink_mode, replace_on_originals) = if skip_existing_align {
            (SinkMode::Overwrite, Vec::new())
        } else {
            resolve_dataframe_sink_mode(
                SinkMode::Overwrite,
                pre_analyzed,
                raw_input_schema.as_ref(),
                true,
                config.case_sensitive,
            )
        };
        let (aligned_input, identity_to_track) = if skip_existing_align {
            (input, Vec::new())
        } else {
            if existing_format_lowercase == "delta"
                && !has_selective_overwrite
                && !live_cols.is_empty()
            {
                validate_delta_v1_full_overwrite(
                    context,
                    raw_input_schema.as_ref(),
                    &live_cols,
                    &live_props,
                    &pre_analyzed.check_constraints,
                    merge_schema,
                )?;
            }
            let (pre_input, effective_cols) =
                if let SinkMode::OverwriteUsing { columns, .. } = &effective_sink_mode {
                    let rm_ctx = ReplaceMatchingContext {
                        session_ctx: context,
                        state,
                        config,
                        format: &existing_format_lowercase,
                        target_columns: &live_cols,
                        table_properties: &live_props,
                        partition_by: &live_parts,
                        columns,
                        by_name: true,
                        sql_insert: false,
                        merge_schema,
                    };
                    prepare_replace_matching_input(&rm_ctx, input)?
                } else {
                    (input, live_cols)
                };
            let (aligned, tracked) = align_delta_save_as_table_input(
                context,
                config,
                pre_input,
                &effective_cols,
                merge_schema,
                pre_analyzed.replace_where.is_some(),
                &replace_on_originals,
                pre_analyzed,
            )?;
            let aligned = if existing_format_lowercase == "delta" && !has_selective_overwrite {
                align_delta_overwrite_structs(config, aligned, &effective_cols, merge_schema)?
            } else {
                aligned
            };
            if let SinkMode::OverwriteUsing {
                columns,
                case_sensitive,
                source_keys,
            } = &mut effective_sink_mode
            {
                *source_keys = capture_replace_using_source_keys_aligned(
                    columns,
                    raw_input_schema.as_ref(),
                    aligned.schema().as_ref(),
                    *case_sensitive,
                )?;
            }
            (aligned, tracked)
        };
        let out_parts = if skip_existing_align {
            if existing_format_lowercase == "delta" {
                plan.partition_by
                    .into_iter()
                    .map(|mut p| {
                        if let Some(f) = raw_input_schema.fields().iter().find(|f| {
                            if config.case_sensitive {
                                f.name() == &p.column
                            } else {
                                spark_case_insensitive_name_eq(f.name(), &p.column)
                            }
                        }) {
                            p.column = f.name().clone();
                        }
                        p
                    })
                    .collect()
            } else {
                plan.partition_by
            }
        } else if plan.partition_by.is_empty() {
            live_parts.clone()
        } else if existing_format_lowercase == "delta" {
            plan.partition_by
                .into_iter()
                .map(|mut p| {
                    if let Some(f) = raw_input_schema.fields().iter().find(|f| {
                        if config.case_sensitive {
                            f.name() == &p.column
                        } else {
                            spark_case_insensitive_name_eq(f.name(), &p.column)
                        }
                    }) {
                        p.column = f.name().clone();
                    }
                    p
                })
                .collect()
        } else {
            plan.partition_by
        };
        let aligned_input = enforce_delta_write_constraints(
            DeltaConstraintEnforcementContext {
                context,
                config,
                state,
                format: &existing_format_lowercase,
                path: existing_loc,
                sink_mode: &effective_sink_mode,
                table_props: existing_props,
                lakehouse_table: lakehouse_table.clone(),
            },
            aligned_input,
            pre_analyzed,
        )
        .await?;
        let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
        let mut out_loc = existing_loc.clone();
        let mut effective_lakehouse = lakehouse_table;
        let mut write_options = plan.options;
        if existing_format_lowercase == "delta"
            && !has_selective_overwrite
            && has_ratified_commits
            && let Ok(fqn) = manager.resolve_fully_qualified_object_name(&table_parts)
            && let Some(existing_lh) = effective_lakehouse.clone()
        {
            if matches!(effective_sink_mode, SinkMode::OverwritePartitions)
                && !write_options.iter().any(|(k, _)| {
                    k.eq_ignore_ascii_case("partitionOverwriteMode")
                        || k.eq_ignore_ascii_case("partition_overwrite_mode")
                })
            {
                write_options.push(("partitionOverwriteMode".to_string(), "dynamic".to_string()));
            }
            let replace_cols: Vec<CreateTableColumnOptions> = aligned_input
                .schema()
                .fields()
                .iter()
                .map(|f| sail_common_datafusion::schema::nullable_query_field(f))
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
            let option_props: Vec<(String, String)> = write_options
                .iter()
                .filter_map(|(k, v)| {
                    if !k.eq_ignore_ascii_case("path")
                        && !k.eq_ignore_ascii_case("location")
                        && !k.eq_ignore_ascii_case("partitionOverwriteMode")
                        && !k.eq_ignore_ascii_case("partition_overwrite_mode")
                    {
                        Some((format!("option.{k}"), v.clone()))
                    } else {
                        None
                    }
                })
                .collect();
            let requested_loc = write_options
                .iter()
                .rev()
                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| v.clone());
            let replace_def = CreateTableOptions {
                columns: replace_cols.clone(),
                comment: existing_comment.clone(),
                constraints: Vec::new(),
                location: requested_loc.or_else(|| Some(existing_loc.clone())),
                format: "delta".to_string(),
                partition_by: out_parts.clone(),
                sort_by: existing_sort_by.clone(),
                bucket_by: existing_bucket_by.clone(),
                cluster_by: write_cluster_by.clone(),
                mode: CreateTableMode::CreateOrReplace,
                properties: option_props,
                is_external: *existing_is_external,
                is_write_precondition: true,
            };
            if let Some(replace_plan) = manager
                .prepare_delta_in_place_replace(
                    &fqn,
                    DeltaInPlaceReplaceRequest {
                        catalog_table: fqn.clone(),
                        options: replace_def,
                        existing: Some(ExistingDeltaReplaceTarget {
                            status: Box::new(status.clone()),
                            execution: Box::new(existing_lh),
                        }),
                    },
                )
                .await
                .map_err(|e| plan_datafusion_err!("{e}"))?
            {
                out_loc = replace_plan.location;
                effective_lakehouse = Some(replace_plan.execution);
                effective_sink_mode =
                    SinkMode::ReplaceTableDefinition(Box::new(TableDefinitionReplace {
                        columns: replace_cols
                            .iter()
                            .map(LakeSourceCreateTableColumn::from)
                            .collect(),
                        comment: existing_comment.clone(),
                        properties: Vec::new(),
                        partition_by: out_parts.clone(),
                        replace_metadata: false,
                        existing_catalog_schema: replace_plan.existing_catalog_schema,
                    }));
            }
        }
        let catalog_commit = build_catalog_file_commit(
            context,
            manager.as_ref(),
            &table_parts,
            &existing_format_lowercase,
            &out_loc,
            &out_parts,
            true,
            Vec::new(),
            None,
        )?;
        return build_streaming_writer(
            context,
            state,
            config,
            StreamingWriterRequest {
                input: aligned_input,
                format: existing_format_lowercase,
                path: out_loc,
                mode: effective_sink_mode,
                table_properties: existing_props.clone(),
                options: write_options,
                partition_by: out_parts,
                lakehouse_table: effective_lakehouse,
                sql_insert: false,
                identity_columns_to_track: identity_to_track,
                overwrite_static_partition: Vec::new(),
                cluster_by: write_cluster_by,
                metadata_only: false,
                catalog_commit,
                snapshot_pins: pre_analyzed.snapshot_pins.clone(),
                delta_retry_validation_error: None,
            },
        )
        .await;
    }

    // Existing-table Append (preserving provider validation, Iceberg by-name alignment, and
    // Delta constraint enforcement).
    if !is_lakehouse_format(context, &existing_format_lowercase) && !plan.partition_by.is_empty() {
        let same_partitioning =
            plan.partition_by.len() == existing_parts.len()
                && plan.partition_by.iter().zip(existing_parts.iter()).all(
                    |(requested, existing)| {
                        let names_match = if config.case_sensitive {
                            requested.column == existing.column
                        } else {
                            spark_case_insensitive_name_eq(&requested.column, &existing.column)
                        };
                        names_match && requested.transform == existing.transform
                    },
                );
        if !same_partitioning {
            return plan_err!(
                "cannot specify a different partitioning when writing to an existing table"
            );
        }
    }
    validate_write_options_before_create(
        context,
        state,
        config,
        &existing_format_lowercase,
        existing_props,
        &plan.options,
        false,
    )?;
    let merge_schema = pre_analyzed.merge_schema;
    let is_lakehouse = is_lakehouse_format(context, &existing_format_lowercase);
    let (input, identity_to_track) =
        if matches!(save_mode, Some(SaveMode::Append)) && (!is_lakehouse || !merge_schema) {
            let target_cols = if is_lakehouse {
                if let Some((refreshed_cols, _, _)) = infer_lake_path_metadata_pinned(
                    context,
                    state,
                    config,
                    &existing_format_lowercase,
                    existing_loc,
                    lakehouse_table.clone(),
                    existing_props,
                    pre_analyzed.snapshot_pins.clone(),
                )
                .await
                {
                    if refreshed_cols.is_empty() {
                        existing_cols.clone()
                    } else {
                        merge_refreshed_target_columns(
                            refreshed_cols,
                            existing_cols,
                            config.case_sensitive,
                        )
                    }
                } else {
                    existing_cols.clone()
                }
            } else {
                existing_cols.clone()
            };
            if target_cols.is_empty() {
                (input, Vec::new())
            } else {
                let empty_parts = ResolvedInsertPartitions {
                    static_values: Vec::new(),
                };
                let by_name_mode = PlannedInsertMode::InsertByName { overwrite: false };
                let align_ctx = InputAlignmentContext {
                    context,
                    config,
                    target_columns: &target_cols,
                    mode: &by_name_mode,
                    resolved_partitions: &empty_parts,
                    format: &existing_format_lowercase,
                    case_sensitive: config.case_sensitive,
                    ansi_mode: config.ansi_mode,
                    session_timezone: &config.session_timezone,
                    extra_tail_columns: &[],
                    pre_analyzed,
                };
                align_input_to_table_columns(&align_ctx, input)?
            }
        } else {
            (input, Vec::new())
        };
    let save_options: Vec<(String, String)> = plan
        .options
        .into_iter()
        .filter(|(k, _)| {
            !k.eq_ignore_ascii_case("replaceWhere") && !k.eq_ignore_ascii_case("replace_where")
        })
        .collect();
    let effective_sink_mode = match plan.base_sink_mode {
        SinkMode::ErrorIfExists => SinkMode::Append,
        other => other,
    };
    let input = enforce_delta_write_constraints(
        DeltaConstraintEnforcementContext {
            context,
            config,
            state,
            format: &existing_format_lowercase,
            path: existing_loc,
            sink_mode: &effective_sink_mode,
            table_props: existing_props,
            lakehouse_table: lakehouse_table.clone(),
        },
        input,
        pre_analyzed,
    )
    .await?;
    let write_cluster_by = parse_cluster_by_identifiers(&plan.clustering_columns)?;
    let catalog_commit = build_catalog_file_commit(
        context,
        manager.as_ref(),
        &table_parts,
        &existing_format_lowercase,
        existing_loc,
        existing_parts,
        true,
        Vec::new(),
        None,
    )?;
    build_streaming_writer(
        context,
        state,
        config,
        StreamingWriterRequest {
            input,
            format: existing_format_lowercase,
            path: existing_loc.clone(),
            mode: effective_sink_mode,
            table_properties: existing_props.clone(),
            options: save_options,
            partition_by: existing_parts.clone(),
            lakehouse_table,
            sql_insert: false,
            identity_columns_to_track: identity_to_track,
            overwrite_static_partition: Vec::new(),
            cluster_by: write_cluster_by,
            metadata_only: false,
            catalog_commit,
            snapshot_pins: pre_analyzed.snapshot_pins.clone(),
            delta_retry_validation_error: None,
        },
    )
    .await
}
