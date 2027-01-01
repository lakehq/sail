// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::{Result, ScalarValue, plan_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::logical_expr::utils::conjunction;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::PhysicalPlanner;
use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_common_datafusion::datasource::{
    MERGE_ROW_INDEX_COLUMN, PhysicalSinkMode, RowLevelCommand, RowLevelWriteMode,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_data_source::options::ResolveOptions;
use sail_logical_plan::row_level::{
    RowLevelWriteNode, evolved_new_field, rewrite_row_level_target_condition,
};

use crate::datasource::predicate::Predicate;
use crate::lake_source::{
    IcebergLakeSource, catalog_managed_iceberg_from_options, metadata_location_from_options,
    resolve_iceberg_metadata_location, split_iceberg_write_options_and_table_properties,
};
use crate::operations::SnapshotUpdateKind;
use crate::operations::conflict::RowLevelConflictValidation;
use crate::operations::helpers::format_version_for_schema;
use crate::options::r#gen::IcebergWriteOptions;
use crate::physical_plan::action_schema::{CommitMeta, encode_commit_meta};
use crate::physical_plan::merge_row_projection::{IcebergMergeRowProjection, split_position_delta};
use crate::physical_plan::{
    IcebergCommitExec, IcebergWriteContext, IcebergWriterExec, IcebergWriterExecOptions,
    prepare_iceberg_write_context,
};
use crate::table::Table;

pub(crate) async fn plan_iceberg_row_level_write(
    session: &dyn Session,
    _planner: &dyn PhysicalPlanner,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    if node.command() == RowLevelCommand::Truncate {
        let table_url =
            IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
        let metadata_location = resolve_iceberg_metadata_location(
            node.target_lakehouse_table(),
            metadata_location_from_options(node.target_options()),
            catalog_managed_iceberg_from_options(node.target_options()),
        )?;
        let catalog_table = node
            .target_lakehouse_table()
            .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()));
        let table = Table::load_with_session_for_table(
            session,
            table_url.clone(),
            metadata_location,
            catalog_table,
        )
        .await?;
        let table_url = table.table_url().clone();
        return plan_metadata_delete(session, node, &table, &table_url)
            .await?
            .ok_or_else(|| {
                datafusion_common::internal_datafusion_err!(
                    "TRUNCATE requires a full-table metadata delete"
                )
            });
    }
    match node.mode() {
        RowLevelWriteMode::MergeOnRead => {
            plan_iceberg_merge_on_read(session, node, physical_inputs).await
        }
        RowLevelWriteMode::CopyOnWrite => {
            plan_iceberg_copy_on_write(session, node, physical_inputs).await
        }
    }
}

async fn plan_iceberg_merge_on_read(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    let [write_plan] = physical_inputs else {
        return plan_err!("Iceberg merge-on-read requires exactly one write-plan input");
    };
    let table_url =
        IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
    let metadata_location = metadata_location_from_options(node.target_options());
    let catalog_managed_table = catalog_managed_iceberg_from_options(node.target_options());
    let metadata_location_for_load = resolve_iceberg_metadata_location(
        node.target_lakehouse_table(),
        metadata_location,
        catalog_managed_table,
    )?;
    let catalog_table = node
        .target_lakehouse_table()
        .map(|t| (t.catalog_provider_id.0.as_str(), t.catalog_table()));
    let table = Table::load_with_session_for_table(
        session,
        table_url.clone(),
        metadata_location_for_load,
        catalog_table,
    )
    .await?;
    let table_url = table.table_url().clone();
    ensure_current_row_level_mode(&table, node)?;
    if node.command() == RowLevelCommand::Delete
        && let Some(plan) = plan_metadata_delete(session, node, &table, &table_url).await?
    {
        return Ok(plan);
    }
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let (writer_options, commit_target) =
        resolve_row_level_writer_options(session, node, table.metadata())?;

    let (write_context, commit_expected_snapshot_id) = prepare_row_level_write_context(
        node,
        write_plan.schema(),
        &table,
        &writer_options,
        &partition_columns,
        &commit_target,
    )?;
    let write_plan = if node.command() != RowLevelCommand::Delete
        && write_plan.schema().index_of(MERGE_ROW_INDEX_COLUMN).is_ok()
    {
        split_position_delta(session, Arc::clone(write_plan))?
    } else {
        Arc::clone(write_plan)
    };
    let writer = IcebergWriterExec::new_merge(
        write_plan,
        table_url.clone(),
        partition_columns,
        PhysicalSinkMode::Append,
        true,
        writer_options.clone(),
        write_context,
    )?
    .into_plan(session)?;
    let row_level_conflict = build_row_level_conflict_validation(node, table.metadata())?;

    Ok(Arc::new(
        IcebergCommitExec::new(
            writer,
            table_url,
            writer_options.lakehouse_table.clone(),
            row_level_snapshot_update_kind(node),
        )
        .with_output(node.output())
        .with_commit_target(commit_target)
        .with_expected_snapshot_id(commit_expected_snapshot_id)
        .with_row_level_conflict(Some(row_level_conflict)),
    ))
}

async fn plan_iceberg_copy_on_write(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Result<Arc<dyn ExecutionPlan>> {
    let table_url =
        IcebergLakeSource::parse_table_url(vec![node.target_location().to_string()]).await?;
    let metadata_location = resolve_iceberg_metadata_location(
        node.target_lakehouse_table(),
        metadata_location_from_options(node.target_options()),
        catalog_managed_iceberg_from_options(node.target_options()),
    )?;
    let table = Table::load_with_metadata_location(
        session.runtime_env().as_ref(),
        table_url.clone(),
        metadata_location,
    )
    .await?;
    let table_url = table.table_url().clone();
    ensure_current_row_level_mode(&table, node)?;
    let [input] = physical_inputs else {
        return plan_err!("Iceberg copy-on-write requires exactly one write-plan input");
    };
    if node.command() == RowLevelCommand::Delete
        && let Some(plan) = plan_metadata_delete(session, node, &table, &table_url).await?
    {
        return Ok(plan);
    }
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(&table)?;
    let (writer_options, commit_target) =
        resolve_row_level_writer_options(session, node, table.metadata())?;
    let (write_context, commit_expected_snapshot_id) = prepare_row_level_write_context(
        node,
        input.schema(),
        &table,
        &writer_options,
        &partition_columns,
        &commit_target,
    )?;
    let writer = IcebergWriterExec::new_copy_on_write(
        Arc::clone(input),
        table_url.clone(),
        partition_columns,
        writer_options.clone(),
        write_context,
    )?
    .into_plan(session)?;
    let row_level_conflict = build_row_level_conflict_validation(node, table.metadata())?;
    Ok(Arc::new(
        IcebergCommitExec::new(
            writer,
            table_url,
            writer_options.lakehouse_table.clone(),
            row_level_snapshot_update_kind(node),
        )
        .with_output(node.output())
        .with_commit_target(commit_target)
        .with_expected_snapshot_id(commit_expected_snapshot_id)
        .with_row_level_conflict(Some(row_level_conflict)),
    ))
}

fn row_level_snapshot_update_kind(node: &RowLevelWriteNode) -> SnapshotUpdateKind {
    // Insert-only MERGE appends even when no source rows are inserted.
    if node.merge_options().is_some_and(|options| {
        options.matched_clauses.is_empty() && options.not_matched_by_source_clauses.is_empty()
    }) {
        SnapshotUpdateKind::FastAppend
    } else {
        match node.mode() {
            RowLevelWriteMode::MergeOnRead => SnapshotUpdateKind::RowDelta,
            RowLevelWriteMode::CopyOnWrite => SnapshotUpdateKind::RowLevelRewrite,
        }
    }
}

async fn plan_metadata_delete(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    table: &Table,
    table_url: &url::Url,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let predicate = node
        .condition()
        .map(|condition| condition.expr.clone())
        .unwrap_or_else(|| datafusion_expr::lit(true));
    let schema = node.raw_target().schema();
    let context = SimplifyContextBuilder::default()
        .with_schema(Arc::clone(schema))
        .with_config_options(Arc::new(session.config_options().clone()))
        .with_query_execution_start_time(session.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(context).with_max_cycles(10);
    let simplified = simplifier.simplify(simplifier.coerce(predicate.clone(), schema)?)?;
    let skip_empty_commit = matches!(
        simplified,
        Expr::Literal(
            ScalarValue::Boolean(Some(false) | None) | ScalarValue::Null,
            _
        )
    );
    let paths = if skip_empty_commit {
        Vec::new()
    } else {
        let Some(paths) = crate::logical::row_level::target_scan(node.raw_target())?
            .metadata_delete_paths(session, &predicate)
            .await?
        else {
            return Ok(None);
        };
        paths
    };
    let (writer_options, commit_target) =
        resolve_row_level_writer_options(session, node, table.metadata())?;
    let partition_columns = IcebergLakeSource::partition_columns_from_metadata(table)?;
    let schema = table.metadata().current_schema().ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Iceberg table metadata is missing current schema")
    })?;
    let schema = crate::datasource::type_converter::iceberg_schema_to_arrow(schema)?;
    let mut write_context = prepare_iceberg_write_context(
        table_url,
        Some(table.metadata()),
        &writer_options,
        &partition_columns,
        &PhysicalSinkMode::Append,
        &schema,
    )?;
    let commit_expected_snapshot_id = apply_row_level_expected_snapshot_requirements(
        table.metadata(),
        &commit_target,
        node.expected_snapshot_id(),
        &mut write_context.requirements,
    );
    if let Some(base_table) = write_context.base_table.as_mut() {
        base_table.current_snapshot_id = node.expected_snapshot_id().flatten();
    }
    let batch = encode_commit_meta(CommitMeta {
        table_uri: table_url.to_string(),
        removed_data_file_paths: paths,
        // Only a provably false or NULL predicate skips the commit, not an
        // ordinary metadata DELETE whose original predicate prunes all files.
        skip_empty_commit,
        requirements: write_context.requirements,
        table_properties: writer_options.table_properties.clone(),
        snapshot_properties: writer_options.snapshot_properties.clone(),
        lakehouse_table: writer_options.lakehouse_table.clone(),
        ..Default::default()
    })?;
    let is_truncate = node.command() == RowLevelCommand::Truncate;
    let is_new_non_main_branch = matches!(
        &commit_target,
        crate::wap::SnapshotCommitTarget::Branch { name, .. }
            if name != crate::spec::snapshots::MAIN_BRANCH
                && !table.metadata().refs.contains_key(name)
    );
    let row_level_conflict = if is_truncate {
        None
    } else {
        Some(build_row_level_conflict_validation(node, table.metadata())?)
    };
    let commit_expected_snapshot_id = if is_truncate && is_new_non_main_branch {
        // Both main and missing-branch RefSnapshotIdMatch requirements are already recorded above.
        None
    } else {
        commit_expected_snapshot_id
    };
    let input = MemorySourceConfig::try_new_exec(&[vec![batch.clone()]], batch.schema(), None)?;
    Ok(Some(Arc::new(
        IcebergCommitExec::new(
            input,
            table_url.clone(),
            writer_options.lakehouse_table,
            if is_truncate {
                SnapshotUpdateKind::Truncate
            } else {
                SnapshotUpdateKind::RowLevelRewrite
            },
        )
        .with_output(node.output())
        .with_commit_target(commit_target)
        .with_expected_snapshot_id(commit_expected_snapshot_id)
        .with_row_level_conflict(row_level_conflict),
    )))
}

fn build_row_level_conflict_validation(
    node: &RowLevelWriteNode,
    table_meta: &crate::spec::TableMetadata,
) -> Result<RowLevelConflictValidation> {
    let current_schema = table_meta.current_schema().ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Iceberg table metadata is missing current schema")
    })?;
    let conflict_detection_filter = match node.command() {
        RowLevelCommand::Truncate => None,
        RowLevelCommand::Delete | RowLevelCommand::Update => node
            .condition()
            .map(|condition| Predicate::new(current_schema, &condition.expr)),
        RowLevelCommand::Merge => {
            if let Some(options) = node.merge_options()
                && options.not_matched_by_source_clauses.is_empty()
                && let Some(target_expr) = conjunction(options.target_only_predicates.clone())
            {
                let rewritten = rewrite_row_level_target_condition(
                    Some(ExprWithSource::new(target_expr, None)),
                    &options.resolved_target_schema,
                    node.raw_target().schema(),
                    &options.resolved_target_field_names,
                )?;
                rewritten.map(|predicate| Predicate::new(current_schema, &predicate.expr))
            } else {
                None
            }
        }
    };
    let isolation_level = match crate::logical::row_level::target_scan(node.raw_target()) {
        Ok(scan) => scan.row_level_options.isolation_level(node.command())?,
        Err(_) => crate::operations::conflict::IsolationLevel::for_command(
            &table_meta.properties,
            node.command(),
        )?,
    };
    Ok(
        RowLevelConflictValidation::new(node.command(), conflict_detection_filter)
            .with_isolation_level(isolation_level),
    )
}

fn ensure_current_row_level_mode(table: &Table, node: &RowLevelWriteNode) -> Result<()> {
    let mode = crate::logical::row_level::IcebergRowLevelOptions::from(table.metadata())
        .mode(node.command())?;
    if mode != node.mode() {
        return plan_err!(
            "Iceberg row-level write mode changed after planning; retry the operation"
        );
    }
    Ok(())
}

fn prepare_row_level_write_context(
    node: &RowLevelWriteNode,
    input: SchemaRef,
    table: &Table,
    options: &IcebergWriterExecOptions,
    partition_columns: &[CatalogPartitionField],
    commit_target: &crate::wap::SnapshotCommitTarget,
) -> Result<(IcebergWriteContext, Option<Option<i64>>)> {
    let data_schema = row_level_write_schema(node, input, table, options)?;
    let mut context = prepare_iceberg_write_context(
        table.table_url(),
        Some(table.metadata()),
        options,
        partition_columns,
        &PhysicalSinkMode::Append,
        data_schema.as_ref(),
    )?;
    // The writer chooses position deletes or deletion vectors using the existing format version.
    // MERGE schema evolution must not upgrade the table after those files have been written.
    if node.with_schema_evolution() && context.commit_writer_schema {
        let required = format_version_for_schema(&context.writer_schema);
        let current = table.metadata().format_version;
        if required > current {
            return plan_err!(
                "Iceberg MERGE schema evolution requires format-version {}, but the table uses format-version {}",
                required as u8,
                current as u8
            );
        }
    }
    let expected_snapshot_id = apply_row_level_expected_snapshot_requirements(
        table.metadata(),
        commit_target,
        node.expected_snapshot_id(),
        &mut context.requirements,
    );
    if let Some(base_table) = context.base_table.as_mut() {
        base_table.current_snapshot_id = node.expected_snapshot_id().flatten();
    }
    context.operation = crate::operation_metrics::IcebergOperation::from_row_level(node.command());
    Ok((context, expected_snapshot_id))
}

fn row_level_write_schema(
    node: &RowLevelWriteNode,
    input: SchemaRef,
    table: &Table,
    options: &IcebergWriterExecOptions,
) -> Result<SchemaRef> {
    if node.command() == RowLevelCommand::Delete && node.mode() == RowLevelWriteMode::MergeOnRead {
        // Pure merge-on-read DELETE prunes all data columns from `input` and never writes data
        // files; use the table's existing schema for write-context initialization.
        let current = table.metadata().current_schema().ok_or_else(|| {
            datafusion_common::plan_datafusion_err!(
                "Iceberg table metadata is missing current schema"
            )
        })?;
        return Ok(Arc::new(
            crate::datasource::type_converter::iceberg_schema_to_arrow(current)?,
        ));
    }
    let data = IcebergMergeRowProjection::try_new(input)?.data_schema();
    if !options.merge_schema {
        return Ok(data);
    }
    // Outer joins and CASE expressions make MERGE output nullable even for required columns
    // and drop top-level Arrow extension metadata (e.g., arrow.uuid).
    // Preserve table nullability constraints and logical-type metadata from evolved write_fields,
    // while ensuring newly added fields never inherit source-owned defaults or field IDs.
    let current = table.metadata().current_schema().ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Iceberg table metadata is missing current schema")
    })?;
    let write_fields = node
        .merge_options()
        .map(|options| options.write_fields.as_ref())
        .unwrap_or(&[]);
    let fields = data
        .fields()
        .iter()
        .map(|field| {
            let existing = current.field_by_name(field.name()).map(|f| f.as_ref());
            let evolved = write_fields
                .iter()
                .find(|f| f.name() == field.name())
                .map(|f| f.as_ref());
            row_level_write_field(field, existing, evolved, true)
        })
        .collect::<Vec<_>>();
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        data.metadata().clone(),
    )))
}

fn row_level_write_field(
    field: &Field,
    existing: Option<&crate::spec::NestedField>,
    evolved: Option<&Field>,
    preserve_existing_nullability: bool,
) -> Field {
    match existing {
        None => {
            let merged = merge_evolved_field_metadata(field, evolved);
            evolved_new_field(&merged)
        }
        Some(existing) => {
            let data_type = match (existing.field_type.as_ref(), field.data_type()) {
                (crate::spec::Type::Struct(existing_struct), DataType::Struct(input_fields)) => {
                    let evolved_fields = evolved.and_then(|f| match f.data_type() {
                        DataType::Struct(fields) => Some(fields.as_ref()),
                        _ => None,
                    });
                    let sanitized = input_fields
                        .iter()
                        .map(|child| {
                            let existing_child = existing_struct
                                .field_by_name(child.name())
                                .map(|f| f.as_ref());
                            let evolved_child = evolved_fields
                                .and_then(|fields| fields.iter().find(|f| f.name() == child.name()))
                                .map(|f| f.as_ref());
                            Arc::new(row_level_write_field(
                                child,
                                existing_child,
                                evolved_child,
                                false,
                            ))
                        })
                        .collect();
                    DataType::Struct(sanitized)
                }
                (
                    crate::spec::Type::List(existing_list),
                    DataType::List(child)
                    | DataType::LargeList(child)
                    | DataType::ListView(child)
                    | DataType::LargeListView(child),
                ) => {
                    let evolved_elem = evolved.and_then(|f| match f.data_type() {
                        DataType::List(elem)
                        | DataType::LargeList(elem)
                        | DataType::ListView(elem)
                        | DataType::LargeListView(elem) => Some(elem.as_ref()),
                        _ => None,
                    });
                    let sanitized = Arc::new(row_level_write_field(
                        child,
                        Some(existing_list.element_field.as_ref()),
                        evolved_elem,
                        false,
                    ));
                    match field.data_type() {
                        DataType::List(_) => DataType::List(sanitized),
                        DataType::LargeList(_) => DataType::LargeList(sanitized),
                        DataType::ListView(_) => DataType::ListView(sanitized),
                        DataType::LargeListView(_) => DataType::LargeListView(sanitized),
                        _ => unreachable!(),
                    }
                }
                (crate::spec::Type::Map(existing_map), DataType::Map(entries, sorted)) => {
                    if let DataType::Struct(entry_fields) = entries.data_type()
                        && entry_fields.len() == 2
                    {
                        let evolved_value = evolved.and_then(|f| match f.data_type() {
                            DataType::Map(ev_entries, _) => match ev_entries.data_type() {
                                DataType::Struct(ev_kv) if ev_kv.len() == 2 => {
                                    Some(ev_kv[1].as_ref())
                                }
                                _ => None,
                            },
                            _ => None,
                        });
                        let sanitized_value = Arc::new(row_level_write_field(
                            &entry_fields[1],
                            Some(existing_map.value_field.as_ref()),
                            evolved_value,
                            false,
                        ));
                        let sanitized_entries =
                            Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(
                                vec![Arc::clone(&entry_fields[0]), sanitized_value].into(),
                            )));
                        DataType::Map(sanitized_entries, *sorted)
                    } else {
                        field.data_type().clone()
                    }
                }
                _ => field.data_type().clone(),
            };
            let mut updated = field.clone().with_data_type(data_type);
            if preserve_existing_nullability {
                updated = updated.with_nullable(!existing.required);
            }
            updated
        }
    }
}

fn merge_evolved_field_metadata(field: &Field, evolved: Option<&Field>) -> Field {
    let Some(evolved) = evolved else {
        return field.clone();
    };
    let mut metadata = evolved.metadata().clone();
    for (key, value) in field.metadata() {
        if !metadata.contains_key(key) {
            metadata.insert(key.clone(), value.clone());
        }
    }
    let data_type = match (field.data_type(), evolved.data_type()) {
        (DataType::Struct(input_fields), DataType::Struct(evolved_fields)) => DataType::Struct(
            input_fields
                .iter()
                .map(|child| {
                    let evolved_child = evolved_fields
                        .iter()
                        .find(|f| f.name() == child.name())
                        .map(|f| f.as_ref());
                    Arc::new(merge_evolved_field_metadata(child, evolved_child))
                })
                .collect(),
        ),
        (
            DataType::List(child)
            | DataType::LargeList(child)
            | DataType::ListView(child)
            | DataType::LargeListView(child),
            DataType::List(evolved_elem)
            | DataType::LargeList(evolved_elem)
            | DataType::ListView(evolved_elem)
            | DataType::LargeListView(evolved_elem),
        ) => {
            let merged_elem = Arc::new(merge_evolved_field_metadata(child, Some(evolved_elem)));
            match field.data_type() {
                DataType::List(_) => DataType::List(merged_elem),
                DataType::LargeList(_) => DataType::LargeList(merged_elem),
                DataType::ListView(_) => DataType::ListView(merged_elem),
                DataType::LargeListView(_) => DataType::LargeListView(merged_elem),
                _ => unreachable!(),
            }
        }
        (DataType::Map(entries, sorted), DataType::Map(evolved_entries, _)) => {
            if let (DataType::Struct(kv), DataType::Struct(ev_kv)) =
                (entries.data_type(), evolved_entries.data_type())
                && kv.len() == 2
                && ev_kv.len() == 2
            {
                let merged_key = Arc::new(merge_evolved_field_metadata(&kv[0], Some(&ev_kv[0])));
                let merged_val = Arc::new(merge_evolved_field_metadata(&kv[1], Some(&ev_kv[1])));
                let merged_entries = Arc::new(
                    entries
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::Struct(vec![merged_key, merged_val].into())),
                );
                DataType::Map(merged_entries, *sorted)
            } else {
                field.data_type().clone()
            }
        }
        _ => field.data_type().clone(),
    };
    field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata)
}

fn resolve_row_level_writer_options(
    session: &dyn Session,
    node: &RowLevelWriteNode,
    table_meta: &crate::spec::TableMetadata,
) -> Result<(IcebergWriterExecOptions, crate::wap::SnapshotCommitTarget)> {
    let (clean_options, table_properties) =
        split_iceberg_write_options_and_table_properties(node.target_options().to_vec())?;
    let variant_presence =
        IcebergWriterExecOptions::variant_shredding_option_presence(&clean_options);
    let iceberg_options = IcebergWriteOptions::resolve(session, clean_options)?;
    let resolved_target = crate::wap::resolve_write_target(
        session,
        Some(table_meta),
        &table_properties,
        iceberg_options.branch.as_deref(),
    )?;
    let mut writer_options = IcebergWriterExecOptions::from(iceberg_options);
    if writer_options.distribution_mode.is_none() {
        let key = crate::logical::row_level::distribution_mode_property(node.command());
        let mode = table_meta.properties.get(key).cloned();
        // Only an unpartitioned CoW MERGE inherits the ordinary write default.
        writer_options.distribution_mode = if node.mode() == RowLevelWriteMode::CopyOnWrite
            && node.command() == RowLevelCommand::Merge
            && table_meta
                .default_partition_spec()
                .is_none_or(|spec| spec.is_unpartitioned())
        {
            mode
        } else {
            Some(mode.unwrap_or_else(|| "hash".to_string()))
        };
    }
    let auto_evolution_enabled = table_meta
        .properties
        .get("write.spark.auto-schema-evolution.enabled")
        .is_none_or(|value| !value.eq_ignore_ascii_case("false"));
    if node.with_schema_evolution() && auto_evolution_enabled {
        writer_options.merge_schema = true;
    }
    writer_options.apply_variant_shredding_option_presence(variant_presence);
    writer_options.table_properties = table_properties;
    writer_options.lakehouse_table = node.target_lakehouse_table().cloned();
    if let Some(wap_id) = resolved_target.wap_id {
        writer_options
            .snapshot_properties
            .insert(crate::wap::STAGED_WAP_ID_PROP.to_string(), wap_id);
    }
    Ok((writer_options, resolved_target.commit_target))
}

fn apply_row_level_expected_snapshot_requirements(
    table_meta: &crate::spec::TableMetadata,
    commit_target: &crate::wap::SnapshotCommitTarget,
    node_expected_snapshot_id: Option<Option<i64>>,
    requirements: &mut Vec<crate::spec::TableRequirement>,
) -> Option<Option<i64>> {
    if let crate::wap::SnapshotCommitTarget::Branch { name: branch, .. } = commit_target
        && branch != crate::spec::snapshots::MAIN_BRANCH
        && !table_meta.refs.contains_key(branch)
    {
        if let Some(main_snapshot_id) = node_expected_snapshot_id {
            let main_req = crate::spec::TableRequirement::RefSnapshotIdMatch {
                r#ref: crate::spec::snapshots::MAIN_BRANCH.to_string(),
                snapshot_id: main_snapshot_id,
            };
            if !requirements.contains(&main_req) {
                requirements.push(main_req);
            }
        }
        let branch_req = crate::spec::TableRequirement::RefSnapshotIdMatch {
            r#ref: branch.clone(),
            snapshot_id: None,
        };
        if !requirements.contains(&branch_req) {
            requirements.push(branch_req);
        }
        return node_expected_snapshot_id;
    }
    node_expected_snapshot_id
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::common::{Result, plan_err};

    use super::row_level_write_field;
    use crate::spec::{ListType, MapType, NestedField, PrimitiveType, StructType, Type};

    fn source_default_metadata() -> HashMap<String, String> {
        HashMap::from([
            ("iceberg.field.initial-default".to_string(), "7".to_string()),
            ("iceberg.field.write-default".to_string(), "7".to_string()),
            ("PARQUET:field_id".to_string(), "99".to_string()),
            ("ARROW:extension:name".to_string(), "arrow.uuid".to_string()),
        ])
    }

    #[test]
    fn row_level_write_field_strips_defaults_from_new_nested_struct_fields() -> Result<()> {
        let existing = NestedField::required(
            1,
            "v",
            Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                2,
                "a",
                Type::Primitive(PrimitiveType::Int),
            ))])),
        );
        let existing_a_meta = HashMap::from([
            ("iceberg.field.initial-default".to_string(), "1".to_string()),
            ("PARQUET:field_id".to_string(), "2".to_string()),
        ]);
        let input = Field::new(
            "v",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("a", DataType::Int32, true).with_metadata(existing_a_meta)),
                    Arc::new(
                        Field::new("b", DataType::FixedSizeBinary(16), false)
                            .with_metadata(source_default_metadata()),
                    ),
                ]
                .into(),
            ),
            true,
        );

        let sanitized = row_level_write_field(&input, Some(&existing), None, true);
        assert!(!sanitized.is_nullable());
        let DataType::Struct(children) = sanitized.data_type() else {
            return plan_err!("expected struct");
        };
        assert_eq!(
            children[0].metadata().get("iceberg.field.initial-default"),
            Some(&"1".to_string())
        );
        assert!(children[1].is_nullable());
        assert!(
            !children[1]
                .metadata()
                .contains_key("iceberg.field.initial-default")
        );
        assert!(
            !children[1]
                .metadata()
                .contains_key("iceberg.field.write-default")
        );
        assert!(!children[1].metadata().contains_key("PARQUET:field_id"));
        assert_eq!(
            children[1].metadata().get("ARROW:extension:name"),
            Some(&"arrow.uuid".to_string())
        );
        Ok(())
    }

    #[test]
    fn row_level_write_field_strips_defaults_from_new_list_and_map_nested_fields() -> Result<()> {
        let existing_struct = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
            10,
            "a",
            Type::Primitive(PrimitiveType::Int),
        ))]));
        let input_struct = DataType::Struct(
            vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(
                    Field::new("b", DataType::Int32, false)
                        .with_metadata(source_default_metadata()),
                ),
            ]
            .into(),
        );

        let existing_list = NestedField::optional(
            1,
            "items",
            Type::List(ListType::new(Arc::new(NestedField::optional(
                2,
                "element",
                existing_struct.clone(),
            )))),
        );
        let input_list = Field::new(
            "items",
            DataType::List(Arc::new(Field::new("element", input_struct.clone(), true))),
            true,
        );
        let sanitized_list = row_level_write_field(&input_list, Some(&existing_list), None, true);
        let DataType::List(elem) = sanitized_list.data_type() else {
            return plan_err!("expected list");
        };
        let DataType::Struct(list_fields) = elem.data_type() else {
            return plan_err!("expected struct element");
        };
        assert!(list_fields[1].is_nullable());
        assert!(
            !list_fields[1]
                .metadata()
                .contains_key("iceberg.field.initial-default")
        );
        assert!(
            !list_fields[1]
                .metadata()
                .contains_key("iceberg.field.write-default")
        );

        let existing_map = NestedField::optional(
            3,
            "entries",
            Type::Map(MapType::new(
                Arc::new(NestedField::required(
                    4,
                    "key",
                    Type::Primitive(PrimitiveType::String),
                )),
                Arc::new(NestedField::optional(5, "value", existing_struct)),
            )),
        );
        let input_map = Field::new(
            "entries",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Utf8, false)),
                            Arc::new(Field::new("value", input_struct, true)),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            ),
            true,
        );
        let sanitized_map = row_level_write_field(&input_map, Some(&existing_map), None, true);
        let DataType::Map(entries, _) = sanitized_map.data_type() else {
            return plan_err!("expected map");
        };
        let DataType::Struct(kv) = entries.data_type() else {
            return plan_err!("expected map entries struct");
        };
        let DataType::Struct(val_fields) = kv[1].data_type() else {
            return plan_err!("expected struct map value");
        };
        assert!(val_fields[1].is_nullable());
        assert!(
            !val_fields[1]
                .metadata()
                .contains_key("iceberg.field.initial-default")
        );
        assert!(
            !val_fields[1]
                .metadata()
                .contains_key("iceberg.field.write-default")
        );
        Ok(())
    }
}
