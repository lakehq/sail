// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::logical_expr::logical_plan::builder::LogicalPlanBuilder;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result, plan_err};
use datafusion_expr::logical_plan::Extension;
use datafusion_expr::{Expr, LogicalPlan, TableScanBuilder, TableSource};
use log::trace;
use sail_common_datafusion::column_features::ColumnFeatures;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, MergeCapableSource, MergeInfo, MergeMatchedAction,
    MergeNotMatchedBySourceAction, RowLevelWriteMode,
};
use sail_logical_plan::merge::pruning::merge_key_file_predicates;
use sail_logical_plan::merge::{
    MergePlanRequirements, expand_merge, validate_merge_internal_columns,
};
use sail_logical_plan::row_level::{
    RowLevelEffectPlans, RowLevelEffectRequirements, RowLevelWriteNode,
};

use crate::datasource::RowTrackingScanColumns;
use crate::logical::table_source::DeltaTableSource;

/// Expand MERGE information into a unified row-level write node for Delta.
pub fn expand_merge_node(mut info: MergeInfo) -> Result<LogicalPlan> {
    validate_merge_internal_columns(&info, &[MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN])?;
    let change_data = change_data_enabled(&info.target)?;
    validate_identity_merge(&mut info)?;
    let mode = select_delta_row_level_write_mode(&info.target)?;
    let row_index_column = ((merge_has_delete_actions(&info) || merge_has_update_actions(&info))
        && matches!(mode, RowLevelWriteMode::MergeOnRead))
    .then_some(MERGE_ROW_INDEX_COLUMN);
    let tracking = row_tracking_columns(&info.target, &info.options.write_fields)?;
    let mut target_plan = ensure_row_level_metadata_columns(
        info.target.as_ref().clone(),
        MERGE_FILE_COLUMN,
        row_index_column,
        &tracking,
    )?;
    let file_predicates = merge_key_file_predicates(&info);
    if !file_predicates.is_empty() {
        target_plan = sail_logical_plan::row_level::map_target_table_source(
            target_plan,
            |source: &DeltaTableSource| {
                let mut source = source.clone();
                source.file_predicates = file_predicates.clone();
                Arc::new(source)
            },
        )?;
    }
    let target_fields: Vec<String> = target_plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    trace!(
        "rewrite target_plan schema after ensure_row_level_metadata_columns: {:?}",
        target_fields
    );
    if !target_fields.iter().any(|n| n == MERGE_FILE_COLUMN)
        || row_index_column.is_some_and(|c| !target_fields.iter().any(|n| n == c))
    {
        let mut exprs: Vec<Expr> = target_fields
            .iter()
            .map(|name| Expr::Column(Column::from_name(name.clone())))
            .collect();
        if !target_fields.iter().any(|n| n == MERGE_FILE_COLUMN) {
            exprs.push(Expr::Column(Column::from_name(MERGE_FILE_COLUMN)).alias(MERGE_FILE_COLUMN));
        }
        if let Some(row_index_column) = row_index_column
            && !target_fields.iter().any(|n| n == row_index_column)
        {
            exprs.push(Expr::Column(Column::from_name(row_index_column)).alias(row_index_column));
        }
        target_plan = LogicalPlanBuilder::from(target_plan)
            .project(exprs)?
            .build()?;
        trace!(
            "rewrite target_plan schema after patch projection: {:?}",
            target_plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>()
        );
    }

    let mut options = info.options;
    if let Some(partition_columns) = merge_target_partition_columns(&target_plan)? {
        options.target.partition_by = partition_columns;
    }
    let info = MergeInfo {
        target: Arc::new(target_plan),
        source: info.source,
        options,
        input_schema: info.input_schema,
    };
    let raw_target = Arc::clone(&info.target);
    let expansion = expand_merge(
        info,
        MERGE_FILE_COLUMN,
        row_index_column,
        &tracking_names(&tracking),
        MergePlanRequirements {
            preserve_unmodified_target_rows: matches!(mode, RowLevelWriteMode::CopyOnWrite),
            reserved_write_columns: &[],
            source_metrics: true,
            effects: RowLevelEffectRequirements {
                // Delta resolves both COW removals and MOR DV updates from touched paths.
                touched_files: true,
                row_index_deletes: matches!(mode, RowLevelWriteMode::MergeOnRead),
                change_data,
            },
        },
    )?;
    trace!(
        "MERGE expansion write_plan schema fields: {:?}",
        expansion
            .write_plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
    );
    let effects = RowLevelEffectPlans::new(
        Some(Arc::new(expansion.write_plan)),
        expansion.touched_files_plan.map(Arc::new),
        expansion.row_index_delete_plan.map(Arc::new),
        expansion.change_data_plan.map(Arc::new),
    )
    .with_change_data_preimage(expansion.change_data_preimage);
    let write_node = RowLevelWriteNode::new_merge(
        raw_target,
        mode,
        effects,
        expansion.options,
        expansion.output_schema,
    )
    .with_output(CommandOutput::MergeRows);

    Ok(LogicalPlan::Extension(Extension {
        node: Arc::new(write_node),
    }))
}

/// Allocation and commit must use the same snapshot, and every generated column
/// must contribute exact min/max evidence to the atomic metadata/file commit.
fn validate_identity_merge(info: &mut MergeInfo) -> Result<()> {
    let mut identities = info.options.identity_columns.clone();
    let mut validated = false;
    info.target.apply(|node| {
        let LogicalPlan::TableScan(scan) = node else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let Some(source) = scan.source.downcast_ref::<DeltaTableSource>() else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let snapshot = source.snapshot();
        let identity_count = snapshot
            .schema()
            .fields()
            .iter()
            .filter(|field| ColumnFeatures::from_field(field).identity().is_some())
            .count();
        if identity_count != identities.len() {
            return plan_err!("MERGE identity columns do not match the pinned target snapshot");
        }
        for (resolved_name, identity) in &mut identities {
            let index = info
                .options
                .resolved_target_schema
                .index_of_column_by_name(None, resolved_name)
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Plan("Missing MERGE identity field".into())
                })?;
            let name = &info.options.resolved_target_field_names[index];
            let field = snapshot.schema().field_with_name(name)?;
            let Some(pinned_identity) = ColumnFeatures::from_field(field).identity() else {
                return plan_err!(
                    "MERGE identity metadata does not match the pinned target snapshot"
                );
            };
            if pinned_identity.start != identity.start
                || pinned_identity.step != identity.step
                || pinned_identity.allow_explicit_insert != identity.allow_explicit_insert
            {
                return plan_err!(
                    "MERGE identity metadata does not match the pinned target snapshot"
                );
            }
            // Catalog schemas may retain the creation-time watermark. Read allocation
            // state from the exact scan snapshot that the commit context will pin.
            *identity = pinned_identity;
            if let Some(hwm) = identity.high_water_mark {
                let offset = i128::from(hwm) - i128::from(identity.start);
                if offset % i128::from(identity.step) != 0 || offset / i128::from(identity.step) < 0
                {
                    return plan_err!("Invalid identity watermark for `{name}`");
                }
            }
        }
        validated = true;
        Ok(TreeNodeRecursion::Stop)
    })?;
    if !validated && !identities.is_empty() {
        return plan_err!("MERGE identity allocation requires a pinned Delta target snapshot");
    }
    info.options.identity_columns = identities;
    Ok(())
}

fn merge_has_delete_actions(info: &MergeInfo) -> bool {
    info.options
        .matched_clauses
        .iter()
        .any(|clause| matches!(clause.action, MergeMatchedAction::Delete))
        || info
            .options
            .not_matched_by_source_clauses
            .iter()
            .any(|clause| matches!(clause.action, MergeNotMatchedBySourceAction::Delete))
}

fn merge_has_update_actions(info: &MergeInfo) -> bool {
    info.options.matched_clauses.iter().any(|clause| {
        matches!(
            clause.action,
            MergeMatchedAction::UpdateAll | MergeMatchedAction::UpdateSet(_)
        )
    }) || info
        .options
        .not_matched_by_source_clauses
        .iter()
        .any(|clause| matches!(clause.action, MergeNotMatchedBySourceAction::UpdateSet(_)))
}

pub(super) fn select_delta_row_level_write_mode(plan: &LogicalPlan) -> Result<RowLevelWriteMode> {
    let mut supports = false;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(delta_source) = scan.source.downcast_ref::<DeltaTableSource>()
        {
            supports = delta_source.snapshot().verify_deletion_vectors().is_ok();
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(if supports {
        RowLevelWriteMode::MergeOnRead
    } else {
        RowLevelWriteMode::CopyOnWrite
    })
}

fn merge_target_partition_columns(plan: &LogicalPlan) -> Result<Option<Vec<String>>> {
    let mut partition_columns = None;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(delta_source) = scan.source.downcast_ref::<DeltaTableSource>()
        {
            partition_columns = Some(
                delta_source
                    .snapshot()
                    .metadata()
                    .partition_columns()
                    .clone(),
            );
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(partition_columns)
}

pub(super) fn row_tracking_columns(
    plan: &LogicalPlan,
    write_fields: &[FieldRef],
) -> Result<Option<(String, String)>> {
    let mut columns = None;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(source) = scan.source.downcast_ref::<DeltaTableSource>()
        {
            columns =
                RowTrackingScanColumns::rewrite_columns_for_write(source.snapshot(), write_fields)?;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(columns)
}

pub(super) fn tracking_names(columns: &Option<(String, String)>) -> Vec<&str> {
    columns
        .iter()
        .flat_map(|(id, version)| [id.as_str(), version.as_str()])
        .collect()
}

/// Attempts to enable MERGE metadata columns on a Delta table source.
/// Returns `Some((new_source, schema))` if reconfigured, or `None` if unsupported.
fn try_enable_row_level_metadata_columns(
    source: &Arc<dyn TableSource>,
    file_col: &str,
    row_index_col: Option<&str>,
    tracking: &Option<(String, String)>,
) -> Result<
    Option<(
        Arc<dyn TableSource>,
        datafusion::arrow::datatypes::SchemaRef,
    )>,
> {
    let Some(delta_source) = source.downcast_ref::<DeltaTableSource>() else {
        return Ok(None);
    };
    let mut new_source = Arc::clone(source);
    let mut changed = false;

    if delta_source.file_column_name().is_none() {
        new_source = delta_source.with_file_column(file_col)?;
        changed = true;
    }
    if let (Some(row_index_col), Some(delta_source)) =
        (row_index_col, new_source.downcast_ref::<DeltaTableSource>())
        && delta_source.row_index_column_name().is_none()
    {
        new_source = delta_source.with_row_index_column(row_index_col)?;
        changed = true;
    }
    if tracking.is_some()
        && let Some(delta_source) = new_source.downcast_ref::<DeltaTableSource>()
    {
        new_source = Arc::new(delta_source.with_row_tracking(tracking));
        changed = true;
    }
    if changed {
        let schema = new_source.schema();
        return Ok(Some((new_source, schema)));
    }
    Ok(None)
}

/// Traverses a logical plan to ensure that Delta table scans expose the file path
/// and optional file-local row-index columns, and that parent projections keep them.
pub(super) fn ensure_row_level_metadata_columns(
    plan: LogicalPlan,
    file_col: &str,
    row_index_col: Option<&str>,
    tracking: &Option<(String, String)>,
) -> Result<LogicalPlan> {
    let mut metadata_cols = vec![file_col];
    if let Some(row_index_col) = row_index_col {
        metadata_cols.push(row_index_col);
    }
    metadata_cols.extend(tracking_names(tracking));
    let transformed = plan
        .transform_up(|plan| {
            // First, configure table scans to expose the file path column.
            if let LogicalPlan::TableScan(scan) = &plan
                && let Some((new_source, schema)) =
                    try_enable_row_level_metadata_columns(&scan.source, file_col, row_index_col, tracking)?
                {
                    trace!(
                        "ensure_row_level_metadata_columns (scan) before - table_name: {:?}, projection: {:?}",
                        scan.table_name,
                        scan.projection
                    );

                    let mut projection: Option<Vec<usize>> = scan.projection.clone();
                    if projection.is_none() {
                        projection = Some((0..schema.fields().len()).collect::<Vec<usize>>());
                    }
                    if let Some(proj) = projection.as_mut() {
                        for col in &metadata_cols {
                            if let Some(idx) = schema.column_with_name(col).map(|(idx, _)| idx)
                                && !proj.contains(&idx) {
                                    proj.push(idx);
                                }
                        }
                    }

                    let new_scan = LogicalPlan::TableScan(
                        TableScanBuilder::new(scan.table_name.clone(), new_source)
                            .with_projection(projection)
                            .with_filters(scan.filters.clone())
                            .with_fetch(scan.fetch)
                            .with_statistics_requests(scan.statistics_requests.as_ref().clone())
                            .build()?,
                    );
                    trace!(
                        "ensure_row_level_metadata_columns (scan) after - schema_fields: {:?}",
                        new_scan
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.name().clone())
                            .collect::<Vec<_>>(),
                    );

                    return Ok(Transformed::yes(new_scan));
                }

            // Then ensure parent projections keep metadata columns if present in input.
            if let LogicalPlan::Projection(proj) = &plan {
                let input_schema = proj.input.schema();
                let mut new_exprs = proj.expr.clone();
                let mut changed = false;
                for col in &metadata_cols {
                    let has_in_input = input_schema.fields().iter().any(|f| f.name() == *col);
                    let has_in_projection = proj.expr.iter().any(|e| match e {
                        Expr::Column(c) => c.name == *col,
                        Expr::Alias(a) => a.name == *col,
                        _ => false,
                    });
                    if has_in_input && !has_in_projection {
                        new_exprs.push(Expr::Column(Column::from_name(*col)).alias(*col));
                        changed = true;
                    }
                }
                if changed {
                    trace!(
                        "ensure_row_level_metadata_columns (proj) add - exprs: {:?}, input_schema_fields: {:?}",
                        proj.expr.iter().map(|e| e.to_string()).collect::<Vec<_>>(),
                        input_schema
                            .fields()
                            .iter()
                            .map(|f| f.name().clone())
                            .collect::<Vec<_>>()
                    );
                    let new_proj = LogicalPlanBuilder::from(proj.input.as_ref().clone())
                        .project(new_exprs)?
                        .build()?;
                    trace!(
                        "ensure_row_level_metadata_columns (proj) after: {:?}",
                        new_proj
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.name().clone())
                            .collect::<Vec<_>>()
                    );
                    return Ok(Transformed::yes(new_proj));
                }
            }

            Ok(Transformed::no(plan))
        })
        .map(|t| t.data)?;

    let mut transformed = transformed;

    // If the root is a SubqueryAlias whose schema was computed before we added metadata,
    // rebuild the alias so its schema picks up the new column.
    if let LogicalPlan::SubqueryAlias(sa) = &transformed {
        let missing_in_alias = metadata_cols.iter().any(|col| {
            let has_in_child = sa.input.schema().fields().iter().any(|f| f.name() == *col);
            let has_in_alias = sa.schema.fields().iter().any(|f| f.name() == *col);
            has_in_child && !has_in_alias
        });
        if missing_in_alias {
            transformed =
                LogicalPlan::SubqueryAlias(datafusion_expr::logical_plan::SubqueryAlias::try_new(
                    sa.input.clone(),
                    sa.alias.clone(),
                )?);
        }
    }

    trace!(
        "ensure_row_level_metadata_columns (final) schema: {:?}",
        transformed
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>()
    );

    Ok(transformed)
}

pub(super) fn change_data_enabled(plan: &LogicalPlan) -> Result<bool> {
    let mut enabled = false;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(source) = scan.source.downcast_ref::<DeltaTableSource>()
        {
            enabled = crate::change_data_feed::enabled(source.snapshot().metadata());
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(enabled)
}
