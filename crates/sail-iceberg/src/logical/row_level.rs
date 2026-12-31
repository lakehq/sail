// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, Result, plan_err};
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::{
    AggregateUDF, Expr, LogicalPlan, LogicalPlanBuilder, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, col, lit,
};
use sail_common_datafusion::datasource::{
    MERGE_FILE_COLUMN, MERGE_ROW_INDEX_COLUMN, MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN,
    RowLevelCommand, RowLevelOperationType, RowLevelTarget, RowLevelWriteMode,
};
use sail_common_datafusion::min_max::min_max_agg::Max;

use crate::datasource::scan::IcebergScan;
use crate::logical::IcebergTableSource;
use crate::options::ResolveOptions;
use crate::options::r#gen::IcebergWriteOptions;
use crate::spec::TableMetadata;

#[derive(Clone, Debug, Default)]
pub(crate) struct IcebergRowLevelOptions {
    properties: std::collections::HashMap<String, String>,
    unpartitioned_unsorted: bool,
}

impl From<&TableMetadata> for IcebergRowLevelOptions {
    fn from(metadata: &TableMetadata) -> Self {
        Self {
            properties: metadata.properties.clone(),
            unpartitioned_unsorted: metadata
                .default_partition_spec()
                .is_none_or(|spec| spec.is_unpartitioned())
                && metadata
                    .sort_orders
                    .iter()
                    .find(|order| Some(order.order_id as i32) == metadata.default_sort_order_id)
                    .is_none_or(|order| order.is_unsorted()),
        }
    }
}

impl IcebergRowLevelOptions {
    pub(crate) fn isolation_level(
        &self,
        command: RowLevelCommand,
    ) -> Result<crate::operations::conflict::IsolationLevel> {
        crate::operations::conflict::IsolationLevel::for_command(&self.properties, command)
    }

    pub(crate) fn mode(&self, command: RowLevelCommand) -> Result<RowLevelWriteMode> {
        crate::properties::validate_write_properties(&self.properties)?;
        crate::operations::conflict::IsolationLevel::for_command(&self.properties, command)?;
        let property = match command {
            RowLevelCommand::Truncate | RowLevelCommand::Delete => "write.delete.mode",
            RowLevelCommand::Update => "write.update.mode",
            RowLevelCommand::Merge => "write.merge.mode",
        };
        let value = self
            .properties
            .get(property)
            .map(String::as_str)
            .unwrap_or("copy-on-write");
        if value.eq_ignore_ascii_case("copy-on-write") {
            Ok(RowLevelWriteMode::CopyOnWrite)
        } else if value.eq_ignore_ascii_case("merge-on-read") {
            Ok(RowLevelWriteMode::MergeOnRead)
        } else {
            plan_err!(
                "Unknown Iceberg row-level operation mode for `{property}`: {value}; expected `copy-on-write` or `merge-on-read`"
            )
        }
    }
}

pub(crate) fn distribution_mode_property(command: RowLevelCommand) -> &'static str {
    match command {
        RowLevelCommand::Truncate | RowLevelCommand::Delete => "write.delete.distribution-mode",
        RowLevelCommand::Update => "write.update.distribution-mode",
        RowLevelCommand::Merge => "write.merge.distribution-mode",
    }
}

pub(crate) fn update_delete_row_index(
    session: &dyn Session,
    plan: &LogicalPlan,
    target: &RowLevelTarget,
    command: RowLevelCommand,
    mode: RowLevelWriteMode,
) -> Result<Option<&'static str>> {
    if mode == RowLevelWriteMode::MergeOnRead {
        return Ok(Some(MERGE_ROW_INDEX_COLUMN));
    }
    // Without table ordering or partition keys, CoW range distribution uses
    // the original (file, position) pair. Hash distribution only needs the file.
    let scan = target_scan(plan)?;
    if !scan.row_level_options.unpartitioned_unsorted {
        return Ok(None);
    }
    let options = IcebergWriteOptions::resolve(session, target.options.clone())?;
    let mode = options.distribution_mode.as_ref().or_else(|| {
        scan.row_level_options
            .properties
            .get(distribution_mode_property(command))
    });
    Ok(mode
        .is_some_and(|value| value.eq_ignore_ascii_case("range"))
        .then_some(MERGE_ROW_INDEX_COLUMN))
}

pub(crate) fn validate_row_level_columns(
    input_schema: &DFSchemaRef,
    resolved_names: &[String],
    case_sensitive: bool,
) -> Result<()> {
    for column in [
        crate::row_lineage::ROW_ID_COLUMN,
        crate::row_lineage::LAST_UPDATED_SEQUENCE_COLUMN,
        MERGE_FILE_COLUMN,
        MERGE_ROW_INDEX_COLUMN,
        MERGE_SOURCE_METRIC_COLUMN,
        crate::row_level_metadata::MERGE_FILE_METADATA_COLUMN,
        crate::row_level_metadata::MERGE_PARTITION_SPEC_ID_COLUMN,
    ] {
        sail_logical_plan::row_level::validate_row_level_internal_columns(
            input_schema,
            resolved_names,
            column,
            None,
            case_sensitive,
        )?;
    }
    Ok(())
}

pub(crate) fn target_write_state(
    plan: &LogicalPlan,
    command: RowLevelCommand,
) -> Result<(RowLevelWriteMode, Option<i64>)> {
    let read_scan = target_scan(plan)?;
    Ok((
        read_scan.row_level_options.mode(command)?,
        read_scan
            .current_snapshot()
            .map(|snapshot| snapshot.snapshot_id()),
    ))
}

pub(crate) fn target_scan(plan: &LogicalPlan) -> Result<Arc<IcebergScan>> {
    let mut read_scan = None;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(source) = scan.source.downcast_ref::<IcebergTableSource>()
        {
            read_scan = Some(Arc::clone(source.scan()));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    read_scan.ok_or_else(|| {
        datafusion_common::plan_datafusion_err!("Missing Iceberg row-level target scan")
    })
}

pub(crate) fn select_candidate_files(plan: LogicalPlan, predicate: Expr) -> Result<LogicalPlan> {
    sail_logical_plan::row_level::map_target_table_source(plan, |source: &IcebergTableSource| {
        let scan = source
            .scan()
            .as_ref()
            .clone()
            .select_candidate_files(predicate.clone());
        Arc::new(IcebergTableSource::new(Arc::new(scan)))
    })
}

/// Retain every row of a touched file, including delete intents, and new inserts.
/// Changed rows sort before copies, so a running maximum selects whole files
/// without buffering every row in the execution partition.
pub(crate) fn select_copy_on_write_rows(plan: LogicalPlan) -> Result<LogicalPlan> {
    let columns = plan
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let touched = Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(Arc::new(AggregateUDF::from(Max::new()))),
        params: WindowFunctionParams {
            args: vec![col(OPERATION_COLUMN)],
            partition_by: vec![col(MERGE_FILE_COLUMN)],
            order_by: vec![col(OPERATION_COLUMN).sort(false, false)],
            window_frame: WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(datafusion_common::ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            ),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }));
    // All target intents other than Copy change a row. Metric/no-op rows are
    // absent from Iceberg's expansion; insert rows have a null file path.
    let window = LogicalPlanBuilder::from(plan)
        .window(vec![touched])?
        .build()?;
    let touched_column = window.schema().columns().pop().ok_or_else(|| {
        datafusion_common::internal_datafusion_err!("Missing Iceberg touched-file window column")
    })?;
    LogicalPlanBuilder::from(window)
        .filter(Expr::Column(touched_column).not_eq(lit(RowLevelOperationType::Copy.as_i32())))?
        .project(columns)?
        .build()
}

pub(crate) fn write_effects(
    plan: LogicalPlan,
) -> sail_logical_plan::row_level::RowLevelEffectPlans {
    sail_logical_plan::row_level::RowLevelEffectPlans::new(Some(Arc::new(plan)), None, None, None)
}

pub(crate) fn lineage_columns(plan: &LogicalPlan) -> Result<&'static [&'static str]> {
    Ok(if target_scan(plan)?.has_row_lineage() {
        &crate::row_lineage::LINEAGE_COLUMNS
    } else {
        &[]
    })
}
