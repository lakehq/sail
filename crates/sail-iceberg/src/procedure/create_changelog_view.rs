// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime};
use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference, plan_err};
use datafusion::execution::TaskContext;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, SubqueryAlias, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, cast, lit, when,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CreateTemporaryViewOptions;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use url::Url;

use super::arguments::{
    optional_bool, optional_string, optional_string_array, optional_string_map, required_string,
    table_name,
};
use super::table::{ProcedureTable, load_current_metadata};
use crate::datasource::changelog::{
    CHANGE_ORDINAL_COLUMN, CHANGE_TYPE_COLUMN, CHANGE_TYPE_DELETE, CHANGE_TYPE_INSERT,
    CHANGE_TYPE_UPDATE_AFTER, CHANGE_TYPE_UPDATE_BEFORE, ChangelogSnapshot, IcebergChangelogScan,
};
use crate::logical::IcebergChangelogTableSource;
use crate::spec::{Operation, Schema, TableMetadata};

#[derive(Debug, Default)]
struct ChangelogOptions {
    start_snapshot_id: Option<i64>,
    end_snapshot_id: Option<i64>,
    start_timestamp: Option<i64>,
    end_timestamp: Option<i64>,
}

impl ChangelogOptions {
    fn parse(options: Option<BTreeMap<String, String>>) -> Result<Self> {
        let mut parsed = Self::default();
        if let Some(options) = options {
            for (key, value) in options {
                match key.to_ascii_lowercase().as_str() {
                    "start-snapshot-id" => {
                        parsed.start_snapshot_id = Some(parse_snapshot_id(&key, &value)?);
                    }
                    "end-snapshot-id" => {
                        parsed.end_snapshot_id = Some(parse_snapshot_id(&key, &value)?);
                    }
                    "start-timestamp" => {
                        parsed.start_timestamp = Some(parse_timestamp_millis(&key, &value)?);
                    }
                    "end-timestamp" => {
                        parsed.end_timestamp = Some(parse_timestamp_millis(&key, &value)?);
                    }
                    _ => {}
                }
            }
        }
        if parsed.start_snapshot_id.is_some() && parsed.start_timestamp.is_some() {
            return plan_err!(
                "Cannot specify both 'start-snapshot-id' and 'start-timestamp' for create_changelog_view"
            );
        }
        if parsed.end_snapshot_id.is_some() && parsed.end_timestamp.is_some() {
            return plan_err!(
                "Cannot specify both 'end-snapshot-id' and 'end-timestamp' for create_changelog_view"
            );
        }
        if let (Some(start_ts), Some(end_ts)) = (parsed.start_timestamp, parsed.end_timestamp)
            && start_ts > end_ts
        {
            return plan_err!(
                "Invalid timestamp range: start-timestamp ({start_ts}) must not be greater than end-timestamp ({end_ts})"
            );
        }
        Ok(parsed)
    }
}

fn parse_snapshot_id(key: &str, value: &str) -> Result<i64> {
    value.trim().parse::<i64>().map_err(|error| {
        DataFusionError::Plan(format!("Invalid '{key}' option value '{value}': {error}"))
    })
}

fn parse_timestamp_millis(key: &str, value: &str) -> Result<i64> {
    let trimmed = value.trim();
    if let Ok(millis) = trimmed.parse::<i64>() {
        return Ok(millis);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Ok(dt.and_utc().timestamp_millis());
        }
    }
    plan_err!("Invalid '{key}' timestamp option value '{value}'")
}

pub(super) async fn execute(
    ctx: &TaskContext,
    table: &ProcedureTable,
    table_url: &Url,
    invocation: &LakeProcedureInvocation,
) -> Result<RecordBatch> {
    let raw_table_name = required_string(invocation, "table")?;
    let table_parts = table_name(&raw_table_name)?;
    let short_table_name = table_parts.last().cloned().ok_or_else(|| {
        DataFusionError::Plan("Missing table name for create_changelog_view".to_string())
    })?;

    let view_name = match optional_string(invocation, "changelog_view")? {
        Some(name) => {
            if name.trim().is_empty() {
                return plan_err!("changelog_view name must not be empty");
            }
            name
        }
        None => format!("{short_table_name}_changes"),
    };

    let options = ChangelogOptions::parse(optional_string_map(invocation, "options")?)?;
    let compute_updates_arg = optional_bool(invocation, "compute_updates")?;
    let remove_carryovers = optional_bool(invocation, "remove_carryovers")?.unwrap_or(true);
    let explicit_identifier_columns = optional_string_array(invocation, "identifier_columns")?;
    let net_changes = optional_bool(invocation, "net_changes")?.unwrap_or(false);

    let should_compute_updates = match compute_updates_arg {
        Some(value) => value,
        None => {
            !net_changes
                && explicit_identifier_columns
                    .as_ref()
                    .is_some_and(|cols| !cols.is_empty())
        }
    };

    if net_changes && should_compute_updates {
        return plan_err!("Not support net changes with update images");
    }

    let metadata = load_current_metadata(
        ctx,
        table_url,
        &table.table_properties,
        table.lakehouse_table(),
    )
    .await?;

    let current_schema = metadata
        .current_schema()
        .ok_or_else(|| DataFusionError::Plan("Iceberg table has no current schema".to_string()))?;
    let identifier_columns =
        resolve_identifier_columns(current_schema, explicit_identifier_columns.as_deref())?;

    if should_compute_updates && identifier_columns.is_empty() {
        return plan_err!("Cannot compute updates because there are no identifier columns");
    }

    let snapshots = resolve_changelog_snapshots(&metadata, &options)?;
    let scan = IcebergChangelogScan::try_new(table_url.as_str(), &metadata, snapshots)?;
    let data_column_names: Vec<String> = current_schema
        .fields()
        .iter()
        .map(|field| field.name.clone())
        .collect();

    let source = Arc::new(IcebergChangelogTableSource::new(Arc::new(scan)));
    let mut plan = LogicalPlanBuilder::scan(
        TableReference::Bare {
            table: view_name.clone().into(),
        },
        source,
        None,
    )?
    .build()?;

    if net_changes {
        plan = apply_net_changes(plan, &data_column_names)?;
    } else {
        if remove_carryovers {
            plan = apply_remove_carryovers(plan, &data_column_names)?;
        }
        if should_compute_updates {
            plan = apply_compute_updates(plan, &identifier_columns)?;
        }
    }

    let view_plan = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
        Arc::new(plan),
        TableReference::Bare {
            table: view_name.clone().into(),
        },
    )?);

    let manager = ctx.extension::<CatalogManager>()?;
    manager
        .create_temporary_view(
            &view_name,
            CreateTemporaryViewOptions {
                input: Arc::new(view_plan),
                columns: vec![],
                if_not_exists: false,
                replace: true,
                comment: None,
                properties: vec![],
                source: None,
            },
        )
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?;

    let schema = invocation.procedure.schema();
    RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(vec![view_name]))])
        .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))
}

fn resolve_identifier_columns(schema: &Schema, explicit: Option<&[String]>) -> Result<Vec<String>> {
    if let Some(explicit) = explicit
        && !explicit.is_empty()
    {
        let mut seen = HashSet::with_capacity(explicit.len());
        let mut resolved = Vec::with_capacity(explicit.len());
        for name in explicit {
            let field = schema
                .fields()
                .iter()
                .find(|field| field.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "Identifier column '{name}' does not exist in table schema"
                    ))
                })?;
            if seen.insert(field.name.to_ascii_lowercase()) {
                resolved.push(field.name.clone());
            }
        }
        return Ok(resolved);
    }

    let mut resolved = Vec::new();
    for field_id in schema.identifier_field_ids() {
        if let Some(field) = schema.fields().iter().find(|field| field.id == field_id) {
            resolved.push(field.name.clone());
        }
    }
    Ok(resolved)
}

fn find_snapshot(metadata: &TableMetadata, snapshot_id: i64) -> Option<&crate::spec::Snapshot> {
    metadata
        .snapshots
        .iter()
        .find(|snapshot| snapshot.snapshot_id == snapshot_id)
}

fn resolve_changelog_snapshots(
    metadata: &TableMetadata,
    options: &ChangelogOptions,
) -> Result<Vec<ChangelogSnapshot>> {
    let end_snapshot_id = if let Some(end_id) = options.end_snapshot_id {
        if find_snapshot(metadata, end_id).is_none() {
            return plan_err!("Cannot find snapshot with ID {end_id}");
        }
        Some(end_id)
    } else if let Some(end_ts) = options.end_timestamp {
        let Some(current_id) = metadata.current_snapshot_id else {
            return plan_err!("Cannot find a snapshot older than {end_ts}");
        };
        let chain = ancestor_snapshots(metadata, current_id)?;
        let found = chain
            .into_iter()
            .find(|snapshot| snapshot.timestamp_ms <= end_ts)
            .map(|snapshot| snapshot.snapshot_id);
        let Some(found_id) = found else {
            return plan_err!("Cannot find a snapshot older than {end_ts}");
        };
        Some(found_id)
    } else {
        metadata.current_snapshot_id
    };

    let Some(end_snapshot_id) = end_snapshot_id else {
        if let Some(start_id) = options.start_snapshot_id {
            return plan_err!("Cannot find snapshot with ID {start_id}");
        }
        return Ok(Vec::new());
    };

    // Ancestry chain ordered newest -> oldest: [end_snapshot, parent, ..., root]
    let chain = ancestor_snapshots(metadata, end_snapshot_id)?;

    let selected: Vec<&crate::spec::Snapshot> = if let Some(start_id) = options.start_snapshot_id {
        if find_snapshot(metadata, start_id).is_none() {
            return plan_err!("Cannot find snapshot with ID {start_id}");
        }
        let Some(pos) = chain.iter().position(|s| s.snapshot_id == start_id) else {
            return plan_err!(
                "Starting snapshot ({start_id}) is not an ancestor of ending snapshot ({end_snapshot_id})"
            );
        };
        // Exclusive of start_id, inclusive of end_snapshot_id -> oldest to newest
        chain[..pos].iter().rev().copied().collect()
    } else if let Some(start_ts) = options.start_timestamp {
        // Inclusive of snapshots with timestamp_ms >= start_ts -> oldest to newest
        chain
            .iter()
            .rev()
            .copied()
            .filter(|snapshot| snapshot.timestamp_ms >= start_ts)
            .collect()
    } else {
        // Full ancestry from oldest to end_snapshot_id
        chain.iter().rev().copied().collect()
    };

    let mut result = Vec::new();
    let mut ordinal: i32 = 0;
    for snapshot in selected {
        if snapshot.summary().operation == Operation::Replace {
            continue;
        }
        let parent_snapshot = snapshot
            .parent_snapshot_id()
            .and_then(|parent_id| find_snapshot(metadata, parent_id))
            .cloned();
        result.push(ChangelogSnapshot {
            change_ordinal: ordinal,
            snapshot: snapshot.clone(),
            parent_snapshot,
        });
        ordinal = ordinal.checked_add(1).ok_or_else(|| {
            DataFusionError::Plan("Changelog snapshot ordinal overflow".to_string())
        })?;
    }
    Ok(result)
}

fn ancestor_snapshots(
    metadata: &TableMetadata,
    start_id: i64,
) -> Result<Vec<&crate::spec::Snapshot>> {
    let mut ancestors = Vec::new();
    let mut visited = HashSet::new();
    let mut current = Some(start_id);
    while let Some(snapshot_id) = current {
        if !visited.insert(snapshot_id) {
            return plan_err!("Cyclic snapshot parent chain detected at snapshot {snapshot_id}");
        }
        let Some(snapshot) = find_snapshot(metadata, snapshot_id) else {
            break;
        };
        ancestors.push(snapshot);
        current = snapshot.parent_snapshot_id();
    }
    Ok(ancestors)
}

fn find_column(plan: &LogicalPlan, name: &str) -> Result<datafusion::common::Column> {
    plan.schema()
        .columns()
        .into_iter()
        .find(|column| column.name() == name)
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "Expected column '{name}' in changelog logical plan"
            ))
        })
}

fn full_partition_sum(arg: Expr, partition_by: Vec<Expr>) -> Expr {
    Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(sum_udaf()),
        params: WindowFunctionParams {
            args: vec![arg],
            partition_by,
            order_by: vec![],
            window_frame: WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::Following(ScalarValue::UInt64(None)),
            ),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }))
}

fn partition_row_number(partition_by: Vec<Expr>) -> Expr {
    Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
        params: WindowFunctionParams {
            args: vec![],
            partition_by,
            order_by: vec![],
            window_frame: WindowFrame::new(None),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }))
}

fn apply_remove_carryovers(plan: LogicalPlan, data_column_names: &[String]) -> Result<LogicalPlan> {
    let orig_columns: Vec<Expr> = plan
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let orig_len = orig_columns.len();
    let change_type_col = find_column(&plan, CHANGE_TYPE_COLUMN)?;
    let change_ordinal_col = find_column(&plan, CHANGE_ORDINAL_COLUMN)?;

    let mut partition_by = Vec::with_capacity(data_column_names.len() + 1);
    partition_by.push(Expr::Column(change_ordinal_col));
    for name in data_column_names {
        partition_by.push(Expr::Column(find_column(&plan, name)?));
    }

    let mut rn_partition_by = partition_by.clone();
    rn_partition_by.push(Expr::Column(change_type_col.clone()));

    let is_insert = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_INSERT)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;
    let is_delete = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_DELETE)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;

    let ins_count = full_partition_sum(is_insert, partition_by.clone());
    let del_count = full_partition_sum(is_delete, partition_by);
    let rn = partition_row_number(rn_partition_by);

    let windowed = LogicalPlanBuilder::from(plan)
        .window(vec![ins_count, del_count])?
        .window(vec![rn])?
        .build()?;
    let all_cols = windowed.schema().columns();
    let ins_count_col = all_cols[orig_len].clone();
    let del_count_col = all_cols[orig_len + 1].clone();
    let rn_col = all_cols[orig_len + 2].clone();

    let rn_i64 = cast(Expr::Column(rn_col), DataType::Int64);
    let keep = (Expr::Column(change_type_col.clone())
        .eq(lit(CHANGE_TYPE_INSERT))
        .and(rn_i64.clone().gt(Expr::Column(del_count_col))))
    .or(Expr::Column(change_type_col)
        .eq(lit(CHANGE_TYPE_DELETE))
        .and(rn_i64.gt(Expr::Column(ins_count_col))));

    LogicalPlanBuilder::from(windowed)
        .filter(keep)?
        .project(orig_columns)?
        .build()
}

fn apply_compute_updates(plan: LogicalPlan, identifier_columns: &[String]) -> Result<LogicalPlan> {
    let orig_columns = plan.schema().columns();
    let orig_len = orig_columns.len();
    let change_type_col = find_column(&plan, CHANGE_TYPE_COLUMN)?;
    let change_ordinal_col = find_column(&plan, CHANGE_ORDINAL_COLUMN)?;

    let mut partition_by = Vec::with_capacity(identifier_columns.len() + 1);
    partition_by.push(Expr::Column(change_ordinal_col));
    for name in identifier_columns {
        partition_by.push(Expr::Column(find_column(&plan, name)?));
    }

    let mut rn_partition_by = partition_by.clone();
    rn_partition_by.push(Expr::Column(change_type_col.clone()));

    let is_insert = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_INSERT)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;
    let is_delete = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_DELETE)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;

    let ins_count = full_partition_sum(is_insert, partition_by.clone());
    let del_count = full_partition_sum(is_delete, partition_by);
    let rn = partition_row_number(rn_partition_by);

    let windowed = LogicalPlanBuilder::from(plan)
        .window(vec![ins_count, del_count])?
        .window(vec![rn])?
        .build()?;
    let all_cols = windowed.schema().columns();
    let ins_count_col = all_cols[orig_len].clone();
    let del_count_col = all_cols[orig_len + 1].clone();
    let rn_col = all_cols[orig_len + 2].clone();

    let rn_i64 = cast(Expr::Column(rn_col), DataType::Int64);
    let updated_change_type = when(
        Expr::Column(change_type_col.clone())
            .eq(lit(CHANGE_TYPE_DELETE))
            .and(rn_i64.clone().lt_eq(Expr::Column(ins_count_col))),
        lit(CHANGE_TYPE_UPDATE_BEFORE),
    )
    .when(
        Expr::Column(change_type_col.clone())
            .eq(lit(CHANGE_TYPE_INSERT))
            .and(rn_i64.lt_eq(Expr::Column(del_count_col))),
        lit(CHANGE_TYPE_UPDATE_AFTER),
    )
    .otherwise(Expr::Column(change_type_col))?
    .alias(CHANGE_TYPE_COLUMN);

    let projection: Vec<Expr> = orig_columns
        .into_iter()
        .map(|col| {
            if col.name() == CHANGE_TYPE_COLUMN {
                updated_change_type.clone()
            } else {
                Expr::Column(col)
            }
        })
        .collect();

    LogicalPlanBuilder::from(windowed)
        .project(projection)?
        .build()
}

fn apply_net_changes(plan: LogicalPlan, data_column_names: &[String]) -> Result<LogicalPlan> {
    let orig_len = plan.schema().columns().len();
    let change_type_col = find_column(&plan, CHANGE_TYPE_COLUMN)?;

    let mut partition_by = Vec::with_capacity(data_column_names.len());
    for name in data_column_names {
        partition_by.push(Expr::Column(find_column(&plan, name)?));
    }

    let mut rn_partition_by = partition_by.clone();
    rn_partition_by.push(Expr::Column(change_type_col.clone()));

    let is_insert = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_INSERT)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;
    let is_delete = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_DELETE)),
        lit(1i64),
    )
    .otherwise(lit(0i64))?;

    let ins_count = full_partition_sum(is_insert, partition_by.clone());
    let del_count = full_partition_sum(is_delete, partition_by);
    let rn = partition_row_number(rn_partition_by);

    let windowed = LogicalPlanBuilder::from(plan)
        .window(vec![ins_count, del_count])?
        .window(vec![rn])?
        .build()?;
    let all_cols = windowed.schema().columns();
    let ins_count_col = all_cols[orig_len].clone();
    let del_count_col = all_cols[orig_len + 1].clone();
    let rn_col = all_cols[orig_len + 2].clone();

    let rn_i64 = cast(Expr::Column(rn_col), DataType::Int64);
    let keep = (Expr::Column(change_type_col.clone())
        .eq(lit(CHANGE_TYPE_INSERT))
        .and(rn_i64.clone().gt(Expr::Column(del_count_col))))
    .or(Expr::Column(change_type_col.clone())
        .eq(lit(CHANGE_TYPE_DELETE))
        .and(rn_i64.gt(Expr::Column(ins_count_col))));

    let mut projection = Vec::with_capacity(data_column_names.len() + 1);
    for name in data_column_names {
        projection.push(Expr::Column(find_column(&windowed, name)?));
    }
    projection.push(Expr::Column(change_type_col));

    LogicalPlanBuilder::from(windowed)
        .filter(keep)?
        .project(projection)?
        .build()
}
