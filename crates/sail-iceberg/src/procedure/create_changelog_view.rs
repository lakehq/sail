// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue, TableReference, plan_err};
use datafusion::execution::TaskContext;
use datafusion::functions::core::expr_fn::get_field;
use datafusion::functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion_expr::expr::{WindowFunction, WindowFunctionParams};
use datafusion_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, SubqueryAlias, WindowFrame, WindowFrameBound,
    WindowFrameUnits, WindowFunctionDefinition, cast, lit, when,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CreateTemporaryViewOptions;
use sail_common::datetime::parse::{TimestampParseOptions, parse_iso_timestamp_ticks};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakeprocedure::LakeProcedureInvocation;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;
use sail_function::scalar::map::canonicalize_map::CanonicalizeMap;
use sail_function::scalar::misc::raise_error::RaiseError;
use url::Url;

use super::arguments::{
    optional_bool, optional_string, optional_string_array, optional_string_map, required_string,
    table_name,
};
use super::snapshot::operation::main_snapshot_id;
use super::table::{ProcedureTable, load_current_metadata};
use crate::datasource::changelog::{
    CHANGE_ORDINAL_COLUMN, CHANGE_TYPE_COLUMN, CHANGE_TYPE_DELETE, CHANGE_TYPE_INSERT,
    CHANGE_TYPE_UPDATE_AFTER, CHANGE_TYPE_UPDATE_BEFORE, ChangelogSnapshot, IcebergChangelogScan,
};
use crate::logical::IcebergChangelogTableSource;
use crate::options::snapshot_selector;
use crate::spec::types::{NestedFieldRef, Type};
use crate::spec::{Operation, Schema, TableMetadata};

#[derive(Debug, Default)]
struct ChangelogOptions {
    start_snapshot_id: Option<i64>,
    end_snapshot_id: Option<i64>,
    start_timestamp: Option<i64>,
    end_timestamp: Option<i64>,
}

impl ChangelogOptions {
    fn parse(
        options: Option<BTreeMap<String, String>>,
        session_tz: &SparkTimeZone,
    ) -> Result<Self> {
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
                        parsed.start_timestamp =
                            Some(parse_changelog_timestamp(&key, &value, session_tz)?);
                    }
                    "end-timestamp" => {
                        parsed.end_timestamp =
                            Some(parse_changelog_timestamp(&key, &value, session_tz)?);
                    }
                    name if snapshot_selector(name).is_some() => {
                        return plan_err!(
                            "Cannot use snapshot selector '{key}' for changelog scans"
                        );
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
            && start_ts >= end_ts
        {
            return plan_err!(
                "Invalid timestamp range: start-timestamp ({start_ts}) must be earlier than end-timestamp ({end_ts})"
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

fn parse_changelog_timestamp(key: &str, value: &str, session_tz: &SparkTimeZone) -> Result<i64> {
    let trimmed = value.trim();
    if let Ok(millis) = trimmed.parse::<i64>() {
        return Ok(millis);
    }
    if let Ok(millis) = parse_iso_timestamp_ticks(
        trimmed,
        TimeUnit::Millisecond,
        true,
        session_tz,
        TimestampParseOptions {
            allow_tz_for_ntz: true,
            allow_just_time: false,
            ..Default::default()
        },
    ) {
        return Ok(millis);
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
            let parts = table_name(&name)?;
            match parts.as_slice() {
                [single] if !single.trim().is_empty() => single.clone(),
                _ => {
                    return plan_err!(
                        "changelog_view must be a single-part temporary view name: '{name}'"
                    );
                }
            }
        }
        None => format!("{short_table_name}_changes"),
    };

    let session_tz = session_spark_time_zone(ctx.session_config().options());
    let options =
        ChangelogOptions::parse(optional_string_map(invocation, "options")?, &session_tz)?;
    let compute_updates_arg = optional_bool(invocation, "compute_updates")?;
    let remove_carryovers = optional_bool(invocation, "remove_carryovers")?.unwrap_or(true);
    let explicit_identifier_columns = optional_string_array(invocation, "identifier_columns")?;
    let net_changes = optional_bool(invocation, "net_changes")?.unwrap_or(false);

    let should_compute_updates =
        compute_updates_arg.unwrap_or(explicit_identifier_columns.is_some());

    if net_changes && should_compute_updates {
        return plan_err!("Not support net changes with update images");
    }

    crate::lake_source::validate_iceberg_read_lakehouse_context(table.lakehouse_table())?;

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
    let root = crate::table::metadata_root_on_other_authority(table_url, &metadata.location);
    let scan = IcebergChangelogScan::try_new(
        root.as_ref().unwrap_or(table_url).as_str(),
        &metadata,
        snapshots,
    )?;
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

    if remove_carryovers || net_changes {
        plan = apply_remove_carryovers(plan, &data_column_names)?;
    }
    if net_changes {
        plan = apply_net_changes(plan, &data_column_names)?;
    } else if should_compute_updates {
        plan = apply_compute_updates(plan, &identifier_columns)?;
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

fn resolve_identifier_columns(
    schema: &Schema,
    explicit: Option<&[String]>,
) -> Result<Vec<Vec<String>>> {
    if let Some(explicit) = explicit {
        let mut seen: HashSet<Vec<String>> = HashSet::with_capacity(explicit.len());
        let mut resolved = Vec::with_capacity(explicit.len());
        for name in explicit {
            let path = resolve_field_path_by_name(schema.fields(), name)?;
            if seen.insert(path.clone()) {
                resolved.push(path);
            }
        }
        return Ok(resolved);
    }

    let mut seen: HashSet<i32> = HashSet::new();
    let mut resolved = Vec::new();
    for field_id in schema.identifier_field_ids() {
        if !seen.insert(field_id) {
            continue;
        }
        let Some(path) = resolve_field_path_by_id(schema.fields(), field_id) else {
            return plan_err!(
                "Table identifier field ID {field_id} does not exist in current schema"
            );
        };
        resolved.push(path);
    }
    Ok(resolved)
}

fn resolve_field_path_by_id(fields: &[NestedFieldRef], target_id: i32) -> Option<Vec<String>> {
    for field in fields {
        if field.id == target_id {
            return Some(vec![field.name.clone()]);
        }
        if let Type::Struct(struct_type) = field.field_type.as_ref()
            && let Some(mut nested) = resolve_field_path_by_id(struct_type.fields(), target_id)
        {
            let mut path = Vec::with_capacity(nested.len() + 1);
            path.push(field.name.clone());
            path.append(&mut nested);
            return Some(path);
        }
    }
    None
}

fn match_field_at_level<'a>(
    fields: &'a [NestedFieldRef],
    segment: &str,
    full_name: &str,
) -> Result<Option<&'a NestedFieldRef>> {
    if let Some(exact) = fields.iter().find(|field| field.name == segment) {
        return Ok(Some(exact));
    }
    let mut matches = fields
        .iter()
        .filter(|field| field.name.eq_ignore_ascii_case(segment));
    let Some(first) = matches.next() else {
        return Ok(None);
    };
    if matches.next().is_some() {
        return plan_err!(
            "Ambiguous identifier column '{full_name}': multiple fields match '{segment}' case-insensitively"
        );
    }
    Ok(Some(first))
}

fn resolve_field_path_by_name(fields: &[NestedFieldRef], name: &str) -> Result<Vec<String>> {
    resolve_field_path_by_name_inner(fields, name, name)?.ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Identifier column '{name}' does not exist in table schema"
        ))
    })
}

fn resolve_field_path_by_name_inner(
    fields: &[NestedFieldRef],
    name: &str,
    full_name: &str,
) -> Result<Option<Vec<String>>> {
    // Prefer a direct field match at this level (handles exact names and names containing dots).
    if let Some(field) = match_field_at_level(fields, name, full_name)? {
        return Ok(Some(vec![field.name.clone()]));
    }
    // Otherwise split on '.' and traverse nested structs.
    for (idx, ch) in name.char_indices() {
        if ch != '.' {
            continue;
        }
        let prefix = &name[..idx];
        let rest = &name[idx + 1..];
        if rest.is_empty() {
            continue;
        }
        if let Some(field) = match_field_at_level(fields, prefix, full_name)?
            && let Type::Struct(struct_type) = field.field_type.as_ref()
            && let Some(mut nested) =
                resolve_field_path_by_name_inner(struct_type.fields(), rest, full_name)?
        {
            let mut path = Vec::with_capacity(nested.len() + 1);
            path.push(field.name.clone());
            path.append(&mut nested);
            return Ok(Some(path));
        }
    }
    Ok(None)
}

fn identifier_path_expr(plan: &LogicalPlan, path: &[String]) -> Result<Expr> {
    let (root, rest) = path.split_first().ok_or_else(|| {
        DataFusionError::Internal("Identifier column path must not be empty".to_string())
    })?;
    let mut expr = Expr::Column(find_column(plan, root)?);
    for segment in rest {
        expr = get_field(expr, segment.as_str());
    }
    Ok(expr)
}

fn resolve_changelog_snapshots(
    metadata: &TableMetadata,
    options: &ChangelogOptions,
) -> Result<Vec<ChangelogSnapshot>> {
    let snapshots_by_id: HashMap<i64, &crate::spec::Snapshot> = metadata
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.snapshot_id, snapshot))
        .collect();

    for id in [options.start_snapshot_id, options.end_snapshot_id]
        .into_iter()
        .flatten()
    {
        if !snapshots_by_id.contains_key(&id) {
            return plan_err!("Cannot find snapshot with ID {id}");
        }
    }

    // Changelog bounds follow the current ancestry, not the time-travel snapshot log.
    let current_snapshot_id = main_snapshot_id(metadata);
    let mut start_snapshot_id = options.start_snapshot_id;
    let mut end_snapshot_id = options.end_snapshot_id.or(current_snapshot_id);
    if options.start_timestamp.is_some() || options.end_timestamp.is_some() {
        let Some(current_id) = current_snapshot_id else {
            return Ok(Vec::new());
        };
        let ancestors = ancestor_snapshots(&snapshots_by_id, current_id)?;
        let Some(current) = ancestors.first() else {
            return plan_err!("Cannot find snapshot with ID {current_id}");
        };
        let at_or_before = |ts| {
            ancestors
                .iter()
                .find(|s| s.timestamp_ms <= ts)
                .map(|s| s.snapshot_id)
        };
        if let Some(start_ts) = options.start_timestamp {
            if start_ts > current.timestamp_ms {
                return Ok(Vec::new());
            }
            start_snapshot_id = at_or_before(start_ts);
            if start_snapshot_id.is_none()
                && ancestors
                    .last()
                    .is_some_and(|s| s.parent_snapshot_id().is_some())
            {
                return plan_err!("Cannot find a snapshot older than {start_ts}");
            }
        }
        if let Some(end_ts) = options.end_timestamp {
            end_snapshot_id = at_or_before(end_ts);
        } else if options.start_timestamp.is_some() && start_snapshot_id == end_snapshot_id {
            return plan_err!(
                "Starting snapshot (exclusive) must be a parent ancestor of the ending snapshot"
            );
        }
    }

    let Some(end_snapshot_id) = end_snapshot_id else {
        return Ok(Vec::new());
    };

    // Ancestry chain ordered newest -> oldest: [end_snapshot, parent, ..., root]
    let chain = ancestor_snapshots(&snapshots_by_id, end_snapshot_id)?;

    let selected: Vec<&crate::spec::Snapshot> = if let Some(start_id) = start_snapshot_id {
        let Some(pos) = chain.iter().position(|s| s.snapshot_id == start_id) else {
            return plan_err!(
                "Starting snapshot ({start_id}) is not an ancestor of ending snapshot ({end_snapshot_id})"
            );
        };
        // Exclusive of start_id, inclusive of end_snapshot_id -> oldest to newest
        chain[..pos].iter().rev().copied().collect()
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
            .and_then(|parent_id| snapshots_by_id.get(&parent_id).copied())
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

fn ancestor_snapshots<'a>(
    snapshots_by_id: &HashMap<i64, &'a crate::spec::Snapshot>,
    start_id: i64,
) -> Result<Vec<&'a crate::spec::Snapshot>> {
    let mut ancestors = Vec::new();
    let mut visited = HashSet::new();
    let mut current = Some(start_id);
    while let Some(snapshot_id) = current {
        if !visited.insert(snapshot_id) {
            return plan_err!("Cyclic snapshot parent chain detected at snapshot {snapshot_id}");
        }
        let Some(&snapshot) = snapshots_by_id.get(&snapshot_id) else {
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

fn partition_row_number(
    partition_by: Vec<Expr>,
    order_by: Vec<datafusion_expr::expr::Sort>,
) -> Expr {
    Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
        params: WindowFunctionParams {
            args: vec![],
            partition_by,
            order_by,
            window_frame: WindowFrame::new(None),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }))
}

fn comparison_key_expr(plan: &LogicalPlan, name: &str) -> Result<Expr> {
    let col = find_column(plan, name)?;
    let (_, field) = plan.schema().qualified_field_from_column(&col)?;
    let expr = Expr::Column(col);
    if CanonicalizeMap::contains_map(field.data_type()) {
        Ok(ScalarUDF::from(CanonicalizeMap::new()).call(vec![expr]))
    } else {
        Ok(expr)
    }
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
        partition_by.push(comparison_key_expr(&plan, name)?);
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
    let rn = partition_row_number(rn_partition_by, vec![]);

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

fn apply_compute_updates(
    plan: LogicalPlan,
    identifier_columns: &[Vec<String>],
) -> Result<LogicalPlan> {
    let orig_columns = plan.schema().columns();
    let orig_len = orig_columns.len();
    let change_type_col = find_column(&plan, CHANGE_TYPE_COLUMN)?;
    let change_ordinal_col = find_column(&plan, CHANGE_ORDINAL_COLUMN)?;

    let mut partition_by = Vec::with_capacity(identifier_columns.len() + 1);
    partition_by.push(Expr::Column(change_ordinal_col));
    for path in identifier_columns {
        partition_by.push(identifier_path_expr(&plan, path)?);
    }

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

    let windowed = LogicalPlanBuilder::from(plan)
        .window(vec![ins_count, del_count])?
        .build()?;
    let all_cols = windowed.schema().columns();
    let ins_count_col = all_cols[orig_len].clone();
    let del_count_col = all_cols[orig_len + 1].clone();

    let ambiguous_update = Expr::Column(del_count_col.clone())
        .gt(lit(0i64))
        .and(Expr::Column(ins_count_col.clone()).gt(lit(0i64)))
        .and(
            Expr::Column(del_count_col.clone())
                .gt(lit(1i64))
                .or(Expr::Column(ins_count_col.clone()).gt(lit(1i64))),
        );
    let raise_ambiguous = cast(
        ScalarUDF::from(RaiseError::new()).call(vec![lit(
            "Cannot compute updates because there are multiple rows with the same identifier in the same snapshot",
        )]),
        DataType::Utf8,
    );

    let updated_change_type = when(ambiguous_update, raise_ambiguous)
        .when(
            Expr::Column(change_type_col.clone())
                .eq(lit(CHANGE_TYPE_DELETE))
                .and(Expr::Column(ins_count_col).eq(lit(1i64))),
            lit(CHANGE_TYPE_UPDATE_BEFORE),
        )
        .when(
            Expr::Column(change_type_col.clone())
                .eq(lit(CHANGE_TYPE_INSERT))
                .and(Expr::Column(del_count_col).eq(lit(1i64))),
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
    let orig_columns: Vec<Expr> = plan
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let orig_len = orig_columns.len();
    let change_type_col = find_column(&plan, CHANGE_TYPE_COLUMN)?;
    let change_ordinal_col = find_column(&plan, CHANGE_ORDINAL_COLUMN)?;

    let mut partition_by = Vec::with_capacity(data_column_names.len());
    for name in data_column_names {
        partition_by.push(comparison_key_expr(&plan, name)?);
    }

    // Assign a deterministic per-partition chronological sequence number so that
    // running balance and suffix min/max evaluate in the exact same row order even
    // when multiple identical rows share the same _change_ordinal.
    let seq_expr = partition_row_number(
        partition_by.clone(),
        vec![Expr::Column(change_ordinal_col.clone()).sort(true, false)],
    );
    let with_seq = LogicalPlanBuilder::from(plan)
        .window(vec![seq_expr])?
        .build()?;
    let seq_col = with_seq.schema().columns()[orig_len].clone();

    let delta = when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_INSERT)),
        lit(1i64),
    )
    .when(
        Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_DELETE)),
        lit(-1i64),
    )
    .otherwise(lit(0i64))?;

    let chrono_order = vec![
        Expr::Column(change_ordinal_col).sort(true, false),
        Expr::Column(seq_col).sort(true, false),
    ];

    let running_balance = Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(sum_udaf()),
        params: WindowFunctionParams {
            args: vec![delta.clone()],
            partition_by: partition_by.clone(),
            order_by: chrono_order.clone(),
            window_frame: WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                WindowFrameBound::CurrentRow,
            ),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }));
    let total_balance = full_partition_sum(delta, partition_by.clone());

    let with_balance = LogicalPlanBuilder::from(with_seq)
        .window(vec![running_balance])?
        .window(vec![total_balance])?
        .build()?;
    let balance_cols = with_balance.schema().columns();
    let running_balance_col = balance_cols[orig_len + 1].clone();
    let total_balance_col = balance_cols[orig_len + 2].clone();

    // Chronological LIFO cancellation:
    // - When total_balance > 0, an INSERT at running balance b > 0 survives iff the running
    //   balance never drops below b afterward (suffix_min >= b).
    // - When total_balance < 0, a DELETE at running balance b < 0 survives iff the running
    //   balance never rises above b afterward (suffix_max <= b).
    // This retains the earliest surviving row for duplicate inserts/deletes while resetting
    // whenever a chronological pair cancels back to zero (e.g., INSERT -> DELETE -> INSERT).
    let suffix_frame = WindowFrame::new_bounds(
        WindowFrameUnits::Rows,
        WindowFrameBound::CurrentRow,
        WindowFrameBound::Following(ScalarValue::UInt64(None)),
    );
    let suffix_min = Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(min_udaf()),
        params: WindowFunctionParams {
            args: vec![Expr::Column(running_balance_col.clone())],
            partition_by: partition_by.clone(),
            order_by: chrono_order.clone(),
            window_frame: suffix_frame.clone(),
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }));
    let suffix_max = Expr::WindowFunction(Box::new(WindowFunction {
        fun: WindowFunctionDefinition::AggregateUDF(max_udaf()),
        params: WindowFunctionParams {
            args: vec![Expr::Column(running_balance_col.clone())],
            partition_by,
            order_by: chrono_order,
            window_frame: suffix_frame,
            filter: None,
            null_treatment: None,
            distinct: false,
        },
    }));

    let windowed = LogicalPlanBuilder::from(with_balance)
        .window(vec![suffix_min, suffix_max])?
        .build()?;
    let all_cols = windowed.schema().columns();
    let suffix_min_col = all_cols[orig_len + 3].clone();
    let suffix_max_col = all_cols[orig_len + 4].clone();

    let keep_insert = Expr::Column(total_balance_col.clone())
        .gt(lit(0i64))
        .and(Expr::Column(change_type_col.clone()).eq(lit(CHANGE_TYPE_INSERT)))
        .and(Expr::Column(running_balance_col.clone()).gt(lit(0i64)))
        .and(Expr::Column(suffix_min_col).gt_eq(Expr::Column(running_balance_col.clone())));
    let keep_delete = Expr::Column(total_balance_col)
        .lt(lit(0i64))
        .and(Expr::Column(change_type_col).eq(lit(CHANGE_TYPE_DELETE)))
        .and(Expr::Column(running_balance_col.clone()).lt(lit(0i64)))
        .and(Expr::Column(suffix_max_col).lt_eq(Expr::Column(running_balance_col)));

    LogicalPlanBuilder::from(windowed)
        .filter(keep_insert.or(keep_delete))?
        .project(orig_columns)?
        .build()
}
