// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::common::{
    Column as LogicalColumn, DataFusionError, Result, ScalarValue, ToDFSchema,
};
use datafusion::logical_expr::expr::{Case, Cast, ScalarFunction};
use datafusion::logical_expr::{Expr, ScalarUDF};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexRequirement, PhysicalExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_functions_nested::extract::array_element_udf;
use datafusion_functions_nested::map_extract::map_extract_udf;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use url::Url;

use super::context::PlannerContext;
use super::log_scan::{
    DeltaLogDatasourceScans, LogScanOptions, build_delta_log_datasource_scans_with_options,
};
use super::log_segment::{LogSegmentFiles, LogSegmentResolveOptions, resolve_log_segment_files};
use crate::checkpoint::LEGACY_INT96_CUTOFF_MICROS;
use crate::datasource::{
    COMMIT_TIMESTAMP_COLUMN, COMMIT_VERSION_COLUMN, PATH_COLUMN, simplify_expr,
};
use crate::options::DeltaLogReplayStrategy;
use crate::physical_plan::{
    COL_LOG_IS_REMOVE, COL_LOG_STATS_PARSED, COL_LOG_VERSION, COL_REPLAY_PATH, DeltaCommitExec,
    DeltaLogReplayExec, DeltaPathKey, DeltaWriterExec, DeltaWriterExecOptions, create_projection,
    create_sort,
};
use crate::schema::PhysicalPartitionColumn;
use crate::spec::fields::{
    DV_FIELD_OFFSET, DV_FIELD_PATH_OR_INLINE_DV, DV_FIELD_STORAGE_TYPE, FIELD_NAME_DELETION_VECTOR,
    FIELD_NAME_MODIFICATION_TIME, FIELD_NAME_PATH, FIELD_NAME_SIZE, FIELD_NAME_STATS,
    FIELD_NAME_STATS_PARSED,
};
use crate::table::DeltaSnapshot;

/// Options that control what the log replay pipeline materializes as payload columns.
///
/// This is intentionally kept small: it is primarily used to avoid scanning/transporting
/// `stats_json` unless downstream pruning (data skipping) actually needs it.
#[derive(Debug, Clone)]
pub struct LogReplayOptions {
    /// Whether to include `stats_json` in the replay output (as a Utf8 column).
    pub include_stats_json: bool,
    /// Whether to carry Add-action metadata fields needed to faithfully re-emit an Add action.
    pub include_extended_add_metadata: bool,
    /// Optional inclusive log version range for commit JSON files.
    pub commit_version_range: Option<(i64, i64)>,
    /// Optional metadata-stage filter applied after log replay.
    pub log_filter: Option<LogReplayFilter>,
    /// Optional predicate pushed down to checkpoint parquet scan.
    pub parquet_predicate: Option<Arc<dyn PhysicalExpr>>,
}

#[derive(Debug, Clone)]
pub struct LogReplayFilter {
    pub predicate: Arc<dyn PhysicalExpr>,
    pub table_schema: SchemaRef,
}

fn utf8_literal(value: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(Some(value.to_string())), None)
}

fn struct_field_expr(struct_expr: Expr, field_name: &str) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        datafusion::functions::core::get_field(),
        vec![struct_expr, utf8_literal(field_name)],
    ))
}

fn concat_utf8(args: Vec<Expr>) -> Expr {
    Expr::ScalarFunction(ScalarFunction::new_udf(
        datafusion::functions::string::concat(),
        args,
    ))
}

fn legacy_int96_cutoff_literal(data_type: &DataType) -> Option<Expr> {
    let scalar = match data_type {
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            ScalarValue::TimestampMicrosecond(Some(LEGACY_INT96_CUTOFF_MICROS), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            ScalarValue::TimestampMillisecond(Some(LEGACY_INT96_CUTOFF_MICROS / 1_000), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Second, tz) => {
            ScalarValue::TimestampSecond(Some(LEGACY_INT96_CUTOFF_MICROS / 1_000_000), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let nanos = LEGACY_INT96_CUTOFF_MICROS.checked_mul(1_000)?;
            ScalarValue::TimestampNanosecond(Some(nanos), tz.clone())
        }
        _ => return None,
    };
    Some(Expr::Literal(scalar, None))
}

/// Nulls out legacy-calendar Spark INT96 bounds before 1900-01-02T00:00:00Z in `stats_parsed`
/// so metadata-as-data log replay matches `checkpoint::legacy_int96::null_legacy_int96_stats`.
fn null_legacy_int96_stats_expr(expr: Expr, data_type: &DataType, paths: &[&[String]]) -> Expr {
    if paths.is_empty() {
        return expr;
    }
    if paths.iter().any(|path| path.is_empty()) {
        let Some(cutoff) = legacy_int96_cutoff_literal(data_type) else {
            return expr;
        };
        return Expr::Case(Case::new(
            None,
            vec![(Box::new(expr.clone().gt_eq(cutoff)), Box::new(expr))],
            None,
        ));
    }
    let DataType::Struct(fields) = data_type else {
        return expr;
    };
    let has_matching_child = fields.iter().any(|field| {
        paths
            .iter()
            .any(|path| path.first().map(String::as_str) == Some(field.name().as_str()))
    });
    if !has_matching_child || fields.iter().any(|field| field.name().is_empty()) {
        return expr;
    }
    let mut args = Vec::with_capacity(fields.len().saturating_mul(2));
    for field in fields {
        let child_expr = struct_field_expr(expr.clone(), field.name());
        let child_paths: Vec<&[String]> = paths
            .iter()
            .filter_map(|path| match path.split_first() {
                Some((head, rest)) if head == field.name() => Some(rest),
                _ => None,
            })
            .collect();
        let rewritten = null_legacy_int96_stats_expr(child_expr, field.data_type(), &child_paths);
        args.push(utf8_literal(field.name()));
        args.push(rewritten);
    }
    let rebuilt = Expr::ScalarFunction(ScalarFunction::new_udf(
        datafusion::functions::core::named_struct(),
        args,
    ));
    Expr::Case(Case::new(
        None,
        vec![(Box::new(expr.is_not_null()), Box::new(rebuilt))],
        None,
    ))
}

fn first_matching_field<'a>(fields: &Fields, names: &'a [&str]) -> Option<&'a str> {
    names
        .iter()
        .copied()
        .find(|name| fields.iter().any(|field| field.name() == *name))
}

fn action_replay_key_expr(
    action_expr: Expr,
    action_is_not_null: Expr,
    action_fields: &Fields,
) -> Result<Expr> {
    let path = Expr::Cast(Cast::new(
        Box::new(struct_field_expr(action_expr.clone(), FIELD_NAME_PATH)),
        DataType::Utf8,
    ));
    // Normalize the comparison key before partitioning, sorting, or hashing.
    // The Add payload below continues to carry its original URI spelling.
    let path = Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(DeltaPathKey::default())),
        vec![path],
    ));
    let path_bytes = Expr::ScalarFunction(ScalarFunction::new_udf(
        datafusion::functions::string::octet_length(),
        vec![path.clone()],
    ));
    let path_bytes = Expr::Cast(Cast::new(Box::new(path_bytes), DataType::Utf8));

    let dv_identity = if let Some(dv_field_name) = first_matching_field(
        action_fields,
        &[FIELD_NAME_DELETION_VECTOR, "deletion_vector"],
    ) {
        let dv_field = action_fields
            .iter()
            .find(|field| field.name() == dv_field_name)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "deletion vector field '{dv_field_name}' disappeared from action schema"
                ))
            })?;
        let DataType::Struct(dv_fields) = dv_field.data_type() else {
            return Err(DataFusionError::Plan(format!(
                "log replay expects '{dv_field_name}' to be Struct, got {}",
                dv_field.data_type()
            )));
        };
        let storage_type_field =
            first_matching_field(dv_fields, &[DV_FIELD_STORAGE_TYPE, "storage_type"]).ok_or_else(
                || DataFusionError::Plan("deletion vector is missing storageType".to_string()),
            )?;
        let path_or_inline_field = first_matching_field(
            dv_fields,
            &[DV_FIELD_PATH_OR_INLINE_DV, "path_or_inline_dv"],
        )
        .ok_or_else(|| {
            DataFusionError::Plan("deletion vector is missing pathOrInlineDv".to_string())
        })?;

        let dv_expr = struct_field_expr(action_expr.clone(), dv_field_name);
        let storage_type = Expr::Cast(Cast::new(
            Box::new(struct_field_expr(dv_expr.clone(), storage_type_field)),
            DataType::Utf8,
        ));
        let path_or_inline = Expr::Cast(Cast::new(
            Box::new(struct_field_expr(dv_expr.clone(), path_or_inline_field)),
            DataType::Utf8,
        ));
        let offset_suffix =
            if let Some(offset_field) = first_matching_field(dv_fields, &[DV_FIELD_OFFSET]) {
                let offset = struct_field_expr(dv_expr.clone(), offset_field);
                Expr::Case(Case::new(
                    None,
                    vec![(
                        Box::new(offset.clone().is_not_null()),
                        Box::new(concat_utf8(vec![
                            utf8_literal("@"),
                            Expr::Cast(Cast::new(Box::new(offset), DataType::Utf8)),
                        ])),
                    )],
                    Some(Box::new(utf8_literal(""))),
                ))
            } else {
                utf8_literal("")
            };
        let unique_id = concat_utf8(vec![storage_type, path_or_inline, offset_suffix]);
        Expr::Case(Case::new(
            None,
            vec![(
                Box::new(action_is_not_null.clone().and(dv_expr.is_not_null())),
                Box::new(concat_utf8(vec![utf8_literal("1:"), unique_id])),
            )],
            Some(Box::new(utf8_literal("0"))),
        ))
    } else {
        utf8_literal("0")
    };

    // Length-prefix the path so the composite string remains injective even when a path contains
    // delimiter-like text. The resulting Utf8 value is opaque to Sort/Hash replay operators.
    let key = concat_utf8(vec![
        path_bytes,
        utf8_literal(":"),
        path,
        utf8_literal(":"),
        dv_identity,
    ]);
    Ok(Expr::Case(Case::new(
        None,
        vec![(Box::new(action_is_not_null), Box::new(key))],
        None,
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayPipelineMode {
    Sort,
    Hash,
    HashCommits,
}

fn select_replay_pipeline_mode(
    strategy: DeltaLogReplayStrategy,
    has_checkpoint: bool,
) -> ReplayPipelineMode {
    match strategy {
        DeltaLogReplayStrategy::Sort => ReplayPipelineMode::Sort,
        DeltaLogReplayStrategy::Hash if has_checkpoint => ReplayPipelineMode::Hash,
        DeltaLogReplayStrategy::Hash => ReplayPipelineMode::HashCommits,
        // Commit file count does not bound the number of actions or hash-table memory. Keep the
        // default path spill-friendly; hash replay remains available through the explicit Hash
        // strategy.
        DeltaLogReplayStrategy::Auto => ReplayPipelineMode::Sort,
    }
}

impl Default for LogReplayOptions {
    fn default() -> Self {
        Self {
            // Preserve current behavior: always project stats.
            include_stats_json: true,
            include_extended_add_metadata: false,
            commit_version_range: None,
            log_filter: None,
            parquet_predicate: None,
        }
    }
}

fn replay_output_schema(
    partition_columns: &[PhysicalPartitionColumn],
    include_stats_json: bool,
    include_extended_add_metadata: bool,
    include_row_tracking_metadata: bool,
) -> SchemaRef {
    let mut fields = vec![
        Field::new(PATH_COLUMN, DataType::Utf8, true),
        Field::new("size_bytes", DataType::Int64, true),
        Field::new("modification_time", DataType::Int64, true),
        Field::new(COMMIT_VERSION_COLUMN, DataType::Int64, true),
        Field::new(COMMIT_TIMESTAMP_COLUMN, DataType::Int64, true),
    ];
    for column in partition_columns {
        fields.push(Field::new(
            column.logical_name.clone(),
            DataType::Utf8,
            true,
        ));
    }
    if include_stats_json {
        fields.push(Field::new("stats_json", DataType::Utf8, true));
    }
    if include_extended_add_metadata {
        let map_entries = DataType::Struct(
            vec![
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(Field::new("value", DataType::Utf8, true)),
            ]
            .into(),
        );
        fields.push(Field::new(
            "tags",
            DataType::Map(Arc::new(Field::new("entries", map_entries, false)), false),
            true,
        ));
    }
    if include_extended_add_metadata || include_row_tracking_metadata {
        fields.push(Field::new("baseRowId", DataType::Int64, true));
        fields.push(Field::new("defaultRowCommitVersion", DataType::Int64, true));
    }
    if include_extended_add_metadata {
        fields.push(Field::new("clusteringProvider", DataType::Utf8, true));
    }
    Arc::new(Schema::new(fields))
}

/// Build the input of a `DeltaWriterExec`: group table partitions within each writer task.
///
/// Writer parallelism follows the input plan. `DeltaWriterExec` reports that it does not benefit
/// from input partitioning, so no partitions are manufactured for it, and no partition key
/// sharding is imposed either: several tasks may write into the same table partition directory
/// (file names are unique per writer). This can produce one final partial file per task for every
/// table partition the task touches.
///
/// `create_sort` locates partition columns positionally, assuming `create_projection` has already
/// moved them to the end of the schema, so the projection must stay ahead of the sort. With no
/// partition columns and no user sort order both layers degrade to an identity projection and a
/// sort on a literal, so they are skipped instead.
pub fn prepare_delta_writer_input(
    input: Arc<dyn ExecutionPlan>,
    partition_columns: &[String],
    sort_order: Option<LexRequirement>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if partition_columns.is_empty() && sort_order.is_none() {
        return Ok(input);
    }
    let plan = create_projection(input, partition_columns.to_vec())?;
    Ok(create_sort(plan, partition_columns.to_vec(), sort_order)?)
}

pub fn build_standard_write_layers(
    ctx: &PlannerContext<'_>,
    input: Arc<dyn ExecutionPlan>,
    sink_mode: &PhysicalSinkMode,
    sort_order: Option<LexRequirement>,
    original_schema: SchemaRef,
) -> Result<Arc<dyn ExecutionPlan>> {
    let plan = prepare_delta_writer_input(Arc::clone(&input), ctx.partition_columns(), sort_order)?;

    let writer_schema = plan.schema();
    let write_context = ctx.prepare_write_context(&writer_schema, sink_mode, None)?;
    let writer = Arc::new(DeltaWriterExec::new(
        plan,
        ctx.table_url().clone(),
        DeltaWriterExecOptions::from(ctx.options().clone())
            .with_generation_expressions(ctx.generation_expressions().clone())
            .with_identity_columns(ctx.identity_columns().clone()),
        ctx.metadata_configuration().clone(),
        ctx.partition_columns().to_vec(),
        sink_mode.clone(),
        ctx.table_exists(),
        writer_schema,
        write_context.clone(),
        ctx.lakehouse_table().cloned(),
    )?);

    // DeltaCommitExec is single-partition; gather writer partitions first.
    let writer: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(writer));

    Ok(Arc::new(
        DeltaCommitExec::new(
            writer,
            ctx.table_url().clone(),
            ctx.partition_columns().to_vec(),
            ctx.table_exists(),
            original_schema,
            sink_mode.clone(),
            ctx.options().user_metadata.clone(),
            write_context.commit_context.clone(),
            ctx.lakehouse_table().cloned(),
        )
        .with_output(ctx.config().output),
    ))
}

pub fn align_schemas_for_union(
    new_data_plan: Arc<dyn ExecutionPlan>,
    old_data_plan: Arc<dyn ExecutionPlan>,
) -> Result<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
    let new_schema = new_data_plan.schema();
    let old_schema = old_data_plan.schema();

    if new_schema.fields().len() != old_schema.fields().len() {
        return Err(DataFusionError::Plan(
            "Schema mismatch between new and old data - schema evolution not yet implemented"
                .to_string(),
        ));
    }

    let mut new_projections = Vec::new();
    let mut old_projections = Vec::new();

    for (i, field) in new_schema.fields().iter().enumerate() {
        new_projections.push((
            Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>,
            field.name().clone(),
        ));

        if let Some((old_idx, _)) = old_schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, old_field)| old_field.name() == field.name())
        {
            old_projections.push((
                Arc::new(Column::new(field.name(), old_idx)) as Arc<dyn PhysicalExpr>,
                field.name().clone(),
            ));
        } else {
            return Err(DataFusionError::Plan(format!(
                "Field '{}' not found in old data schema",
                field.name()
            )));
        }
    }

    let aligned_new = Arc::new(ProjectionExec::try_new(new_projections, new_data_plan)?);
    let aligned_old = Arc::new(ProjectionExec::try_new(old_projections, old_data_plan)?);

    Ok((aligned_new, aligned_old))
}

/// Build the standard log replay pipeline:
/// `Union(DataSourceExec)` -> `Projection(payload + replay_keys)` -> `Repartition(Hash replay_path)`
/// -> `[optional Sort(replay_path, log_version desc, preserve_partitioning)]`
/// -> `DeltaLogReplayExec`.
pub async fn build_log_replay_pipeline(
    ctx: &PlannerContext<'_>,
    snapshot: &DeltaSnapshot,
) -> Result<Arc<dyn ExecutionPlan>> {
    build_log_replay_pipeline_with_options(ctx, snapshot, LogReplayOptions::default()).await
}

/// Same as [`build_log_replay_pipeline`], but allows controlling projected payload columns.
pub async fn build_log_replay_pipeline_with_options(
    ctx: &PlannerContext<'_>,
    snapshot: &DeltaSnapshot,
    options: LogReplayOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    // The Remove action of a file keeps the row tracking information of its Add action.
    // Project only the row tracking columns unless the caller explicitly requested extended
    // Add metadata (tags and clusteringProvider).
    let include_row_tracking_metadata = options.include_extended_add_metadata
        || snapshot
            .protocol()
            .supports_writer_feature(&crate::spec::TableFeature::RowTracking);
    let version = snapshot.version();
    let log_segment_files = resolve_log_segment_files(
        ctx,
        version,
        LogSegmentResolveOptions {
            commit_version_range: options.commit_version_range,
        },
        snapshot.load_config().catalog_managed_commits.as_ref(),
    )
    .await?;
    build_log_replay_pipeline_with_files(
        ctx,
        ctx.table_url().clone(),
        version,
        snapshot.physical_partition_columns(),
        log_segment_files,
        options,
        include_row_tracking_metadata,
    )
    .await
}

async fn build_log_replay_pipeline_with_files(
    ctx: &PlannerContext<'_>,
    table_url: Url,
    version: i64,
    partition_columns: Vec<PhysicalPartitionColumn>,
    log_segment_files: LogSegmentFiles,
    options: LogReplayOptions,
    include_row_tracking_metadata: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let log_scan_options = LogScanOptions {
        projection: Some(vec!["add".to_string(), "remove".to_string()]),
        parquet_predicate: options.parquet_predicate,
    };
    let DeltaLogDatasourceScans {
        checkpoint_scan: checkpoint_scan_opt,
        commit_scan: commit_scan_opt,
        checkpoint_files,
        commit_files,
        legacy_int96_stats_paths,
    } = build_delta_log_datasource_scans_with_options(
        ctx,
        log_segment_files.checkpoint_files,
        log_segment_files.commit_files,
        log_segment_files.sidecar_files,
        log_scan_options,
    )
    .await?;

    // Projection#1: build a compact log scan schema for streaming replay.
    //
    // - replay_path is the Delta logical-file identity (path plus optional deletion-vector ID)
    // - is_remove  = remove_struct IS NOT NULL AND add_struct IS NULL
    // - __sail_delta_log_version is passed through from the scan as a partition column
    // - payload columns are extracted up-front so the sort/replay does not carry wide structs
    let input_schema = checkpoint_scan_opt
        .as_ref()
        .map(|p| p.schema())
        .or_else(|| commit_scan_opt.as_ref().map(|p| p.schema()))
        .ok_or_else(|| {
            DataFusionError::Plan(
                "no _delta_log scans available to build replay pipeline".to_string(),
            )
        })?;
    let log_version_idx = input_schema.index_of(COL_LOG_VERSION)?;
    let df_schema = input_schema.clone().to_dfschema()?;
    let simplify = |expr: Expr| simplify_expr(ctx.session(), &df_schema, expr);

    if input_schema.field_with_name("add").is_err() {
        // Some tables/log ranges contain only metadata/protocol/remove actions.
        // Without any `add` payload there are no data files to replay.
        let replay: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::empty::EmptyExec::new(replay_output_schema(
                &partition_columns,
                options.include_stats_json,
                options.include_extended_add_metadata,
                include_row_tracking_metadata,
            )),
        );

        let replay: Arc<dyn ExecutionPlan> = if let Some(filter) = options.log_filter {
            let adapter_factory = Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {});
            let adapter = adapter_factory
                .create(filter.table_schema, replay.schema())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let adapted = adapter
                .rewrite(filter.predicate)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Arc::new(FilterExec::try_new(adapted, replay)?)
        } else {
            replay
        };

        return Ok(replay);
    }

    let col_expr = |name: &str| Expr::Column(LogicalColumn::new_unqualified(name));
    let lit_str = |s: &str| Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None);
    let lit_i64 = |v: i64| Expr::Literal(ScalarValue::Int64(Some(v)), None);
    let lit_bool = |v: bool| Expr::Literal(ScalarValue::Boolean(Some(v)), None);
    let lit_utf8_null = || Expr::Literal(ScalarValue::Utf8(None), None);
    let get_field_expr = |struct_expr: Expr, field_name: &str| {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            datafusion::functions::core::get_field(),
            vec![struct_expr, lit_str(field_name)],
        ))
    };
    let guard_with = |cond: Expr, then_expr: Expr| {
        Expr::Case(Case::new(
            None,
            vec![(Box::new(cond), Box::new(then_expr))],
            None,
        ))
    };

    // `add` is required for replay payload extraction.
    let add_col_expr = col_expr("add");
    let has_remove_column = input_schema.field_with_name("remove").is_ok();

    let add_is_not_null = add_col_expr.clone().is_not_null();
    let remove_col_expr = has_remove_column.then(|| col_expr("remove"));
    let remove_is_not_null = remove_col_expr
        .as_ref()
        .map(|e| e.clone().is_not_null())
        .unwrap_or_else(|| lit_bool(false));

    let add_field = input_schema.field_with_name("add")?;
    let add_struct_fields = match add_field.data_type() {
        DataType::Struct(fields) => fields,
        other => {
            return Err(DataFusionError::Plan(format!(
                "log replay expects 'add' to be Struct, got {other}"
            )));
        }
    };
    let remove_struct_fields = if has_remove_column {
        let remove_field = input_schema.field_with_name("remove")?;
        match remove_field.data_type() {
            DataType::Struct(fields) => Some(fields),
            other => {
                return Err(DataFusionError::Plan(format!(
                    "log replay expects 'remove' to be Struct, got {other}"
                )));
            }
        }
    } else {
        None
    };

    let add_key = action_replay_key_expr(
        add_col_expr.clone(),
        add_is_not_null.clone(),
        add_struct_fields,
    )?;
    let remove_key = match (remove_col_expr.as_ref(), remove_struct_fields) {
        (Some(remove), Some(fields)) => {
            action_replay_key_expr(remove.clone(), remove_is_not_null.clone(), fields)?
        }
        _ => lit_utf8_null(),
    };

    let replay_path = simplify(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(CoalesceFunc::new())),
        vec![add_key, remove_key],
    )))?;

    // Mark tombstones using the struct's own validity.
    let is_remove = simplify(
        remove_is_not_null
            .clone()
            .and(Expr::Not(Box::new(add_is_not_null.clone()))),
    )?;

    // Extract a stable "metadata table" schema from `add` up-front so replay can stream
    // over narrow payload columns.
    let has_add_field = |name: &str| add_struct_fields.iter().any(|f| f.name() == name);
    let mod_time_field = if has_add_field(FIELD_NAME_MODIFICATION_TIME) {
        FIELD_NAME_MODIFICATION_TIME
    } else {
        "modification_time"
    };
    let part_values_field = if has_add_field("partitionValues") {
        "partitionValues"
    } else {
        "partition_values"
    };
    let stats_field = if has_add_field(FIELD_NAME_STATS) {
        Some(FIELD_NAME_STATS)
    } else if has_add_field("stats_json") {
        Some("stats_json")
    } else {
        None
    };
    let add_field_name = |names: &[&'static str]| -> Option<&'static str> {
        names.iter().copied().find(|name| has_add_field(name))
    };

    let get_add_field = |field_name: &str| get_field_expr(add_col_expr.clone(), field_name);
    let guard_add = |e: Expr| guard_with(add_is_not_null.clone(), e);

    let path_expr = simplify(Expr::Cast(Cast::new(
        Box::new(guard_add(get_add_field(FIELD_NAME_PATH))),
        DataType::Utf8,
    )))?;

    let size_expr_i64 = Expr::Cast(Cast::new(
        Box::new(guard_add(get_add_field(FIELD_NAME_SIZE))),
        DataType::Int64,
    ));
    let size_expr = simplify(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(CoalesceFunc::new())),
        vec![size_expr_i64, lit_i64(0)],
    )))?;

    let mod_time_expr_i64 = Expr::Cast(Cast::new(
        Box::new(guard_add(get_add_field(mod_time_field))),
        DataType::Int64,
    ));
    let mod_time_expr = simplify(Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::from(CoalesceFunc::new())),
        vec![mod_time_expr_i64, lit_i64(0)],
    )))?;

    let stats_expr = if options.include_stats_json {
        let raw_stats = match stats_field {
            Some(field) => guard_add(get_add_field(field)),
            None => lit_utf8_null(),
        };
        Some(simplify(Expr::Cast(Cast::new(
            Box::new(raw_stats),
            DataType::Utf8,
        )))?)
    } else {
        None
    };
    let stats_parsed_expr = if options.include_stats_json
        && let Some(stats_parsed_field) = add_struct_fields
            .iter()
            .find(|field| field.name() == FIELD_NAME_STATS_PARSED)
    {
        let relative_legacy_paths: Vec<&[String]> = legacy_int96_stats_paths
            .iter()
            .filter_map(|path| match path.as_slice() {
                [add, stats, rest @ ..]
                    if add == "add" && stats == FIELD_NAME_STATS_PARSED && !rest.is_empty() =>
                {
                    Some(rest)
                }
                _ => None,
            })
            .collect();
        let raw_stats_parsed = get_add_field(FIELD_NAME_STATS_PARSED);
        let sanitized = null_legacy_int96_stats_expr(
            raw_stats_parsed,
            stats_parsed_field.data_type(),
            &relative_legacy_paths,
        );
        Some(simplify(guard_add(sanitized))?)
    } else {
        None
    };

    let part_values = guard_add(get_add_field(part_values_field));
    let part_expr_for = |physical: &str| -> Result<Arc<dyn PhysicalExpr>> {
        let extract_elem = |key: &str| {
            let extracted = Expr::ScalarFunction(ScalarFunction::new_udf(
                map_extract_udf(),
                vec![part_values.clone(), lit_str(key)],
            ));
            Expr::ScalarFunction(ScalarFunction::new_udf(
                array_element_udf(),
                vec![extracted, lit_i64(1)],
            ))
        };
        simplify(Expr::Cast(Cast::new(
            Box::new(extract_elem(physical)),
            DataType::Utf8,
        )))
    };

    let mut final_proj: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(6 + partition_columns.len() + 1);

    // Payload columns (the replay output schema).
    final_proj.push((path_expr, PATH_COLUMN.to_string()));
    final_proj.push((size_expr, "size_bytes".to_string()));
    final_proj.push((Arc::clone(&mod_time_expr), "modification_time".to_string()));
    let unknown_commit_metadata = simplify(Expr::Literal(ScalarValue::Int64(None), None))?;
    final_proj.push((
        Arc::clone(&unknown_commit_metadata),
        COMMIT_VERSION_COLUMN.to_string(),
    ));
    final_proj.push((unknown_commit_metadata, COMMIT_TIMESTAMP_COLUMN.to_string()));
    for column in &partition_columns {
        final_proj.push((
            part_expr_for(&column.physical_name)?,
            column.logical_name.clone(),
        ));
    }
    if let Some(stats_expr) = stats_expr {
        final_proj.push((stats_expr, "stats_json".to_string()));
    }

    if options.include_extended_add_metadata
        && let Some(field) = add_field_name(&["tags"])
    {
        final_proj.push((
            simplify(guard_add(get_add_field(field)))?,
            "tags".to_string(),
        ));
    }
    if options.include_extended_add_metadata || include_row_tracking_metadata {
        if let Some(field) = add_field_name(&["baseRowId", "base_row_id"]) {
            final_proj.push((
                simplify(Expr::Cast(Cast::new(
                    Box::new(guard_add(get_add_field(field))),
                    DataType::Int64,
                )))?,
                "baseRowId".to_string(),
            ));
        }
        if let Some(field) =
            add_field_name(&["defaultRowCommitVersion", "default_row_commit_version"])
        {
            final_proj.push((
                simplify(Expr::Cast(Cast::new(
                    Box::new(guard_add(get_add_field(field))),
                    DataType::Int64,
                )))?,
                "defaultRowCommitVersion".to_string(),
            ));
        }
    }
    if options.include_extended_add_metadata
        && let Some(field) = add_field_name(&["clusteringProvider", "clustering_provider"])
    {
        final_proj.push((
            simplify(Expr::Cast(Cast::new(
                Box::new(guard_add(get_add_field(field))),
                DataType::Utf8,
            )))?,
            "clusteringProvider".to_string(),
        ));
    }

    // Include the deletion vector struct so DeltaScanByAddsExec can apply per-file DV filtering.
    let dv_field_name = if has_add_field("deletionVector") {
        Some("deletionVector")
    } else if has_add_field("deletion_vector") {
        Some("deletion_vector")
    } else {
        None
    };
    if let Some(dv_field) = dv_field_name {
        let dv_expr = simplify(guard_add(get_add_field(dv_field)))?;
        final_proj.push((dv_expr, "deletionVector".to_string()));
    }

    // Replay key and internal columns (consumed by replay; stripped from replay output schema).
    if let Some(stats_parsed_expr) = stats_parsed_expr {
        final_proj.push((stats_parsed_expr, COL_LOG_STATS_PARSED.to_string()));
    }
    final_proj.push((Arc::clone(&replay_path), COL_REPLAY_PATH.to_string()));
    final_proj.push((is_remove, COL_LOG_IS_REMOVE.to_string()));
    final_proj.push((
        Arc::new(Column::new(COL_LOG_VERSION, log_version_idx)) as Arc<dyn PhysicalExpr>,
        COL_LOG_VERSION.to_string(),
    ));

    let log_partitions = ctx.session().config().target_partitions().max(1);

    let empty_scan = |schema: SchemaRef| -> Arc<dyn ExecutionPlan> {
        Arc::new(datafusion::physical_plan::empty::EmptyExec::new(schema))
    };

    let build_branch = |scan: Arc<dyn ExecutionPlan>| -> Result<Arc<dyn ExecutionPlan>> {
        // Keep the raw-row hash repartition through distribution enforcement. The explicit node
        // is rewritten to an executable repartition after ProjectionExec maps its expression to
        // COL_REPLAY_PATH.
        let plan: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
            scan,
            Partitioning::Hash(vec![Arc::clone(&replay_path)], log_partitions),
        ));
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(final_proj.clone(), plan)?);
        Ok(plan)
    };

    let replay_strategy = ctx.options().delta_log_replay_strategy;
    let has_checkpoint = !checkpoint_files.is_empty();
    let replay_mode = select_replay_pipeline_mode(replay_strategy, has_checkpoint);

    let replay: Arc<dyn ExecutionPlan> = match replay_mode {
        ReplayPipelineMode::Sort => {
            let mut scans = Vec::with_capacity(2);
            if let Some(checkpoint_scan) = checkpoint_scan_opt {
                scans.push(checkpoint_scan);
            }
            if let Some(commit_scan) = commit_scan_opt {
                scans.push(commit_scan);
            }
            let scan = match scans.len() {
                0 => empty_scan(Arc::clone(&input_schema)),
                1 => scans.remove(0),
                _ => UnionExec::try_new(scans)?,
            };
            let input = build_branch(scan)?;
            Arc::new(DeltaLogReplayExec::new(
                input,
                table_url,
                version,
                checkpoint_files,
                commit_files,
            ))
        }
        ReplayPipelineMode::Hash => {
            let checkpoint_scan =
                checkpoint_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let commit_scan =
                commit_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let checkpoint = build_branch(checkpoint_scan)?;
            let commits = build_branch(commit_scan)?;
            Arc::new(DeltaLogReplayExec::try_new_hash(
                checkpoint,
                commits,
                table_url,
                version,
                checkpoint_files,
                commit_files,
            )?)
        }
        ReplayPipelineMode::HashCommits => {
            let commit_scan =
                commit_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let commits = build_branch(commit_scan)?;
            Arc::new(DeltaLogReplayExec::new_hash_commits(
                commits,
                table_url,
                version,
                checkpoint_files,
                commit_files,
            ))
        }
    };

    let replay: Arc<dyn ExecutionPlan> = if let Some(filter) = options.log_filter {
        let adapter_factory = Arc::new(SchemaEvolutionPhysicalExprAdapterFactory {});
        let adapter = adapter_factory
            .create(filter.table_schema, replay.schema())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let adapted = adapter
            .rewrite(filter.predicate)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Arc::new(FilterExec::try_new(adapted, replay)?)
    } else {
        replay
    };

    // Replay now outputs the extracted payload columns directly (replay keys are stripped).
    Ok(replay)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::sorts::sort::SortExec;

    use super::*;

    fn input_with_partitions(partitions: usize) -> Arc<dyn ExecutionPlan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("day", DataType::Utf8, false),
        ]));
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        Arc::new(
            RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(partitions)).unwrap(),
        )
    }

    #[test]
    fn partitioned_writer_input_groups_table_partitions_per_task() {
        let input = input_with_partitions(10);
        let plan = prepare_delta_writer_input(input, &["day".to_string()], None).unwrap();

        // Writer parallelism follows the input plan, and each task sorts its own partition so
        // that `DeltaWriter` sees table partitions grouped.
        assert_eq!(plan.output_partitioning().partition_count(), 10);
        let sort = plan.downcast_ref::<SortExec>().unwrap();
        assert!(sort.preserve_partitioning());

        // The projection moves partition columns to the end, which `create_sort` relies on.
        let projection = sort.input().downcast_ref::<ProjectionExec>().unwrap();
        assert_eq!(
            projection.schema().field(1).name(),
            &"day".to_string(),
            "partition columns must be projected to the end of the schema"
        );
        assert_eq!(
            projection.input().output_partitioning().partition_count(),
            10
        );
    }

    #[test]
    fn unpartitioned_writer_input_skips_identity_projection_and_literal_sort() {
        let plan = prepare_delta_writer_input(input_with_partitions(10), &[], None).unwrap();

        assert!(plan.downcast_ref::<SortExec>().is_none());
        assert!(plan.downcast_ref::<ProjectionExec>().is_none());
        assert_eq!(plan.output_partitioning().partition_count(), 10);
    }

    #[test]
    fn selects_replay_pipeline_mode_for_strategy_and_checkpoint_presence() {
        let cases = [
            (
                DeltaLogReplayStrategy::Sort,
                false,
                ReplayPipelineMode::Sort,
            ),
            (DeltaLogReplayStrategy::Sort, true, ReplayPipelineMode::Sort),
            (
                DeltaLogReplayStrategy::Hash,
                false,
                ReplayPipelineMode::HashCommits,
            ),
            (DeltaLogReplayStrategy::Hash, true, ReplayPipelineMode::Hash),
            (
                DeltaLogReplayStrategy::Auto,
                false,
                ReplayPipelineMode::Sort,
            ),
            (DeltaLogReplayStrategy::Auto, true, ReplayPipelineMode::Sort),
        ];

        for (strategy, has_checkpoint, expected) in cases {
            assert_eq!(
                select_replay_pipeline_mode(strategy, has_checkpoint),
                expected
            );
        }
    }

    #[test]
    fn replay_output_schema_projects_row_tracking_without_tags_map() {
        let rt_only = replay_output_schema(&[], false, false, true);
        assert!(rt_only.field_with_name("baseRowId").is_ok());
        assert!(rt_only.field_with_name("defaultRowCommitVersion").is_ok());
        assert!(rt_only.field_with_name("tags").is_err());
        assert!(rt_only.field_with_name("clusteringProvider").is_err());

        let extended = replay_output_schema(&[], false, true, true);
        assert!(extended.field_with_name("tags").is_ok());
        assert!(extended.field_with_name("baseRowId").is_ok());
        assert!(extended.field_with_name("defaultRowCommitVersion").is_ok());
        assert!(extended.field_with_name("clusteringProvider").is_ok());

        let plain = replay_output_schema(&[], false, false, false);
        assert!(plain.field_with_name("tags").is_err());
        assert!(plain.field_with_name("baseRowId").is_err());
        assert!(plain.field_with_name("defaultRowCommitVersion").is_err());
        assert!(plain.field_with_name("clusteringProvider").is_err());
    }

    fn prepare_replay_test_plan(
        session: &datafusion::prelude::SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        use datafusion::common::tree_node::{Transformed, TreeNode};

        let state = session.state();
        let plan = state
            .physical_optimizers()
            .iter()
            .try_fold(plan, |plan, rule| {
                rule.optimize(plan, state.config_options())
            })?;
        Ok(plan
            .transform_up(|node| {
                if let Some(repartition) = node.downcast_ref::<ExplicitRepartitionExec>() {
                    let partitioning = repartition.properties().output_partitioning().clone();
                    let input = Arc::clone(repartition.input());
                    return Ok(Transformed::yes(Arc::new(RepartitionExec::try_new(
                        input,
                        partitioning,
                    )?)));
                }
                Ok(Transformed::no(node))
            })?
            .data)
    }

    #[tokio::test]
    async fn dv_delete_succeeds_after_v2_checkpoint_with_stats_as_struct_only() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::arrow::array::{Array, Int64Array, RecordBatch, StringArray};
        use datafusion::logical_expr::{col, lit};
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};
        use parquet::arrow::ArrowWriter;
        use sail_common_datafusion::logical_expr::ExprWithSource;

        use super::super::context::DeltaPlannerConfig;
        use super::super::op_delete::build_delete_plan_mor;
        use crate::checkpoint::create_checkpoint_for;
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::options::ResolveOptions;
        use crate::options::r#gen::DeltaWriteOptions;
        use crate::snapshot::{DeltaSnapshot, DeltaSnapshotConfig};
        use crate::spec::{
            Action, Add, CommitInfo, DataType as DeltaDataType, Metadata, Protocol, StructField,
            StructType, TableFeature, commit_path,
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_url = Url::parse("memory:///v2_ckpt_dv/").unwrap();
        let session = SessionContext::new();
        session.register_object_store(&table_url, Arc::clone(&store));

        // Write a real Parquet data file with 3 rows (id = 1, 2, 3).
        let data_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let data_batch = RecordBatch::try_new(
            Arc::clone(&data_schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )?;
        let mut parquet_bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_bytes, data_schema, None)?;
            writer.write(&data_batch)?;
            writer.close()?;
        }
        let file_name = "part-000.parquet";
        let file_size = parquet_bytes.len() as i64;
        store
            .put(
                &Path::from(format!("v2_ckpt_dv/{file_name}")),
                parquet_bytes.into(),
            )
            .await
            .unwrap();

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![
                TableFeature::DeletionVectors,
                TableFeature::V2Checkpoint,
            ]),
            Some(vec![
                TableFeature::DeletionVectors,
                TableFeature::V2Checkpoint,
            ]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::not_null("id", DeltaDataType::LONG)]).unwrap(),
            Vec::new(),
            0,
            HashMap::from([
                (
                    "delta.enableDeletionVectors".to_string(),
                    "true".to_string(),
                ),
                ("delta.checkpointPolicy".to_string(), "v2".to_string()),
                (
                    "delta.checkpoint.writeStatsAsStruct".to_string(),
                    "true".to_string(),
                ),
                (
                    "delta.checkpoint.writeStatsAsJson".to_string(),
                    "false".to_string(),
                ),
            ]),
        )
        .unwrap();
        let add = Add {
            path: file_name.to_string(),
            partition_values: HashMap::new(),
            size: file_size,
            modification_time: 1_000,
            data_change: true,
            stats: Some(
                r#"{"numRecords":3,"minValues":{"id":1},"maxValues":{"id":3},"nullCount":{"id":0},"tightBounds":true}"#
                    .to_string(),
            ),
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        };
        let commit_actions = [
            Action::CommitInfo(CommitInfo::default()),
            Action::Protocol(protocol),
            Action::Metadata(metadata),
            Action::Add(add),
        ];
        let mut commit_bytes = Vec::new();
        for (idx, action) in commit_actions.iter().enumerate() {
            if idx > 0 {
                commit_bytes.push(b'\n');
            }
            serde_json::to_writer(&mut commit_bytes, action).unwrap();
        }
        let prefix_store = Arc::new(object_store::prefix::PrefixStore::new(
            Arc::clone(&store),
            "v2_ckpt_dv",
        ));
        let log_store = default_logstore(
            prefix_store.clone(),
            Arc::clone(&store),
            &table_url,
            &StorageConfig,
        );
        prefix_store
            .put(&commit_path(0), commit_bytes.into())
            .await
            .unwrap();

        // Write a v2 checkpoint with writeStatsAsJson=false, writeStatsAsStruct=true.
        create_checkpoint_for(0, log_store.as_ref(), uuid::Uuid::new_v4())
            .await
            .unwrap();

        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            Some(0),
            None,
        )
        .await
        .unwrap();

        // 1. Read-only replay with include_stats_json=false must not project stats_json or stats_parsed.
        let state = session.state();
        let planner_ctx = PlannerContext::new(
            &state,
            DeltaPlannerConfig::new(
                table_url.clone(),
                DeltaWriteOptions::resolve(&state, Vec::new())?,
                HashMap::new(),
                Vec::new(),
                None,
                true,
            ),
        );
        let no_stats_replay = build_log_replay_pipeline_with_options(
            &planner_ctx,
            &snapshot,
            LogReplayOptions {
                include_stats_json: false,
                ..Default::default()
            },
        )
        .await?;
        assert!(
            no_stats_replay
                .schema()
                .field_with_name("stats_json")
                .is_err()
        );
        assert!(
            no_stats_replay
                .schema()
                .field_with_name(COL_LOG_STATS_PARSED)
                .is_err()
        );
        for child in no_stats_replay.children() {
            assert!(child.schema().field_with_name("stats_json").is_err());
            assert!(
                child
                    .schema()
                    .field_with_name(COL_LOG_STATS_PARSED)
                    .is_err()
            );
        }

        // 2. Both Sort and Hash replay reconstruct stats_json from v2 checkpoint stats_parsed.
        for strategy in [DeltaLogReplayStrategy::Sort, DeltaLogReplayStrategy::Hash] {
            let mut options = DeltaWriteOptions::resolve(&state, Vec::new())?;
            options.delta_log_replay_strategy = strategy;
            let ctx = PlannerContext::new(
                &state,
                DeltaPlannerConfig::new(
                    table_url.clone(),
                    options,
                    HashMap::new(),
                    Vec::new(),
                    None,
                    true,
                ),
            );
            let replay = build_log_replay_pipeline_with_options(
                &ctx,
                &snapshot,
                LogReplayOptions {
                    include_stats_json: true,
                    ..Default::default()
                },
            )
            .await?;
            assert!(
                replay
                    .schema()
                    .field_with_name(COL_LOG_STATS_PARSED)
                    .is_err()
            );
            let batches = collect(
                prepare_replay_test_plan(&session, replay)?,
                session.task_ctx(),
            )
            .await?;
            let mut parsed_stats = Vec::new();
            for batch in batches {
                let stats_col = batch
                    .column_by_name("stats_json")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert!(!stats_col.is_null(row));
                    let parsed: serde_json::Value =
                        serde_json::from_str(stats_col.value(row)).unwrap();
                    parsed_stats.push(parsed);
                }
            }
            assert_eq!(parsed_stats.len(), 1);
            assert_eq!(parsed_stats[0]["numRecords"], 3);
            assert_eq!(parsed_stats[0]["minValues"]["id"], 1);
            assert_eq!(parsed_stats[0]["maxValues"]["id"], 3);
        }

        // 3. End-to-end Merge-on-Read DV DELETE succeeds after the v2 checkpoint.
        let delete_plan = build_delete_plan_mor(
            &planner_ctx,
            ExprWithSource::new(col("id").eq(lit(2i64)), Some("id = 2".to_string())),
        )
        .await?;
        let _ = collect(
            prepare_replay_test_plan(&session, delete_plan)?,
            session.task_ctx(),
        )
        .await?;

        let v1_snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            Some(1),
            None,
        )
        .await
        .unwrap();
        assert_eq!(v1_snapshot.adds().len(), 1);
        let updated_add = &v1_snapshot.adds()[0];
        let dv = updated_add.deletion_vector.as_ref().unwrap();
        assert_eq!(dv.cardinality, 1);
        let stats = updated_add.get_stats().unwrap().unwrap();
        assert_eq!(stats.num_records, 3);
        assert!(!stats.tight_bounds);

        Ok(())
    }

    fn micros_to_int96(micros: i64) -> parquet::data_type::Int96 {
        const JULIAN_DAY_OF_EPOCH: i64 = 2_440_588;
        const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;
        let days = micros.div_euclid(MICROS_PER_DAY);
        let nanos = micros.rem_euclid(MICROS_PER_DAY) * 1_000;
        let julian_day = (days + JULIAN_DAY_OF_EPOCH) as u32;
        let mut value = parquet::data_type::Int96::new();
        value.set_data(nanos as u32, (nanos >> 32) as u32, julian_day);
        value
    }

    fn write_int96_stats_sidecar_parquet(
        rows: &[(&str, i64, i64)],
        footer_kv: Vec<parquet::file::metadata::KeyValue>,
    ) -> Result<Vec<u8>> {
        use parquet::data_type::{BoolType, ByteArray, ByteArrayType, Int64Type, Int96Type};
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(parse_message_type(
            "message spark_schema {
                optional group add {
                    optional binary path (UTF8);
                    optional group partitionValues (MAP) {
                        repeated group key_value {
                            required binary key (UTF8);
                            optional binary value (UTF8);
                        }
                    }
                    optional int64 size;
                    optional int64 modificationTime;
                    optional boolean dataChange;
                    optional group stats_parsed {
                        optional int64 numRecords;
                        optional group minValues {
                            optional int96 ts;
                        }
                        optional group maxValues {
                            optional int96 ts;
                        }
                    }
                }
            }",
        )?);
        let props = Arc::new(
            WriterProperties::builder()
                .set_key_value_metadata(if footer_kv.is_empty() {
                    None
                } else {
                    Some(footer_kv)
                })
                .build(),
        );
        let mut writer = SerializedFileWriter::new(Vec::new(), schema, props)?;
        let mut row_group = writer.next_row_group()?;
        let n = rows.len();

        let paths: Vec<ByteArray> = rows
            .iter()
            .map(|(path, _, _)| ByteArray::from(path.as_bytes().to_vec()))
            .collect();
        let def2 = vec![2_i16; n];
        let def3 = vec![3_i16; n];
        let def4 = vec![4_i16; n];
        let rep0 = vec![0_i16; n];

        let mut col = row_group.next_column()?.unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&paths, Some(&def2), None)?;
        col.close()?;

        // Empty partitionValues map entries (key, value)
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&[], Some(&def2), Some(&rep0))?;
        col.close()?;
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&[], Some(&def2), Some(&rep0))?;
        col.close()?;

        let sizes = vec![100_i64; n];
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<Int64Type>()
            .write_batch(&sizes, Some(&def2), None)?;
        col.close()?;

        let mod_times = vec![1_000_i64; n];
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<Int64Type>()
            .write_batch(&mod_times, Some(&def2), None)?;
        col.close()?;

        let data_changes = vec![true; n];
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<BoolType>()
            .write_batch(&data_changes, Some(&def2), None)?;
        col.close()?;

        let num_records = vec![1_i64; n];
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<Int64Type>()
            .write_batch(&num_records, Some(&def3), None)?;
        col.close()?;

        let min_ts: Vec<_> = rows
            .iter()
            .map(|(_, min_us, _)| micros_to_int96(*min_us))
            .collect();
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<Int96Type>()
            .write_batch(&min_ts, Some(&def4), None)?;
        col.close()?;

        let max_ts: Vec<_> = rows
            .iter()
            .map(|(_, _, max_us)| micros_to_int96(*max_us))
            .collect();
        let mut col = row_group.next_column()?.unwrap();
        col.typed::<Int96Type>()
            .write_batch(&max_ts, Some(&def4), None)?;
        col.close()?;

        row_group.close()?;
        Ok(writer.into_inner()?)
    }

    async fn create_int96_v2_checkpoint_table(
        table_name: &str,
        rows: &[(&str, i64, i64)],
        footer_kv: Vec<parquet::file::metadata::KeyValue>,
    ) -> Result<(datafusion::prelude::SessionContext, Url, DeltaSnapshot)> {
        use std::collections::HashMap;

        use datafusion::prelude::SessionContext;
        use futures::TryStreamExt;
        use object_store::memory::InMemory;
        use object_store::path::Path;
        use object_store::{ObjectStore, ObjectStoreExt};

        use crate::checkpoint::create_checkpoint_for;
        use crate::delta_log::{StorageConfig, default_logstore};
        use crate::snapshot::DeltaSnapshotConfig;
        use crate::spec::{
            Action, Add, CommitInfo, DataType as DeltaDataType, Metadata, Protocol, StructField,
            StructType, TableFeature, commit_path,
        };

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table_url = Url::parse(&format!("memory:///{table_name}/")).unwrap();
        let session = SessionContext::new();
        session.register_object_store(&table_url, Arc::clone(&store));

        let prefix_store = Arc::new(object_store::prefix::PrefixStore::new(
            Arc::clone(&store),
            table_name,
        ));
        let log_store = default_logstore(
            prefix_store.clone(),
            Arc::clone(&store),
            &table_url,
            &StorageConfig,
        );

        let protocol = Protocol::new(
            3,
            7,
            Some(vec![TableFeature::V2Checkpoint]),
            Some(vec![TableFeature::V2Checkpoint]),
        );
        let metadata = Metadata::try_new(
            None,
            None,
            StructType::try_new([StructField::nullable("ts", DeltaDataType::TIMESTAMP)]).unwrap(),
            Vec::new(),
            0,
            HashMap::from([
                ("delta.checkpointPolicy".to_string(), "v2".to_string()),
                (
                    "delta.checkpoint.writeStatsAsStruct".to_string(),
                    "true".to_string(),
                ),
                (
                    "delta.checkpoint.writeStatsAsJson".to_string(),
                    "false".to_string(),
                ),
            ]),
        )
        .unwrap();
        let commit_actions = [
            Action::CommitInfo(CommitInfo::default()),
            Action::Protocol(protocol),
            Action::Metadata(metadata),
            Action::Add(Add {
                path: "part-1.parquet".to_string(),
                partition_values: HashMap::new(),
                size: 100,
                modification_time: 1_000,
                data_change: true,
                stats: Some(
                    r#"{"numRecords":1,"minValues":{"ts":"1500-01-01T00:00:00.000Z"},"maxValues":{"ts":"1500-01-01T00:00:00.000Z"}}"#
                        .to_string(),
                ),
                ..Default::default()
            }),
        ];
        let mut commit_bytes = Vec::new();
        for (idx, action) in commit_actions.iter().enumerate() {
            if idx > 0 {
                commit_bytes.push(b'\n');
            }
            serde_json::to_writer(&mut commit_bytes, action).unwrap();
        }
        prefix_store
            .put(&commit_path(0), commit_bytes.into())
            .await
            .unwrap();
        create_checkpoint_for(0, log_store.as_ref(), uuid::Uuid::new_v4())
            .await
            .unwrap();

        // Replace the V2 sidecar with a Spark-style INT96 Parquet file without Arrow schema
        // metadata and without `add.stats`.
        let sidecars: Vec<_> = prefix_store
            .list(Some(&Path::from("_delta_log/_sidecars")))
            .try_collect()
            .await
            .unwrap();
        assert_eq!(sidecars.len(), 1);
        let int96_sidecar = write_int96_stats_sidecar_parquet(rows, footer_kv)?;
        prefix_store
            .put(&sidecars[0].location, int96_sidecar.into())
            .await
            .unwrap();

        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            Some(0),
            None,
        )
        .await
        .unwrap();

        Ok((session, table_url, snapshot))
    }

    #[tokio::test]
    async fn log_replay_reconstructs_far_dated_int96_stats_parsed_without_overflow() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::arrow::array::{StringArray, StructArray, TimestampMicrosecondArray};
        use datafusion::physical_plan::collect;

        use super::super::context::DeltaPlannerConfig;
        use crate::options::ResolveOptions;
        use crate::options::r#gen::DeltaWriteOptions;
        use crate::physical_plan::DeltaMetadataStatsExec;
        use crate::spec::fields::{
            FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES,
            STATS_FIELD_NUM_RECORDS,
        };

        // 1500-01-01T00:00:00Z, 2021-06-15T12:00:00Z, 9999-12-31T23:59:59Z in microseconds.
        // The first and last overflow i64 nanoseconds (~1677-09-21 to 2262-04-11).
        const TS_1500_US: i64 = -14_831_769_600_000_000;
        const TS_2021_US: i64 = 1_623_758_400_000_000;
        const TS_9999_US: i64 = 253_402_300_799_000_000;

        let (session, table_url, snapshot) = create_int96_v2_checkpoint_table(
            "int96_far_dated",
            &[
                ("part-1.parquet", TS_1500_US, TS_1500_US),
                ("part-2.parquet", TS_2021_US, TS_2021_US),
                ("part-3.parquet", TS_9999_US, TS_9999_US),
            ],
            Vec::new(),
        )
        .await?;

        let stats_schema = Arc::new(Schema::new(vec![
            Field::new(STATS_FIELD_NUM_RECORDS, DataType::Int64, true),
            Field::new(
                STATS_FIELD_MIN_VALUES,
                DataType::Struct(
                    vec![Arc::new(Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        true,
                    ))]
                    .into(),
                ),
                true,
            ),
            Field::new(
                STATS_FIELD_MAX_VALUES,
                DataType::Struct(
                    vec![Arc::new(Field::new(
                        "ts",
                        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                        true,
                    ))]
                    .into(),
                ),
                true,
            ),
        ]));

        let state = session.state();
        for strategy in [DeltaLogReplayStrategy::Sort, DeltaLogReplayStrategy::Hash] {
            let mut options = DeltaWriteOptions::resolve(&state, Vec::new())?;
            options.delta_log_replay_strategy = strategy;
            let ctx = PlannerContext::new(
                &state,
                DeltaPlannerConfig::new(
                    table_url.clone(),
                    options,
                    HashMap::new(),
                    Vec::new(),
                    None,
                    true,
                ),
            );
            let replay = build_log_replay_pipeline_with_options(
                &ctx,
                &snapshot,
                LogReplayOptions {
                    include_stats_json: true,
                    ..Default::default()
                },
            )
            .await?;
            let stats_exec: Arc<dyn ExecutionPlan> = Arc::new(DeltaMetadataStatsExec::new(
                replay,
                Arc::clone(&stats_schema),
            ));
            let batches = collect(
                prepare_replay_test_plan(&session, stats_exec)?,
                session.task_ctx(),
            )
            .await?;

            let mut by_path: HashMap<String, (String, i64, i64)> = HashMap::new();
            for batch in batches {
                let paths = batch
                    .column_by_name(PATH_COLUMN)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let stats_json = batch
                    .column_by_name("stats_json")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let stats_parsed = batch
                    .column_by_name(FIELD_NAME_STATS_PARSED)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let min_ts = stats_parsed
                    .column_by_name(STATS_FIELD_MIN_VALUES)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap()
                    .column_by_name("ts")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                let max_ts = stats_parsed
                    .column_by_name(STATS_FIELD_MAX_VALUES)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap()
                    .column_by_name("ts")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    by_path.insert(
                        paths.value(row).to_string(),
                        (
                            stats_json.value(row).to_string(),
                            min_ts.value(row),
                            max_ts.value(row),
                        ),
                    );
                }
            }
            assert_eq!(by_path.len(), 3);
            for (file, expected_us, expected_iso) in [
                ("part-1.parquet", TS_1500_US, "1500-01-01T00:00:00"),
                ("part-2.parquet", TS_2021_US, "2021-06-15T12:00:00"),
                ("part-3.parquet", TS_9999_US, "9999-12-31T23:59:59"),
            ] {
                let (json_str, min_us, max_us) = &by_path[file];
                let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
                assert_eq!(parsed["minValues"]["ts"], expected_iso);
                assert_eq!(parsed["maxValues"]["ts"], expected_iso);
                assert_eq!(*min_us, expected_us);
                // DeltaMetadataStatsExec widens timestamp max bounds by 1ms (1_000 us).
                assert_eq!(*max_us, expected_us + 1_000);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn log_replay_nulls_legacy_int96_stats_bounds_before_cutoff() -> Result<()> {
        use std::collections::HashMap;

        use datafusion::arrow::array::{Array, StringArray};
        use datafusion::physical_plan::collect;
        use parquet::file::metadata::KeyValue;

        use super::super::context::DeltaPlannerConfig;
        use crate::options::ResolveOptions;
        use crate::options::r#gen::DeltaWriteOptions;

        // 1500-01-10T00:00:00Z (Spark legacy hybrid calendar representation of 1500-01-01)
        // and 2000-01-01T00:00:00Z.
        const TS_1500_LEGACY_US: i64 = -14_830_992_000_000_000;
        const TS_2000_US: i64 = 946_684_800_000_000;

        let (session, table_url, snapshot) = create_int96_v2_checkpoint_table(
            "int96_legacy",
            &[
                ("part-1.parquet", TS_1500_LEGACY_US, TS_1500_LEGACY_US),
                ("part-2.parquet", TS_2000_US, TS_2000_US),
            ],
            vec![
                KeyValue::new(
                    "org.apache.spark.version".to_string(),
                    Some("3.5.0".to_string()),
                ),
                KeyValue::new(
                    "org.apache.spark.legacyINT96".to_string(),
                    Some(String::new()),
                ),
                KeyValue::new(
                    "org.apache.spark.timeZone".to_string(),
                    Some("UTC".to_string()),
                ),
            ],
        )
        .await?;

        let state = session.state();
        for strategy in [DeltaLogReplayStrategy::Sort, DeltaLogReplayStrategy::Hash] {
            let mut options = DeltaWriteOptions::resolve(&state, Vec::new())?;
            options.delta_log_replay_strategy = strategy;
            let ctx = PlannerContext::new(
                &state,
                DeltaPlannerConfig::new(
                    table_url.clone(),
                    options,
                    HashMap::new(),
                    Vec::new(),
                    None,
                    true,
                ),
            );
            let replay = build_log_replay_pipeline_with_options(
                &ctx,
                &snapshot,
                LogReplayOptions {
                    include_stats_json: true,
                    ..Default::default()
                },
            )
            .await?;
            let batches = collect(
                prepare_replay_test_plan(&session, replay)?,
                session.task_ctx(),
            )
            .await?;

            let mut by_path: HashMap<String, serde_json::Value> = HashMap::new();
            for batch in batches {
                let paths = batch
                    .column_by_name(PATH_COLUMN)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let stats_json = batch
                    .column_by_name("stats_json")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert!(!stats_json.is_null(row));
                    let parsed: serde_json::Value =
                        serde_json::from_str(stats_json.value(row)).unwrap();
                    by_path.insert(paths.value(row).to_string(), parsed);
                }
            }
            assert_eq!(by_path.len(), 2);

            // Row 1's pre-1900 legacy INT96 bounds must be nulled out while numRecords stays intact.
            let row1 = &by_path["part-1.parquet"];
            assert_eq!(row1["numRecords"], 1);
            assert!(row1["minValues"]["ts"].is_null());
            assert!(row1["maxValues"]["ts"].is_null());

            // Row 2's post-1900 bounds remain intact.
            let row2 = &by_path["part-2.parquet"];
            assert_eq!(row2["numRecords"], 1);
            assert_eq!(row2["minValues"]["ts"], "2000-01-01T00:00:00");
            assert_eq!(row2["maxValues"]["ts"], "2000-01-01T00:00:00");
        }
        Ok(())
    }
}
