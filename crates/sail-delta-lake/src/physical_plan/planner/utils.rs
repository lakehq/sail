// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::{
    Column as LogicalColumn, DataFusionError, Result, ScalarValue, ToDFSchema,
};
use datafusion::logical_expr::expr::{Case, Cast, ScalarFunction};
use datafusion::logical_expr::{Expr, ScalarUDF};
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal, cast as physical_cast};
use datafusion::physical_expr::{LexRequirement, PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use datafusion_functions_nested::extract::array_element_udf;
use datafusion_functions_nested::map_extract::map_extract_udf;
use sail_common_datafusion::array::record_batch::{StructFieldMatchMode, WriteContainerAlignUdf};
use sail_common_datafusion::datasource::PhysicalSinkMode;
use sail_common_datafusion::schema_evolution::SchemaEvolutionPhysicalExprAdapterFactory;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_function::scalar::conditional::coalesce::CoalesceFunc;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use url::Url;

use super::context::PlannerContext;
use super::log_scan::{
    DeltaLogDatasourceScans, LogScanOptions, build_delta_log_datasource_scans_with_options,
};
use super::log_segment::{LogSegmentFiles, LogSegmentResolveOptions, resolve_log_segment_files};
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
    let write_context = ctx.prepare_write_context(&original_schema, sink_mode, None)?;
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
        .with_output(ctx.config().output)
        .with_staged_create(ctx.config().staged_create.clone()),
    ))
}

fn nested_fields_match_for_alignment(src: &Field, target: &Field) -> bool {
    if is_variant_storage_field(src) != is_variant_storage_field(target)
        || src.metadata().get("ARROW:extension:name")
            != target.metadata().get("ARROW:extension:name")
        || src.is_nullable() != target.is_nullable()
    {
        return false;
    }
    match (src.data_type(), target.data_type()) {
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|(sc, tc)| {
                    sc.name() == tc.name()
                        && sc.metadata() == tc.metadata()
                        && nested_fields_match_for_alignment(sc, tc)
                })
        }
        (DataType::List(se), DataType::List(te))
        | (DataType::LargeList(se), DataType::LargeList(te))
        | (DataType::ListView(se), DataType::ListView(te))
        | (DataType::LargeListView(se), DataType::LargeListView(te)) => {
            se.name() == te.name()
                && se.metadata() == te.metadata()
                && nested_fields_match_for_alignment(se, te)
        }
        (DataType::FixedSizeList(se, sn), DataType::FixedSizeList(te, tn)) => {
            sn == tn
                && se.name() == te.name()
                && se.metadata() == te.metadata()
                && nested_fields_match_for_alignment(se, te)
        }
        (DataType::Map(se, ss), DataType::Map(te, ts)) => {
            ss == ts
                && se.name() == te.name()
                && se.metadata() == te.metadata()
                && nested_fields_match_for_alignment(se, te)
        }
        (a, b) => a == b,
    }
}

fn needs_write_container_align(src_field: &Field, target_field: &Field) -> bool {
    if is_variant_storage_field(src_field)
        || is_variant_storage_field(target_field)
        || src_field.metadata().get("ARROW:extension:name")
            != target_field.metadata().get("ARROW:extension:name")
    {
        return src_field.data_type() != target_field.data_type()
            || src_field.metadata().get("ARROW:extension:name")
                != target_field.metadata().get("ARROW:extension:name");
    }
    if src_field.data_type().is_nested()
        || target_field.data_type().is_nested()
        || matches!(src_field.data_type(), DataType::Dictionary(..))
        || matches!(target_field.data_type(), DataType::Dictionary(..))
    {
        return !nested_fields_match_for_alignment(src_field, target_field);
    }
    match (src_field.data_type(), target_field.data_type()) {
        (DataType::Timestamp(_, tz1), DataType::Timestamp(_, tz2))
            if tz1.is_some() != tz2.is_some() =>
        {
            true
        }
        (DataType::Date32 | DataType::Date64, DataType::Timestamp(..)) => true,
        _ => false,
    }
}

pub(crate) fn align_plan_to_target_schema(
    plan: Arc<dyn ExecutionPlan>,
    target_schema: &SchemaRef,
    session_tz: Option<Arc<str>>,
    config_options: Arc<datafusion::config::ConfigOptions>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let input_schema = plan.schema();
    if input_schema.as_ref() == target_schema.as_ref() {
        return Ok(plan);
    }

    let mut projections: Vec<(Arc<dyn PhysicalExpr>, String)> =
        Vec::with_capacity(target_schema.fields().len());
    let mut all_identity = input_schema.fields().len() == target_schema.fields().len();

    for (target_idx, target_field) in target_schema.fields().iter().enumerate() {
        match crate::schema::find_arrow_field_ignore_case(
            input_schema.fields(),
            target_field.name(),
        ) {
            Some((src_idx, src_field)) => {
                let col_expr: Arc<dyn PhysicalExpr> =
                    Arc::new(Column::new(src_field.name(), src_idx));
                if needs_write_container_align(src_field.as_ref(), target_field.as_ref()) {
                    all_identity = false;
                    let udf = Arc::new(ScalarUDF::from(WriteContainerAlignUdf::new(
                        Arc::clone(target_field),
                        StructFieldMatchMode::CaseInsensitiveName,
                        session_tz.clone(),
                    )));
                    let aligned_expr: Arc<dyn PhysicalExpr> =
                        Arc::new(ScalarFunctionExpr::try_new(
                            udf,
                            vec![col_expr],
                            input_schema.as_ref(),
                            Arc::clone(&config_options),
                        )?);
                    projections.push((aligned_expr, target_field.name().clone()));
                } else if src_field.data_type() == target_field.data_type()
                    && (src_field.is_nullable() || !target_field.is_nullable())
                {
                    if src_idx != target_idx || src_field.name() != target_field.name() {
                        all_identity = false;
                    }
                    projections.push((col_expr, target_field.name().clone()));
                } else {
                    all_identity = false;
                    let casted: Arc<dyn PhysicalExpr> =
                        if !src_field.is_nullable() && target_field.is_nullable() {
                            let cast_target = Arc::new(
                                sail_common_datafusion::metadata::type_metadata(
                                    &FieldMetadata::from(target_field.as_ref()),
                                )
                                .add_to_field(Field::new(
                                    target_field.name(),
                                    target_field.data_type().clone(),
                                    true,
                                )),
                            );
                            Arc::new(CastExpr::new_with_target_field(col_expr, cast_target, None))
                        } else {
                            physical_cast(
                                col_expr,
                                input_schema.as_ref(),
                                target_field.data_type().clone(),
                            )?
                        };
                    projections.push((casted, target_field.name().clone()));
                }
            }
            None => {
                all_identity = false;
                if !target_field.is_nullable()
                    && !matches!(target_field.data_type(), DataType::Null)
                {
                    return Err(DataFusionError::Plan(format!(
                        "Field '{}' not found in plan schema",
                        target_field.name()
                    )));
                }
                if target_field.metadata().is_empty() && !target_field.data_type().is_nested() {
                    let lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(
                        ScalarValue::try_new_null(target_field.data_type())?,
                    ));
                    projections.push((lit, target_field.name().clone()));
                } else {
                    let null_lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Null));
                    let udf = Arc::new(ScalarUDF::from(WriteContainerAlignUdf::new(
                        Arc::clone(target_field),
                        StructFieldMatchMode::CaseInsensitiveName,
                        session_tz.clone(),
                    )));
                    let aligned_null: Arc<dyn PhysicalExpr> =
                        Arc::new(ScalarFunctionExpr::try_new(
                            udf,
                            vec![null_lit],
                            input_schema.as_ref(),
                            Arc::clone(&config_options),
                        )?);
                    projections.push((aligned_null, target_field.name().clone()));
                }
            }
        }
    }

    if all_identity {
        return Ok(plan);
    }

    Ok(Arc::new(ProjectionExec::try_new(projections, plan)?))
}

pub fn align_schemas_for_union(
    new_data_plan: Arc<dyn ExecutionPlan>,
    old_data_plan: Arc<dyn ExecutionPlan>,
    target_schema: &Schema,
    session_timezone: Option<&str>,
) -> Result<(Arc<dyn ExecutionPlan>, Arc<dyn ExecutionPlan>)> {
    let target_schema = Arc::new(target_schema.clone());
    let session_tz = session_timezone.map(Arc::<str>::from);
    let config_options = Arc::new(datafusion::config::ConfigOptions::default());
    let aligned_new = align_plan_to_target_schema(
        new_data_plan,
        &target_schema,
        session_tz.clone(),
        Arc::clone(&config_options),
    )?;
    let aligned_old =
        align_plan_to_target_schema(old_data_plan, &target_schema, session_tz, config_options)?;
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
        inspect_stats_parsed: options.include_stats_json,
    };
    let DeltaLogDatasourceScans {
        checkpoint_scan: checkpoint_scan_opt,
        commit_scan: commit_scan_opt,
        checkpoint_files,
        commit_files,
        needs_stats_parsed_fallback,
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
    let (stats_parsed_expr, relative_legacy_int96_paths) = if options.include_stats_json
        && needs_stats_parsed_fallback
        && has_add_field(FIELD_NAME_STATS_PARSED)
    {
        let relative_paths: Vec<Vec<String>> = legacy_int96_stats_paths
            .into_iter()
            .filter_map(|path| match path.as_slice() {
                [add, stats, rest @ ..]
                    if add == "add" && stats == FIELD_NAME_STATS_PARSED && !rest.is_empty() =>
                {
                    Some(rest.to_vec())
                }
                _ => None,
            })
            .collect();
        (
            Some(simplify(guard_add(get_add_field(FIELD_NAME_STATS_PARSED)))?),
            relative_paths,
        )
    } else {
        (None, Vec::new())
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
            Arc::new(
                DeltaLogReplayExec::new(input, table_url, version, checkpoint_files, commit_files)
                    .with_legacy_int96_stats_paths(relative_legacy_int96_paths),
            )
        }
        ReplayPipelineMode::Hash => {
            let checkpoint_scan =
                checkpoint_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let commit_scan =
                commit_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let checkpoint = build_branch(checkpoint_scan)?;
            let commits = build_branch(commit_scan)?;
            Arc::new(
                DeltaLogReplayExec::try_new_hash(
                    checkpoint,
                    commits,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )?
                .with_legacy_int96_stats_paths(relative_legacy_int96_paths),
            )
        }
        ReplayPipelineMode::HashCommits => {
            let commit_scan =
                commit_scan_opt.unwrap_or_else(|| empty_scan(Arc::clone(&input_schema)));
            let commits = build_branch(commit_scan)?;
            Arc::new(
                DeltaLogReplayExec::new_hash_commits(
                    commits,
                    table_url,
                    version,
                    checkpoint_files,
                    commit_files,
                )
                .with_legacy_int96_stats_paths(relative_legacy_int96_paths),
            )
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

    fn string_map_type(entries_name: &str, value_nullable: bool) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                entries_name,
                DataType::Struct(Fields::from(vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, value_nullable)),
                ])),
                false,
            )),
            false,
        )
    }

    fn nested_map_type(entries_name: &str, value_nullable: bool) -> DataType {
        DataType::Map(
            Arc::new(Field::new(
                entries_name,
                DataType::Struct(Fields::from(vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new(
                        "value",
                        string_map_type(entries_name, value_nullable),
                        true,
                    )),
                ])),
                false,
            )),
            false,
        )
    }

    fn list_of_map_type(item_name: &str, entries_name: &str, value_nullable: bool) -> DataType {
        DataType::List(Arc::new(Field::new(
            item_name,
            string_map_type(entries_name, value_nullable),
            true,
        )))
    }

    #[tokio::test]
    async fn align_schemas_for_union_casts_map_entries_and_nested_types_to_target_schema() {
        use datafusion::arrow::array::{
            Array, ArrayRef, ListArray, MapArray, RecordBatch, StringArray, StructArray,
        };
        use datafusion::arrow::buffer::OffsetBuffer;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::collect;

        let make_string_map = |entries_name: &str,
                               value_nullable: bool,
                               key: &str,
                               value: Option<&str>|
         -> MapArray {
            let keys: ArrayRef = Arc::new(StringArray::from(vec![key]));
            let values: ArrayRef = Arc::new(StringArray::from(vec![value]));
            let entries = StructArray::try_new(
                Fields::from(vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", DataType::Utf8, value_nullable)),
                ]),
                vec![keys, values],
                None,
            )
            .unwrap();
            MapArray::try_new(
                Arc::new(Field::new(entries_name, entries.data_type().clone(), false)),
                OffsetBuffer::new(vec![0i32, 1].into()),
                entries,
                None,
                false,
            )
            .unwrap()
        };

        let make_batch = |entries_name: &str,
                          list_item_name: &str,
                          value_nullable: bool,
                          val: Option<&str>,
                          dt: &str|
         -> RecordBatch {
            let m = make_string_map(entries_name, value_nullable, "k", val);

            let inner_map: ArrayRef =
                Arc::new(make_string_map(entries_name, value_nullable, "ik", val));
            let outer_keys: ArrayRef = Arc::new(StringArray::from(vec!["ok"]));
            let outer_entries = StructArray::try_new(
                Fields::from(vec![
                    Arc::new(Field::new("key", DataType::Utf8, false)),
                    Arc::new(Field::new("value", inner_map.data_type().clone(), true)),
                ]),
                vec![outer_keys, inner_map],
                None,
            )
            .unwrap();
            let nested_m = MapArray::try_new(
                Arc::new(Field::new(
                    entries_name,
                    outer_entries.data_type().clone(),
                    false,
                )),
                OffsetBuffer::new(vec![0i32, 1].into()),
                outer_entries,
                None,
                false,
            )
            .unwrap();

            let list_elem: ArrayRef =
                Arc::new(make_string_map(entries_name, value_nullable, "ak", val));
            let arr_m = ListArray::try_new(
                Arc::new(Field::new(
                    list_item_name,
                    list_elem.data_type().clone(),
                    true,
                )),
                OffsetBuffer::new(vec![0i32, 1].into()),
                list_elem,
                None,
            )
            .unwrap();

            let dt_arr: ArrayRef = Arc::new(StringArray::from(vec![dt]));
            let schema = Arc::new(Schema::new(vec![
                Field::new("m", m.data_type().clone(), true),
                Field::new("nested_m", nested_m.data_type().clone(), true),
                Field::new("arr_m", arr_m.data_type().clone(), true),
                Field::new("dt", DataType::Utf8, true),
            ]));
            RecordBatch::try_new(
                schema,
                vec![Arc::new(m), Arc::new(nested_m), Arc::new(arr_m), dt_arr],
            )
            .unwrap()
        };

        // New batch uses "entries" / "item" and non-nullable map values (as from from_json/literals).
        let new_batch = make_batch("entries", "item", false, Some("new_v"), "2026-12-03");
        // Old batch uses Delta's "key_value" / "element" and has a NULL map value in a surviving row.
        let old_batch = make_batch("key_value", "element", true, None, "2026-12-02");

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("m", string_map_type("key_value", true), true),
            Field::new("nested_m", nested_map_type("key_value", true), true),
            Field::new(
                "arr_m",
                list_of_map_type("element", "key_value", true),
                true,
            ),
            Field::new("dt", DataType::Utf8, true),
        ]));

        let new_plan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![new_batch.clone()]], new_batch.schema(), None)
                .unwrap();
        let old_plan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![old_batch.clone()]], old_batch.schema(), None)
                .unwrap();

        let (aligned_new, aligned_old) =
            align_schemas_for_union(new_plan, old_plan, target_schema.as_ref(), None).unwrap();
        let union_plan: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![aligned_new, aligned_old]).unwrap();

        assert_eq!(union_plan.schema().as_ref(), target_schema.as_ref());

        let batches = collect(union_plan, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 2);
    }

    #[tokio::test]
    async fn align_schemas_for_union_preserves_session_timezone_for_timestamp_casts() {
        use datafusion::arrow::array::{RecordBatch, TimestampMicrosecondArray};
        use datafusion::arrow::datatypes::TimeUnit;
        use datafusion::datasource::memory::MemorySourceConfig;
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::collect;

        // 2024-01-15 10:00:00 in America/Los_Angeles (UTC-8) == 2024-01-15 18:00:00 UTC.
        let local_10_00_us: i64 = 1_705_312_800_000_000;
        let utc_18_00_us: i64 = 1_705_341_600_000_000;

        let ntz_type = DataType::Timestamp(TimeUnit::Microsecond, None);
        let la_type = DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("America/Los_Angeles")),
        );
        let utc_type = DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")));

        let new_schema = Arc::new(Schema::new(vec![
            Field::new("ts_from_ntz", ntz_type, true),
            Field::new("ts_from_la", la_type, true),
        ]));
        let new_batch = RecordBatch::try_new(
            new_schema.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![local_10_00_us])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![utc_18_00_us])
                        .with_timezone("America/Los_Angeles"),
                ),
            ],
        )
        .unwrap();

        let target_schema = Arc::new(Schema::new(vec![
            Field::new("ts_from_ntz", utc_type.clone(), true),
            Field::new("ts_from_la", utc_type, true),
        ]));
        let old_batch = RecordBatch::try_new(
            target_schema.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![utc_18_00_us]).with_timezone("UTC")),
                Arc::new(TimestampMicrosecondArray::from(vec![utc_18_00_us]).with_timezone("UTC")),
            ],
        )
        .unwrap();

        let new_plan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![new_batch]], new_schema, None).unwrap();
        let old_plan: Arc<dyn ExecutionPlan> =
            MemorySourceConfig::try_new_exec(&[vec![old_batch]], target_schema.clone(), None)
                .unwrap();

        let (aligned_new, aligned_old) = align_schemas_for_union(
            new_plan,
            old_plan,
            target_schema.as_ref(),
            Some("America/Los_Angeles"),
        )
        .unwrap();
        let union_plan: Arc<dyn ExecutionPlan> =
            UnionExec::try_new(vec![aligned_new, aligned_old]).unwrap();

        let batches = collect(union_plan, Arc::new(TaskContext::default()))
            .await
            .unwrap();
        let from_ntz_values: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        let from_la_values: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        assert_eq!(from_ntz_values, vec![utc_18_00_us, utc_18_00_us]);
        assert_eq!(from_la_values, vec![utc_18_00_us, utc_18_00_us]);
    }
}
