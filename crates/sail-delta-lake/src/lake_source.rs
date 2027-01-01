// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::Session;
use datafusion::common::{
    DFSchema, DataFusionError, Result, not_impl_err, plan_datafusion_err, plan_err,
};
use datafusion::logical_expr::{LogicalPlan, TableSource};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::prelude::SessionConfig;
use datafusion_expr::expr::Sort;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{Expr, Extension, UserDefinedLogicalNodeCore};
use educe::Educe;
use sail_common::geoarrow::extension::GeoArrowWkbType;
use sail_common::spec::{SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::delta::{
    DeltaCatalogManaged, DeltaMetadataInfo, DeltaProtocolInfo,
    UC_MANAGED_DELTA_REQUIRED_PROPERTIES, is_delta_coordinated_property, is_unity_table_id_key,
    is_user_forbidden_reserved_delta_property, uc_managed_required_property_value,
    unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableColumnIdentity, ExistingCatalogSchema,
    LakehouseExecutionContext,
};
use sail_common_datafusion::column_features::{
    ColumnFeatureKey, ColumnFeatures, SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY,
};
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    BucketBy, CATALOG_TABLE_OPTION, DataSource, DeltaAppendPredicate, DeltaCheckConstraintExpr,
    DeltaConstraintViolation, LakeSnapshotPins, OptionLayer, PhysicalSinkInfo, PhysicalSinkMode,
    SinkInfo, SinkMode, SourceInfo, TableDefinitionReplace, create_sort_order,
    find_path_in_options, find_write_option,
};
use sail_common_datafusion::error::{NonRetryableError, WriteValidationError};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    DeltaCreateOptions, LakeCheckConstraint, LakeSource, LakeSourceAlterTableOperation,
    LakeSourceCreateTableColumn, LakeSourceCreateTableInfo, LakeSourceCreateTableResult,
    LakeSourceMetadata, LakeWriteCapabilities, LakeWriteDistribution, LakeWriteEffects,
    LakeWritePublication, LakeWriteRequirements, LakeWriteRequirementsRequest, RowLevelOperation,
    TableMetadataRequest, WriteOutputKind,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::schema::{nullable_query_field, nullable_query_schema};
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::streaming::event::schema::is_flow_event_schema;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_common_datafusion::variant::{
    EXTENSION_TYPE_METADATA_KEY, is_marked_variant_storage_type, is_variant_storage_field,
    with_variant_extension_if_marked_storage,
};
use sail_data_source::options::ResolveOptions;
use sail_data_source::resolve_table_url;
use sail_logical_plan::check_constraints::delta_check_constraint_predicate;
use sail_physical_plan::barrier::BarrierExec;
use serde_json::Value;
use url::Url;

use crate::catalog_managed::{
    is_spark_v2_reserved_table_property, metadata_with_catalog_managed,
    protocol_with_catalog_managed,
};
use crate::datasource::actions::adds_to_remove_actions;
use crate::delta_log::{HeaderLoadMode, StorageConfig, has_contiguous_commit_entries_after};
use crate::options::r#gen::{DeltaReadOptions, DeltaWriteOptions};
use crate::options::session_replace_where_constraint_check;
use crate::physical::table_scan_planner::plan_delta_table_scan;
use crate::physical_plan::DeltaStagedCreate;
use crate::physical_plan::planner::op_replace_matching::{ReplaceCriteria, build_replace_plan};
use crate::physical_plan::planner::{DeltaPhysicalPlanner, DeltaPlannerConfig, PlannerContext};
use crate::schema::manager::{
    canonicalize_partition_columns, is_check_constraint_property, protocol_for_existing_table,
    strip_implicit_write_column_feature_metadata, strip_protocol_properties,
};
use crate::schema::type_widening::alter_column_type as alter_delta_column_type;
use crate::schema::{
    ColumnMappingBase, add_type_widening_metadata, assign_column_mapping, collect_type_changes,
    column_mapping_mode, compute_max_column_id, evolve_schema, format_type_change_path,
    inject_default_expressions, inject_generation_expressions, inject_identity_columns,
    is_supported_type_change_for_write, metadata_for_create_with_struct_type,
    normalize_delta_schema, protocol_can_write_type_widening, protocol_for_metadata,
    strip_column_mapping_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    ColumnMappingMode, ColumnMetadataKey, CommitAction, DataType as DeltaDataType, DeltaOperation,
    Metadata, MetadataValue, Protocol, SaveMode, StructField, StructType, TableFeature,
    TableProperties, canonicalize_and_validate_table_properties, canonicalize_table_property_key,
    route_table_property_key,
};
use crate::table::{
    DeltaPinKey, DeltaSnapshot, PinnedSnapshotReload, catalog_managed_commit_context,
    create_delta_table_with_object_store, create_logstore_with_object_store,
    existing_catalog_managed_commit_context, infer_delta_logical_metadata,
    infer_delta_logical_schema, open_catalog_table_authoritative, open_table_error,
    pinned_version_unavailable_error, reload_pinned_snapshot, resolved_delta_catalog_context,
    try_open_catalog_table,
};
use crate::transaction::{CommitBuilder, CommitProperties};
use crate::{DeltaTableError, create_delta_source};

const DELTA_INVARIANTS_METADATA_KEY: &str = "delta.invariants";
const SPARK_METADATA_JSON_KEY: &str = "spark.metadata";

fn quote_delta_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn extract_raw_delta_invariant_metadata(
    field: &Field,
    display_path: &str,
) -> Result<Option<String>> {
    if let Some(raw) = field.metadata().get(DELTA_INVARIANTS_METADATA_KEY) {
        return Ok(Some(raw.clone()));
    }
    let Some(spark_json) = field.metadata().get(SPARK_METADATA_JSON_KEY) else {
        return Ok(None);
    };
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(spark_json) else {
        return Ok(None);
    };
    let Some(value) = map.get(DELTA_INVARIANTS_METADATA_KEY) else {
        return Ok(None);
    };
    match value {
        Value::String(raw) => Ok(Some(raw.clone())),
        other => plan_err!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {other}"
        ),
    }
}

fn delta_invariant_expression(field: &Field, display_path: &str) -> Result<Option<String>> {
    let Some(raw) = extract_raw_delta_invariant_metadata(field, display_path)? else {
        return Ok(None);
    };
    let unrecognized = || {
        plan_datafusion_err!(
            "[DELTA_UNRECOGNIZED_INVARIANT] Unrecognized invariant on column `{display_path}`: {raw}"
        )
    };
    let parsed: Value = serde_json::from_str(&raw).map_err(|_| unrecognized())?;
    let Value::Object(outer) = parsed else {
        return Err(unrecognized());
    };
    if outer.len() != 1 {
        return Err(unrecognized());
    }
    let Some(Value::Object(inner)) = outer.get("expression") else {
        return Err(unrecognized());
    };
    if inner.len() != 1 {
        return Err(unrecognized());
    }
    let Some(Value::String(sql)) = inner.get("expression") else {
        return Err(unrecognized());
    };
    if sql.trim().is_empty() {
        return Err(unrecognized());
    }
    Ok(Some(sql.clone()))
}

fn collect_delta_field_constraints(
    field: &Field,
    ancestors: &[&str],
    out: &mut Vec<LakeCheckConstraint>,
) -> Result<()> {
    let mut path = Vec::with_capacity(ancestors.len() + 1);
    path.extend_from_slice(ancestors);
    path.push(field.name().as_str());
    let display_path = path.join(".");
    let quoted_sql_path = path
        .iter()
        .map(|segment| quote_delta_identifier(segment))
        .collect::<Vec<_>>()
        .join(".");

    if !field.is_nullable() {
        out.push(LakeCheckConstraint {
            name: format!("{display_path} not null"),
            expression: format!("{quoted_sql_path} IS NOT NULL"),
            violation: DeltaConstraintViolation::NotNull {
                column: display_path.clone(),
            },
        });
    }
    if let Some(inv_sql) = delta_invariant_expression(field, &display_path)? {
        out.push(LakeCheckConstraint {
            name: format!("{display_path} invariant"),
            expression: inv_sql,
            violation: DeltaConstraintViolation::Invariant {
                column: display_path.clone(),
            },
        });
    }
    if !is_variant_storage_field(field)
        && let ArrowDataType::Struct(children) = field.data_type()
    {
        for child in children {
            collect_delta_field_constraints(child.as_ref(), &path, out)?;
        }
    }
    Ok(())
}

/// Delta Lake implementation of [`LakeSource`].
#[derive(Debug)]
pub struct DeltaLakeSource;

#[async_trait]
impl DataSource for DeltaLakeSource {
    fn name(&self) -> &str {
        "delta"
    }

    fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
        Some(self)
    }

    async fn create_source(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Arc<dyn TableSource>> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        create_delta_source(
            ctx,
            table_url,
            schema,
            options,
            read_case_sensitive,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn infer_schema(&self, ctx: &dyn Session, info: SourceInfo) -> Result<SchemaRef> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        infer_delta_logical_schema(
            ctx,
            table_url,
            schema,
            options,
            read_case_sensitive,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn create_writer(&self, ctx: &dyn Session, info: SinkInfo) -> Result<LogicalPlan> {
        let path = match find_path_in_options(&info.options) {
            Some(path) => path,
            None => match &info.mode {
                SinkMode::CreateStagedTable { info: create, .. } => create.path.clone(),
                SinkMode::ReplaceTable { replacement, .. } => replacement.location.clone(),
                _ => return plan_err!("missing path in Delta table options"),
            },
        };
        let SinkInfo {
            input,
            identity_columns_to_track,
            delta_append_predicate,
            delta_retry_validation_error,
            sql_insert,
            metadata_only,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by,
            options,
            lakehouse_table,
            snapshot_pins,
            overwrite_static_partition: _,
            catalog_commit: _,
        } = info;
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Delta format");
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta format");
        }
        match &mode {
            SinkMode::ReplaceTable {
                replacement,
                replace_metadata,
                ..
            } => {
                if replacement
                    .partition_by
                    .iter()
                    .any(|field| field.transform.is_some())
                {
                    return not_impl_err!("partition transforms for Delta format");
                }
                let (clean_options, _, _) = split_delta_write_option_layers(options.clone(), None)?;
                let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
                if *replace_metadata {
                    if delta_options.replace_where.is_some() {
                        return not_impl_err!("replaceWhere with staged Delta table replacement");
                    }
                    reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
                    if delta_options.overwrite_schema.is_none() {
                        validate_replace_overwrite_schema_properties(
                            &replacement.property_updates,
                        )?;
                    }
                }
            }
            SinkMode::ReplaceTableDefinition(replace) => {
                if replace
                    .partition_by
                    .iter()
                    .any(|field| field.transform.is_some())
                {
                    return not_impl_err!("partition transforms for Delta format");
                }
                if replace.replace_metadata {
                    let (clean_options, _, _) =
                        split_delta_write_option_layers(options.clone(), None)?;
                    let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
                    reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
                    if delta_options.overwrite_schema.is_none() {
                        validate_replace_overwrite_schema_properties(&replace.properties)?;
                    }
                }
            }
            SinkMode::CreateStagedTable { info: create, .. } => {
                if create
                    .partition_by
                    .iter()
                    .any(|field| field.transform.is_some())
                {
                    return not_impl_err!("partition transforms for Delta format");
                }
                if create.replace {
                    let required_properties = create
                        .delta_create
                        .as_ref()
                        .map(|delta| &delta.required_properties);
                    let (clean_options, _, _) =
                        split_delta_write_option_layers(options.clone(), required_properties)?;
                    let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
                    reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
                    if delta_options.overwrite_schema.is_none() {
                        validate_replace_overwrite_schema_properties(&create.properties)?;
                    }
                }
            }
            _ => {}
        }
        // Capture the session setting now. The assertion must stay separate from
        // the source query's predicates through logical and physical optimization.
        let replace_where_check = if let SinkMode::OverwriteIf { condition } = &mode
            && session_replace_where_constraint_check(ctx.config())?
            && let constraints = replace_where_constraints(condition)
            && !constraints.is_empty()
        {
            Some(delta_check_constraint_predicate(&constraints, None)?)
        } else {
            None
        };
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(DeltaWriteNode::new(
                Arc::new(input),
                DeltaWriteNodeOptions {
                    replace_where_check,
                    append_predicate: delta_append_predicate,
                    retry_validation_error: delta_retry_validation_error,
                    identity_columns_to_track,
                    output: if sql_insert {
                        CommandOutput::Empty
                    } else {
                        CommandOutput::Count
                    },
                    metadata_only,
                    path,
                    mode,
                    partition_by,
                    bucket_by,
                    sort_order,
                    cluster_by,
                    options,
                    lakehouse_table,
                    snapshot_pins,
                },
            )),
        }))
    }

    async fn create_physical_scan(
        &self,
        ctx: &dyn Session,
        source: Arc<dyn TableSource>,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan_delta_table_scan(ctx, &source, projection, filters, limit)
            .await?
            .ok_or_else(|| plan_datafusion_err!("expected DeltaTableSource"))
    }

    async fn create_physical_writer(
        &self,
        ctx: &dyn Session,
        info: PhysicalSinkInfo,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let path = match find_path_in_options(&info.options) {
            Some(path) => path,
            None => match &info.mode {
                SinkMode::CreateStagedTable { info: create, .. } => create.path.clone(),
                _ => return plan_err!("missing path in Delta table options"),
            },
        };
        let PhysicalSinkInfo {
            input,
            identity_columns_to_track,
            delta_append_predicate,
            sql_insert,
            metadata_only,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by,
            options,
            lakehouse_table,
            snapshot_pins,
            overwrite_static_partition: _,
            catalog_commit: _,
        } = info;
        if matches!(mode, SinkMode::ReplaceTable { .. }) {
            return plan_err!("staged table replacement is not supported for Delta format");
        }
        if bucket_by.is_some() {
            return not_impl_err!("bucketing for Delta format");
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta format");
        }
        match &mode {
            SinkMode::ReplaceTableDefinition(replace) => {
                if replace
                    .partition_by
                    .iter()
                    .any(|field| field.transform.is_some())
                {
                    return not_impl_err!("partition transforms for Delta format");
                }
                if replace.replace_metadata {
                    let (clean_options, _, _) =
                        split_delta_write_option_layers(options.clone(), None)?;
                    let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
                    reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
                    if delta_options.overwrite_schema.is_none() {
                        validate_replace_overwrite_schema_properties(&replace.properties)?;
                    }
                }
            }
            SinkMode::CreateStagedTable { info: create, .. } => {
                if create
                    .partition_by
                    .iter()
                    .any(|field| field.transform.is_some())
                {
                    return not_impl_err!("partition transforms for Delta format");
                }
                if create.replace {
                    let required_properties = create
                        .delta_create
                        .as_ref()
                        .map(|delta| &delta.required_properties);
                    let (clean_options, _, _) =
                        split_delta_write_option_layers(options.clone(), required_properties)?;
                    let delta_options = DeltaWriteOptions::resolve(ctx, clean_options)?;
                    reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
                    if delta_options.overwrite_schema.is_none() {
                        validate_replace_overwrite_schema_properties(&create.properties)?;
                    }
                }
            }
            _ => {}
        }
        let replace_where_check = if let SinkMode::OverwriteIf { condition } = &mode
            && session_replace_where_constraint_check(ctx.config())?
            && let constraints = replace_where_constraints(condition)
            && !constraints.is_empty()
        {
            Some(delta_check_constraint_predicate(&constraints, None)?)
        } else {
            None
        };
        let node_options = DeltaWriteNodeOptions {
            replace_where_check,
            append_predicate: delta_append_predicate,
            retry_validation_error: None,
            identity_columns_to_track,
            output: if sql_insert {
                CommandOutput::Empty
            } else {
                CommandOutput::Count
            },
            metadata_only,
            path,
            mode,
            partition_by,
            bucket_by,
            sort_order,
            cluster_by,
            options,
            lakehouse_table,
            snapshot_pins,
        };
        let input_df_schema = Arc::new(DFSchema::try_from(input.schema())?);
        plan_delta_write(ctx, &input_df_schema, input, &node_options).await
    }
}

fn validate_layout_append_predicate(
    partitions: &[String],
    sql: &str,
    predicate: Option<DeltaAppendPredicate>,
) -> Result<()> {
    let partition_only = match predicate {
        Some(DeltaAppendPredicate::Columns {
            names,
            case_sensitive,
        }) => names.iter().all(|name| {
            partitions
                .iter()
                .any(|p| p == name || (!case_sensitive && spark_case_insensitive_name_eq(p, name)))
        }),
        Some(DeltaAppendPredicate::DataFilter) => false,
        Some(DeltaAppendPredicate::Invalid(error)) => {
            return plan_err!(
                "[DELTA_FAILED_RECOGNIZE_PREDICATE] Cannot recognize the predicate '{sql}': {error}"
            );
        }
        None => {
            return datafusion::common::internal_err!("missing Delta append predicate analysis");
        }
    };
    if !partition_only {
        return plan_err!(
            "[DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET] 'replaceWhere' requires a partition predicate with dataChange=false"
        );
    }
    Ok(())
}

fn replace_where_constraints(condition: &ExprWithSource) -> Vec<DeltaCheckConstraintExpr> {
    // Delta's extractConstraints ignores constant-only top-level conjuncts, not
    // constants nested within column-bearing expressions (such as OR).
    split_conjunction(&condition.expr)
        .into_iter()
        .filter(|expr| expr.any_column_refs())
        .map(|expr| DeltaCheckConstraintExpr {
            name: "replaceWhere".to_string(),
            expression: condition
                .source
                .clone()
                .unwrap_or_else(|| condition.expr.to_string()),
            expr: expr.clone(),
            violation: DeltaConstraintViolation::ReplaceWhere,
        })
        .collect()
}

#[async_trait]
impl LakeSource for DeltaLakeSource {
    fn write_capabilities(&self) -> LakeWriteCapabilities {
        LakeWriteCapabilities {
            append: true,
            overwrite: true,
            conditional_overwrite: true,
            replace_on: true,
            replace_using: true,
            delete: true,
            update: true,
            merge: true,
            schema_evolution: true,
            atomic_publication: true,
            partition_writes: true,
            check_constraints: true,
            generated_columns: true,
            identity_columns: true,
            in_place_table_replace: true,
            staged_table_replace: false,
            liquid_clustering: true,
            convert_to_format: true,
            shallow_clone: true,
            empty_string_partition_to_null: true,
            allows_nullable_column_omission: false,
            allows_positional_omittable_columns: true,
            requires_absolute_location_url: false,
            rejects_small_int_schema_evolution: false,
        }
    }

    async fn write_requirements(
        &self,
        _ctx: &dyn Session,
        request: LakeWriteRequirementsRequest,
    ) -> Result<LakeWriteRequirements> {
        let mut check_constraints: Vec<LakeCheckConstraint> = Vec::new();
        for field in request.schema.fields() {
            collect_delta_field_constraints(field.as_ref(), &[], &mut check_constraints)?;
        }
        let mut prop_constraints: Vec<LakeCheckConstraint> = Vec::new();
        for (k, v) in request
            .table_properties
            .iter()
            .chain(request.write_options.iter())
        {
            let trimmed = k.trim();
            let stripped = if trimmed.len() > 7
                && trimmed
                    .get(..7)
                    .is_some_and(|p| p.eq_ignore_ascii_case("option."))
            {
                &trimmed[7..]
            } else {
                trimmed
            };
            if stripped.len() > "delta.constraints.".len()
                && stripped[.."delta.constraints.".len()].eq_ignore_ascii_case("delta.constraints.")
            {
                let name = stripped["delta.constraints.".len()..].to_string();
                if let Some(existing) = prop_constraints
                    .iter_mut()
                    .find(|c| c.name.eq_ignore_ascii_case(&name))
                {
                    existing.name = name;
                    existing.expression = v.clone();
                    existing.violation = DeltaConstraintViolation::Check;
                } else {
                    prop_constraints.push(LakeCheckConstraint {
                        name,
                        expression: v.clone(),
                        violation: DeltaConstraintViolation::Check,
                    });
                }
            }
        }
        check_constraints.extend(prop_constraints);
        check_constraints.sort_by_key(|c| {
            let tier = match c.violation {
                DeltaConstraintViolation::NotNull { .. } => 0u8,
                DeltaConstraintViolation::Invariant { .. } => 1u8,
                DeltaConstraintViolation::Check => 2u8,
                DeltaConstraintViolation::ReplaceWhere => 3u8,
            };
            (tier, c.name.to_lowercase())
        });

        let mut generated_columns = Vec::new();
        let mut default_columns = Vec::new();
        for field in request.schema.fields() {
            let features = ColumnFeatures::from_field(field);
            if let Some(expr) = features.generation_expression() {
                generated_columns.push((field.name().clone(), expr));
            }
            if features.current_default_value()?.is_none()
                && let Some(expr) = features.current_default()
            {
                default_columns.push((field.name().clone(), expr));
            }
        }
        Ok(LakeWriteRequirements {
            check_constraints,
            generated_columns,
            default_columns,
            required_ordering: Vec::new(),
            required_distribution: LakeWriteDistribution::Unspecified,
            publication: if request.is_replace {
                LakeWritePublication::InPlaceReplace
            } else {
                LakeWritePublication::Atomic
            },
            extra_effects: LakeWriteEffects::default(),
        })
    }

    fn type_widening_enabled(&self, properties: &[(String, String)]) -> bool {
        properties.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("delta.enableTypeWidening") && v.eq_ignore_ascii_case("true")
        })
    }

    fn supports_convert_from(&self, source_format: &str) -> bool {
        source_format.eq_ignore_ascii_case("parquet")
    }

    fn inherits_table_like_properties(&self) -> bool {
        true
    }

    fn inherits_table_like_property(&self, key: &str) -> bool {
        !is_delta_coordinated_property(key)
    }

    fn write_output_schema(&self, kind: WriteOutputKind) -> SchemaRef {
        match kind {
            WriteOutputKind::Delete | WriteOutputKind::Update => {
                Arc::new(Schema::new(vec![Field::new(
                    "num_affected_rows",
                    ArrowDataType::Int64,
                    false,
                )]))
            }
            WriteOutputKind::Merge => CommandOutput::MergeRows.schema(),
            WriteOutputKind::CreateTableAsSelect => CommandOutput::Count.schema(),
            WriteOutputKind::Insert => Arc::new(Schema::empty()),
        }
    }

    fn prepare_table_cache_invalidation(
        &self,
        ctx: &datafusion::execution::TaskContext,
    ) -> Option<sail_common_datafusion::lakesource::TableCacheInvalidator> {
        let cache = ctx
            .session_config()
            .get_extension::<crate::DeltaSnapshotCache>()?;
        Some(Box::new(move |provider_id, catalog_tables, locations| {
            cache.invalidate_tables(provider_id, catalog_tables);
            for location in locations {
                cache.invalidate_location(location);
            }
        }))
    }

    fn with_metadata_columns(
        &self,
        source: &dyn TableSource,
        requested: &dyn Fn(&str, Option<&str>) -> bool,
    ) -> Result<Option<sail_common_datafusion::lakesource::MetadataScan>> {
        use crate::datasource::file_metadata::{FileMetadataField, METADATA};

        let Some(table) = source.downcast_ref::<crate::logical::DeltaTableSource>() else {
            return Ok(None);
        };
        let tracked = crate::datasource::RowTrackingScanColumns::enabled(table.snapshot());
        let fields: Vec<_> = FileMetadataField::ALL
            .into_iter()
            .filter(|field| tracked || !field.is_row_tracking())
            .filter(|field| requested(METADATA, Some(field.name())))
            .collect();
        if fields.is_empty() {
            return Ok(None);
        }
        Ok(Some(sail_common_datafusion::lakesource::MetadataScan {
            source: Arc::new(table.with_file_metadata(fields)),
            through_projection: true,
        }))
    }

    fn supports_type_widening(&self, from: &ArrowDataType, to: &ArrowDataType) -> bool {
        DeltaDataType::try_from(from)
            .ok()
            .zip(DeltaDataType::try_from(to).ok())
            .is_some_and(|(from, to)| {
                crate::schema::type_widening::is_supported_type_change(&from, &to)
            })
    }

    fn selects_table_version(&self, options: &[(String, String)]) -> bool {
        let Ok(resolved) = DeltaReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }]) else {
            return false;
        };
        resolved.version_as_of.is_some()
            || resolved.timestamp_as_of.is_some()
            || (resolved.read_change_feed
                && (resolved.ending_version.is_some() || resolved.ending_timestamp.is_some()))
    }

    fn pins_snapshot(&self, options: &[(String, String)]) -> bool {
        let Ok(resolved) = DeltaReadOptions::resolve_option_layers(vec![OptionLayer::OptionList {
            items: options.to_vec(),
        }]) else {
            return false;
        };
        resolved.version_as_of.is_none()
            && resolved.timestamp_as_of.is_none()
            && !resolved.read_change_feed
    }

    async fn prepare_shallow_clone(
        &self,
        ctx: &datafusion::execution::TaskContext,
        source: futures::future::BoxFuture<'_, Result<String>>,
        destination: &str,
        mode: sail_common::spec::CreateTableMode,
        options: sail_common_datafusion::lakesource::LakeSourceCloneOptions,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceClone> {
        crate::clone::prepare(ctx, source, destination, mode, options).await
    }

    async fn prepare_convert_to_delta(
        &self,
        ctx: &datafusion::execution::TaskContext,
        info: sail_common_datafusion::lakesource::LakeSourceConvertToDeltaInfo,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceConvertToDelta> {
        crate::convert::prepare(ctx, info).await
    }

    fn procedure_provider(
        self: Arc<Self>,
    ) -> Option<Arc<dyn sail_common_datafusion::lakeprocedure::LakeProcedureProvider>> {
        Some(self)
    }

    async fn current_table_version(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Option<i64>> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            options,
            read_case_sensitive,
            snapshot_pins,
            ..
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        let (snapshot, _, _) = crate::table::load_delta_read_state(
            ctx,
            table_url,
            schema,
            options,
            true,
            read_case_sensitive,
            lakehouse_table,
            crate::table::DeltaPinAccess::read_only(snapshot_pins.as_deref()),
        )
        .await?;
        Ok(Some(snapshot.version()))
    }

    async fn table_properties(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<Vec<(String, String)>> {
        let table_url = Self::parse_table_url(ctx, info.paths).await?;
        let storage_options: Vec<_> = info
            .options
            .iter()
            .filter_map(|layer| match layer {
                OptionLayer::TablePropertyList { items } => Some(items),
                _ => None,
            })
            .flatten()
            .filter(|(key, _)| {
                key.strip_prefix("option.")
                    .is_some_and(|key| !key.to_ascii_lowercase().starts_with("fs."))
            })
            .cloned()
            .collect();
        let options = DeltaReadOptions::resolve(ctx, info.options)?;
        let mut properties =
            crate::table::delta_table_properties(ctx, table_url, options, info.lakehouse_table)
                .await?;
        properties.extend(storage_options);
        Ok(properties)
    }

    async fn infer_metadata(
        &self,
        ctx: &dyn Session,
        info: SourceInfo,
    ) -> Result<LakeSourceMetadata> {
        let SourceInfo {
            paths,
            lakehouse_table,
            schema,
            constraints: _,
            partition_by: _,
            bucket_by: _,
            sort_order: _,
            options,
            read_case_sensitive,
            snapshot_pins,
        } = info;
        let table_url = Self::parse_table_url(ctx, paths).await?;
        let options = DeltaReadOptions::resolve(ctx, options)?;
        infer_delta_logical_metadata(
            ctx,
            table_url,
            schema,
            options,
            read_case_sensitive,
            lakehouse_table,
            snapshot_pins.as_deref(),
        )
        .await
    }

    async fn infer_table_metadata(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<LakehouseExecutionContext>,
        _metadata_location: Option<String>,
        request: TableMetadataRequest,
    ) -> Result<Option<LakeSourceMetadata>> {
        let table_url = resolve_table_url(path.to_string())?;
        let object_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)?;
        let log_store =
            create_logstore_with_object_store(object_store, table_url.clone(), Default::default())?;
        let Some(table) = crate::table::try_open_catalog_table_if_exists(
            ctx,
            lakehouse_table.as_ref(),
            log_store,
            DeltaSnapshotConfig {
                require_files: false,
                ..Default::default()
            },
            None,
        )
        .await?
        else {
            return Ok(None);
        };
        let snapshot = table.snapshot()?;
        let schema =
            crate::datasource::df_logical_schema(snapshot, &None, &None, &None, &None, None)?;
        let mut properties = table.get_properties()?;
        if request.is_definition() {
            // Copy the logical configuration. The new table assigns its own
            // column and row identities and has a separate commit history.
            properties.retain(|(key, _)| {
                !is_spark_v2_reserved_table_property(key)
                    && !is_delta_coordinated_property(key)
                    && !crate::spec::properties::is_materialized_row_tracking_property(key)
                    && !key.eq_ignore_ascii_case("delta.lastUpdateVersion")
                    && !key.eq_ignore_ascii_case("delta.lastCommitTimestamp")
                    && !key.eq_ignore_ascii_case("delta.rowTracking.rowIdHighWaterMark")
                    && !key.eq_ignore_ascii_case("delta.columnMapping.maxColumnId")
                    && !key.eq_ignore_ascii_case("delta.inCommitTimestampEnablementVersion")
                    && !key.eq_ignore_ascii_case("delta.inCommitTimestampEnablementTimestamp")
            });
            if let Some(description) = snapshot.metadata().description() {
                properties.push(("comment".to_string(), description.to_string()));
            }
        }
        let cluster_by = if request == TableMetadataRequest::ShowCreate
            && crate::clustering::is_liquid_clustered(snapshot)
        {
            Some(crate::clustering::extract_logical_clustering_columns(
                snapshot,
            )?)
        } else {
            None
        };
        Ok(Some(LakeSourceMetadata {
            cluster_by,
            schema,
            properties,
            partition_by: Some(sail_common_datafusion::catalog::identity_partition_fields(
                snapshot.metadata().partition_columns(),
            )),
        }))
    }

    async fn create_table_metadata(
        &self,
        ctx: &datafusion::execution::TaskContext,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        self.create_or_replace_table_metadata(ctx, info).await
    }

    async fn replace_empty_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        replacement: sail_common_datafusion::catalog::TableReplacement,
    ) -> Result<()> {
        self.replace_empty_delta_table(ctx, replacement).await
    }

    async fn plan_row_level_operation(
        &self,
        _ctx: &dyn Session,
        operation: RowLevelOperation,
    ) -> Result<LogicalPlan> {
        match operation {
            RowLevelOperation::Truncate {
                target_plan,
                target,
            } => {
                let mode = sail_common_datafusion::datasource::RowLevelWriteMode::CopyOnWrite;
                Ok(LogicalPlan::Extension(datafusion_expr::Extension {
                    node: Arc::new(
                        sail_logical_plan::row_level::RowLevelWriteNode::new_truncate(
                            target_plan,
                            mode,
                            *target,
                        )?,
                    ),
                }))
            }
            RowLevelOperation::Delete(info) => crate::logical::delete::expand_delete_node(*info),
            RowLevelOperation::Update(info) => crate::logical::update::expand_update_node(*info),
            RowLevelOperation::Merge(info) => crate::logical::merge::expand_merge_node(*info),
        }
    }

    async fn alter_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        operation: LakeSourceAlterTableOperation,
        lakehouse_table: Option<LakehouseExecutionContext>,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
        let catalog_updated = match operation {
            LakeSourceAlterTableOperation::AlterSnapshotReference { .. } => {
                not_impl_err!("Snapshot references require an Iceberg table")
            }
            LakeSourceAlterTableOperation::AlterIdentifierFields { .. } => {
                not_impl_err!("Identifier fields require an Iceberg table")
            }
            LakeSourceAlterTableOperation::AlterPartitionSpec { .. }
            | LakeSourceAlterTableOperation::SetPartitioning { .. } => {
                return not_impl_err!("Partition spec evolution requires an Iceberg table");
            }
            LakeSourceAlterTableOperation::SetWriteOrder { .. } => {
                return not_impl_err!("WRITE ORDERED BY requires an Iceberg table");
            }
            LakeSourceAlterTableOperation::SetLocation { location } => {
                return crate::ddl::set_location(ctx, path, lakehouse_table.as_ref(), &location)
                    .await;
            }
            LakeSourceAlterTableOperation::ReplaceColumns {
                schema,
                case_sensitive,
            } => {
                return crate::ddl::replace_columns(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &schema,
                    case_sensitive,
                )
                .await;
            }
            LakeSourceAlterTableOperation::AlterColumns {
                changes,
                case_sensitive,
            } => {
                return crate::ddl::alter_columns(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &changes,
                    case_sensitive,
                )
                .await;
            }
            LakeSourceAlterTableOperation::SetTableProperties { changes, if_exists } => {
                self.alter_table_properties(ctx, path, lakehouse_table.as_ref(), changes, if_exists)
                    .await
            }
            LakeSourceAlterTableOperation::AlterColumnType {
                column_path,
                data_type,
                case_sensitive,
                ..
            } => {
                return self
                    .alter_table_column_type(
                        ctx,
                        path,
                        lakehouse_table.as_ref(),
                        column_path,
                        data_type,
                        case_sensitive,
                    )
                    .await;
            }
            LakeSourceAlterTableOperation::AlterColumnDefault {
                column_path,
                default,
            } => {
                self.alter_table_column_default(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    column_path,
                    default,
                )
                .await
            }
            LakeSourceAlterTableOperation::DropCheckConstraint { name, if_exists } => {
                crate::ddl::drop_check_constraint(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    name,
                    if_exists,
                )
                .await
            }
            LakeSourceAlterTableOperation::AddCheckConstraint {
                name,
                expression,
                validated_version,
            } => {
                self.add_check_constraint(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &name,
                    &expression,
                    validated_version,
                )
                .await
            }
            LakeSourceAlterTableOperation::ClusterBy {
                columns,
                case_sensitive,
            } => {
                crate::ddl::alter_clustering(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    columns,
                    case_sensitive,
                )
                .await
            }
            LakeSourceAlterTableOperation::SyncIdentity {
                column_path,
                case_sensitive,
            } => {
                return crate::ddl::sync_identity(
                    ctx,
                    path,
                    lakehouse_table.as_ref(),
                    &column_path,
                    case_sensitive,
                )
                .await;
            }
        }?;
        Ok(
            sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                catalog_updated,
                ..Default::default()
            },
        )
    }
}

#[derive(Clone, Educe)]
#[educe(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct DeltaWriteNodeOptions {
    #[educe(Debug(ignore))]
    pub replace_where_check: Option<Expr>,
    #[educe(Debug(ignore))]
    pub append_predicate: Option<DeltaAppendPredicate>,
    #[educe(Debug(ignore))]
    pub retry_validation_error: Option<WriteValidationError>,
    pub identity_columns_to_track: Vec<String>,
    pub output: CommandOutput,
    #[educe(Debug(ignore))]
    pub metadata_only: bool,
    pub path: String,
    pub mode: SinkMode,
    pub partition_by: Vec<CatalogPartitionField>,
    pub bucket_by: Option<BucketBy>,
    pub sort_order: Vec<Sort>,
    pub cluster_by: Option<Vec<Vec<String>>>,
    #[educe(PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub options: Vec<OptionLayer>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    #[educe(Debug(ignore), PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub snapshot_pins: Option<Arc<LakeSnapshotPins>>,
}

#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash, PartialOrd)]
pub struct DeltaWriteNode {
    input: Arc<LogicalPlan>,
    options: DeltaWriteNodeOptions,
    #[educe(PartialOrd(ignore))]
    schema: datafusion_common::DFSchemaRef,
}

impl DeltaWriteNode {
    pub fn new(input: Arc<LogicalPlan>, options: DeltaWriteNodeOptions) -> Self {
        Self {
            input,
            schema: options.output.df_schema(),
            options,
        }
    }

    pub fn options(&self) -> &DeltaWriteNodeOptions {
        &self.options
    }
}

impl UserDefinedLogicalNodeCore for DeltaWriteNode {
    fn name(&self) -> &str {
        "DeltaWrite"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref()]
    }

    fn schema(&self) -> &datafusion_common::DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DeltaWrite: options={:?}", self.options)?;
        if let Some(check) = &self.options.replace_where_check {
            write!(f, ", check={check}")?;
        }
        if self.options.metadata_only {
            write!(f, ", metadata_only=true")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        Ok(Self {
            input: Arc::new(inputs.one()?),
            options: self.options.clone(),
            schema: self.schema.clone(),
        })
    }
}

pub(crate) async fn plan_delta_write(
    ctx: &dyn Session,
    input_df_schema: &Arc<DFSchema>,
    physical_input: Arc<dyn ExecutionPlan>,
    node_options: &DeltaWriteNodeOptions,
) -> Result<Arc<dyn ExecutionPlan>> {
    let DeltaWriteNodeOptions {
        replace_where_check,
        append_predicate,
        retry_validation_error,
        identity_columns_to_track,
        output,
        metadata_only,
        path,
        mode,
        partition_by,
        bucket_by: _,
        sort_order,
        cluster_by,
        options,
        mut lakehouse_table,
        snapshot_pins,
    } = node_options.clone();

    if is_flow_event_schema(input_df_schema.as_arrow()) {
        return not_impl_err!("writing streaming data to Delta table");
    }

    // Validate only incoming rows, before adding retained rows or CDC branches.
    // A barrier prevents filter pushdown from evaluating the assertion on rows
    // that the source query has filtered out.
    let physical_input = if let Some(predicate) = replace_where_check {
        let check = ctx.create_physical_expr(predicate, input_df_schema)?;
        let input = Arc::new(BarrierExec::new(vec![], physical_input));
        Arc::new(FilterExec::try_new(check, input)?) as Arc<dyn ExecutionPlan>
    } else {
        physical_input
    };

    let mut create_table: Option<Box<LakeSourceCreateTableInfo>> = None;
    let mut staged_ignore_if_exists = false;
    let mut table_definition_replace: Option<TableDefinitionReplace> = None;
    let mut table_replacement: Option<sail_common_datafusion::catalog::TableReplacement> = None;
    let mut replacement_case_sensitive = false;
    let mut replace = None;
    let mut predicate_columns = 0;
    let mut mode = match mode {
        SinkMode::ErrorIfExists => PhysicalSinkMode::ErrorIfExists,
        SinkMode::IgnoreIfExists => PhysicalSinkMode::IgnoreIfExists,
        SinkMode::Append => PhysicalSinkMode::Append,
        SinkMode::Overwrite => PhysicalSinkMode::Overwrite,
        SinkMode::ReplaceTableDefinition(replace) => {
            if replace
                .partition_by
                .iter()
                .any(|field| field.transform.is_some())
            {
                return not_impl_err!("partition transforms for Delta format");
            }
            table_definition_replace = Some(*replace);
            PhysicalSinkMode::Overwrite
        }
        SinkMode::OverwriteUsing {
            columns,
            case_sensitive,
            source_keys,
        } => {
            let history_columns = find_write_option(&options, "replaceUsing")
                .map(str::to_owned)
                .unwrap_or_else(|| columns.join(", "));
            replace = Some((
                ReplaceCriteria::Using {
                    columns,
                    history_columns,
                    source_keys,
                },
                case_sensitive,
            ));
            PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: None,
            }
        }
        SinkMode::OverwriteOn {
            condition,
            case_sensitive,
            predicate_columns: count,
        } => {
            predicate_columns = count;
            replace = Some((ReplaceCriteria::On(condition), case_sensitive));
            PhysicalSinkMode::OverwriteIf {
                condition: None,
                source: None,
            }
        }
        SinkMode::OverwriteIf { condition } => {
            let source = condition.source.clone();
            PhysicalSinkMode::OverwriteIf {
                condition: Some(condition),
                source,
            }
        }
        SinkMode::OverwritePartitions => PhysicalSinkMode::OverwritePartitions,
        SinkMode::ReplaceTable {
            replacement,
            replace_metadata,
            case_sensitive,
            ..
        } => {
            replacement_case_sensitive = case_sensitive;
            if replacement
                .partition_by
                .iter()
                .any(|field| field.transform.is_some())
            {
                return not_impl_err!("partition transforms for Delta format");
            }
            if replace_metadata {
                table_definition_replace = Some(TableDefinitionReplace {
                    columns: unpack_replacement_to_create_columns(&replacement.columns),
                    comment: replacement.comment.clone(),
                    properties: replacement.property_updates.clone(),
                    partition_by: replacement.partition_by.clone(),
                    replace_metadata,
                    existing_catalog_schema: None,
                });
            }
            table_replacement = Some(*replacement);
            PhysicalSinkMode::Overwrite
        }
        SinkMode::CreateStagedTable {
            info,
            ignore_if_exists,
        } => {
            if let Some(ref mut context) = lakehouse_table
                && context.table_identity.table_id.is_none()
            {
                context.table_identity.table_id = info
                    .delta_create
                    .as_ref()
                    .and_then(|delta| delta.staging_table_id.clone());
            }
            create_table = Some(info);
            staged_ignore_if_exists = ignore_if_exists;
            if ignore_if_exists {
                PhysicalSinkMode::IgnoreIfExists
            } else {
                PhysicalSinkMode::ErrorIfExists
            }
        }
    };
    let replaces_metadata = table_definition_replace
        .as_ref()
        .is_some_and(|replace| replace.replace_metadata);
    let is_table_replace =
        replaces_metadata || create_table.as_ref().is_some_and(|info| info.replace);
    let existing_catalog_schema = table_definition_replace
        .as_ref()
        .and_then(|replace| replace.existing_catalog_schema.clone());
    let enforces_non_cm_replace_schema = existing_catalog_schema.is_some()
        || (table_definition_replace.is_some()
            && resolved_delta_catalog_context(lakehouse_table.as_ref()).is_some());
    let physical_sort = create_sort_order(ctx, sort_order, input_df_schema)?;
    let requested_partition_columns = match &table_definition_replace {
        Some(replace) if !replace.partition_by.is_empty() => replace
            .partition_by
            .iter()
            .map(|field| field.column.clone())
            .collect::<Vec<_>>(),
        _ => partition_by
            .into_iter()
            .map(|field| field.column)
            .collect::<Vec<_>>(),
    };

    let table_url = DeltaLakeSource::parse_table_url(ctx, vec![path]).await?;
    // For ErrorIfExists / IgnoreIfExists, Delta checks table existence before
    // rejecting incompatible replaceOn or replaceUsing option combinations on a new table.
    let deferred_replace_error = if replace.is_none()
        && matches!(
            mode,
            PhysicalSinkMode::ErrorIfExists | PhysicalSinkMode::IgnoreIfExists
        )
        && (find_write_option(&options, "replaceUsing").is_some()
            || find_write_option(&options, "replaceOn").is_some())
    {
        if find_write_option(&options, "replaceWhere").is_some()
            || find_write_option(&options, "replace_where").is_some()
        {
            Some(
                "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceWhere and replaceUsing or replaceOn",
            )
        } else if find_write_option(&options, "replaceOn").is_some()
            && find_write_option(&options, "replaceUsing").is_some()
        {
            Some(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing with replaceOn or overwriteSchema",
            )
        } else if ["dataChange", "data_change"].iter().any(|key| {
            find_write_option(&options, key).is_some_and(|v| v.eq_ignore_ascii_case("false"))
        }) {
            Some(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing or replaceOn with dataChange=false",
            )
        } else if ["partitionOverwriteMode", "partition_overwrite_mode"]
            .iter()
            .any(|key| find_write_option(&options, key).is_some())
        {
            Some(
                "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine replaceUsing or replaceOn with partitionOverwriteMode",
            )
        } else {
            None
        }
    } else {
        None
    };
    let required_properties = create_table
        .as_deref()
        .and_then(|table| table.delta_create.as_ref())
        .map(|delta| &delta.required_properties);
    let has_replace_on = find_write_option(&options, "replaceOn").is_some();
    let (options, mut option_table_properties, mut explicit_table_properties) =
        split_delta_write_option_layers(options, required_properties)?;
    let mut delta_options = DeltaWriteOptions::resolve(ctx, options)?;
    if is_table_replace {
        reject_overwrite_schema_false_on_replace(delta_options.overwrite_schema)?;
    }
    if let Some(replace) = &table_definition_replace
        && replace.replace_metadata
    {
        if delta_options.overwrite_schema.is_none() {
            validate_replace_overwrite_schema_properties(&replace.properties)?;
        }
        for (key, value) in &replace.properties {
            if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                return plan_err!(
                    "Delta table property `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                );
            } else if let Some(opt_key) = key.strip_prefix("option.") {
                if let Some(property_key) = route_table_property_key(opt_key) {
                    let property_key =
                        crate::spec::properties::canonicalize_alter_table_property_key(
                            &property_key,
                        );
                    option_table_properties.push((property_key, value.clone()));
                }
            } else if key.to_ascii_lowercase().starts_with("delta.") {
                let property_key =
                    crate::spec::properties::canonicalize_alter_table_property_key(key);
                explicit_table_properties.push((property_key, value.clone()));
            } else {
                explicit_table_properties.push((key.clone(), value.clone()));
            }
        }
    } else if let Some(create) = create_table.as_deref()
        && create.replace
        && delta_options.overwrite_schema.is_none()
    {
        validate_replace_overwrite_schema_properties(&create.properties)?;
    }
    match delta_options
        .partition_overwrite_mode
        .to_ascii_lowercase()
        .as_str()
    {
        "static" => {}
        "dynamic" if matches!(mode, PhysicalSinkMode::Overwrite) && !is_table_replace => {
            mode = PhysicalSinkMode::OverwritePartitions
        }
        "dynamic" => {}
        other => return plan_err!("Invalid partitionOverwriteMode: {other}"),
    }
    let object_store = ctx
        .runtime_env()
        .object_store_registry
        .get_store(&table_url)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let initial_catalog_managed = create_table.is_none()
        && existing_catalog_managed_commit_context(lakehouse_table.as_ref()).is_some();
    // A committing write that reads its own table writes on the snapshot that the statement read,
    // as one Delta transaction does, so that it removes the files that it read and commits on the
    // version that it read. Reads that travel in time do not record their snapshots.
    // Non-committing existence-check modes (`ErrorIfExists`, `IgnoreIfExists`) never commit
    // against an existing table, so they inspect the current target directly.
    let commits_existing_table = matches!(
        mode,
        PhysicalSinkMode::Append
            | PhysicalSinkMode::Overwrite
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions
    );
    let pinned = if commits_existing_table {
        match snapshot_pins.as_deref() {
            Some(pins) => {
                let pin_key = DeltaPinKey::new(&table_url, initial_catalog_managed);
                pins.get::<DeltaPinKey, DeltaSnapshot>(&pin_key)?
            }
            None => None,
        }
    } else {
        None
    };
    // A committing write that reads its own target table at the current snapshot (whether
    // through the same catalog-managed mode or by path) is not a blind append. Time-travel
    // and change-feed reads do not record snapshot pins, matching Delta Spark's
    // `PrepareDeltaScan` behavior.
    let reads_target_table = pinned.is_some()
        || (commits_existing_table
            && match snapshot_pins.as_deref() {
                Some(pins) => pins
                    .get::<DeltaPinKey, DeltaSnapshot>(&DeltaPinKey::new(
                        &table_url,
                        !initial_catalog_managed,
                    ))?
                    .is_some(),
                None => false,
            });

    // Only refresh catalog commits when the statement did NOT read its own target table
    // (`pinned.is_none()`). Refreshing when `pinned.is_some()` would advance the write
    // base past the read snapshot and silently lose concurrent commits on self-overwrites.
    let lakehouse_table = match lakehouse_table {
        Some(context)
            if create_table.is_none()
                && pinned.is_none()
                && matches!(
                    mode,
                    PhysicalSinkMode::Overwrite
                        | PhysicalSinkMode::OverwriteIf { .. }
                        | PhysicalSinkMode::OverwritePartitions
                )
                && existing_catalog_managed_commit_context(Some(&context)).is_some() =>
        {
            if !delta_options.data_change
                && context
                    .delta
                    .as_ref()
                    .is_some_and(|state| state.data_reorganization_allowed)
            {
                Some(crate::table::refresh_layout_write_context(&ctx, context).await?)
            } else {
                Some(crate::table::refresh_catalog_managed_commits(&ctx, context).await?)
            }
        }
        context => context,
    };
    let lakehouse_planning_context = if create_table.is_none() {
        existing_catalog_managed_commit_context(lakehouse_table.as_ref())
    } else {
        None
    };

    let table_snapshot = match pinned {
        Some(pinned) => Some(
            open_delta_write_base_snapshot(
                ctx,
                table_url.clone(),
                object_store.clone(),
                lakehouse_planning_context,
                pinned,
                &mode,
                delta_options.txn_app_id.as_deref(),
                delta_options.txn_version,
            )
            .await?,
        ),
        None => {
            let require_transactions = delta_options.txn_app_id.is_some();
            let header_mode = if require_transactions {
                HeaderLoadMode::AuthoritativeLogOnly
            } else {
                HeaderLoadMode::AllowChecksumFastPath
            };
            open_delta_write_planning_snapshot(
                ctx,
                table_url.clone(),
                object_store.clone(),
                lakehouse_planning_context,
                require_transactions,
                header_mode,
            )
            .await?
        }
    };
    let table_exists = table_snapshot.is_some();
    if !table_exists && let Some(replacement) = &table_replacement {
        let log_store =
            create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        validate_missing_delta_replacement_location(replacement, &table_url, &log_store).await?;
    }
    let snapshot_is_catalog_managed = table_snapshot
        .as_ref()
        .is_some_and(|snapshot| snapshot.protocol().is_catalog_managed());
    let already_committed = match (
        &table_snapshot,
        &delta_options.txn_app_id,
        delta_options.txn_version,
    ) {
        (Some(snapshot), Some(app_id), Some(version)) => snapshot
            .transaction_version(app_id)?
            .is_some_and(|recorded| recorded >= version),
        _ => false,
    };
    // A V1 overwrite or retry can register an existing log without committing any
    // actions. Start with its stored definition, which a later commit can update.
    if let (Some(snapshot), Some(replacement)) = (&table_snapshot, &mut table_replacement)
        && !replacement.existing
        && (already_committed || !replaces_metadata)
    {
        ensure_not_catalog_managed_delta(snapshot, "CREATE OR REPLACE TABLE without the catalog")?;
        populate_replacement_from_delta_metadata(replacement, snapshot.metadata())?;
        if already_committed || replacement.cluster_by.is_none() {
            replacement.cluster_by = if crate::clustering::is_liquid_clustered(snapshot) {
                Some(crate::clustering::extract_logical_clustering_columns(
                    snapshot,
                )?)
            } else {
                None
            };
        }
    }
    if already_committed {
        if let (Some(snapshot), Some(replacement)) = (&table_snapshot, table_replacement)
            && !replacement.existing
        {
            let partition_columns = replacement
                .partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect();
            let empty_input: Arc<dyn ExecutionPlan> =
                Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                    crate::physical_plan::delta_action_schema()?,
                ));
            return Ok(Arc::new(
                crate::physical_plan::DeltaCommitExec::new(
                    empty_input,
                    table_url,
                    partition_columns,
                    true,
                    Arc::new(snapshot.schema().clone()),
                    mode,
                    None,
                    crate::physical_plan::DeltaCommitContext::default(),
                    lakehouse_table,
                )
                .with_output(output)
                .with_table_replacement(Some(replacement)),
            ));
        }
        return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
            output.schema(),
        )));
    }
    if let Some(error) = retry_validation_error {
        return Err(DataFusionError::External(Box::new(error)));
    }
    if table_replacement.is_some()
        && delta_options.replace_where.is_some()
        && (replaces_metadata || table_exists)
    {
        return not_impl_err!("replaceWhere with staged Delta table replacement");
    }
    // The first commit of the write creates the table that the catalog staged, with the
    // protocol and the metadata of the table definition.
    let (create_actions, staged_create) = match create_table.as_deref() {
        Some(_) if table_exists => {
            return plan_err!(
                "Delta table already exists at the location that the catalog staged: {table_url}"
            );
        }
        Some(table) => {
            let (protocol, metadata) = staged_table_protocol_and_metadata(ctx.config(), table)?;
            let catalog_table = table
                .catalog_table()
                .map(<[String]>::to_vec)
                .or_else(|| lakehouse_table.as_ref().map(|c| c.catalog_table().to_vec()))
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "staged Delta table creation requires a catalog table name".to_string(),
                    )
                })?;
            let staging_table_id = table
                .delta_create
                .as_ref()
                .and_then(|delta| delta.staging_table_id.clone())
                .or_else(|| {
                    lakehouse_table
                        .as_ref()
                        .and_then(|c| c.table_identity.table_id.clone())
                })
                .or_else(|| {
                    unity_table_id_value(
                        table
                            .properties
                            .iter()
                            .map(|(k, v)| (k.as_str(), v.as_str())),
                    )
                    .map(str::to_string)
                })
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "staged Delta table creation requires a staging table id".to_string(),
                    )
                })?;
            let staging_context = table
                .delta_create
                .as_ref()
                .and_then(|delta| delta.staging_context.clone());
            let comment = metadata
                .description()
                .map(str::to_string)
                .or_else(|| table.comment.clone());
            let staged = DeltaStagedCreate {
                catalog_table,
                location: table.path.clone(),
                staging_table_id,
                staging_context,
                comment,
                ignore_if_exists: staged_ignore_if_exists,
            };
            (Some((protocol, metadata)), Some(staged))
        }
        None => (None, None),
    };
    if snapshot_is_catalog_managed && replaces_metadata {
        normalize_uc_managed_required_property_pairs(&mut option_table_properties);
        normalize_uc_managed_required_property_pairs(&mut explicit_table_properties);
    }
    // New table declarations and table replacements retain Sail's option aliases; an
    // existing table's custom properties must not be reinterpreted when planning ordinary writes.
    let metadata_configuration = if let Some((_, metadata)) = &create_actions {
        metadata.configuration().clone()
    } else {
        let configuration = if table_exists && !replaces_metadata {
            let table_properties = merge_write_table_property_layers(
                &option_table_properties,
                &explicit_table_properties,
            );
            resolve_delta_metadata_configuration(&table_properties)
        } else {
            canonicalize_write_table_properties(
                &option_table_properties,
                &explicit_table_properties,
            )
        }
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if !table_exists || replaces_metadata {
            validate_delta_retention_properties(ctx.config(), &configuration)?;
        }
        configuration
    };

    match mode {
        PhysicalSinkMode::ErrorIfExists if table_exists => {
            return plan_err!("Delta table already exists at path: {table_url}");
        }
        PhysicalSinkMode::IgnoreIfExists if table_exists => {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                output.schema(),
            )));
        }
        _ => {}
    }
    if let Some(error) = deferred_replace_error {
        return plan_err!("{error}");
    }
    if !delta_options.data_change {
        if has_replace_on || replace.is_some() {
            return plan_err!(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceOn or replaceUsing with dataChange=false"
            );
        }
        let Some(snapshot) = &table_snapshot else {
            return plan_err!(
                "[DELTA_DATA_CHANGE_FALSE] Cannot create a Delta table with dataChange=false"
            );
        };
        if replaces_metadata || !identity_columns_to_track.is_empty() {
            return plan_err!(
                "[DELTA_DATA_CHANGE_FALSE] Cannot change table metadata with dataChange=false"
            );
        }
        if snapshot_is_catalog_managed {
            crate::table::check_layout_write_permission(lakehouse_planning_context)?;
        }
        if matches!(mode, PhysicalSinkMode::Append) {
            // Append ignores overwriteSchema and does not plan an overwrite predicate.
            delta_options.overwrite_schema = None;
            if let Some(sql) = &delta_options.replace_where {
                let partitions = snapshot.metadata().partition_columns();
                if !partitions.is_empty()
                    && delta_options
                        .partition_overwrite_mode
                        .eq_ignore_ascii_case("dynamic")
                {
                    return plan_err!(
                        "[DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot combine dynamic partition overwrite with replaceWhere"
                    );
                }
                validate_layout_append_predicate(partitions, sql, append_predicate)?;
            }
        } else {
            crate::transaction::PROTOCOL
                .check_append_only(snapshot)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
    }
    if let Some(snapshot) = &table_snapshot {
        crate::transaction::PROTOCOL
            .can_write_to_protocol(snapshot.protocol())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if snapshot.protocol().is_catalog_managed()
            && staged_create.is_none()
            && resolved_delta_catalog_context(lakehouse_table.as_ref()).is_none()
        {
            return plan_err!(
                "catalog-managed Delta writes require a managed catalog table reference"
            );
        }
    }

    if let Some((key, _)) = option_table_properties
        .iter()
        .chain(explicit_table_properties.iter())
        .find(|(key, _)| is_user_forbidden_reserved_delta_property(key))
    {
        return plan_err!("Cannot set reserved table property '{key}'");
    }

    // Predicate-only source values must never enter the table schema.
    let mut logical_schema = Arc::clone(input_df_schema);
    let mut write_schema = physical_input.schema();
    if predicate_columns > 0 {
        let width = write_schema
            .fields()
            .len()
            .checked_sub(predicate_columns)
            .ok_or_else(|| DataFusionError::Internal("Missing REPLACE ON input columns".into()))?;
        let indices = (0..width).collect::<Vec<_>>();
        logical_schema = Arc::new(DFSchema::try_from(
            logical_schema.as_arrow().project(&indices)?,
        )?);
        write_schema = Arc::new(write_schema.project(&indices)?);
    }
    let logical_schema = logical_schema.as_ref();
    let mut target_nullability = extract_target_nullability(Some(logical_schema));
    let metadata_schema = extract_metadata_schema(Some(logical_schema));
    let staged_schema_overwrite = table_replacement.is_some()
        && !replaces_metadata
        && delta_options.overwrite_schema_enabled();
    // V1 overwriteSchema replaces generated expressions, but Delta checks explicit identity
    // values against the old schema before installing the new one.
    if staged_schema_overwrite && let Some(snapshot) = &table_snapshot {
        for field in snapshot.schema().fields() {
            if ColumnFeatures::from_field(field)
                .identity()
                .is_some_and(|identity| !identity.allow_explicit_insert)
                && write_schema.fields().iter().any(|input| {
                    input.name() == field.name()
                        || (!replacement_case_sensitive
                            && spark_case_insensitive_name_eq(input.name(), field.name()))
                })
            {
                return plan_err!(
                    "[DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED] Providing values for GENERATED ALWAYS AS IDENTITY column `{}` is not supported",
                    field.name()
                );
            }
        }
    }
    let make_query_nullable = (!table_exists || replaces_metadata || staged_schema_overwrite)
        && metadata_schema.is_none();
    let effective_write_schema = build_effective_write_schema(
        metadata_schema.as_ref().unwrap_or(&write_schema),
        &target_nullability,
        make_query_nullable,
    );

    // Explicit partition columns were resolved against the incoming schema. Compare
    // their spelling before canonicalization against the writer's stored field names.
    if !delta_options.data_change
        && !requested_partition_columns.is_empty()
        && !(matches!(mode, PhysicalSinkMode::Overwrite)
            && delta_options.overwrite_schema_enabled())
        && let Some(snapshot) = &table_snapshot
        && snapshot.metadata().partition_columns() != &requested_partition_columns
    {
        return plan_err!(
            "[DELTA_METADATA_MISMATCH] Partition columns {:?} do not match the table partition columns {:?}",
            requested_partition_columns,
            snapshot.metadata().partition_columns()
        );
    }

    let canonicalize_against_input = |cols: Vec<String>| -> Result<Vec<String>> {
        let normalized_write_schema = normalize_delta_schema(&effective_write_schema);
        let delta_write_schema = StructType::try_from(normalized_write_schema.as_ref())
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        canonicalize_partition_columns(&delta_write_schema, cols)
            .map_err(|error| DataFusionError::External(Box::new(error)))
    };
    let partition_by = if requested_partition_columns.is_empty() {
        requested_partition_columns
    } else {
        canonicalize_against_input(requested_partition_columns)?
    };

    let existing_partition_columns = table_snapshot
        .as_ref()
        .map(|snapshot| snapshot.metadata().partition_columns().clone())
        .or_else(|| {
            existing_catalog_schema
                .as_ref()
                .map(|catalog_schema| catalog_schema.partition_by.clone())
        });
    // Dynamic overwrite on an unpartitioned table is a full overwrite, including
    // when checking if overwriteSchema would change a layout-only write.
    let unpartitioned = existing_partition_columns
        .as_ref()
        .is_none_or(Vec::is_empty)
        && partition_by.is_empty();
    if unpartitioned && matches!(mode, PhysicalSinkMode::OverwritePartitions) {
        mode = PhysicalSinkMode::Overwrite;
    }

    // An unchanged overwriteSchema is allowed, but must not emit a metadata action.
    if !delta_options.data_change
        && matches!(mode, PhysicalSinkMode::Overwrite)
        && delta_options.overwrite_schema_enabled()
        && let Some(snapshot) = &table_snapshot
    {
        // Compare the proposed Delta fields in the same Arrow representation as
        // the snapshot, including nested field order and persisted column metadata.
        let input = strip_column_mapping_metadata(&normalize_delta_schema(&effective_write_schema));
        let schema = StructType::try_from(&nullable_query_schema(&input))?;
        let candidate = Schema::try_from(&strip_implicit_write_column_feature_metadata(&schema))?;
        if snapshot.metadata().partition_columns() != &partition_by
            || snapshot.schema().fields() != candidate.fields()
        {
            return plan_err!(
                "[DELTA_DATA_CHANGE_FALSE] Cannot overwrite the Delta table schema or change the partition schema with dataChange=false"
            );
        }
        delta_options.overwrite_schema = None;
    }

    let allows_schema_and_partition_overwrite =
        delta_options.overwrite_schema_enabled() || replaces_metadata;
    let inherits_existing_partitions =
        partition_by.is_empty() && !allows_schema_and_partition_overwrite;
    let effective_partitions = match (&existing_partition_columns, inherits_existing_partitions) {
        (Some(existing), true) => existing.as_slice(),
        _ => partition_by.as_slice(),
    };

    if enforces_non_cm_replace_schema && let Some(lakehouse) = lakehouse_table.as_ref() {
        if let Some(snapshot) = &table_snapshot {
            if !snapshot_is_catalog_managed
                && (replaces_metadata
                    || delta_options.overwrite_schema_enabled()
                    || delta_options.merge_schema)
            {
                let merge_subset_only = delta_options.merge_schema
                    && !replaces_metadata
                    && !delta_options.overwrite_schema_enabled();
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    NonCatalogManagedBaseline::Snapshot(snapshot),
                    &effective_write_schema,
                    effective_partitions,
                    delta_options.overwrite_schema_enabled(),
                    merge_subset_only,
                )?;
            }
        } else if let Some(catalog_schema) = existing_catalog_schema.as_ref() {
            // When no `_delta_log` exists yet, any overwrite bootstraps version 0 from the
            // write's schema and partitions, so exact column and partition preservation must
            // hold even when `mergeSchema=true` or plain overwrite is requested.
            ensure_non_catalog_managed_replace_keeps_schema(
                lakehouse,
                NonCatalogManagedBaseline::CatalogFallback(catalog_schema),
                &effective_write_schema,
                effective_partitions,
                delta_options.overwrite_schema_enabled(),
                false,
            )?;
        }
    }

    // For a non-catalog-managed in-place REPLACE without `overwriteSchema=true`, preserve
    // the existing snapshot's column nullability so non-nullable SQL literals (e.g. `SELECT 2`)
    // do not tighten `_delta_log` nullability out of sync with the catalog.
    if enforces_non_cm_replace_schema
        && !snapshot_is_catalog_managed
        && replaces_metadata
        && !delta_options.overwrite_schema_enabled()
        && let Some(snapshot) = &table_snapshot
    {
        for field in effective_write_schema.fields() {
            if !target_nullability.contains_key(field.name())
                && let Some(existing_field) = snapshot
                    .schema()
                    .fields()
                    .iter()
                    .find(|existing| existing.name().eq_ignore_ascii_case(field.name()))
            {
                target_nullability.insert(field.name().clone(), existing_field.is_nullable());
            }
        }
    }

    if !unpartitioned
        && delta_options
            .partition_overwrite_mode
            .eq_ignore_ascii_case("dynamic")
        && matches!(mode, PhysicalSinkMode::OverwriteIf { .. })
    {
        return plan_err!("Cannot combine dynamic partition overwrite with replaceWhere");
    }
    if matches!(mode, PhysicalSinkMode::OverwritePartitions)
        && delta_options.overwrite_schema_enabled()
    {
        return plan_err!(
            "[DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE] Cannot use overwriteSchema with dynamic partition overwrite"
        );
    }

    if let Some(existing_partitions) = &existing_partition_columns
        && !partition_by.is_empty()
        && !partition_columns_match(&partition_by, existing_partitions)
    {
        match mode {
            PhysicalSinkMode::Append => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning on append.",
                    existing_partitions,
                    partition_by
                );
            }
            PhysicalSinkMode::OverwriteIf { .. } | PhysicalSinkMode::OverwritePartitions => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Cannot change partitioning with replaceWhere or conditional overwrite.",
                    existing_partitions,
                    partition_by
                );
            }
            PhysicalSinkMode::Overwrite if !allows_schema_and_partition_overwrite => {
                return plan_err!(
                    "Partition column mismatch. Table is partitioned by {:?}, but write specified {:?}. \
                        Set overwriteSchema=true to change partitioning.",
                    existing_partitions,
                    partition_by
                );
            }
            _ => {}
        }
    }

    let inherited_catalog_partitions = table_snapshot.is_none()
        && partition_by.is_empty()
        && !allows_schema_and_partition_overwrite
        && existing_partition_columns
            .as_ref()
            .is_some_and(|cols| !cols.is_empty());
    let partition_columns = match (&existing_partition_columns, &mode) {
        (
            Some(existing_partitions),
            PhysicalSinkMode::Append
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions,
        ) if table_snapshot.is_some() || partition_by.is_empty() => existing_partitions.clone(),
        (Some(existing_partitions), PhysicalSinkMode::Overwrite)
            if !allows_schema_and_partition_overwrite
                && (table_snapshot.is_some() || partition_by.is_empty()) =>
        {
            existing_partitions.clone()
        }
        _ => partition_by,
    };
    let partition_columns = if inherited_catalog_partitions {
        canonicalize_against_input(partition_columns)?
    } else {
        partition_columns
    };

    if matches!(mode, PhysicalSinkMode::OverwritePartitions) && partition_columns.is_empty() {
        mode = PhysicalSinkMode::Overwrite;
    }

    let table_definition_replace =
        table_definition_replace.filter(|replace| replace.replace_metadata);
    // A staged query declares nullable table columns, even for non-null literal expressions.
    let metadata_schema = if table_replacement.is_some() && make_query_nullable {
        Some(effective_write_schema)
    } else {
        metadata_schema
    };
    let table_config = DeltaPlannerConfig::new(
        table_url,
        delta_options,
        metadata_configuration,
        partition_columns,
        None,
        table_exists,
    )
    .with_output(output)
    .with_metadata_only(metadata_only)
    .with_cluster_by(cluster_by)
    .with_generation_expressions(extract_generation_expressions(Some(logical_schema)))
    .with_default_expressions(extract_default_expressions(Some(logical_schema)))
    .with_target_nullability(target_nullability)
    .with_metadata_schema(metadata_schema)
    .with_identity_columns(extract_identity_columns(Some(logical_schema)))
    .with_identity_columns_to_track(identity_columns_to_track)
    .with_table_snapshot(table_snapshot)
    .with_lakehouse_table(lakehouse_table)
    .with_table_definition_replace(table_definition_replace)
    .with_create_actions(create_actions)
    .with_staged_create(staged_create)
    .with_table_replacement(table_replacement)
    .with_reads_target_table(reads_target_table);
    let planner_ctx = PlannerContext::new(ctx, table_config);
    if let Some((criteria, case_sensitive)) = replace {
        return Box::pin(build_replace_plan(
            &planner_ctx,
            physical_input,
            write_schema,
            criteria,
            case_sensitive,
            physical_sort,
        ))
        .await;
    }
    let planner = DeltaPhysicalPlanner::new(planner_ctx);
    Box::pin(planner.create_plan(physical_input, mode, physical_sort)).await
}

async fn open_delta_write_planning_snapshot(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    require_transactions: bool,
    header_mode: HeaderLoadMode,
) -> Result<Option<Arc<DeltaSnapshot>>> {
    // Only partition columns and table existence are needed at planning time;
    // skip replaying Add/Remove file actions unless a later physical plan needs them.
    // Checksums may omit setTransactions. Replay the log for idempotent writes.
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        require_transactions,
        ..Default::default()
    };
    let log_store = create_logstore_with_object_store(object_store, table_url, StorageConfig)
        .map_err(open_table_error)?;
    let table = match header_mode {
        HeaderLoadMode::AllowChecksumFastPath => {
            try_open_catalog_table(&ctx, lakehouse_table, log_store, table_config, None).await?
        }
        HeaderLoadMode::AuthoritativeLogOnly => {
            match open_catalog_table_authoritative(
                &ctx,
                lakehouse_table,
                log_store,
                table_config,
                None,
            )
            .await
            {
                Ok(table) => Some(table),
                Err(
                    DeltaTableError::MissingDeltaLog
                    | DeltaTableError::InvalidTableLocation(_)
                    | DeltaTableError::FileNotFound(_),
                ) => None,
                Err(err) => return Err(open_table_error(err)),
            }
        }
    };
    table
        .map(|table| table.snapshot().map(Arc::clone).map_err(open_table_error))
        .transpose()
}

/// Authoritatively reloads the version of the table that the statement read, with the commits
/// that the catalog ratified for the read. For appends when transaction actions are not
/// required, if checkpoint log cleanup has already removed that version or an intervening commit
/// on the same table with unchanged metadata and protocol, advances to the latest authoritative
/// snapshot instead of failing. For other committing storage-managed write modes, fails cleanly
/// at planning time if an intervening commit is missing so no orphan Parquet files are written.
async fn open_delta_write_base_snapshot(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    pinned: Arc<DeltaSnapshot>,
    mode: &PhysicalSinkMode,
    txn_app_id: Option<&str>,
    txn_version: Option<i64>,
) -> Result<Arc<DeltaSnapshot>> {
    debug_assert!(matches!(
        mode,
        PhysicalSinkMode::Append
            | PhysicalSinkMode::Overwrite
            | PhysicalSinkMode::OverwriteIf { .. }
            | PhysicalSinkMode::OverwritePartitions
    ));
    let is_append = matches!(mode, PhysicalSinkMode::Append);
    let require_transactions = txn_app_id.is_some();
    let table_config = DeltaSnapshotConfig {
        require_files: false,
        require_transactions,
        catalog_managed_commits: pinned.load_config().catalog_managed_commits.clone(),
        ..Default::default()
    };
    let log_store = create_logstore_with_object_store(
        Arc::clone(&object_store),
        table_url.clone(),
        StorageConfig,
    )?;

    match reload_pinned_snapshot(&log_store, table_config, &pinned).await {
        PinnedSnapshotReload::Matched(snapshot) => {
            let already_executed = match (txn_app_id, txn_version) {
                (Some(app_id), Some(version)) => snapshot
                    .transaction_version(app_id)?
                    .is_some_and(|recorded| recorded >= version),
                _ => false,
            };
            // Storage-managed committing writes run WinningCommitSummary over
            // (base_version + 1)..=latest. If non-atomic checkpoint cleanup deleted an
            // intervening commit while keeping base_version, staying on base_version would
            // write orphan Parquet files before failing at commit time. Catalog-managed
            // tables do not use WinningCommitSummary (they refresh or compare against
            // catalog latest_table_version directly).
            if !already_executed && pinned.load_config().catalog_managed_commits.is_none() {
                let contiguous =
                    has_contiguous_commit_entries_after(log_store.as_ref(), snapshot.version())
                        .await?;
                if !contiguous {
                    if is_append && !require_transactions {
                        return advance_append_base_to_latest(
                            ctx,
                            table_url,
                            object_store,
                            lakehouse_table,
                            &pinned,
                            DeltaTableError::MissingVersion,
                        )
                        .await;
                    }
                    return Err(pinned_version_unavailable_error(
                        &table_url,
                        pinned.version(),
                        Some(&DeltaTableError::MissingVersion),
                    ));
                }
            }
            Ok(snapshot)
        }
        PinnedSnapshotReload::Mismatched => Err(pinned_version_unavailable_error(
            &table_url,
            pinned.version(),
            None,
        )),
        PinnedSnapshotReload::Unavailable(err) => {
            if is_append && !require_transactions {
                advance_append_base_to_latest(
                    ctx,
                    table_url,
                    object_store,
                    lakehouse_table,
                    &pinned,
                    err,
                )
                .await
            } else {
                Err(pinned_version_unavailable_error(
                    &table_url,
                    pinned.version(),
                    Some(&err),
                ))
            }
        }
    }
}

async fn advance_append_base_to_latest(
    ctx: &dyn Session,
    table_url: Url,
    object_store: Arc<dyn object_store::ObjectStore>,
    lakehouse_table: Option<&LakehouseExecutionContext>,
    pinned: &DeltaSnapshot,
    cause: DeltaTableError,
) -> Result<Arc<DeltaSnapshot>> {
    let latest = open_delta_write_planning_snapshot(
        ctx,
        table_url.clone(),
        object_store,
        lakehouse_table,
        false,
        HeaderLoadMode::AuthoritativeLogOnly,
    )
    .await
    .ok()
    .flatten();
    if let Some(latest) = latest
        && latest.version() > pinned.version()
        && latest.metadata() == pinned.metadata()
        && latest.protocol() == pinned.protocol()
    {
        Ok(latest)
    } else {
        Err(pinned_version_unavailable_error(
            &table_url,
            pinned.version(),
            Some(&cause),
        ))
    }
}

impl DeltaLakeSource {
    async fn create_or_replace_table_metadata(
        &self,
        ctx: &datafusion::execution::TaskContext,
        info: LakeSourceCreateTableInfo,
    ) -> Result<LakeSourceCreateTableResult> {
        let LakeSourceCreateTableInfo {
            path,
            columns,
            comment,
            partition_by,
            cluster_by,
            properties,
            replace,
            lakehouse_table,
            delta_create,
        } = info;
        let DeltaCreateOptions {
            staging_table_id,
            staging_context: _,
            required_properties,
            required_protocol,
            existing_catalog_schema,
        } = delta_create.unwrap_or_default();
        for (key, _) in &properties {
            validate_user_ict_property(key)?;
        }
        if replace {
            validate_replace_overwrite_schema_properties(&properties)?;
        }
        let catalog_required_protocol = required_protocol
            .map(parse_catalog_required_protocol)
            .transpose()?;

        let is_catalog_managed_create = catalog_managed_commit_context(lakehouse_table.as_ref())
            .is_some_and(|context| {
                context
                    .delta
                    .as_ref()
                    .is_none_or(|state| state.catalog_managed != DeltaCatalogManaged::No)
            });

        // A new table gets its id from the properties or staging metadata of the staged table,
        // and a replaced table keeps the id that it has in the catalog.
        let catalog_managed_table_id = if is_catalog_managed_create {
            Some(
                unity_table_id_value(
                    properties
                        .iter()
                        .map(|(key, value)| (key.as_str(), value.as_str())),
                )
                .or(staging_table_id.as_deref())
                .or_else(|| {
                    lakehouse_table
                        .as_ref()
                        .and_then(|context| context.table_identity.table_id.as_deref())
                })
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "catalog-managed Delta CREATE TABLE requires a catalog table id"
                            .to_string(),
                    )
                })?
                .to_string(),
            )
        } else {
            None
        };

        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta CREATE TABLE");
        }

        let lakehouse_table = match lakehouse_table {
            Some(context)
                if replace && existing_catalog_managed_commit_context(Some(&context)).is_some() =>
            {
                Some(crate::table::refresh_catalog_managed_commits(ctx, context).await?)
            }
            context => context,
        };

        let table_url = parse_location_to_url(&path)?;
        let object_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // The replacement of a table that exists in the catalog reads the commits that
        // the catalog ratified.
        let replace_context =
            existing_catalog_managed_commit_context(lakehouse_table.as_ref()).filter(|_| replace);
        let log_store = create_logstore_with_object_store(
            object_store.clone(),
            table_url.clone(),
            StorageConfig,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let existing_table = try_open_catalog_table(
            ctx,
            replace_context,
            log_store,
            DeltaSnapshotConfig {
                require_files: replace,
                ..Default::default()
            },
            None,
        )
        .await?;

        if let Some((key, _)) = properties
            .iter()
            .find(|(key, _)| is_user_forbidden_reserved_delta_property(key))
        {
            return plan_err!("Cannot set reserved table property '{key}'");
        }

        let declared_schema = delta_create_table_arrow_schema(&columns)?;
        if let Some(table) = existing_table.as_ref() {
            if replace {
                if declared_schema.fields().is_empty() {
                    return plan_err!("schema is not provided");
                }
            } else {
                let snapshot = table
                    .snapshot()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if !declared_schema.fields().is_empty() {
                    let existing_schema = Arc::new(snapshot.schema().clone());
                    validate_existing_delta_create_table_schema(
                        existing_schema.as_ref(),
                        declared_schema.as_ref(),
                        &path,
                    )?;
                    let declared_partitions = partition_by
                        .iter()
                        .map(|field| field.column.clone())
                        .collect::<Vec<_>>();
                    let existing_partitions = snapshot.metadata().partition_columns();
                    if !partition_columns_match(existing_partitions, &declared_partitions) {
                        return plan_err!(
                            "[DELTA_CREATE_TABLE_WITH_DIFFERENT_PARTITIONING] Delta table already exists at {path} with different partition columns: \
                             existing {existing_partitions:?}, declared {declared_partitions:?}"
                        );
                    }
                }
                let declared =
                    delta_create_table_metadata_configuration(properties, &required_properties)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                validate_existing_delta_create_table_properties(
                    snapshot,
                    declared,
                    cluster_by.as_deref(),
                    !declared_schema.fields().is_empty(),
                    &path,
                )?;
                return Ok(LakeSourceCreateTableResult {
                    schema: Some(Arc::new(snapshot.schema().clone())),
                    partition_by: Some(sail_common_datafusion::catalog::identity_partition_fields(
                        snapshot.metadata().partition_columns(),
                    )),
                    ..Default::default()
                });
            }
        }

        if declared_schema.fields().is_empty() {
            if replace {
                return plan_err!("schema is not provided");
            } else {
                return plan_err!(
                    "Delta CREATE TABLE requires at least one column when no existing Delta metadata is present"
                );
            }
        }

        let replace_snapshot = if let Some(table) = existing_table.as_ref() {
            Some(
                table
                    .snapshot()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .clone(),
            )
        } else {
            None
        };

        // A catalog-managed table is replaced with a commit to the catalog. Any other
        // table is replaced with a commit to the file system, which is not allowed for
        // a table with the catalog-managed protocol.
        let replace_context = replace_context.filter(|_| {
            replace_snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.protocol().is_catalog_managed())
        });
        if let Some(snapshot) = replace_snapshot.as_ref()
            && replace_context.is_none()
        {
            ensure_not_catalog_managed_delta(snapshot, "REPLACE TABLE without the catalog")?;
        }
        let enforces_non_cm_replace_schema = replace
            && (existing_catalog_schema.is_some()
                || resolved_delta_catalog_context(lakehouse_table.as_ref()).is_some());
        if enforces_non_cm_replace_schema && let Some(lakehouse) = lakehouse_table.as_ref() {
            let baseline = if let Some(snapshot) = replace_snapshot.as_ref() {
                replace_context
                    .is_none()
                    .then_some(NonCatalogManagedBaseline::Snapshot(snapshot))
            } else {
                existing_catalog_schema
                    .as_ref()
                    .map(NonCatalogManagedBaseline::CatalogFallback)
            };
            if let Some(baseline) = baseline {
                let declared_partitions = partition_by
                    .iter()
                    .map(|field| field.column.clone())
                    .collect::<Vec<_>>();
                ensure_non_catalog_managed_replace_keeps_schema(
                    lakehouse,
                    baseline,
                    &declared_schema,
                    &declared_partitions,
                    true,
                    false,
                )?;
            }
        }

        let enforce_v1_required_properties = lakehouse_table
            .as_ref()
            .and_then(|ctx| ctx.delta.as_ref())
            .is_some_and(|delta| delta.commits.is_some());
        let mode = match replace_snapshot.as_deref() {
            Some(snapshot) => CreateTableMetadataMode::Replace {
                snapshot,
                enforce_v1_required_properties,
            },
            None => CreateTableMetadataMode::Create {
                catalog_managed_table_id: catalog_managed_table_id.as_deref(),
                required_properties: &required_properties,
                required_protocol: catalog_required_protocol.as_ref(),
            },
        };
        let built = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: ctx.session_config(),
            declared_schema: &declared_schema,
            columns: &columns,
            comment,
            partition_by: &partition_by,
            cluster_by: cluster_by.as_deref(),
            properties,
            mode,
        })?;

        let report_create_commit = staging_table_id.is_some() && replace_snapshot.is_none();
        let log_store = if let Some(table) = existing_table.as_ref() {
            table.log_store()
        } else {
            create_delta_table_with_object_store(
                table_url.clone(),
                object_store,
                Default::default(),
            )
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .log_store()
        };
        let operation = DeltaOperation::Create {
            mode: if replace {
                SaveMode::Overwrite
            } else {
                SaveMode::ErrorIfExists
            },
            location: table_url.to_string(),
            protocol: Box::new(built.protocol.clone()),
            metadata: Box::new(built.metadata.clone()),
        };

        let mut actions = Vec::new();
        if built.emit_protocol {
            actions.push(CommitAction::Protocol(built.protocol));
        }
        actions.push(CommitAction::Metadata(built.metadata));
        if let Some(dm) = built.clustering_domain_metadata {
            actions.push(CommitAction::DomainMetadata(dm));
        }
        if let Some(snapshot) = replace_snapshot.as_ref() {
            actions.extend(
                adds_to_remove_actions(snapshot.adds().to_vec())
                    .into_iter()
                    .map(CommitAction::Remove),
            );
        }

        if let (Some(context), Some(snapshot)) = (replace_context, replace_snapshot.as_ref()) {
            crate::ddl::commit(
                ctx,
                Some(context),
                snapshot.clone(),
                log_store,
                actions,
                operation,
            )
            .await?;
            return Ok(LakeSourceCreateTableResult::default());
        }
        let finalized =
            CommitBuilder::from(CommitProperties::from_session_config(ctx.session_config())?)
                .with_actions(actions)
                .build(replace_snapshot, log_store, operation)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut result = LakeSourceCreateTableResult::default();
        if report_create_commit {
            result.created_metadata = Some(finalized.created_commit.ok_or_else(|| {
                NonRetryableError::wrap(DataFusionError::Internal(
                    "Delta table version 0 is missing created commit metadata after CREATE TABLE"
                        .to_string(),
                ))
            })?);
        }
        Ok(result)
    }

    async fn replace_empty_delta_table(
        &self,
        ctx: &datafusion::execution::TaskContext,
        mut replacement: sail_common_datafusion::catalog::TableReplacement,
    ) -> Result<()> {
        let columns = unpack_replacement_to_create_columns(&replacement.columns);
        let properties = replacement.property_updates.clone();
        let comment = replacement.comment.clone();
        let partition_by = replacement.partition_by.clone();
        let cluster_by = replacement.cluster_by.clone();

        for (key, _) in &properties {
            validate_user_ict_property(key)?;
        }
        if properties.iter().any(|(key, _)| {
            key.eq_ignore_ascii_case("option.replaceUsing")
                || key.eq_ignore_ascii_case("option.replaceOn")
        }) {
            return plan_err!(
                "[DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING] Delta table replacement cannot be used with the `replaceOn` or `replaceUsing` option."
            );
        }
        if properties.iter().any(|(key, _)| {
            key.eq_ignore_ascii_case("option.replaceWhere")
                || key.eq_ignore_ascii_case("option.replace_where")
        }) {
            return not_impl_err!("replaceWhere with staged Delta table replacement");
        }
        if replacement.existing {
            validate_replace_overwrite_schema_properties(&properties)?;
        }
        if partition_by.iter().any(|field| field.transform.is_some()) {
            return not_impl_err!("partition transforms for Delta CREATE TABLE");
        }
        if let Some((key, _)) = properties
            .iter()
            .find(|(key, _)| is_user_forbidden_reserved_delta_property(key))
        {
            return plan_err!("Cannot set reserved table property '{key}'");
        }

        let table_url = parse_location_to_url(&replacement.location)?;
        let object_store = ctx
            .runtime_env()
            .object_store_registry
            .get_store(&table_url)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let log_store =
            create_logstore_with_object_store(object_store, table_url.clone(), StorageConfig)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let existing_table = try_open_catalog_table(
            ctx,
            None,
            log_store.clone(),
            DeltaSnapshotConfig {
                require_files: replacement.existing,
                ..Default::default()
            },
            None,
        )
        .await?;

        let declared_schema = delta_create_table_arrow_schema(&columns)?;
        if declared_schema.fields().is_empty() {
            return plan_err!("schema is not provided");
        }

        if existing_table.is_none() {
            validate_missing_delta_replacement_location(&replacement, &table_url, &log_store)
                .await?;
        }

        let manager = ctx.extension::<sail_catalog::manager::CatalogManager>()?;

        // Delta verifies an existing location when the name is being registered for
        // the first time (`CREATE OR REPLACE` on a missing catalog table). Only a
        // replacement of an existing catalog entry can truncate it.
        if !replacement.existing
            && let Some(table) = existing_table.as_ref()
        {
            let snapshot = table
                .snapshot()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            ensure_not_catalog_managed_delta(
                snapshot,
                "CREATE OR REPLACE TABLE without the catalog",
            )?;
            let existing_schema = Arc::new(snapshot.schema().clone());
            validate_existing_delta_create_table_schema(
                existing_schema.as_ref(),
                declared_schema.as_ref(),
                &replacement.location,
            )?;
            let declared_partitions = partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect::<Vec<_>>();
            let existing_partitions = snapshot.metadata().partition_columns();
            if !partition_columns_match(existing_partitions, &declared_partitions) {
                return plan_err!(
                    "[DELTA_CREATE_TABLE_WITH_DIFFERENT_PARTITIONING] Delta table already exists at {} with different partition columns: \
                     existing {existing_partitions:?}, declared {declared_partitions:?}",
                    replacement.location
                );
            }
            let declared = delta_create_table_metadata_configuration(properties, &BTreeMap::new())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            validate_existing_delta_create_table_properties(
                snapshot,
                declared,
                cluster_by.as_deref(),
                true,
                &replacement.location,
            )?;
            populate_replacement_from_delta_metadata(&mut replacement, snapshot.metadata())?;
            if crate::clustering::is_liquid_clustered(snapshot) {
                replacement.cluster_by = Some(
                    crate::clustering::extract_logical_clustering_columns(snapshot)?,
                );
            }
            manager
                .publish_table_replacement(replacement, Box::pin(async { Ok(None) }))
                .await
                .map_err(|err| {
                    let is_unknown = matches!(
                        &err,
                        sail_catalog::error::CatalogError::CommitStateUnknown(_)
                    );
                    let df_err = DataFusionError::External(Box::new(err));
                    if is_unknown {
                        NonRetryableError::wrap(df_err)
                    } else {
                        df_err
                    }
                })?;
            return Ok(());
        }

        let replace_snapshot = if let Some(table) = existing_table.as_ref() {
            Some(
                table
                    .snapshot()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
                    .clone(),
            )
        } else {
            None
        };
        if let Some(snapshot) = replace_snapshot.as_ref() {
            ensure_not_catalog_managed_delta(snapshot, "REPLACE TABLE without the catalog")?;
        }

        let empty_required = BTreeMap::new();
        let mode = match replace_snapshot.as_deref() {
            Some(snapshot) => CreateTableMetadataMode::Replace {
                snapshot,
                enforce_v1_required_properties: false,
            },
            None => CreateTableMetadataMode::Create {
                catalog_managed_table_id: None,
                required_properties: &empty_required,
                required_protocol: None,
            },
        };
        let built = create_table_protocol_and_metadata(CreateTableMetadataSpec {
            config: ctx.session_config(),
            declared_schema: &declared_schema,
            columns: &columns,
            comment,
            partition_by: &partition_by,
            cluster_by: cluster_by.as_deref(),
            properties,
            mode,
        })?;

        populate_replacement_from_delta_metadata(&mut replacement, &built.metadata)?;

        let operation = DeltaOperation::Create {
            mode: if replacement.existing {
                SaveMode::Overwrite
            } else {
                SaveMode::ErrorIfExists
            },
            location: table_url.to_string(),
            protocol: Box::new(built.protocol.clone()),
            metadata: Box::new(built.metadata.clone()),
        };

        let mut actions = Vec::new();
        if built.emit_protocol {
            actions.push(CommitAction::Protocol(built.protocol));
        }
        actions.push(CommitAction::Metadata(built.metadata));
        if let Some(dm) = built.clustering_domain_metadata {
            actions.push(CommitAction::DomainMetadata(dm));
        }
        if let Some(snapshot) = replace_snapshot.as_ref() {
            actions.extend(
                adds_to_remove_actions(snapshot.adds().to_vec())
                    .into_iter()
                    .map(CommitAction::Remove),
            );
        }

        let commit_properties = CommitProperties::from_session_config(ctx.session_config())?;
        let commit = CommitBuilder::from(commit_properties)
            .with_actions(actions)
            .with_reject_concurrent_creation(replace_snapshot.is_none())
            .build(replace_snapshot, log_store, operation);
        crate::physical_plan::publish_delta_replacement(&manager, replacement, commit).await?;
        Ok(())
    }
}

async fn validate_missing_delta_replacement_location(
    replacement: &sail_common_datafusion::catalog::TableReplacement,
    table_url: &Url,
    log_store: &crate::delta_log::LogStoreRef,
) -> Result<()> {
    let name = replacement.catalog_table.join(".");
    if replacement.existing {
        return plan_err!(
            "[DELTA_METADATA_ABSENT_EXISTING_CATALOG_TABLE] Table {name} exists in the catalog but no Delta metadata was found at {table_url}"
        );
    }
    let contents = log_store
        .object_store(None)
        .list_with_delimiter(None)
        .await?;
    if !contents.objects.is_empty() || !contents.common_prefixes.is_empty() {
        return plan_err!(
            "[DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION] Cannot create table {name} at {table_url} because the location is not empty and is not a Delta table"
        );
    }
    Ok(())
}

pub(crate) fn delta_metadata_to_replacement_metadata(
    property_updates: &[(String, String)],
    metadata: &Metadata,
) -> Result<sail_common_datafusion::catalog::TableReplacementMetadata> {
    let delta_schema = metadata
        .parse_schema()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let arrow_schema =
        Schema::try_from(&delta_schema).map_err(|e| DataFusionError::External(Box::new(e)))?;
    let arrow_schema = strip_column_mapping_metadata(&Arc::new(arrow_schema));
    let columns = arrow_schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().clone(),
                field.data_type().clone(),
                field.is_nullable(),
                field
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            )
        })
        .collect();
    let partition_by =
        sail_common_datafusion::catalog::identity_partition_fields(metadata.partition_columns());
    let comment = metadata.description().map(str::to_owned);
    let mut properties: BTreeMap<String, String> = property_updates
        .iter()
        .filter(|(k, _)| k.starts_with("option."))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for (k, v) in metadata.configuration() {
        if !k.eq_ignore_ascii_case("comment") {
            properties.insert(k.clone(), v.clone());
        }
    }
    Ok(sail_common_datafusion::catalog::TableReplacementMetadata {
        columns,
        comment,
        partition_by,
        properties: properties.into_iter().collect(),
    })
}

pub(crate) fn populate_replacement_from_delta_metadata(
    replacement: &mut sail_common_datafusion::catalog::TableReplacement,
    metadata: &Metadata,
) -> Result<()> {
    let published =
        delta_metadata_to_replacement_metadata(&replacement.property_updates, metadata)?;
    replacement.apply_published_metadata(published);
    Ok(())
}

fn unpack_replacement_to_create_columns(
    columns: &[(String, ArrowDataType, bool, BTreeMap<String, String>)],
) -> Vec<LakeSourceCreateTableColumn> {
    use sail_common_datafusion::column_features::ColumnFeatures;
    columns
        .iter()
        .map(|(name, data_type, nullable, metadata)| {
            let features = ColumnFeatures::from_metadata_map(metadata);
            LakeSourceCreateTableColumn {
                name: name.clone(),
                data_type: data_type.clone(),
                nullable: *nullable,
                comment: features.comment(),
                default: features.current_default(),
                generated_always_as: features.generation_expression(),
                identity: features.identity(),
                metadata: metadata.clone(),
            }
        })
        .collect()
}

impl DeltaLakeSource {
    async fn alter_table_properties(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        changes: Vec<(String, Option<String>)>,
        if_exists: bool,
    ) -> Result<bool> {
        for (key, value) in &changes {
            if value.is_some() {
                validate_user_ict_property(key)?;
            }
        }
        if let Some((key, _)) = changes
            .iter()
            .find(|(key, _)| is_user_forbidden_reserved_delta_property(key))
        {
            return plan_err!("Cannot set or unset reserved table property '{key}'");
        }
        if let Some((key, _)) = changes
            .iter()
            .find(|(key, _)| is_check_constraint_property(key))
        {
            return plan_err!(
                "[DELTA_ADD_CONSTRAINTS] Please use ALTER TABLE ADD CONSTRAINT to add CHECK constraints. Invalid property: {key}"
            );
        }

        // Enabling row tracking needs the active files for backfill. Other property
        // changes, including a protocol-only upgrade, can use the table header.
        let require_files = changes.iter().any(|(key, value)| {
            key.eq_ignore_ascii_case(crate::spec::ENABLE_ROW_TRACKING_KEY)
                && value
                    .as_deref()
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        });
        let table =
            crate::ddl::open_table_with_files(ctx, path, lakehouse_table, require_files).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        let has_managed_catalog_context = resolved_delta_catalog_context(lakehouse_table).is_some();
        if !has_managed_catalog_context {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE SET/UNSET TBLPROPERTIES")?;
        }
        let is_catalog_managed = snapshot.protocol().is_catalog_managed();
        if is_catalog_managed
            && changes
                .iter()
                .any(|(key, _)| is_delta_coordinated_property(key))
        {
            return plan_err!("Cannot alter managed Delta coordination properties");
        } else if !is_catalog_managed
            && changes
                .iter()
                .any(|(key, value)| value.is_some() && is_catalog_managed_feature_property(key))
        {
            return not_impl_err!(
                "Upgrading an existing Delta table to catalogManaged is not supported"
            );
        }

        // Split `SET` and `UNSET` changes.
        let (set_changes, unset_changes): (Vec<_>, Vec<_>) =
            changes.into_iter().partition(|(_, v)| v.is_some());
        let set_pairs: Vec<(&str, &str)> = set_changes
            .iter()
            .filter_map(|(k, v)| v.as_deref().map(|val| (k.as_str(), val)))
            .collect();
        let mut validated_sets =
            validate_delta_property_overrides(ctx.session_config(), &set_pairs)?;
        let canonical_unsets: Vec<String> = unset_changes
            .iter()
            .map(|(key, _)| crate::spec::properties::canonicalize_alter_table_property_key(key))
            .collect();
        if let Some(key) = canonical_unsets
            .iter()
            .find(|key| crate::spec::properties::is_materialized_row_tracking_property(key))
        {
            return plan_err!("Cannot unset table property '{key}'");
        }

        let existing_config = snapshot.metadata().configuration().clone();
        if is_catalog_managed
            && let Some(key) = validated_sets
                .keys()
                .chain(canonical_unsets.iter())
                .find(|key| is_in_commit_timestamp_property(key))
        {
            return plan_err!(
                "Cannot set or unset table property '{key}' on a catalog-managed Delta table"
            );
        }
        if let Some((key, _)) = validated_sets.iter().find(|(k, v)| {
            (k.eq_ignore_ascii_case("delta.enableIcebergCompatV1")
                || k.eq_ignore_ascii_case("delta.enableIcebergCompatV2"))
                && v.trim().eq_ignore_ascii_case("true")
        }) {
            return not_impl_err!("Enabling '{key}' is not supported");
        }
        let enforce_v1_required_properties = lakehouse_table
            .and_then(|ctx| ctx.delta.as_ref())
            .is_some_and(|delta| delta.commits.is_some());
        if is_catalog_managed {
            validate_uc_managed_required_properties(
                &existing_config,
                &mut validated_sets,
                &canonical_unsets,
                enforce_v1_required_properties,
                false,
            )?;
        }

        // Enforce existence of UNSET keys unless `IF EXISTS` was specified.
        if !if_exists {
            for key in &canonical_unsets {
                if !existing_config.contains_key(key)
                    && !(key == "comment" && snapshot.metadata().description().is_some())
                {
                    return plan_err!(
                        "cannot remove property '{key}' because it is not set on the table"
                    );
                }
            }
        }

        // Build new metadata by applying changes.
        let mut new_metadata = snapshot.metadata().clone();
        for (key, value) in &validated_sets {
            if key == "comment" {
                new_metadata = new_metadata
                    .with_description(Some(value.clone()))
                    .remove_config_key(key);
            } else {
                new_metadata = new_metadata.add_config_key(key.clone(), value.clone());
            }
        }
        for key in &canonical_unsets {
            if key == "comment" {
                new_metadata = new_metadata.with_description(None);
            }
            new_metadata = new_metadata.remove_config_key(key);
        }

        let mode_key = "delta.columnMapping.mode";
        if validated_sets.contains_key(mode_key) || canonical_unsets.iter().any(|k| k == mode_key) {
            let old_mode = snapshot.effective_column_mapping_mode();
            let new_mode = new_metadata
                .configuration()
                .get(mode_key)
                .map(|value| ColumnMappingMode::try_from(value.as_str()))
                .transpose()?
                .unwrap_or_default();
            if old_mode != new_mode {
                if (old_mode, new_mode) != (ColumnMappingMode::None, ColumnMappingMode::Name) {
                    return plan_err!(
                        "Changing column mapping mode from {} to {} is not supported",
                        old_mode.as_ref(),
                        new_mode.as_ref()
                    );
                }
                let schema =
                    crate::schema::mapping::annotate_existing_schema(&new_metadata.parse_schema()?);
                new_metadata = new_metadata.with_schema(&schema)?.add_config_key(
                    "delta.columnMapping.maxColumnId".into(),
                    compute_max_column_id(&schema).to_string(),
                );
            }
        }

        // Derive the effective protocol from the new configuration and existing protocol
        // BEFORE stripping protocol properties from `new_metadata`.
        let existing_protocol = snapshot.protocol();
        let (merged_protocol, protocol_upgraded) =
            protocol_for_existing_table(existing_protocol, &new_metadata)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if merged_protocol.is_catalog_managed() && !existing_protocol.is_catalog_managed() {
            return not_impl_err!(
                "Upgrading an existing Delta table to catalogManaged is not supported"
            );
        }
        crate::transaction::PROTOCOL
            .can_write_to_protocol(&merged_protocol)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        new_metadata = strip_protocol_properties(new_metadata);

        // A table may already support row tracking without having enabled it.
        // Never regenerate missing column identities on an already enabled table.
        if merged_protocol.supports_writer_feature(&TableFeature::RowTracking)
            && !crate::spec::row_tracking_enabled(&existing_config)
            && (!existing_protocol.supports_writer_feature(&TableFeature::RowTracking)
                || crate::spec::row_tracking_enabled(&validated_sets))
        {
            let mut configuration = new_metadata.configuration().clone();
            crate::spec::update_materialized_row_tracking_column_names(
                &merged_protocol,
                Some(&existing_config),
                &mut configuration,
            );
            new_metadata = new_metadata.with_configuration(configuration);
        }

        let (snapshot, operation) =
            if crate::spec::row_tracking_enabled(new_metadata.configuration())
                && !crate::spec::row_tracking_enabled(&existing_config)
            {
                let max_files = crate::options::session_backfill_max_files(ctx.session_config())?;
                let operation = DeltaOperation::EnableRowTracking {
                    properties: validated_sets,
                    max_files,
                };
                crate::transaction::row_tracking::validate_row_tracking(
                    Some(&snapshot),
                    &merged_protocol,
                    &new_metadata,
                    &new_metadata.parse_schema()?,
                    &operation,
                )?;
                let snapshot = crate::ddl::backfill_row_tracking(
                    ctx,
                    lakehouse_table,
                    snapshot,
                    table.log_store(),
                    max_files,
                )
                .await?;
                (snapshot, operation)
            } else if validated_sets.is_empty() && !canonical_unsets.is_empty() {
                (
                    snapshot,
                    DeltaOperation::UnsetTableProperties {
                        properties: canonical_unsets,
                    },
                )
            } else {
                (
                    snapshot,
                    DeltaOperation::SetTableProperties {
                        properties: validated_sets,
                    },
                )
            };
        let mut actions = Vec::new();
        if protocol_upgraded && snapshot.protocol() != &merged_protocol {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(new_metadata));

        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            operation,
        )
        .await
    }

    async fn add_check_constraint(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        name: &str,
        expression: &str,
        validated_version: Option<i64>,
    ) -> Result<bool> {
        if name.eq_ignore_ascii_case("__CHAR_VARCHAR_STRING_LENGTH_CHECK__") {
            return plan_err!(
                "[DELTA_CANNOT_ADD_CHAR_VARCHAR_CHECK_CONSTRAINT] Cannot add constraint with reserved name '__CHAR_VARCHAR_STRING_LENGTH_CHECK__'"
            );
        }
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if let Some(expected_version) = validated_version
            && snapshot.version() != expected_version
        {
            return Err(DataFusionError::External(Box::new(
                DeltaTableError::Generic(format!(
                    "Concurrent modification detected while adding CHECK constraint '{name}': \
                     validated snapshot version {expected_version}, but current table version is {}",
                    snapshot.version()
                )),
            )));
        }
        if resolved_delta_catalog_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ADD CONSTRAINT")?;
        }
        let normalized_name = name.to_lowercase();
        let key = format!("delta.constraints.{normalized_name}");
        if snapshot
            .metadata()
            .configuration()
            .keys()
            .any(|existing| existing.to_lowercase() == key)
        {
            return plan_err!("Delta constraint '{name}' already exists");
        }

        let new_metadata = snapshot
            .metadata()
            .clone()
            .add_config_key(key, expression.to_string());
        let (merged_protocol, protocol_upgraded) =
            protocol_for_existing_table(snapshot.protocol(), &new_metadata)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let mut actions = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(new_metadata));

        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            DeltaOperation::AddConstraint {
                name: normalized_name,
                expr: expression.to_string(),
            },
        )
        .await
    }

    async fn alter_table_column_type(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        column_path: Vec<String>,
        data_type: ArrowDataType,
        case_sensitive: bool,
    ) -> Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult> {
        use sail_common_datafusion::lakesource::LakeSourceAlterTableResult;

        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if resolved_delta_catalog_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ALTER COLUMN TYPE")?;
        }
        let current_metadata = snapshot.metadata();
        let current_kernel = current_metadata
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let target_type = DeltaDataType::try_from(&data_type)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let is_primitive = matches!(target_type, DeltaDataType::Primitive(_));
        let candidate_kernel = alter_delta_column_type(
            &current_kernel,
            &column_path,
            &column_path,
            target_type,
            case_sensitive,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let type_changes = collect_type_changes(&current_kernel, &candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        if type_changes.is_empty() && (!is_primitive || snapshot.protocol().is_catalog_managed()) {
            let _ = crate::ddl::sync_unchanged_table(ctx, lakehouse_table, &table).await?;
            // Replacing a whole container would discard nested metadata.
            return Ok(LakeSourceAlterTableResult {
                catalog_updated: true,
                ..Default::default()
            });
        }
        let mut resolved = Vec::with_capacity(column_path.len());
        let field = resolve_operation_column_field(
            &candidate_kernel,
            &column_path,
            &column_path,
            &mut resolved,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if type_changes.is_empty() {
            // Retry a failed external catalog sync without writing a new version.
            let catalog_updated =
                crate::ddl::sync_unchanged_table(ctx, lakehouse_table, &table).await?;
            return Ok(LakeSourceAlterTableResult {
                catalog_updated,
                resolved_column_path: Some(resolved),
                schema: Some(Arc::new(snapshot.schema().clone())),
                ..Default::default()
            });
        }
        if !snapshot.table_properties().enable_type_widening() {
            return plan_err!(
                "Delta ALTER COLUMN TYPE requires table property delta.enableTypeWidening=true"
            );
        }
        if !protocol_can_write_type_widening(snapshot.protocol()) {
            return plan_err!(
                "Delta ALTER COLUMN TYPE requires the typeWidening reader and writer table features"
            );
        }
        for (field_path, change) in &type_changes {
            if !is_supported_type_change_for_write(
                snapshot.protocol(),
                &change.from_type,
                &change.to_type,
            ) {
                return plan_err!(
                    "Delta ALTER COLUMN TYPE change at {} is not supported by Iceberg-compatible Delta tables: {} -> {}",
                    format_type_change_path(field_path, &change.field_path),
                    change.from_type,
                    change.to_type
                );
            }
        }

        crate::schema::dependencies::check_type_change(
            current_metadata.configuration(),
            &current_kernel,
            lakehouse_table.map(|t| t.catalog_table.as_slice()),
            &resolved,
        )?;
        let operation_column = operation_column_json_for_field(&field, &resolved)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let candidate_kernel = add_type_widening_metadata(&current_kernel, &candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let kmode = snapshot.effective_column_mapping_mode();
        let (final_kernel, updated_metadata) =
            evolve_schema(&current_kernel, &candidate_kernel, current_metadata, kmode)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let actions = vec![CommitAction::Metadata(updated_metadata)];
        // Other registrations of the same location may have changed the
        // schema since the catalog last cached it.
        let schema = Arc::new(Schema::try_from(&final_kernel)?);
        let catalog_updated = crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            DeltaOperation::AlterColumn {
                column: operation_column,
                position: None,
            },
        )
        .await?;
        Ok(LakeSourceAlterTableResult {
            catalog_updated,
            resolved_column_path: Some(resolved),
            schema: Some(schema),
            ..Default::default()
        })
    }

    async fn alter_table_column_default(
        &self,
        ctx: &datafusion::execution::TaskContext,
        path: &str,
        lakehouse_table: Option<&LakehouseExecutionContext>,
        column_path: Vec<String>,
        default: Option<String>,
    ) -> Result<bool> {
        if column_path.len() != 1 {
            return plan_err!("ALTER COLUMN DEFAULT only supports top-level columns");
        }
        let table = crate::ddl::open_table(ctx, path, lakehouse_table).await?;

        let snapshot = table
            .snapshot()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .clone();
        if resolved_delta_catalog_context(lakehouse_table).is_none() {
            ensure_not_catalog_managed_delta(&snapshot, "ALTER TABLE ALTER COLUMN DEFAULT")?;
        }
        let current_kernel = StructType::try_from(snapshot.schema())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let candidate_kernel =
            alter_delta_column_default(&current_kernel, &column_path, default.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if candidate_kernel == current_kernel {
            return crate::ddl::sync_unchanged_table(ctx, lakehouse_table, &table).await;
        }

        let updated_metadata = snapshot
            .metadata()
            .clone()
            .with_schema(&candidate_kernel)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let (merged_protocol, protocol_upgraded) =
            protocol_for_existing_table(snapshot.protocol(), &updated_metadata)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let operation_column = operation_column_json(&candidate_kernel, &column_path)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut actions = Vec::new();
        if protocol_upgraded {
            actions.push(CommitAction::Protocol(merged_protocol));
        }
        actions.push(CommitAction::Metadata(updated_metadata));

        crate::ddl::commit(
            ctx,
            lakehouse_table,
            snapshot,
            table.log_store(),
            actions,
            DeltaOperation::AlterColumn {
                column: operation_column,
                position: None,
            },
        )
        .await
    }
}

fn alter_delta_column_default(
    schema: &StructType,
    column_path: &[String],
    default: Option<String>,
) -> crate::spec::DeltaResult<StructType> {
    let Some((name, nested_path)) = column_path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN DEFAULT requires a column name",
        ));
    };
    let mut found = false;
    StructType::try_from_results(schema.fields().map(|field| {
        if field.name() == name {
            found = true;
            if nested_path.is_empty() {
                Ok(apply_default_to_field(field, default.clone()))
            } else {
                alter_nested_delta_column_default(field, nested_path, column_path, default.clone())
            }
        } else {
            Ok(field.clone())
        }
    }))
    .and_then(|schema| {
        if found {
            Ok(schema)
        } else {
            Err(DeltaTableError::missing_column(column_path.join(".")))
        }
    })
}

fn alter_nested_delta_column_default(
    field: &StructField,
    nested_path: &[String],
    full_path: &[String],
    default: Option<String>,
) -> crate::spec::DeltaResult<StructField> {
    match field.data_type() {
        DeltaDataType::Struct(struct_type) => {
            let data_type = DeltaDataType::from(alter_delta_column_default(
                struct_type,
                nested_path,
                default,
            )?);
            Ok(StructField {
                name: field.name().clone(),
                data_type,
                nullable: field.is_nullable(),
                metadata: field.metadata().clone(),
            })
        }
        other => Err(DeltaTableError::schema(format!(
            "cannot resolve ALTER COLUMN DEFAULT path '{}' through {other}",
            full_path.join(".")
        ))),
    }
}

fn apply_default_to_field(field: &StructField, default: Option<String>) -> StructField {
    let mut metadata = field.metadata().clone();
    match default {
        Some(expr) => {
            metadata.insert(
                ColumnMetadataKey::CurrentDefault.as_ref().to_string(),
                MetadataValue::String(expr),
            );
        }
        None => {
            metadata.remove(ColumnMetadataKey::CurrentDefault.as_ref());
        }
    }
    StructField {
        name: field.name().clone(),
        data_type: field.data_type().clone(),
        nullable: field.is_nullable(),
        metadata,
    }
}

pub(crate) fn operation_column_json_for_field(
    field: &StructField,
    column_path: &[String],
) -> crate::spec::DeltaResult<serde_json::Value> {
    let metadata = serde_json::to_value(field.metadata()).map_err(DeltaTableError::generic_err)?;
    Ok(serde_json::json!({
        "name": column_path.join("."),
        "type": field.data_type().to_string(),
        "nullable": field.is_nullable(),
        "metadata": metadata,
    }))
}

pub(crate) fn operation_column_json(
    schema: &StructType,
    column_path: &[String],
) -> crate::spec::DeltaResult<serde_json::Value> {
    // Delta history records the stored spelling of every path component.
    let mut resolved = Vec::with_capacity(column_path.len());
    let field = resolve_operation_column_field(schema, column_path, column_path, &mut resolved)?;
    operation_column_json_for_field(&field, &resolved)
}

pub(crate) fn ensure_not_catalog_managed_delta(
    snapshot: &crate::table::DeltaSnapshot,
    operation: &str,
) -> Result<()> {
    if snapshot.protocol().is_catalog_managed() {
        return not_impl_err!("{operation} is not yet supported for catalog-managed Delta tables");
    }
    Ok(())
}

fn resolve_operation_column_field(
    schema: &StructType,
    path: &[String],
    full_path: &[String],
    resolved: &mut Vec<String>,
) -> crate::spec::DeltaResult<StructField> {
    let Some((name, mut rest)) = path.split_first() else {
        return Err(DeltaTableError::schema(
            "ALTER COLUMN TYPE requires a column name",
        ));
    };
    let field = schema
        .field(name.as_str())
        .or_else(|| {
            schema
                .fields()
                .find(|field| spark_case_insensitive_name_eq(field.name(), name))
        })
        .ok_or_else(|| DeltaTableError::missing_column(full_path.join(".")))?;
    resolved.push(field.name().clone());
    let mut data_type = field.data_type();
    while let Some((segment, tail)) = rest.split_first() {
        let (child, nullable) = match data_type {
            DeltaDataType::Struct(struct_type) => {
                return resolve_operation_column_field(struct_type, rest, full_path, resolved);
            }
            DeltaDataType::Array(array) if segment == "element" => {
                (array.element_type(), array.contains_null())
            }
            DeltaDataType::Map(map) if segment == "key" => (map.key_type(), false),
            DeltaDataType::Map(map) if segment == "value" => {
                (map.value_type(), map.value_contains_null())
            }
            DeltaDataType::Array(_) => {
                return Err(DeltaTableError::schema(format!(
                    "expected 'element' for array column path, found '{segment}'"
                )));
            }
            DeltaDataType::Map(_) => {
                return Err(DeltaTableError::schema(format!(
                    "expected 'key' or 'value' for map column path, found '{segment}'"
                )));
            }
            other => {
                return Err(DeltaTableError::schema(format!(
                    "cannot resolve ALTER COLUMN TYPE path segment '{segment}' through {other}"
                )));
            }
        };
        resolved.push(segment.clone());
        if tail.is_empty() {
            return Ok(StructField::new(segment.clone(), child.clone(), nullable));
        }
        data_type = child;
        rest = tail;
    }
    Ok(field.clone())
}

/// Merge an existing protocol with a desired one. The result preserves every feature and
/// version already present on the table, and adds anything additionally required by
/// `desired`. Returns `(merged, upgraded)` where `upgraded` indicates whether the merged
/// protocol differs from `existing` and therefore needs to be written as a new action.
pub(crate) fn merge_protocol_for_upgrade(
    existing: &crate::spec::Protocol,
    desired: &crate::spec::Protocol,
) -> (crate::spec::Protocol, bool) {
    let merged = existing.merge_upgrade_requirements(desired);
    let upgraded = merged != *existing;
    (merged, upgraded)
}
/// Parse a location string into a [`Url`]. Accepts both fully-qualified URLs and
/// local absolute file system paths.
pub(crate) fn parse_location_to_url(path: &str) -> Result<Url> {
    if let Ok(url) = Url::parse(path) {
        // Reject "scheme-like" strings on Windows such as `c:/foo` that `Url::parse`
        // accepts as opaque URLs.
        if url.scheme().len() > 1 {
            return Ok(url);
        }
    }
    if std::path::Path::new(path).is_absolute() {
        return Url::from_file_path(path)
            .map_err(|_| DataFusionError::Plan(format!("invalid file path: {path}")));
    }
    Err(DataFusionError::Plan(format!(
        "table location must be an absolute path or URL: {path}"
    )))
}

impl DeltaLakeSource {
    pub async fn parse_table_url(_ctx: &dyn Session, mut paths: Vec<String>) -> Result<Url> {
        let Some(path) = paths.pop().filter(|_| paths.is_empty()) else {
            return plan_err!("expected a single path for Delta table sink");
        };
        resolve_table_url(path)
    }
}

fn is_internal_create_column_metadata_key(key: &str) -> bool {
    key.starts_with("sail.column.")
        || key == SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY
        || key == ColumnFeatureKey::GenerationExpression.as_str()
        || key == ColumnFeatureKey::CurrentDefault.as_str()
        || key.starts_with("delta.identity.")
}

fn delta_create_table_arrow_schema(columns: &[LakeSourceCreateTableColumn]) -> Result<SchemaRef> {
    let fields = columns
        .iter()
        .map(|column| {
            let mut metadata: HashMap<String, String> = column
                .metadata
                .iter()
                .filter(|(key, _)| !is_internal_create_column_metadata_key(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            if let Some(comment) = &column.comment {
                metadata.insert("comment".to_string(), comment.clone());
            }
            let mut field = Field::new(
                column.name.clone(),
                column.data_type.clone(),
                column.nullable,
            );
            if !metadata.is_empty() {
                field = field.with_metadata(metadata);
            }
            field = with_variant_extension_if_marked_storage(field);
            Ok(field)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn delta_create_table_generation_expressions(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, String> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .generated_always_as
                .as_ref()
                .map(|expr| (column.name.clone(), expr.clone()))
        })
        .collect()
}

fn delta_create_table_default_expressions(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, String> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .default
                .as_ref()
                .map(|expr| (column.name.clone(), expr.clone()))
        })
        .collect()
}

fn delta_create_table_identity_columns(
    columns: &[LakeSourceCreateTableColumn],
) -> HashMap<String, CatalogTableColumnIdentity> {
    columns
        .iter()
        .filter_map(|column| {
            column
                .identity
                .as_ref()
                .map(|identity| (column.name.clone(), identity.clone()))
        })
        .collect()
}

pub(crate) fn validate_delta_property_overrides(
    config: &SessionConfig,
    set_pairs: &[(&str, &str)],
) -> Result<HashMap<String, String>> {
    let allow_arbitrary_key = "spark.databricks.delta.allowArbitraryProperties.enabled";
    let allow_arbitrary = config
        .get_extension::<SessionConfigService>()
        .map(|service| service.get_option(allow_arbitrary_key))
        .transpose()?
        .flatten()
        .map(|value| {
            value.to_ascii_lowercase().parse::<bool>().map_err(|_| {
                DataFusionError::Plan(format!("{allow_arbitrary_key} must be a boolean"))
            })
        })
        .transpose()?
        .unwrap_or(false);
    let validated_sets = crate::spec::properties::canonicalize_and_validate_alter_table_properties(
        set_pairs,
        allow_arbitrary,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_delta_retention_properties(config, &validated_sets)?;
    Ok(validated_sets)
}

fn validate_delta_retention_properties(
    config: &SessionConfig,
    properties: &HashMap<String, String>,
) -> Result<()> {
    if !properties.contains_key("delta.logRetentionDuration")
        && !properties.contains_key("delta.deletedFileRetentionDuration")
    {
        return Ok(());
    }
    let key =
        "spark.databricks.delta.vacuum.enforceDeletedFileAndLogRetentionDurationCompatibility";
    let enabled = config
        .get_extension::<SessionConfigService>()
        .map(|service| service.get_option(key))
        .transpose()?
        .flatten()
        .map(|value| {
            value
                .to_ascii_lowercase()
                .parse::<bool>()
                .map_err(|_| DataFusionError::Plan(format!("{key} must be a boolean")))
        })
        .transpose()?
        .unwrap_or(true);
    // Delta validates the supplied properties, using defaults for omitted keys.
    let properties = TableProperties::from(properties.iter());
    if enabled
        && properties.log_retention_duration().as_millis()
            < properties.deleted_file_retention_duration().as_millis()
    {
        return plan_err!(
            "delta.logRetentionDuration must be greater than or equal to delta.deletedFileRetentionDuration"
        );
    }
    Ok(())
}

/// Merges explicit `TBLPROPERTIES` over option-derived Delta table properties.
///
/// Any option-derived entry whose ASCII-lowercased key matches an explicit
/// table property is removed before inserting the explicit entries verbatim, so
/// `TBLPROPERTIES` always takes deterministic precedence over `OPTIONS` without
/// collapsing distinct-case explicit table properties.
fn merge_explicit_table_properties(
    option_properties: &mut HashMap<String, String>,
    explicit_properties: impl IntoIterator<Item = (String, String)>,
) {
    if option_properties.is_empty() {
        option_properties.extend(explicit_properties);
        return;
    }
    let explicit_properties: Vec<(String, String)> = explicit_properties.into_iter().collect();
    if explicit_properties.is_empty() {
        return;
    }
    let explicit_lower: HashSet<String> = explicit_properties
        .iter()
        .map(|(key, _)| key.to_ascii_lowercase())
        .collect();
    option_properties.retain(|key, _| !explicit_lower.contains(&key.to_ascii_lowercase()));
    option_properties.extend(explicit_properties);
}

fn reject_overwrite_schema_false_on_replace(overwrite_schema: Option<bool>) -> Result<()> {
    if overwrite_schema == Some(false) {
        return plan_err!(
            "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
        );
    }
    Ok(())
}

fn replace_overwrite_schema(properties: &[(String, String)]) -> Result<Option<bool>> {
    let mut overwrite_schema = None;
    for (key, value) in properties {
        if let Some(option_key) = key.strip_prefix("option.")
            && (option_key.eq_ignore_ascii_case("overwriteSchema")
                || option_key.eq_ignore_ascii_case("overwrite_schema"))
        {
            overwrite_schema = crate::options::parse_explicit_bool(option_key, value)?;
        }
    }
    Ok(overwrite_schema)
}

fn validate_replace_overwrite_schema_properties(properties: &[(String, String)]) -> Result<()> {
    reject_overwrite_schema_false_on_replace(replace_overwrite_schema(properties)?)
}

pub(crate) struct DeltaTableDefinitionInput<'a> {
    pub kernel_schema: StructType,
    pub overwrite_schema: bool,
    pub partition_columns: Vec<String>,
    pub cluster_by: Option<&'a [Vec<String>]>,
    pub configuration: HashMap<String, String>,
    pub comment: Option<String>,
    pub existing_snapshot: Option<&'a DeltaSnapshot>,
    pub catalog_managed_table_id: Option<&'a str>,
    pub enforce_v1_required_properties: bool,
    pub created_time: i64,
}

pub(crate) struct BuiltDeltaTableDefinition {
    pub protocol: Protocol,
    pub emit_protocol: bool,
    pub metadata: crate::spec::Metadata,
    pub effective_column_mapping_mode: ColumnMappingMode,
    pub annotated_schema: Option<StructType>,
    pub clustering_domain_metadata: Option<crate::spec::DomainMetadata>,
}

/// Shared Delta table definition / replacement metadata & protocol builder used by both
/// DDL `CREATE`/`REPLACE TABLE` (`create_table_metadata`) and write-path CTAS/RTAS/CORTAS
/// (`prepare_delta_write_context`).
///
/// Finalizes `Protocol` (including `protocol_for_existing_table` on replace and catalog-managed
/// / catalog-required upgrades) BEFORE invoking `update_materialized_row_tracking_column_names`,
/// ensuring materialized row-tracking columns match the finalized protocol.
pub(crate) fn build_delta_table_definition(
    input: DeltaTableDefinitionInput<'_>,
) -> Result<BuiltDeltaTableDefinition> {
    build_delta_table_definition_with_protocol(input, None)
}

fn build_delta_table_definition_with_protocol(
    input: DeltaTableDefinitionInput<'_>,
    required_protocol: Option<&Protocol>,
) -> Result<BuiltDeltaTableDefinition> {
    let mut configuration = input.configuration;
    for key in configuration.keys() {
        validate_user_ict_property(key)?;
    }
    if let Some(key) = configuration
        .keys()
        .find(|key| is_user_forbidden_reserved_delta_property(key))
    {
        return plan_err!("Cannot set reserved table property '{key}'");
    }
    if let Some((key, _)) = configuration.iter().find(|(k, v)| {
        (k.eq_ignore_ascii_case("delta.enableIcebergCompatV1")
            || k.eq_ignore_ascii_case("delta.enableIcebergCompatV2"))
            && v.trim().eq_ignore_ascii_case("true")
    }) {
        return not_impl_err!("Enabling '{key}' is not supported");
    }
    let extracted_comment = extract_table_comment(&mut configuration);
    let mut comment = input.comment.or(extracted_comment);
    let mut kernel_schema = input.kernel_schema;

    if let Some(snapshot) = input.existing_snapshot {
        if comment.is_none() {
            comment = snapshot.metadata().description().map(str::to_owned);
        }
        if !input.overwrite_schema {
            kernel_schema.inherit_comments(&snapshot.metadata().parse_schema()?);
        }
        configuration = delta_replace_configuration(
            snapshot,
            configuration,
            input.enforce_v1_required_properties,
        )?;
    } else {
        configuration.retain(|key, _| !is_spark_v2_reserved_table_property(key));
        if input.catalog_managed_table_id.is_some() {
            configuration.retain(|key, _| !is_unity_table_id_key(key));
        }
    }

    let effective_mode = column_mapping_mode(&configuration);
    let (metadata_schema, annotated_schema) = if !matches!(effective_mode, ColumnMappingMode::None)
    {
        let base = input
            .existing_snapshot
            .map(ColumnMappingBase::replacing)
            .transpose()
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .flatten()
            .unwrap_or(ColumnMappingBase::After(0));
        let annotated =
            assign_column_mapping(&kernel_schema, effective_mode, base, &mut configuration)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        (annotated.clone(), Some(annotated))
    } else {
        (kernel_schema, None)
    };

    let clustering_domain_metadata = if let Some(requested_cluster_by) = input.cluster_by {
        let physical_cols = crate::clustering::resolve_and_validate_clustering_columns(
            &metadata_schema,
            effective_mode,
            &input.partition_columns,
            requested_cluster_by,
            false,
        )
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
        Some(
            crate::clustering::ClusteringMetadata::new(physical_cols)
                .to_domain_metadata()
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
        )
    } else {
        None
    };

    let mut metadata = metadata_for_create_with_struct_type(
        metadata_schema,
        input.partition_columns,
        input.created_time,
        configuration,
    )
    .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if let Some(snapshot) = input.existing_snapshot
        && snapshot.protocol().is_catalog_managed()
    {
        metadata = metadata.with_table_id(snapshot.metadata().id().to_string());
    }
    if let Some(comment) = comment {
        metadata = metadata.with_description(Some(comment));
    }

    let (protocol, emit_protocol) = if let Some(snapshot) = input.existing_snapshot {
        let (mut protocol, mut emit_protocol) =
            protocol_for_existing_table(snapshot.protocol(), &metadata)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if clustering_domain_metadata.is_some() {
            let desired = crate::clustering::protocol_with_clustering(&protocol);
            let (merged, upgraded) = merge_protocol_for_upgrade(snapshot.protocol(), &desired);
            protocol = merged;
            emit_protocol = emit_protocol || upgraded;
        }
        if protocol.is_catalog_managed() && !snapshot.protocol().is_catalog_managed() {
            return not_impl_err!(
                "Upgrading an existing Delta table to catalogManaged is not supported"
            );
        }
        metadata = strip_protocol_properties(metadata)
            .with_checkpoint_protection_from(Some(snapshot.metadata()));
        (protocol, emit_protocol)
    } else {
        let mut protocol =
            protocol_for_metadata(&metadata).map_err(|e| DataFusionError::External(Box::new(e)))?;
        // Protocol versions and table features are creation directives that belong to the
        // protocol action, not `metaData.configuration`.
        metadata = strip_protocol_properties(metadata);
        if clustering_domain_metadata.is_some() {
            protocol = crate::clustering::protocol_with_clustering(&protocol);
        }
        if let Some(table_id) = input.catalog_managed_table_id {
            protocol = protocol_with_catalog_managed(&protocol);
            metadata = metadata_with_catalog_managed(metadata, table_id);
        }
        if let Some(required_protocol) = required_protocol {
            protocol = protocol.merge_upgrade_requirements(required_protocol);
            validate_catalog_required_protocol(&protocol)?;
        }
        (protocol, true)
    };

    let mut final_configuration = metadata.configuration().clone();
    crate::spec::update_materialized_row_tracking_column_names(
        &protocol,
        input
            .existing_snapshot
            .map(|snapshot| snapshot.metadata().configuration()),
        &mut final_configuration,
    );
    metadata = metadata.with_configuration(final_configuration);

    Ok(BuiltDeltaTableDefinition {
        protocol,
        emit_protocol,
        metadata,
        effective_column_mapping_mode: effective_mode,
        annotated_schema,
        clustering_domain_metadata,
    })
}

/// Returns the configuration of the metadata of a table that is created with the given
/// properties of the catalog.
///
/// A write option (`option.<key>`) that sets a Delta table property, such as
/// `delta.appendOnly`, is a property of the table, as it is when the writer creates the
/// table, and as in Delta Spark. A table property with the same name takes precedence.
/// The other write options are not part of the table.
fn delta_create_table_metadata_configuration(
    properties: Vec<(String, String)>,
    required_properties: &BTreeMap<String, String>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let (options, properties): (Vec<_>, Vec<_>) = properties
        .into_iter()
        .partition(|(key, _)| key.starts_with("option."));
    let mut configuration = canonicalize_and_validate_table_properties(
        options.into_iter().filter_map(|(key, value)| {
            let opt_key = key.strip_prefix("option.")?;
            if opt_key.eq_ignore_ascii_case(crate::options::PARQUET_WRITER_VERSION) {
                return Some((crate::options::PARQUET_WRITER_VERSION.to_string(), value));
            }
            let routed = route_table_property_key(opt_key).or_else(|| {
                required_properties
                    .keys()
                    .find(|required| required.eq_ignore_ascii_case(opt_key))
                    .cloned()
            })?;
            Some((routed, value))
        }),
    )?;
    // CREATE TABLE records the original OPTIONS key alongside the writer property.
    // A CTAS writer option only applies to the initial write.
    if let Some(value) = configuration.get(crate::options::PARQUET_WRITER_VERSION) {
        configuration.insert(
            format!("option.{}", crate::options::PARQUET_WRITER_VERSION),
            value.clone(),
        );
    }
    merge_explicit_table_properties(
        &mut configuration,
        canonicalize_and_validate_table_properties(properties)?,
    );
    Ok(configuration)
}

fn apply_catalog_required_properties(
    metadata_configuration: &mut HashMap<String, String>,
    required_properties: &BTreeMap<String, String>,
) -> Result<()> {
    for (key, required) in required_properties {
        let canonical_key = canonicalize_table_property_key(key).unwrap_or(key.as_str());
        if is_spark_v2_reserved_table_property(canonical_key) {
            continue;
        }
        for (existing_key, existing_value) in metadata_configuration.iter() {
            if existing_key.eq_ignore_ascii_case(canonical_key)
                && !required_property_value_matches(existing_value, required)
            {
                return plan_err!(
                    "The catalog requires the table property {key}={required} \
                     for managed Delta tables, but it is set to {existing_value}"
                );
            }
        }
        metadata_configuration
            .retain(|existing_key, _| !existing_key.eq_ignore_ascii_case(canonical_key));
        metadata_configuration.insert(canonical_key.to_string(), required.clone());
    }
    Ok(())
}

/// Converts the Delta protocol required by the catalog for a staged managed table.
/// The protocol must be valid as it is, since the table features that do not match the
/// protocol versions would be dropped when the protocol of the table is merged with it.
/// The table features are validated after the protocol of the table is merged with it.
fn parse_catalog_required_protocol(protocol: DeltaProtocolInfo) -> Result<Protocol> {
    let invalid = |e: String| {
        DataFusionError::Plan(format!(
            "invalid Delta protocol required by the catalog: {e}"
        ))
    };
    let protocol: Protocol = serde_json::to_value(protocol)
        .and_then(serde_json::from_value)
        .map_err(|e| invalid(e.to_string()))?;
    crate::transaction::PROTOCOL
        .validate_feature_lists(&protocol)
        .map_err(|e| invalid(e.to_string()))?;
    Ok(protocol)
}

/// Validates that the Delta protocol required by the catalog can be read and written.
fn validate_catalog_required_protocol(protocol: &Protocol) -> Result<()> {
    crate::transaction::PROTOCOL
        .validate_feature_lists(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut unsupported = crate::transaction::PROTOCOL
        .unsupported_reader_features(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    for feature in crate::transaction::PROTOCOL
        .unsupported_writer_features(protocol)
        .map_err(|e| DataFusionError::External(Box::new(e)))?
    {
        if !unsupported.contains(&feature) {
            unsupported.push(feature);
        }
    }
    if unsupported.is_empty() {
        return Ok(());
    }
    let mut unsupported = unsupported
        .iter()
        .map(|feature| feature.as_str().to_string())
        .collect::<Vec<_>>();
    unsupported.sort();
    not_impl_err!(
        "Delta table features required by the catalog: {}",
        unsupported.join(", ")
    )
}

/// Builds the protocol and the metadata of version 0 of a table that the catalog staged,
/// which the first commit of a write creates.
fn staged_table_protocol_and_metadata(
    config: &SessionConfig,
    table: &LakeSourceCreateTableInfo,
) -> Result<(Protocol, Metadata)> {
    if table
        .partition_by
        .iter()
        .any(|field| field.transform.is_some())
    {
        return not_impl_err!("partition transforms for Delta CREATE TABLE");
    }
    let declared_schema = delta_create_table_arrow_schema(&table.columns)?;
    if declared_schema.fields().is_empty() {
        return plan_err!(
            "Delta CREATE TABLE requires at least one column when no existing Delta metadata is present"
        );
    }
    let delta_create = table.delta_create.as_ref();
    let table_id = unity_table_id_value(
        table
            .properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .or_else(|| delta_create.and_then(|delta| delta.staging_table_id.as_deref()))
    .or_else(|| {
        table
            .lakehouse_table
            .as_ref()
            .and_then(|context| context.table_identity.table_id.as_deref())
    })
    .ok_or_else(|| {
        DataFusionError::Plan(
            "catalog-managed Delta CREATE TABLE requires a catalog table id".to_string(),
        )
    })?;
    let empty_required = BTreeMap::new();
    let required_properties = delta_create
        .map(|delta| &delta.required_properties)
        .unwrap_or(&empty_required);
    let required_protocol = delta_create
        .and_then(|delta| delta.required_protocol.clone())
        .map(parse_catalog_required_protocol)
        .transpose()?;
    let built = create_table_protocol_and_metadata(CreateTableMetadataSpec {
        config,
        declared_schema: &declared_schema,
        columns: &table.columns,
        comment: table.comment.clone(),
        partition_by: &table.partition_by,
        cluster_by: table.cluster_by.as_deref(),
        properties: table.properties.clone(),
        mode: CreateTableMetadataMode::Create {
            catalog_managed_table_id: Some(table_id),
            required_properties,
            required_protocol: required_protocol.as_ref(),
        },
    })?;
    Ok((built.protocol, built.metadata))
}

enum CreateTableMetadataMode<'a> {
    Create {
        catalog_managed_table_id: Option<&'a str>,
        required_properties: &'a BTreeMap<String, String>,
        required_protocol: Option<&'a Protocol>,
    },
    Replace {
        snapshot: &'a DeltaSnapshot,
        enforce_v1_required_properties: bool,
    },
}

struct CreateTableMetadataSpec<'a> {
    config: &'a SessionConfig,
    declared_schema: &'a SchemaRef,
    columns: &'a [LakeSourceCreateTableColumn],
    comment: Option<String>,
    partition_by: &'a [CatalogPartitionField],
    cluster_by: Option<&'a [Vec<String>]>,
    properties: Vec<(String, String)>,
    mode: CreateTableMetadataMode<'a>,
}

/// Builds the protocol and the metadata of a Delta table that is created, or that replaces
/// the table of the snapshot.
fn create_table_protocol_and_metadata(
    spec: CreateTableMetadataSpec<'_>,
) -> Result<BuiltDeltaTableDefinition> {
    let CreateTableMetadataSpec {
        config,
        declared_schema,
        columns,
        comment,
        partition_by,
        cluster_by,
        properties,
        mode,
    } = spec;
    let empty_required = BTreeMap::new();
    let (
        existing_snapshot,
        catalog_managed_table_id,
        required_properties,
        required_protocol,
        enforce_v1_required_properties,
    ) = match mode {
        CreateTableMetadataMode::Create {
            catalog_managed_table_id,
            required_properties,
            required_protocol,
        } => (
            None,
            catalog_managed_table_id,
            required_properties,
            required_protocol,
            false,
        ),
        CreateTableMetadataMode::Replace {
            snapshot,
            enforce_v1_required_properties,
        } => (
            Some(snapshot),
            None,
            &empty_required,
            None,
            enforce_v1_required_properties,
        ),
    };
    let mut properties = properties;
    if catalog_managed_table_id.is_some()
        || !required_properties.is_empty()
        || existing_snapshot.is_some_and(|snapshot| snapshot.protocol().is_catalog_managed())
    {
        normalize_uc_managed_required_property_pairs(&mut properties);
    }
    let overwrite_schema =
        existing_snapshot.is_some() && replace_overwrite_schema(&properties)? == Some(true);
    let mut metadata_configuration =
        delta_create_table_metadata_configuration(properties, required_properties)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let extracted_comment = extract_table_comment(&mut metadata_configuration);
    let comment = comment.or(extracted_comment);
    if existing_snapshot.is_none() {
        metadata_configuration.retain(|key, _| !is_spark_v2_reserved_table_property(key));
        if catalog_managed_table_id.is_some() {
            metadata_configuration.retain(|key, _| !is_unity_table_id_key(key));
        }
        apply_catalog_required_properties(&mut metadata_configuration, required_properties)?;
    }
    validate_delta_retention_properties(config, &metadata_configuration)?;

    let normalized_schema = strip_column_mapping_metadata(&normalize_delta_schema(declared_schema));
    let mut kernel_schema = StructType::try_from(normalized_schema.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    kernel_schema = inject_generation_expressions(
        kernel_schema,
        &delta_create_table_generation_expressions(columns),
    );
    kernel_schema = inject_default_expressions(
        kernel_schema,
        &delta_create_table_default_expressions(columns),
    );
    kernel_schema =
        inject_identity_columns(kernel_schema, &delta_create_table_identity_columns(columns));

    let partition_columns = partition_by
        .iter()
        .map(|field| field.column.clone())
        .collect::<Vec<_>>();
    build_delta_table_definition_with_protocol(
        DeltaTableDefinitionInput {
            kernel_schema,
            overwrite_schema,
            partition_columns,
            cluster_by,
            configuration: metadata_configuration,
            comment,
            existing_snapshot,
            catalog_managed_table_id,
            enforce_v1_required_properties,
            created_time: Utc::now().timestamp_millis(),
        },
        required_protocol,
    )
}

/// Returns the protocol in the form that a catalog keeps.
pub(crate) fn delta_protocol_info(protocol: &Protocol) -> DeltaProtocolInfo {
    DeltaProtocolInfo {
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        reader_features: delta_feature_names(protocol.reader_features()),
        writer_features: delta_feature_names(protocol.writer_features()),
    }
}

/// Returns the table metadata in the form that a catalog keeps.
pub(crate) fn delta_metadata_info(metadata: &Metadata) -> DeltaMetadataInfo {
    DeltaMetadataInfo {
        schema_string: metadata.schema_string().to_string(),
        partition_columns: metadata.partition_columns().clone(),
        configuration: metadata
            .configuration()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        description: metadata.description().map(str::to_string),
    }
}

fn delta_feature_names(features: Option<&[TableFeature]>) -> Option<Vec<String>> {
    features.map(|features| {
        features
            .iter()
            .map(|feature| feature.as_str().to_string())
            .collect()
    })
}

/// Delta in-commit timestamp properties (`CoordinatedCommitsUtils.ICT_TABLE_PROPERTY_KEYS`).
const IN_COMMIT_TIMESTAMP_PROPERTIES: [&str; 3] = [
    "delta.enableInCommitTimestamps",
    "delta.inCommitTimestampEnablementVersion",
    "delta.inCommitTimestampEnablementTimestamp",
];

/// Quality-of-life table properties conditionally retained across `REPLACE` when not explicitly
/// overridden (`OptimisticTransaction.scala:1007-1037`).
const REPLACE_QOL_PROPERTIES: [&str; 3] = [
    "delta.enableDeletionVectors",
    "delta.checkpointPolicy",
    "delta.enableRowTracking",
];

/// Catalog-managed table properties conditionally retained across `REPLACE` when present on the
/// existing table and not explicitly overridden.
const CATALOG_MANAGED_REPLACE_RETAINED_PROPERTIES: [&str; 5] = [
    "delta.checkpoint.writeStatsAsStruct",
    "delta.checkpoint.writeStatsAsJson",
    "delta.parquet.compression.codec",
    "delta.parquet.format.version",
    "clusterByAuto",
];

fn is_catalog_managed_feature_property(key: &str) -> bool {
    key.eq_ignore_ascii_case("delta.feature.catalogManaged")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned")
        || key.eq_ignore_ascii_case("delta.feature.catalogOwned-preview")
}

// Only explicit declarations are checked. Existing log metadata carries the provenance
// of the first ICT commit through subsequent writes and table replacements.
fn validate_user_ict_property(key: &str) -> Result<()> {
    let key = key.trim_prefix("option.");
    if let Some(canonical) = canonicalize_table_property_key(key)
        && IN_COMMIT_TIMESTAMP_PROPERTIES[1..].contains(&canonical)
    {
        return plan_err!(
            "[DELTA_CANNOT_MODIFY_TABLE_PROPERTY] The Delta table configuration {canonical} cannot be specified by the user"
        );
    }
    Ok(())
}

fn is_in_commit_timestamp_property(key: &str) -> bool {
    IN_COMMIT_TIMESTAMP_PROPERTIES
        .iter()
        .any(|prop| key.eq_ignore_ascii_case(prop))
}

fn is_coordinated_commits_property(key: &str) -> bool {
    const PREFIX: &str = "delta.coordinatedCommits.";
    key.get(..PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
}

fn validate_catalog_managed_replace_coordinated_properties(
    snapshot: &crate::table::DeltaSnapshot,
    configuration: &HashMap<String, String>,
) -> Result<()> {
    let existing_config = snapshot.metadata().configuration();
    for (key, value) in configuration {
        if !is_delta_coordinated_property(key) {
            continue;
        }
        if is_unity_table_id_key(key) {
            return plan_err!(
                "Cannot set managed Delta coordination property '{key}' during REPLACE"
            );
        } else if key.eq_ignore_ascii_case("delta.feature.catalogManaged") {
            if !value.eq_ignore_ascii_case("supported") {
                return plan_err!(
                    "Cannot alter managed Delta coordination property '{key}': \
                     expected 'supported', got '{value}'"
                );
            }
        } else if key.eq_ignore_ascii_case("delta.feature.catalogOwned")
            || key.eq_ignore_ascii_case("delta.feature.catalogOwned-preview")
        {
            return plan_err!(
                "Cannot alter managed Delta coordination property '{key}' during REPLACE"
            );
        } else {
            let matches_existing = existing_config
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(key))
                .is_some_and(|(_, existing)| existing == value);
            if !matches_existing {
                return plan_err!(
                    "Cannot alter managed Delta coordination property '{key}' during REPLACE"
                );
            }
        }
    }
    Ok(())
}

/// The configuration that a REPLACE gives an existing table, from the configuration of
/// the statement.
fn delta_replace_configuration(
    snapshot: &crate::table::DeltaSnapshot,
    mut configuration: HashMap<String, String>,
    enforce_v1_required_properties: bool,
) -> Result<HashMap<String, String>> {
    if let Some(key) = configuration
        .keys()
        .find(|key| is_user_forbidden_reserved_delta_property(key))
    {
        return plan_err!("Cannot set reserved table property '{key}'");
    }
    if let Some((key, _)) = configuration.iter().find(|(k, v)| {
        (k.eq_ignore_ascii_case("delta.enableIcebergCompatV1")
            || k.eq_ignore_ascii_case("delta.enableIcebergCompatV2"))
            && v.trim().eq_ignore_ascii_case("true")
    }) {
        return not_impl_err!("Enabling '{key}' is not supported");
    }
    let is_catalog_managed = snapshot.protocol().is_catalog_managed();
    let existing_config = snapshot.metadata().configuration();
    if is_catalog_managed {
        validate_catalog_managed_replace_coordinated_properties(snapshot, &configuration)?;
    } else if configuration
        .keys()
        .any(|key| is_catalog_managed_feature_property(key))
    {
        return not_impl_err!(
            "Upgrading an existing Delta table to catalogManaged is not supported"
        );
    }

    configuration.retain(|key, _| !is_spark_v2_reserved_table_property(key));
    if is_catalog_managed {
        configuration.retain(|key, _| !is_unity_table_id_key(key));
    }

    let has_cc_confs = existing_config
        .keys()
        .any(|key| is_coordinated_commits_property(key));

    // Retain existing coordinated-commits properties and catalog-managed table ID
    // (`OptimisticTransaction.scala:997-1037`).
    for (key, value) in existing_config {
        if is_coordinated_commits_property(key)
            || (is_catalog_managed && is_unity_table_id_key(key))
        {
            configuration.retain(|existing_key, _| !existing_key.eq_ignore_ascii_case(key));
            configuration.insert(key.clone(), value.clone());
        }
    }

    // Conditionally retain QoL properties (`enableDeletionVectors`, `checkpointPolicy`,
    // `enableRowTracking`) on all REPLACE statements (`OptimisticTransaction.scala:1007-1037`),
    // plus catalog-managed reserved properties (`writeStatsAsStruct`, `writeStatsAsJson`,
    // `delta.parquet.compression.codec`, `delta.parquet.format.version`) when present and not
    // explicitly overridden.
    let conditional_retained_keys = REPLACE_QOL_PROPERTIES.iter().chain(
        if is_catalog_managed {
            CATALOG_MANAGED_REPLACE_RETAINED_PROPERTIES.as_slice()
        } else {
            &[]
        }
        .iter(),
    );
    for &key in conditional_retained_keys {
        if !configuration
            .keys()
            .any(|existing_key| existing_key.eq_ignore_ascii_case(key))
            && let Some((_, value)) = existing_config
                .iter()
                .find(|(existing_key, _)| existing_key.eq_ignore_ascii_case(key))
        {
            if is_catalog_managed
                && key.eq_ignore_ascii_case("delta.enableDeletionVectors")
                && !value.trim().eq_ignore_ascii_case("true")
            {
                continue;
            }
            configuration.insert(key.to_string(), value.clone());
        }
    }

    if (is_catalog_managed || has_cc_confs)
        && let Some(key) = configuration.keys().find(|key| {
            is_in_commit_timestamp_property(key)
                && !key.eq_ignore_ascii_case("delta.enableInCommitTimestamps")
        })
    {
        return plan_err!(
            "Table property `{key}` is reserved by Delta in-commit timestamps and cannot be specified"
        );
    }

    if is_catalog_managed {
        validate_uc_managed_required_properties(
            existing_config,
            &mut configuration,
            &[],
            enforce_v1_required_properties,
            true,
        )?;
    }

    // Unconditionally retain existing ICT dependency properties strictly when the table
    // is catalog-managed or has coordinated commits configured
    // (`OptimisticTransaction.scala:1038-1047`).
    if is_catalog_managed || has_cc_confs {
        configuration.retain(|key, _| !is_in_commit_timestamp_property(key));
        for (key, value) in existing_config {
            if is_in_commit_timestamp_property(key) {
                configuration.insert(key.clone(), value.clone());
            }
        }
    }

    crate::transaction::row_tracking::retain_for_replace(
        snapshot.protocol(),
        existing_config,
        &mut configuration,
    );
    Ok(configuration)
}

fn validate_uc_managed_required_properties(
    existing_config: &HashMap<String, String>,
    target: &mut HashMap<String, String>,
    unsets: &[String],
    enforce_v1_required_properties: bool,
    retain_missing_for_replace: bool,
) -> Result<()> {
    let has_uc_id = existing_config.keys().any(|k| is_unity_table_id_key(k));
    for &(req_key, _) in &UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
        if !retain_missing_for_replace && req_key == "delta.enableInCommitTimestamps" {
            continue;
        }
        if !enforce_v1_required_properties && req_key != "delta.enableInCommitTimestamps" {
            continue;
        }
        let Some(required) = uc_managed_required_property_value(req_key) else {
            continue;
        };
        let existing_has_key = existing_config
            .keys()
            .any(|k| k.eq_ignore_ascii_case(req_key));
        if !existing_has_key && !has_uc_id {
            continue;
        }
        if unsets.iter().any(|u| u.eq_ignore_ascii_case(req_key)) {
            return plan_err!(
                "The catalog requires the table property {req_key}={required} \
                 for catalog-managed Delta tables"
            );
        }
        let matched_key = target
            .keys()
            .find(|k| k.eq_ignore_ascii_case(req_key))
            .cloned();
        if let Some(existing_target_key) = matched_key {
            if let Some(value) = target.get(&existing_target_key)
                && !value.trim().eq_ignore_ascii_case(required)
            {
                return plan_err!(
                    "The catalog requires the table property {req_key}={required} \
                     for catalog-managed Delta tables, but it is set to {value}"
                );
            }
            target.remove(&existing_target_key);
            target.insert(req_key.to_string(), required.to_string());
        } else if retain_missing_for_replace {
            target.insert(req_key.to_string(), required.to_string());
        } else if existing_config
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(req_key))
            .is_some_and(|(_, v)| !v.trim().eq_ignore_ascii_case(required))
        {
            return plan_err!(
                "The catalog requires the table property {req_key}={required} \
                 for catalog-managed Delta tables"
            );
        }
    }
    Ok(())
}

fn required_property_value_matches(value: &str, required: &str) -> bool {
    value == required
        || ((required.eq_ignore_ascii_case("true") || required.eq_ignore_ascii_case("false"))
            && value.eq_ignore_ascii_case(required))
}

fn delta_create_table_field_logical_type_metadata_match(
    existing: &Field,
    declared: &Field,
) -> bool {
    let existing_meta = existing.metadata();
    let declared_meta = declared.metadata();
    let extension_matches = match (
        existing.extension_type_name(),
        declared.extension_type_name(),
    ) {
        (Some(GeoArrowWkbType::NAME), Some(GeoArrowWkbType::NAME)) => {
            match (
                existing.try_extension_type::<GeoArrowWkbType>(),
                declared.try_extension_type::<GeoArrowWkbType>(),
            ) {
                (Ok(existing_geo), Ok(declared_geo)) => existing_geo == declared_geo,
                _ => {
                    existing_meta
                        .get(EXTENSION_TYPE_METADATA_KEY)
                        .filter(|v| !v.is_empty())
                        == declared_meta
                            .get(EXTENSION_TYPE_METADATA_KEY)
                            .filter(|v| !v.is_empty())
                }
            }
        }
        (existing_name, declared_name) => {
            existing_name == declared_name
                && existing_meta
                    .get(EXTENSION_TYPE_METADATA_KEY)
                    .filter(|v| !v.is_empty())
                    == declared_meta
                        .get(EXTENSION_TYPE_METADATA_KEY)
                        .filter(|v| !v.is_empty())
        }
    };
    extension_matches
        && existing_meta.get(SAIL_SPARK_UDT_METADATA_KEY)
            == declared_meta.get(SAIL_SPARK_UDT_METADATA_KEY)
        && existing_meta.get(SAIL_SPARK_INTERVAL_METADATA_KEY)
            == declared_meta.get(SAIL_SPARK_INTERVAL_METADATA_KEY)
}

fn delta_create_table_fields_match(existing: &Field, declared: &Field, check_name: bool) -> bool {
    if (check_name && existing.name() != declared.name())
        || existing.is_nullable() != declared.is_nullable()
    {
        return false;
    }
    let existing_is_variant = is_variant_storage_field(existing);
    let declared_is_variant = is_variant_storage_field(declared);
    if existing_is_variant || declared_is_variant {
        return existing_is_variant && declared_is_variant;
    }
    delta_create_table_field_logical_type_metadata_match(existing, declared)
        && delta_create_table_data_types_match(existing.data_type(), declared.data_type())
}

fn delta_create_table_data_types_match(existing: &ArrowDataType, declared: &ArrowDataType) -> bool {
    match (existing, declared) {
        (ArrowDataType::Struct(existing_fields), ArrowDataType::Struct(declared_fields)) => {
            is_marked_variant_storage_type(existing) == is_marked_variant_storage_type(declared)
                && existing_fields.len() == declared_fields.len()
                && existing_fields.iter().zip(declared_fields.iter()).all(
                    |(existing_field, declared_field)| {
                        delta_create_table_fields_match(existing_field, declared_field, true)
                    },
                )
        }
        (ArrowDataType::List(existing_item), ArrowDataType::List(declared_item))
        | (ArrowDataType::LargeList(existing_item), ArrowDataType::LargeList(declared_item))
        | (ArrowDataType::ListView(existing_item), ArrowDataType::ListView(declared_item))
        | (
            ArrowDataType::LargeListView(existing_item),
            ArrowDataType::LargeListView(declared_item),
        ) => delta_create_table_fields_match(existing_item, declared_item, false),
        (
            ArrowDataType::FixedSizeList(existing_item, existing_size),
            ArrowDataType::FixedSizeList(declared_item, declared_size),
        ) => {
            existing_size == declared_size
                && delta_create_table_fields_match(existing_item, declared_item, false)
        }
        (
            ArrowDataType::Map(existing_entries, existing_sorted),
            ArrowDataType::Map(declared_entries, declared_sorted),
        ) => {
            existing_sorted == declared_sorted
                && existing_entries.is_nullable() == declared_entries.is_nullable()
                && match (existing_entries.data_type(), declared_entries.data_type()) {
                    (ArrowDataType::Struct(existing_kv), ArrowDataType::Struct(declared_kv))
                        if existing_kv.len() == 2 && declared_kv.len() == 2 =>
                    {
                        delta_create_table_fields_match(&existing_kv[0], &declared_kv[0], false)
                            && delta_create_table_fields_match(
                                &existing_kv[1],
                                &declared_kv[1],
                                false,
                            )
                    }
                    _ => delta_create_table_data_types_match(
                        existing_entries.data_type(),
                        declared_entries.data_type(),
                    ),
                }
        }
        (
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) => true,
        _ => existing == declared,
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta/blob/259dcff22f8579e1b582bc667eb64954e7dc1e90/spark/src/main/scala/org/apache/spark/sql/delta/commands/CreateDeltaTableCommand.scala#L709-L744
fn validate_existing_delta_create_table_properties(
    snapshot: &DeltaSnapshot,
    mut declared: HashMap<String, String>,
    cluster_by: Option<&[Vec<String>]>,
    has_schema: bool,
    path: &str,
) -> Result<()> {
    // Spark's catalog includes CLUSTER BY in the properties, while the Delta log
    // stores the logical paths in a separate domain, mapped to physical names.
    let existing_is_clustered = crate::clustering::is_liquid_clustered(snapshot);
    let clustering_matches = match cluster_by {
        Some(requested) => {
            existing_is_clustered
                && crate::clustering::validate_existing_table_clustering(snapshot, requested, false)
                    .is_ok()
        }
        None => !existing_is_clustered,
    };
    if has_schema && !clustering_matches {
        return plan_err!(
            "[DELTA_CREATE_TABLE_WITH_DIFFERENT_CLUSTERING] The specified clustering columns do not match the existing Delta table at {path}"
        );
    }
    declared.retain(|key, _| !is_spark_v2_reserved_table_property(key));
    if declared.is_empty() && cluster_by.is_none() {
        // With no user properties, registration adopts the existing configuration.
        return Ok(());
    }

    // Protocol directives are stored separately from the metadata configuration.
    // Test for explicit declarations above: even protocol-only declarations request
    // a comparison of the remaining (possibly empty) configuration.
    declared.retain(|key, _| {
        !crate::schema::manager::is_delta_protocol_property(key)
            && !key.eq_ignore_ascii_case("delta.ignoreProtocolDefaults")
    });
    let mut existing = snapshot.metadata().configuration().clone();
    if existing_is_clustered {
        existing.retain(|key, _| {
            !key.eq_ignore_ascii_case("delta.feature.clustering")
                && !key.eq_ignore_ascii_case("delta.feature.domainMetadata")
        });
    }
    const MAX_ID: &str = "delta.columnMapping.maxColumnId";
    let conflicting_max_id = declared
        .remove(MAX_ID)
        .zip(existing.remove(MAX_ID))
        .is_some_and(|(a, b)| a != b);

    // Coordinated commits can introduce ICT as an implicit dependency.
    if existing
        .keys()
        .any(|key| is_coordinated_commits_property(key))
        && !declared
            .keys()
            .any(|key| is_coordinated_commits_property(key))
    {
        let keep_ict = declared
            .keys()
            .any(|key| is_in_commit_timestamp_property(key));
        existing.retain(|key, _| {
            !is_coordinated_commits_property(key)
                && (keep_ict || !is_in_commit_timestamp_property(key))
        });
    }
    if conflicting_max_id || !clustering_matches || declared != existing {
        return plan_err!(
            "[DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY] The specified properties do not match the existing Delta table at {path}"
        );
    }
    Ok(())
}
// SPDX-SnippetEnd

fn validate_existing_delta_create_table_schema(
    existing: &Schema,
    declared: &Schema,
    path: &str,
) -> Result<()> {
    let existing_fields = existing.fields();
    let declared_fields = declared.fields();
    if existing_fields.len() != declared_fields.len() {
        return plan_err!(
            "[DELTA_CREATE_TABLE_SCHEME_MISMATCH] Delta table already exists at {path} with a different schema: \
             existing has {} fields, declared has {} fields",
            existing_fields.len(),
            declared_fields.len()
        );
    }
    for (existing_field, declared_field) in existing_fields.iter().zip(declared_fields.iter()) {
        if !delta_create_table_fields_match(existing_field, declared_field, true) {
            return plan_err!(
                "[DELTA_CREATE_TABLE_SCHEME_MISMATCH] Delta table already exists at {path} with a different schema for field '{}': \
                 existing '{}' {:?} nullable={}, declared '{}' {:?} nullable={}",
                declared_field.name(),
                existing_field.name(),
                existing_field.data_type(),
                existing_field.is_nullable(),
                declared_field.name(),
                declared_field.data_type(),
                declared_field.is_nullable()
            );
        }
    }
    Ok(())
}

fn extract_generation_expressions(logical_schema: Option<&DFSchema>) -> HashMap<String, String> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .generation_expression()
                .map(|expr| (field.name().clone(), expr))
        })
        .collect()
}

fn extract_default_expressions(logical_schema: Option<&DFSchema>) -> HashMap<String, String> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .current_default()
                .map(|expr| (field.name().clone(), expr))
        })
        .collect()
}

fn extract_target_nullability(logical_schema: Option<&DFSchema>) -> HashMap<String, bool> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            field
                .metadata()
                .get(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
                .and_then(|value| value.parse::<bool>().ok())
                .map(|nullable| (field.name().clone(), nullable))
        })
        .collect()
}

fn extract_metadata_schema(logical_schema: Option<&DFSchema>) -> Option<SchemaRef> {
    let schema = logical_schema?;
    let mut changed = false;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let features = ColumnFeatures::from_field(field);
            let mut metadata = field.metadata().clone();
            if features.is_not_null_constraint() {
                changed = true;
                metadata.remove(ColumnFeatureKey::NotNullConstraint.as_str());
                let mut output = Field::new(field.name().clone(), field.data_type().clone(), false);
                if !metadata.is_empty() {
                    output = output.with_metadata(metadata);
                }
                output
            } else {
                field.as_ref().clone()
            }
        })
        .collect::<Vec<_>>();
    changed.then(|| Arc::new(Schema::new(fields)))
}

fn extract_identity_columns(
    logical_schema: Option<&DFSchema>,
) -> HashMap<String, sail_common_datafusion::catalog::CatalogTableColumnIdentity> {
    let Some(schema) = logical_schema else {
        return HashMap::new();
    };
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            ColumnFeatures::from_field(field)
                .identity()
                .map(|identity| (field.name().clone(), identity))
        })
        .collect()
}

fn build_effective_write_schema(
    base_schema: &SchemaRef,
    target_nullability: &HashMap<String, bool>,
    make_query_nullable: bool,
) -> SchemaRef {
    let fields = base_schema
        .fields()
        .iter()
        .map(|field| {
            let base_field = if make_query_nullable {
                nullable_query_field(field)
            } else {
                field.as_ref().clone()
            };
            let nullable = target_nullability
                .get(base_field.name())
                .copied()
                .or_else(|| {
                    base_field
                        .metadata()
                        .get(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
                        .and_then(|value| value.parse::<bool>().ok())
                })
                .unwrap_or_else(|| base_field.is_nullable());
            let mut metadata = base_field.metadata().clone();
            metadata.remove(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY);
            let mut updated = Field::new(
                base_field.name().clone(),
                base_field.data_type().clone(),
                nullable,
            );
            if !metadata.is_empty() {
                updated = updated.with_metadata(metadata);
            }
            Arc::new(updated)
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(
        fields,
        base_schema.metadata().clone(),
    ))
}

fn normalize_uc_managed_required_property_pairs(properties: &mut [(String, String)]) {
    for (key, value) in properties.iter_mut() {
        let (is_option, bare_key) = match key.strip_prefix("option.") {
            Some(opt_key) => (true, route_table_property_key(opt_key)),
            None => (false, Some(key.clone())),
        };
        let Some(bare_key) = bare_key else {
            continue;
        };
        for &(req_key, required) in &UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
            if bare_key.eq_ignore_ascii_case(req_key) && value.trim().eq_ignore_ascii_case(required)
            {
                *key = if is_option {
                    format!("option.{req_key}")
                } else {
                    req_key.to_string()
                };
                *value = required.to_string();
                break;
            }
        }
    }
}

fn delta_struct_types_match(
    existing: &StructType,
    new: &StructType,
    check_nullability: bool,
) -> bool {
    existing.fields().len() == new.fields().len()
        && existing.fields().zip(new.fields()).all(|(e, n)| {
            e.name().eq_ignore_ascii_case(n.name())
                && (!check_nullability || e.is_nullable() == n.is_nullable())
                && delta_data_types_match(e.data_type(), n.data_type(), check_nullability)
        })
}

fn delta_data_types_match(
    existing: &crate::spec::DataType,
    new: &crate::spec::DataType,
    check_nullability: bool,
) -> bool {
    use crate::spec::DataType;
    match (existing, new) {
        (DataType::Primitive(e), DataType::Primitive(n)) => e == n,
        (DataType::Array(e), DataType::Array(n)) => {
            (!check_nullability || e.contains_null() == n.contains_null())
                && delta_data_types_match(e.element_type(), n.element_type(), check_nullability)
        }
        (DataType::Map(e), DataType::Map(n)) => {
            (!check_nullability || e.value_contains_null() == n.value_contains_null())
                && delta_data_types_match(e.key_type(), n.key_type(), check_nullability)
                && delta_data_types_match(e.value_type(), n.value_type(), check_nullability)
        }
        (DataType::Struct(e), DataType::Struct(n)) => {
            delta_struct_types_match(e, n, check_nullability)
        }
        (DataType::Variant(_), DataType::Variant(_)) => true,
        _ => false,
    }
}

fn delta_struct_is_merge_subset(existing: &StructType, new: &StructType) -> bool {
    new.fields().all(|n| {
        existing
            .fields()
            .find(|e| e.name().eq_ignore_ascii_case(n.name()))
            .is_some_and(|e| delta_data_type_is_merge_subset(e.data_type(), n.data_type()))
    })
}

fn delta_data_type_is_merge_subset(
    existing: &crate::spec::DataType,
    new: &crate::spec::DataType,
) -> bool {
    use crate::spec::DataType;
    match (existing, new) {
        (DataType::Primitive(e), DataType::Primitive(n)) => e == n,
        (DataType::Array(e), DataType::Array(n)) => {
            delta_data_type_is_merge_subset(e.element_type(), n.element_type())
        }
        (DataType::Map(e), DataType::Map(n)) => {
            delta_data_type_is_merge_subset(e.key_type(), n.key_type())
                && delta_data_type_is_merge_subset(e.value_type(), n.value_type())
        }
        (DataType::Struct(e), DataType::Struct(n)) => delta_struct_is_merge_subset(e, n),
        (DataType::Variant(_), DataType::Variant(_)) => true,
        _ => false,
    }
}

enum NonCatalogManagedBaseline<'a> {
    Snapshot(&'a DeltaSnapshot),
    CatalogFallback(&'a ExistingCatalogSchema),
}

fn struct_fields_partition_last<'a>(
    schema: &'a StructType,
    partition_columns: &[String],
) -> Vec<&'a StructField> {
    if partition_columns.is_empty() {
        return schema.fields().collect();
    }
    let mut non_partition = Vec::with_capacity(schema.fields().len());
    let mut partition = Vec::with_capacity(partition_columns.len());
    for field in schema.fields() {
        if !partition_columns
            .iter()
            .any(|col| col.eq_ignore_ascii_case(field.name()))
        {
            non_partition.push(field);
        }
    }
    for col in partition_columns {
        if let Some(field) = schema
            .fields()
            .find(|field| field.name().eq_ignore_ascii_case(col))
        {
            partition.push(field);
        }
    }
    non_partition.extend(partition);
    non_partition
}

fn delta_top_level_fields_match(
    existing: &StructType,
    existing_partitions: &[String],
    new: &StructType,
    new_partitions: &[String],
    check_nullability: bool,
) -> bool {
    if existing.fields().len() != new.fields().len() {
        return false;
    }
    let existing_fields = struct_fields_partition_last(existing, existing_partitions);
    let new_fields = struct_fields_partition_last(new, new_partitions);
    existing_fields.len() == existing.fields().len()
        && new_fields.len() == new.fields().len()
        && existing_fields.into_iter().zip(new_fields).all(|(e, n)| {
            e.name().eq_ignore_ascii_case(n.name())
                && (!check_nullability || e.is_nullable() == n.is_nullable())
                && delta_data_types_match(e.data_type(), n.data_type(), check_nullability)
        })
}

fn existing_catalog_schema_to_delta(
    catalog_schema: &ExistingCatalogSchema,
) -> Result<Option<StructType>> {
    if catalog_schema.columns.is_empty() {
        return Ok(None);
    }
    let fields = catalog_schema
        .columns
        .iter()
        .map(|(name, data_type, nullable, metadata)| {
            let mut field = Field::new(name.clone(), data_type.clone(), *nullable);
            if !metadata.is_empty() {
                field = field.with_metadata(
                    metadata
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<HashMap<_, _>>(),
                );
            }
            with_variant_extension_if_marked_storage(field)
        })
        .collect::<Vec<_>>();
    let arrow = Arc::new(Schema::new(fields));
    let normalized = normalize_delta_schema(&arrow);
    let delta_schema = StructType::try_from(normalized.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(Some(delta_schema))
}

/// Rejects replacing or schema-overwriting a catalog Delta table whose commits bypass the
/// catalog (`!snapshot.protocol().is_catalog_managed()`) when the replacement changes columns
/// or partitioning.
fn ensure_non_catalog_managed_replace_keeps_schema(
    lakehouse: &LakehouseExecutionContext,
    baseline: NonCatalogManagedBaseline<'_>,
    new_schema: &SchemaRef,
    new_partition_columns: &[String],
    check_nullability: bool,
    merge_subset_only: bool,
) -> Result<()> {
    let (existing_schema, existing_partitions): (Option<StructType>, &[String]) = match baseline {
        NonCatalogManagedBaseline::Snapshot(snapshot) => (
            Some(
                snapshot
                    .metadata()
                    .parse_schema()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            ),
            snapshot.metadata().partition_columns().as_slice(),
        ),
        NonCatalogManagedBaseline::CatalogFallback(catalog) => (
            existing_catalog_schema_to_delta(catalog)?,
            catalog.partition_by.as_slice(),
        ),
    };
    let same_partitioning = partition_columns_match(existing_partitions, new_partition_columns);
    let same_columns = match existing_schema.as_ref() {
        None => true,
        Some(existing) => {
            let normalized_new = normalize_delta_schema(new_schema);
            let new_delta_schema = StructType::try_from(normalized_new.as_ref())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if merge_subset_only {
                delta_struct_is_merge_subset(existing, &new_delta_schema)
            } else {
                delta_top_level_fields_match(
                    existing,
                    existing_partitions,
                    &new_delta_schema,
                    new_partition_columns,
                    check_nullability,
                )
            }
        }
    };
    if same_columns && same_partitioning {
        return Ok(());
    }
    not_impl_err!(
        "The catalog cannot change the columns or the partitioning of table {} with \
         REPLACE, since it does not manage the commits of the table. Drop the table and \
         create it with the new columns instead.",
        sail_catalog::utils::quote_names_if_needed(lakehouse.catalog_table())
    )
}

/// Extracts and removes any case-insensitive `comment` table property from `configuration`.
/// An exact lowercase `"comment"` entry (used by SQL `COMMENT '...'` clauses) takes
/// precedence over other casing variants such as `"COMMENT"` or `"Comment"`.
fn extract_table_comment(configuration: &mut HashMap<String, String>) -> Option<String> {
    let mut description = configuration.remove("comment");
    let mut other_keys: Vec<String> = configuration
        .keys()
        .filter(|key| key.eq_ignore_ascii_case("comment"))
        .cloned()
        .collect();
    other_keys.sort();
    for key in other_keys {
        if let Some(value) = configuration.remove(&key)
            && description.is_none()
        {
            description = Some(value);
        }
    }
    description
}

fn partition_columns_match(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(a, b)| spark_case_insensitive_name_eq(a, b))
}

fn canonicalize_write_table_properties(
    option_properties: &[(String, String)],
    explicit_properties: &[(String, String)],
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    let mut configuration = canonicalize_and_validate_table_properties(
        option_properties
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    )?;
    merge_explicit_table_properties(
        &mut configuration,
        canonicalize_and_validate_table_properties(
            explicit_properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )?,
    );
    Ok(configuration)
}

fn merge_write_table_property_layers(
    option_properties: &[(String, String)],
    explicit_properties: &[(String, String)],
) -> HashMap<String, String> {
    let mut table_properties =
        HashMap::with_capacity(option_properties.len() + explicit_properties.len());
    table_properties.extend(option_properties.iter().cloned());
    merge_explicit_table_properties(&mut table_properties, explicit_properties.iter().cloned());
    table_properties
}

fn resolve_delta_metadata_configuration(
    table_properties: &HashMap<String, String>,
) -> crate::spec::DeltaResult<HashMap<String, String>> {
    // Explicit option aliases are canonicalized by the splitter; metadata's custom keys are literal.
    let is_delta_property = |key: &str| key.to_ascii_lowercase().starts_with("delta.");
    let mut configuration = canonicalize_and_validate_table_properties(
        table_properties
            .iter()
            .filter(|(key, _)| is_delta_property(key))
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )?;
    configuration.extend(
        table_properties
            .iter()
            .filter(|(key, _)| !is_delta_property(key))
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    Ok(configuration)
}

type SplitDeltaWriteOptionLayers = (
    Vec<OptionLayer>,
    Vec<(String, String)>,
    Vec<(String, String)>,
);

fn split_delta_write_option_layers(
    options: Vec<OptionLayer>,
    required_properties: Option<&BTreeMap<String, String>>,
) -> Result<SplitDeltaWriteOptionLayers> {
    let route_required_option = |opt_key: &str| {
        required_properties.and_then(|required| {
            required
                .keys()
                .find(|key| key.eq_ignore_ascii_case(opt_key))
                .cloned()
        })
    };
    let mut option_table_properties = Vec::new();
    let mut explicit_table_properties = Vec::new();
    let clean_options = options
        .into_iter()
        .map(|layer| match layer {
            OptionLayer::OptionList { items } => {
                let mut clean_items = Vec::with_capacity(items.len());
                for (key, value) in items {
                    validate_user_ict_property(&key)?;
                    if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                        return plan_err!(
                            "Delta write option `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                        );
                    } else if let Some(property_key) =
                        route_table_property_key(&key).or_else(|| route_required_option(&key))
                    {
                        let property_key =
                            crate::spec::properties::canonicalize_alter_table_property_key(
                                &property_key,
                            );
                        option_table_properties.push((property_key, value));
                    } else {
                        clean_items.push((key, value));
                    }
                }
                Ok((!clean_items.is_empty()).then_some(OptionLayer::OptionList { items: clean_items }))
            }
            OptionLayer::TablePropertyList { items } => {
                let mut clean_items = Vec::with_capacity(items.len());
                for (key, value) in items {
                    if key.eq_ignore_ascii_case(CATALOG_TABLE_OPTION) {
                        return plan_err!(
                            "Delta table property `{CATALOG_TABLE_OPTION}` is reserved for internal use"
                        );
                    } else if key.to_ascii_lowercase().starts_with("delta.") {
                        let property_key =
                            crate::spec::properties::canonicalize_alter_table_property_key(&key);
                        explicit_table_properties.push((property_key, value));
                    } else if let Some(opt_key) = key.strip_prefix("option.") {
                        if let Some(property_key) = route_required_option(opt_key) {
                            option_table_properties.push((property_key, value));
                        } else {
                            // Write option from the OPTIONS clause; keep in clean items
                            // so the caller can resolve it as a data-source write option.
                            clean_items.push((key, value));
                        }
                    } else {
                        // Custom user table property (e.g. from TBLPROPERTIES); include
                        // it in the Delta metadata configuration as-is.
                        explicit_table_properties.push((key, value));
                    }
                }
                Ok((!clean_items.is_empty())
                    .then_some(OptionLayer::TablePropertyList { items: clean_items }))
            }
            other => Ok(Some(other)),
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect();
    Ok((
        clean_options,
        option_table_properties,
        explicit_table_properties,
    ))
}

pub fn split_delta_write_options_and_table_properties(
    options: Vec<OptionLayer>,
) -> Result<(Vec<OptionLayer>, HashMap<String, String>)> {
    let (clean_options, option_table_properties, explicit_table_properties) =
        split_delta_write_option_layers(options, None)?;
    let table_properties =
        merge_write_table_property_layers(&option_table_properties, &explicit_table_properties);
    Ok((clean_options, table_properties))
}

#[cfg(test)]
mod tests {
    use datafusion_common::ScalarValue;
    use datafusion_expr::{col, lit};

    use super::*;

    #[test]
    fn replace_where_selects_only_column_bearing_conjuncts() {
        let column = col("p").eq(lit(1));
        let null = lit(ScalarValue::Boolean(None));
        for (expr, expected) in [
            (lit(true), vec![]),
            (lit(false), vec![]),
            (null.clone(), vec![]),
            (column.clone().and(lit(false)), vec![column.clone()]),
            (lit(false).and(column.clone()), vec![column.clone()]),
            (column.clone().and(null.clone()), vec![column.clone()]),
            (
                column.clone().or(null.clone()),
                vec![column.clone().or(null)],
            ),
            (
                column.clone().and(col("v").gt(lit(0))),
                vec![column, col("v").gt(lit(0))],
            ),
        ] {
            let condition = ExprWithSource::new(expr, Some("original predicate".to_string()));
            let constraints = replace_where_constraints(&condition);
            assert_eq!(
                constraints
                    .iter()
                    .map(|c| c.expr.clone())
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(
                constraints
                    .iter()
                    .all(|c| c.expression == "original predicate"
                        && c.violation == DeltaConstraintViolation::ReplaceWhere)
            );
        }
    }

    #[test]
    fn test_split_delta_write_options_and_table_properties() -> Result<()> {
        let options = vec![
            OptionLayer::OptionList {
                items: vec![
                    ("mergeSchema".to_string(), "true".to_string()),
                    ("column_mapping_mode".to_string(), "name".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![
                    ("delta.appendOnly".to_string(), "true".to_string()),
                    ("targetFileSize".to_string(), "10".to_string()),
                ],
            },
        ];

        let (clean_options, table_properties) =
            split_delta_write_options_and_table_properties(options)?;

        assert_eq!(clean_options.len(), 2);
        match &clean_options[0] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("mergeSchema".to_string(), "true".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        match &clean_options[1] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("targetFileSize".to_string(), "10".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        assert_eq!(
            table_properties.get("delta.columnMapping.mode"),
            Some(&"name".to_string())
        );
        assert_eq!(
            table_properties.get("delta.appendOnly"),
            Some(&"true".to_string())
        );
        Ok(())
    }

    #[test]
    fn test_split_delta_write_options_and_table_properties_from_table_property_list() -> Result<()>
    {
        // Simulate a TablePropertyList as produced for an existing catalog table.
        // It may contain:
        //   - known delta properties (e.g. delta.appendOnly) -> routed to table_properties
        //   - option.* write options stored from the OPTIONS clause -> kept in clean items
        //   - custom user TBLPROPERTIES (e.g. my.tag) -> forwarded to table_properties as-is
        let options = vec![
            OptionLayer::TablePropertyList {
                items: vec![
                    ("delta.appendOnly".to_string(), "true".to_string()),
                    ("option.target_file_size".to_string(), "50000".to_string()),
                    ("my.tag".to_string(), "custom-value".to_string()),
                    ("keep.me".to_string(), "yes".to_string()),
                ],
            },
            OptionLayer::OptionList {
                items: vec![("path".to_string(), "/tmp/table".to_string())],
            },
        ];

        let (clean_options, table_properties) =
            split_delta_write_options_and_table_properties(options)?;

        // delta.appendOnly routes to table_properties; option.* stays in clean items;
        // custom properties (my.tag, keep.me) also go to table_properties.
        assert_eq!(
            table_properties.get("delta.appendOnly"),
            Some(&"true".to_string())
        );
        assert_eq!(
            table_properties.get("my.tag"),
            Some(&"custom-value".to_string())
        );
        assert_eq!(table_properties.get("keep.me"), Some(&"yes".to_string()));
        // option.target_file_size should NOT be in table_properties
        assert_eq!(table_properties.get("option.target_file_size"), None);

        // option.target_file_size and path remain as clean items
        assert_eq!(clean_options.len(), 2);
        match &clean_options[0] {
            OptionLayer::TablePropertyList { items } => {
                assert_eq!(
                    items,
                    &[("option.target_file_size".to_string(), "50000".to_string())]
                );
            }
            _ => unreachable!("expected TablePropertyList"),
        }
        match &clean_options[1] {
            OptionLayer::OptionList { items } => {
                assert_eq!(items, &[("path".to_string(), "/tmp/table".to_string())]);
            }
            _ => unreachable!("expected OptionList"),
        }
        Ok(())
    }

    #[test]
    fn test_catalog_table_option_is_reserved_for_delta_options() {
        let options = vec![OptionLayer::OptionList {
            items: vec![
                (
                    CATALOG_TABLE_OPTION.to_string(),
                    r#"["catalog","schema","table"]"#.to_string(),
                ),
                ("path".to_string(), "/tmp/table".to_string()),
            ],
        }];

        let result = split_delta_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn test_catalog_table_option_is_reserved_for_table_properties() {
        let options = vec![OptionLayer::TablePropertyList {
            items: vec![(
                CATALOG_TABLE_OPTION.to_string(),
                r#"["catalog","schema","table"]"#.to_string(),
            )],
        }];

        let result = split_delta_write_options_and_table_properties(options);
        assert!(matches!(
            &result,
            Err(err) if format!("{err}").contains("reserved for internal use")
        ));
    }

    #[test]
    fn delta_selects_table_version_matches_read_options() {
        let source = DeltaLakeSource;
        let opts = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert!(source.selects_table_version(&opts(&[("versionAsOf", "0")])));
        assert!(source.selects_table_version(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(source.selects_table_version(&opts(&[
            ("readChangeFeed", "TRUE"),
            ("startingVersion", "0"),
            ("endingVersion", "2"),
        ])));
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "1"),
            ("startingVersion", "0"),
            ("endingVersion", "2"),
        ])));
        assert!(!source.selects_table_version(&opts(&[("versionAsOf", "")])));
        assert!(!source.selects_table_version(&opts(&[("timestampAsOf", "")])));
        assert!(
            !source.selects_table_version(&opts(&[("versionAsOf", "0"), ("version_as_of", ""),]))
        );
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
            ("endingVersion", ""),
        ])));
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
            ("endingVersion", "2"),
            ("ending_version", ""),
        ])));
        assert!(!source.selects_table_version(&opts(&[
            ("readChangeFeed", "true"),
            ("endingVersion", "2"),
            ("readChangeFeed", "false"),
        ])));
    }

    #[test]
    fn delta_pins_snapshot_matches_read_options() {
        let source = DeltaLakeSource;
        let opts = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert!(source.pins_snapshot(&opts(&[])));
        assert!(source.pins_snapshot(&opts(&[("metadataAsDataRead", "true")])));
        assert!(source.pins_snapshot(&opts(&[("versionAsOf", "")])));
        assert!(source.pins_snapshot(&opts(&[("timestampAsOf", "")])));
        assert!(source.pins_snapshot(&opts(&[("readChangeFeed", "false")])));
        assert!(source.pins_snapshot(&opts(&[
            ("readChangeFeed", "true"),
            ("read_change_feed", "false"),
        ])));
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "0")])));
        assert!(!source.pins_snapshot(&opts(&[("timestampAsOf", "2025-01-01 00:00:00")])));
        assert!(!source.pins_snapshot(&opts(&[
            ("readChangeFeed", "true"),
            ("startingVersion", "0"),
        ])));
        assert!(!source.pins_snapshot(&opts(&[
            ("readChangeFeed", "TRUE"),
            ("startingVersion", "0"),
        ])));
        assert!(
            !source.pins_snapshot(&opts(&[("readChangeFeed", "1"), ("startingVersion", "0"),]))
        );
        assert!(!source.pins_snapshot(&opts(&[("versionAsOf", "not-an-int")])));
    }

    fn make_map_type(
        entries_name: &str,
        key_type: ArrowDataType,
        value_type: ArrowDataType,
        value_nullable: bool,
    ) -> ArrowDataType {
        ArrowDataType::Map(
            Arc::new(Field::new(
                entries_name,
                ArrowDataType::Struct(
                    vec![
                        Field::new("key", key_type, false),
                        Field::new("value", value_type, value_nullable),
                    ]
                    .into(),
                ),
                false,
            )),
            false,
        )
    }

    #[test]
    fn validate_existing_delta_create_table_schema_ignores_map_and_list_internal_names() {
        let existing = Schema::new(vec![
            Field::new(
                "m",
                make_map_type("key_value", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                true,
            ),
            Field::new(
                "nested_m",
                make_map_type(
                    "key_value",
                    ArrowDataType::Utf8,
                    make_map_type("key_value", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                    true,
                ),
                true,
            ),
            Field::new(
                "arr_m",
                ArrowDataType::List(Arc::new(Field::new(
                    "element",
                    make_map_type("key_value", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                    true,
                ))),
                true,
            ),
            Field::new(
                "s",
                ArrowDataType::Struct(
                    vec![Field::new(
                        "inner",
                        make_map_type("key_value", ArrowDataType::Utf8, ArrowDataType::Int32, true),
                        true,
                    )]
                    .into(),
                ),
                true,
            ),
        ]);
        let declared = Schema::new(vec![
            Field::new(
                "m",
                make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                true,
            ),
            Field::new(
                "nested_m",
                make_map_type(
                    "entries",
                    ArrowDataType::Utf8,
                    make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                    true,
                ),
                true,
            ),
            Field::new(
                "arr_m",
                ArrowDataType::List(Arc::new(Field::new(
                    "item",
                    make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
                    true,
                ))),
                true,
            ),
            Field::new(
                "s",
                ArrowDataType::Struct(
                    vec![Field::new(
                        "inner",
                        make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Int32, true),
                        true,
                    )]
                    .into(),
                ),
                true,
            ),
        ]);

        assert!(
            validate_existing_delta_create_table_schema(&existing, &declared, "/tmp/t").is_ok()
        );
    }

    #[test]
    fn validate_existing_delta_create_table_schema_rejects_real_mismatches() {
        let existing_map = Schema::new(vec![Field::new(
            "m",
            make_map_type("key_value", ArrowDataType::Utf8, ArrowDataType::Utf8, true),
            true,
        )]);
        let mismatched_value_type = Schema::new(vec![Field::new(
            "m",
            make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Int32, true),
            true,
        )]);
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_map,
                &mismatched_value_type,
                "/tmp/t"
            )
            .is_err()
        );

        let mismatched_value_nullability = Schema::new(vec![Field::new(
            "m",
            make_map_type("entries", ArrowDataType::Utf8, ArrowDataType::Utf8, false),
            true,
        )]);
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_map,
                &mismatched_value_nullability,
                "/tmp/t"
            )
            .is_err()
        );

        let existing_struct = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![Field::new("a", ArrowDataType::Utf8, true)].into()),
            true,
        )]);
        let renamed_struct_field = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![Field::new("b", ArrowDataType::Utf8, true)].into()),
            true,
        )]);
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_struct,
                &renamed_struct_field,
                "/tmp/t"
            )
            .is_err()
        );
    }

    #[test]
    fn validate_existing_delta_create_table_schema_distinguishes_variant_from_struct() {
        let variant_type = ArrowDataType::Struct(
            vec![
                sail_common_datafusion::variant::variant_metadata_field(
                    ArrowDataType::Binary,
                    false,
                ),
                Field::new("value", ArrowDataType::Binary, false),
            ]
            .into(),
        );
        let plain_struct_type = ArrowDataType::Struct(
            vec![
                Field::new("metadata", ArrowDataType::Binary, false),
                Field::new("value", ArrowDataType::Binary, false),
            ]
            .into(),
        );

        let existing_variant = Schema::new(vec![with_variant_extension_if_marked_storage(
            Field::new("v", variant_type.clone(), true),
        )]);
        let declared_variant = Schema::new(vec![with_variant_extension_if_marked_storage(
            Field::new("v", variant_type.clone(), true),
        )]);
        let declared_plain_struct =
            Schema::new(vec![Field::new("v", plain_struct_type.clone(), true)]);

        assert!(
            validate_existing_delta_create_table_schema(
                &existing_variant,
                &declared_variant,
                "/tmp/t"
            )
            .is_ok()
        );
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_variant,
                &declared_plain_struct,
                "/tmp/t"
            )
            .is_err()
        );

        // Nested VARIANT inside a MAP must also not match a plain struct with the same fields.
        let existing_map_variant = Schema::new(vec![Field::new(
            "m",
            make_map_type("key_value", ArrowDataType::Utf8, variant_type.clone(), true),
            true,
        )]);
        let declared_map_variant = Schema::new(vec![Field::new(
            "m",
            make_map_type("entries", ArrowDataType::Utf8, variant_type, true),
            true,
        )]);
        let declared_map_struct = Schema::new(vec![Field::new(
            "m",
            make_map_type("entries", ArrowDataType::Utf8, plain_struct_type, true),
            true,
        )]);

        assert!(
            validate_existing_delta_create_table_schema(
                &existing_map_variant,
                &declared_map_variant,
                "/tmp/t"
            )
            .is_ok()
        );
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_map_variant,
                &declared_map_struct,
                "/tmp/t"
            )
            .is_err()
        );
    }

    #[test]
    fn validate_existing_delta_create_table_schema_checks_nested_logical_type_metadata() {
        let geometry_field =
            Field::new("g", ArrowDataType::Binary, true).with_metadata(HashMap::from([
                (
                    "ARROW:extension:name".to_string(),
                    "geoarrow.wkb".to_string(),
                ),
                ("ARROW:extension:metadata".to_string(), "{}".to_string()),
            ]));
        let geography_field =
            Field::new("g", ArrowDataType::Binary, true).with_metadata(HashMap::from([
                (
                    "ARROW:extension:name".to_string(),
                    "geoarrow.wkb".to_string(),
                ),
                (
                    "ARROW:extension:metadata".to_string(),
                    r#"{"edges":"spherical"}"#.to_string(),
                ),
            ]));
        let binary_field = Field::new("g", ArrowDataType::Binary, true);

        let existing_struct_geom = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![geometry_field.clone()].into()),
            true,
        )]);
        let declared_struct_geom_with_comment = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(
                vec![geometry_field.clone().with_metadata(HashMap::from([
                    (
                        "ARROW:extension:name".to_string(),
                        "geoarrow.wkb".to_string(),
                    ),
                    ("ARROW:extension:metadata".to_string(), "{}".to_string()),
                    ("comment".to_string(), "non-type metadata".to_string()),
                ]))]
                .into(),
            ),
            true,
        )]);
        let declared_struct_binary = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![binary_field].into()),
            true,
        )]);
        let declared_struct_geog = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![geography_field].into()),
            true,
        )]);

        // Top-level geoarrow.wkb with absent metadata matches declared GEOMETRY(ANY) with "{}".
        let existing_top_level_geom_no_meta = Schema::new(vec![
            Field::new("g", ArrowDataType::Binary, true).with_metadata(HashMap::from([(
                "ARROW:extension:name".to_string(),
                GeoArrowWkbType::NAME.to_string(),
            )])),
        ]);
        let declared_top_level_geom_empty_json = Schema::new(vec![geometry_field.clone()]);
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_top_level_geom_no_meta,
                &declared_top_level_geom_empty_json,
                "/tmp/t"
            )
            .is_ok()
        );

        // Matching extension metadata succeeds even when non-type metadata differs.
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_struct_geom,
                &declared_struct_geom_with_comment,
                "/tmp/t"
            )
            .is_ok()
        );
        // Existing STRUCT<g: GEOMETRY> must reject declared STRUCT<g: BINARY>.
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_struct_geom,
                &declared_struct_binary,
                "/tmp/t"
            )
            .is_err()
        );
        // Existing STRUCT<g: GEOMETRY> must reject declared STRUCT<g: GEOGRAPHY>.
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_struct_geom,
                &declared_struct_geog,
                "/tmp/t"
            )
            .is_err()
        );

        // UDT identity metadata must also match on nested struct fields.
        let udt_field =
            Field::new("u", ArrowDataType::Binary, true).with_metadata(HashMap::from([(
                SAIL_SPARK_UDT_METADATA_KEY.to_string(),
                r#"{"jvmClass":"org.example.MyUdt"}"#.to_string(),
            )]));
        let existing_struct_udt = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![udt_field].into()),
            true,
        )]);
        let declared_struct_plain = Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Struct(vec![Field::new("u", ArrowDataType::Binary, true)].into()),
            true,
        )]);
        assert!(
            validate_existing_delta_create_table_schema(
                &existing_struct_udt,
                &declared_struct_plain,
                "/tmp/t"
            )
            .is_err()
        );
    }

    #[test]
    fn populate_replacement_from_delta_metadata_preserves_catalog_option_properties() -> Result<()>
    {
        let schema = StructType::try_new([StructField::nullable("id", DeltaDataType::LONG)])
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let metadata = Metadata::try_new(
            None,
            Some("desc".to_string()),
            schema,
            vec![],
            0,
            HashMap::from([
                ("custom.keep".to_string(), "yes".to_string()),
                ("comment".to_string(), "ignored_in_props".to_string()),
            ]),
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let mut replacement = sail_common_datafusion::catalog::TableReplacement {
            migration_backup: None,
            catalog_table: vec!["memory".into(), "default".into(), "t".into()],
            authority: sail_common_datafusion::catalog::ReplacementAuthority::Path {
                catalog_generation: 1,
                database_generation: 1,
                table_generation: 0,
            },
            require_existing: false,
            existing: false,
            columns: vec![],
            comment: None,
            location: "file:///tmp/t".into(),
            format: "delta".into(),
            partition_by: vec![],
            sort_by: vec![],
            cluster_by: None,
            properties: vec![("stale.prop".into(), "old".into())],
            property_updates: vec![
                ("option.label".into(), "10".into()),
                ("option.empty_tag".into(), "".into()),
                ("custom.dropped".into(), "no".into()),
            ],
            is_external: true,
        };

        populate_replacement_from_delta_metadata(&mut replacement, &metadata)?;
        assert_eq!(replacement.comment.as_deref(), Some("desc"));
        assert_eq!(
            replacement.properties,
            vec![
                ("custom.keep".into(), "yes".into()),
                ("option.empty_tag".into(), "".into()),
                ("option.label".into(), "10".into()),
            ]
        );
        Ok(())
    }
}
