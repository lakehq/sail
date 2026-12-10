// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::column_features::SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY;
use sail_common_datafusion::datasource::{
    MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN, PhysicalSinkMode, TableDefinitionReplace,
};
use sail_common_datafusion::schema::{nullable_query_field, nullable_query_schema};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::clustering::{
    ClusteringMetadata, protocol_with_clustering, resolve_and_validate_clustering_columns,
};
use crate::conversion::DeltaTypeConverter;
use crate::delta_log::LogStore;
use crate::lake_source::{DeltaTableDefinitionInput, build_delta_table_definition};
use crate::physical_plan::writer_options::DeltaWriterExecOptions;
use crate::schema::{
    DependentMutation, add_type_widening_metadata, collect_type_changes, column_mapping_mode,
    delta_col_eq, delta_col_key, evolve_schema, find_arrow_field_ignore_case,
    format_type_change_path, get_physical_schema, inject_default_expressions,
    inject_generation_expressions, inject_identity_columns,
    is_supported_type_change_for_schema_evolution, normalize_delta_schema, overwrite_table_schema,
    protocol_can_write_type_widening, protocol_for_implicit_metadata_update,
    resolve_physical_partition_columns, schema_contains_type_widening_metadata,
    strip_column_mapping_metadata, strip_implicit_write_column_feature_metadata,
    validate_no_dependent_expressions, validate_no_duplicate_fields_arrow,
    validate_no_duplicate_fields_delta, validate_unmapped_delta_names,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    Action, ColumnMappingMode, DeltaOperation, DomainMetadata, Metadata, MetadataValue, Protocol,
    SaveMode, StructField, StructType, Transaction, WriteOverwriteScope,
    validate_non_empty_physical_write_schema, validate_void_placement,
};
use crate::table::DeltaSnapshot;

/// Metadata-only table state pinned during coordinator-side write planning.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaSnapshotContext {
    pub version: i64,
    pub protocol: Protocol,
    pub metadata: Metadata,
    pub txns: HashMap<String, Transaction>,
    pub domain_metadata: HashMap<String, DomainMetadata>,
    pub commit_timestamps: BTreeMap<i64, i64>,
}

impl DeltaSnapshotContext {
    pub fn from_snapshot(snapshot: &DeltaSnapshot) -> Self {
        Self {
            version: snapshot.version(),
            protocol: snapshot.protocol().clone(),
            metadata: snapshot.metadata().clone(),
            txns: snapshot.app_txns().clone(),
            domain_metadata: snapshot.domain_metadata().clone(),
            commit_timestamps: snapshot.commit_timestamps().clone(),
        }
    }

    pub fn to_snapshot(
        &self,
        log_store: &dyn LogStore,
        config: DeltaSnapshotConfig,
    ) -> crate::spec::DeltaResult<DeltaSnapshot> {
        DeltaSnapshot::from_metadata_only_parts(
            log_store,
            config,
            self.version,
            self.protocol.clone(),
            self.metadata.clone(),
            self.txns.clone(),
            self.domain_metadata.clone(),
            self.commit_timestamps.clone(),
        )
    }
}

/// Commit-time state shared by Delta write producers and the final Delta commit node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeltaCommitContext {
    pub base_snapshot: Option<DeltaSnapshotContext>,
    #[serde(default)]
    pub transaction: Option<Transaction>,
    #[serde(default)]
    pub identity_columns_to_track: Vec<String>,
    #[serde(default)]
    pub identity_writer_partitions: Option<usize>,
    #[serde(default)]
    pub domain_metadata_actions: Vec<DomainMetadata>,
    /// Whether the statement read its own target table at the current snapshot.
    #[serde(default)]
    pub reads_target_table: bool,
}

impl DeltaCommitContext {
    pub fn from_snapshot(snapshot: &DeltaSnapshot) -> Self {
        Self {
            base_snapshot: Some(DeltaSnapshotContext::from_snapshot(snapshot)),
            identity_columns_to_track: Vec::new(),
            identity_writer_partitions: None,
            transaction: None,
            domain_metadata_actions: Vec::new(),
            reads_target_table: false,
        }
    }

    pub fn base_version(&self) -> Option<i64> {
        self.base_snapshot.as_ref().map(|snapshot| snapshot.version)
    }
}

/// Coordinator-prepared file-write context for Delta data-file producers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeltaWriteContext {
    pub commit_context: DeltaCommitContext,
    pub final_schema: StructType,
    pub effective_column_mapping_mode: ColumnMappingMode,
    pub initial_actions: Vec<Action>,
    pub schema_actions: Vec<Action>,
    pub operation: Option<DeltaOperation>,
    pub logical_kernel_for_mapping: Option<StructType>,
    pub physical_partition_columns: Vec<String>,
}

impl DeltaWriteContext {
    /// Validates a Delta write target's protocol, clustering, and row-tracking invariants
    /// at planning time before any Parquet files are written.
    pub(crate) fn validate_write_target(
        read_snapshot: Option<&Arc<DeltaSnapshot>>,
        protocol: &Protocol,
        metadata: &Metadata,
        schema: &StructType,
        operation: &DeltaOperation,
        allow_enable_clustering: bool,
    ) -> Result<()> {
        crate::transaction::PROTOCOL
            .can_write_to_protocol(protocol)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        crate::transaction::clustering::validate_clustering_write_target(
            read_snapshot.map(|snapshot| snapshot.protocol()),
            protocol,
            Some(metadata),
            operation.is_table_replace() || allow_enable_clustering,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        crate::transaction::row_tracking::validate_row_tracking(
            read_snapshot,
            protocol,
            metadata,
            schema,
            operation,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(())
    }

    /// Validates an existing Delta snapshot as a write target before planning or writing files.
    pub(crate) fn validate_snapshot_write_target(
        snapshot: &Arc<DeltaSnapshot>,
        operation: &DeltaOperation,
    ) -> Result<()> {
        let target_schema = snapshot
            .metadata()
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Self::validate_write_target(
            Some(snapshot),
            snapshot.protocol(),
            snapshot.metadata(),
            &target_schema,
            operation,
            false,
        )
    }

    pub fn effective_protocol_and_metadata(&self) -> (Option<&Protocol>, Option<&Metadata>) {
        let protocol = self
            .schema_actions
            .iter()
            .rev()
            .chain(self.initial_actions.iter().rev())
            .find_map(|action| match action {
                Action::Protocol(protocol) => Some(protocol),
                _ => None,
            })
            .or_else(|| {
                self.commit_context
                    .base_snapshot
                    .as_ref()
                    .map(|snapshot| &snapshot.protocol)
            });

        let metadata = self
            .schema_actions
            .iter()
            .rev()
            .chain(self.initial_actions.iter().rev())
            .find_map(|action| match action {
                Action::Metadata(metadata) => Some(metadata),
                _ => None,
            })
            .or_else(|| {
                self.commit_context
                    .base_snapshot
                    .as_ref()
                    .map(|snapshot| &snapshot.metadata)
            });

        (protocol, metadata)
    }

    pub fn final_schema_ref(&self) -> Result<SchemaRef> {
        Ok(Arc::new(
            Schema::try_from(&self.final_schema)
                .map_err(|e| DataFusionError::External(Box::new(e)))?,
        ))
    }

    pub fn writer_schema(&self) -> Result<SchemaRef> {
        if matches!(self.effective_column_mapping_mode, ColumnMappingMode::None) {
            self.final_schema_ref()
        } else {
            let logical_kernel = self.logical_kernel_for_mapping.as_ref().ok_or_else(|| {
                DataFusionError::Internal(
                    "Delta write context missing logical schema for column mapping".to_string(),
                )
            })?;
            Ok(Arc::new(get_physical_schema(
                logical_kernel,
                self.effective_column_mapping_mode,
            )?))
        }
    }
}

/// Schema handling mode for Delta Lake writes.
#[derive(Debug, Clone, Copy, PartialEq)]
enum SchemaMode {
    Merge,
    Overwrite,
}

#[expect(clippy::too_many_arguments)]
pub fn prepare_delta_write_context(
    table_url: &Url,
    table_snapshot: Option<&Arc<DeltaSnapshot>>,
    options: &DeltaWriterExecOptions,
    metadata_configuration: &HashMap<String, String>,
    partition_columns: &[String],
    sink_mode: &PhysicalSinkMode,
    table_exists: bool,
    input_schema: &SchemaRef,
    create_actions: Option<&(Protocol, Metadata)>,
    operation_override: Option<DeltaOperation>,
    table_definition_replace: Option<&TableDefinitionReplace>,
) -> Result<DeltaWriteContext> {
    let raw_without_metrics = schema_without_writer_metric_columns(
        input_schema,
        options.merge_change_data_preimage.as_deref(),
    );
    validate_no_duplicate_fields_arrow(raw_without_metrics.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let is_table_replace = table_definition_replace.is_some();
    let replaces_metadata = table_definition_replace.is_some_and(|r| r.replace_metadata);
    if is_table_replace && options.overwrite_schema == Some(false) {
        return plan_err!(
            "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
        );
    }
    let base_for_nullability = if (!table_exists || replaces_metadata) && create_actions.is_none() {
        Arc::new(nullable_query_schema(raw_without_metrics.as_ref()))
    } else {
        raw_without_metrics
    };
    let input_schema = strip_column_mapping_metadata(&normalize_delta_schema(
        &apply_target_nullability(&base_for_nullability, &options.target_nullability),
    ));
    let mut initial_actions: Vec<Action> = Vec::new();
    let mut domain_metadata_actions: Vec<DomainMetadata> = Vec::new();
    let mut schema_actions: Vec<Action> = Vec::new();
    let planned_operation = operation_for_sink_mode(table_url, partition_columns, sink_mode);
    let create_save_mode = if is_table_replace {
        SaveMode::Overwrite
    } else {
        create_save_mode_for_sink_mode(sink_mode)
    };

    let (final_schema, effective_mode, operation, annotated_schema_opt) =
        if !table_exists && let Some((protocol, metadata)) = create_actions {
            let final_schema = normalize_delta_schema(&input_schema);
            let effective_mode = column_mapping_mode(metadata.configuration());
            let parsed_schema = metadata
                .parse_schema()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let annotated_schema_opt = if !matches!(effective_mode, ColumnMappingMode::None) {
                Some(parsed_schema.clone())
            } else {
                None
            };
            if let Some(requested_cluster_by) = &options.cluster_by {
                let physical_cols = resolve_and_validate_clustering_columns(
                    &parsed_schema,
                    effective_mode,
                    partition_columns,
                    requested_cluster_by,
                    false,
                )
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                domain_metadata_actions.push(
                    ClusteringMetadata::new(physical_cols)
                        .to_domain_metadata()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?,
                );
            }
            initial_actions.push(Action::Protocol(protocol.clone()));
            initial_actions.push(Action::Metadata(metadata.clone()));
            let op = Some(DeltaOperation::Create {
                mode: create_save_mode,
                location: table_url.to_string(),
                protocol: Box::new(protocol.clone()),
                metadata: Box::new(metadata.clone()),
            });
            (final_schema, effective_mode, op, annotated_schema_opt)
        } else if !table_exists || replaces_metadata {
            let existing_snapshot = if table_exists {
                Some(table_snapshot.ok_or_else(|| {
                    DataFusionError::Internal(
                        "Delta write planning requires a pinned table snapshot for existing tables"
                            .to_string(),
                    )
                })?)
            } else {
                None
            };
            let final_schema = normalize_delta_schema(&input_schema);
            let mut kernel_schema = StructType::try_from(final_schema.as_ref())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if !table_exists && create_actions.is_none() {
                kernel_schema = strip_implicit_write_column_feature_metadata(&kernel_schema);
            }
            kernel_schema =
                apply_column_features_for_create(kernel_schema, options, table_definition_replace)?;
            let built = build_delta_table_definition(DeltaTableDefinitionInput {
                kernel_schema,
                partition_columns: partition_columns.to_vec(),
                cluster_by: options.cluster_by.as_deref(),
                configuration: metadata_configuration.clone(),
                comment: table_definition_replace.and_then(|r| r.comment.clone()),
                existing_snapshot: existing_snapshot.map(|snapshot| snapshot.as_ref()),
                catalog_managed_table_id: None,
                created_time: chrono::Utc::now().timestamp_millis(),
            })?;
            let metadata = built.metadata;
            if table_exists {
                if built.emit_protocol {
                    schema_actions.push(Action::Protocol(built.protocol.clone()));
                }
                schema_actions.push(Action::Metadata(metadata.clone()));
            } else {
                initial_actions.push(Action::Protocol(built.protocol.clone()));
                initial_actions.push(Action::Metadata(metadata.clone()));
            }
            if let Some(dm) = built.clustering_domain_metadata {
                domain_metadata_actions.push(dm);
            }
            let op = Some(DeltaOperation::Create {
                mode: create_save_mode,
                location: table_url.to_string(),
                protocol: Box::new(built.protocol),
                metadata: Box::new(metadata),
            });
            (
                final_schema,
                built.effective_column_mapping_mode,
                op,
                built.annotated_schema,
            )
        } else {
            let snapshot = table_snapshot.ok_or_else(|| {
                DataFusionError::Internal(
                    "Delta write planning requires a pinned table snapshot for existing tables"
                        .to_string(),
                )
            })?;
            let save_mode = match &planned_operation {
                Some(DeltaOperation::Write { mode, .. }) => *mode,
                Some(DeltaOperation::Create { mode, .. }) => *mode,
                _ => SaveMode::Append,
            };
            let schema_mode = get_schema_mode(options, save_mode, sink_mode)?;
            let (schema, mut evolved_protocol, mut metadata) = handle_schema_evolution(
                snapshot.as_ref(),
                &input_schema,
                schema_mode,
                partition_columns,
            )?;
            if matches!(sink_mode, PhysicalSinkMode::Overwrite)
                && let Some(comment) = metadata_configuration.get("comment")
                && snapshot.metadata().description() != Some(comment.as_str())
            {
                metadata = Some(
                    metadata
                        .unwrap_or_else(|| snapshot.metadata().clone())
                        .with_description(Some(comment.clone())),
                );
            }
            if matches!(sink_mode, PhysicalSinkMode::Overwrite)
                && let Some(requested_cluster_by) = &options.cluster_by
            {
                let target_schema = if let Some(meta) = &metadata {
                    meta.parse_schema()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                } else {
                    StructType::try_from(snapshot.schema())
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                };
                let physical_cols = resolve_and_validate_clustering_columns(
                    &target_schema,
                    snapshot.effective_column_mapping_mode(),
                    partition_columns,
                    requested_cluster_by,
                    false,
                )
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
                let base_protocol = evolved_protocol
                    .as_ref()
                    .unwrap_or_else(|| snapshot.protocol());
                let desired_protocol = protocol_with_clustering(base_protocol);
                let (merged_protocol, _) = crate::lake_source::merge_protocol_for_upgrade(
                    snapshot.protocol(),
                    &desired_protocol,
                );
                if merged_protocol != *snapshot.protocol() {
                    evolved_protocol = Some(merged_protocol);
                }
                let domain_metadata = ClusteringMetadata::new(physical_cols)
                    .to_domain_metadata()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                domain_metadata_actions.push(domain_metadata);
            } else if let Some(requested_cluster_by) = &options.cluster_by {
                crate::clustering::validate_existing_table_clustering(
                    snapshot,
                    requested_cluster_by,
                    false,
                )
                .map_err(|e| DataFusionError::Plan(e.to_string()))?;
            }
            if let Some(proto) = evolved_protocol {
                schema_actions.push(Action::Protocol(proto));
            }
            if let Some(meta) = metadata {
                schema_actions.push(Action::Metadata(meta));
            }
            (
                normalize_delta_schema(&schema),
                snapshot.effective_column_mapping_mode(),
                planned_operation,
                None,
            )
        };
    let (physical_partition_columns, logical_kernel_for_mapping) =
        if !matches!(effective_mode, ColumnMappingMode::None) {
            let logical_kernel = if let Some(metadata_schema) = schema_actions
                .iter()
                .find_map(|action| match action {
                    Action::Metadata(metadata) => Some(
                        metadata
                            .parse_schema()
                            .map_err(|e| DataFusionError::External(Box::new(e))),
                    ),
                    _ => None,
                })
                .transpose()?
            {
                metadata_schema
            } else if let Some(snapshot) = table_snapshot {
                StructType::try_from(snapshot.schema())
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            } else {
                annotated_schema_opt.ok_or_else(|| {
                    DataFusionError::Plan(
                        "Annotated schema should be present for new table with column mapping"
                            .to_string(),
                    )
                })?
            };

            let resolved_partitions = resolve_physical_partition_columns(
                &logical_kernel,
                partition_columns,
                effective_mode,
            )?;
            (resolved_partitions, Some(logical_kernel))
        } else {
            (partition_columns.to_vec(), None)
        };

    let final_schema = StructType::try_from(final_schema.as_ref())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut commit_context = table_snapshot
        .map(|snapshot| DeltaCommitContext::from_snapshot(snapshot.as_ref()))
        .unwrap_or_default();
    commit_context.domain_metadata_actions = domain_metadata_actions;

    let context = DeltaWriteContext {
        commit_context,
        final_schema,
        effective_column_mapping_mode: effective_mode,
        initial_actions,
        schema_actions,
        operation: operation_override.or(operation),
        logical_kernel_for_mapping,
        physical_partition_columns,
    };

    validate_no_duplicate_fields_delta(&context.final_schema)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_void_placement(&context.final_schema)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    validate_non_empty_physical_write_schema(&context.final_schema, partition_columns)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    if matches!(effective_mode, ColumnMappingMode::None) {
        validate_unmapped_delta_names(&context.final_schema)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
    }

    let (effective_protocol, effective_metadata) = context.effective_protocol_and_metadata();
    if let (Some(protocol), Some(metadata), Some(operation)) = (
        effective_protocol,
        effective_metadata,
        context.operation.as_ref(),
    ) {
        let effective_schema = metadata
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        validate_no_duplicate_fields_delta(&effective_schema)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        validate_void_placement(&effective_schema)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        validate_non_empty_physical_write_schema(&effective_schema, metadata.partition_columns())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if matches!(effective_mode, ColumnMappingMode::None) {
            validate_unmapped_delta_names(&effective_schema)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        let has_explicit_clustering = context
            .commit_context
            .domain_metadata_actions
            .iter()
            .any(|dm| dm.domain == crate::clustering::CLUSTERING_DOMAIN_NAME);
        DeltaWriteContext::validate_write_target(
            table_snapshot,
            protocol,
            metadata,
            &effective_schema,
            operation,
            has_explicit_clustering,
        )?;
    }

    Ok(context)
}

fn apply_column_features_for_create(
    mut kernel_schema: StructType,
    options: &DeltaWriterExecOptions,
    table_definition_replace: Option<&TableDefinitionReplace>,
) -> Result<StructType> {
    let mut generation_expressions = options.generation_expressions.clone();
    let mut default_expressions = options.default_expressions.clone();
    let mut identity_columns = options.identity_columns.clone();
    let mut column_comments = HashMap::new();

    if let Some(replace) = table_definition_replace {
        for column in &replace.columns {
            if let Some(expr) = &column.generated_always_as {
                generation_expressions
                    .entry(column.name.clone())
                    .or_insert_with(|| expr.clone());
            }
            if let Some(expr) = &column.default {
                default_expressions
                    .entry(column.name.clone())
                    .or_insert_with(|| expr.clone());
            }
            if let Some(identity) = &column.identity {
                identity_columns
                    .entry(column.name.clone())
                    .or_insert_with(|| identity.clone());
            }
            if let Some(comment) = &column.comment {
                column_comments.insert(column.name.clone(), comment.clone());
            }
        }
    }

    if !column_comments.is_empty() {
        let fields = kernel_schema
            .into_fields()
            .map(|field| {
                if let Some((_, comment)) = column_comments
                    .iter()
                    .find(|(k, _)| delta_col_eq(k, field.name()))
                    && !field.metadata().contains_key("comment")
                {
                    let StructField {
                        name,
                        data_type,
                        nullable,
                        mut metadata,
                    } = field;
                    metadata.insert(
                        "comment".to_string(),
                        MetadataValue::String(comment.clone()),
                    );
                    StructField {
                        name,
                        data_type,
                        nullable,
                        metadata,
                    }
                } else {
                    field
                }
            })
            .collect::<Vec<_>>();
        kernel_schema =
            StructType::try_new(fields).map_err(|e| DataFusionError::External(Box::new(e)))?;
    }
    if !generation_expressions.is_empty() {
        kernel_schema = inject_generation_expressions(kernel_schema, &generation_expressions);
    }
    if !default_expressions.is_empty() {
        kernel_schema = inject_default_expressions(kernel_schema, &default_expressions);
    }
    if !identity_columns.is_empty() {
        kernel_schema = inject_identity_columns(kernel_schema, &identity_columns);
    }
    Ok(kernel_schema)
}

fn is_writer_metric_column(name: &str) -> bool {
    name == OPERATION_COLUMN || name == MERGE_SOURCE_METRIC_COLUMN
}

fn schema_without_writer_metric_columns(schema: &SchemaRef, preimage: Option<&str>) -> SchemaRef {
    if !schema.fields().iter().any(|field| {
        is_writer_metric_column(field.name()) || preimage == Some(field.name().as_str())
    }) {
        return Arc::clone(schema);
    }

    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .filter(|field| {
                !is_writer_metric_column(field.name()) && preimage != Some(field.name().as_str())
            })
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>(),
    ))
}

fn apply_target_nullability(
    schema: &SchemaRef,
    target_nullability: &HashMap<String, bool>,
) -> SchemaRef {
    if target_nullability.is_empty()
        && !schema.fields().iter().any(|field| {
            field
                .metadata()
                .contains_key(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
        })
    {
        return Arc::clone(schema);
    }

    Arc::new(Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| {
                let nullable = target_nullability
                    .iter()
                    .find_map(|(k, v)| delta_col_eq(k, field.name()).then_some(*v))
                    .or_else(|| {
                        field
                            .metadata()
                            .get(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY)
                            .and_then(|v| v.parse::<bool>().ok())
                    })
                    .unwrap_or_else(|| field.is_nullable());
                let mut metadata = field.metadata().clone();
                metadata.remove(SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY);
                Field::new(field.name().clone(), field.data_type().clone(), nullable)
                    .with_metadata(metadata)
            })
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

fn create_save_mode_for_sink_mode(sink_mode: &PhysicalSinkMode) -> SaveMode {
    match sink_mode {
        PhysicalSinkMode::Append => SaveMode::Append,
        PhysicalSinkMode::IgnoreIfExists => SaveMode::Ignore,
        PhysicalSinkMode::Overwrite
        | PhysicalSinkMode::OverwriteIf { .. }
        | PhysicalSinkMode::OverwritePartitions => SaveMode::Overwrite,
        PhysicalSinkMode::ErrorIfExists => SaveMode::ErrorIfExists,
    }
}

fn operation_for_sink_mode(
    _table_url: &Url,
    partition_columns: &[String],
    sink_mode: &PhysicalSinkMode,
) -> Option<DeltaOperation> {
    let partition_by = (!partition_columns.is_empty()).then(|| partition_columns.to_vec());
    match sink_mode {
        PhysicalSinkMode::Append => Some(DeltaOperation::Write {
            mode: SaveMode::Append,
            partition_by,
            predicate: None,
            overwrite_scope: None,
        }),
        PhysicalSinkMode::Overwrite => Some(DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by,
            predicate: None,
            overwrite_scope: Some(WriteOverwriteScope::FullTable),
        }),
        PhysicalSinkMode::OverwriteIf { source, .. } => Some(DeltaOperation::Write {
            mode: SaveMode::Overwrite,
            partition_by,
            predicate: source.clone(),
            overwrite_scope: Some(WriteOverwriteScope::Partial),
        }),
        PhysicalSinkMode::ErrorIfExists | PhysicalSinkMode::IgnoreIfExists => None,
        PhysicalSinkMode::OverwritePartitions => {
            Some(DeltaOperation::DynamicPartitionOverwrite { partition_by })
        }
    }
}

fn get_schema_mode(
    options: &DeltaWriterExecOptions,
    save_mode: SaveMode,
    sink_mode: &PhysicalSinkMode,
) -> Result<Option<SchemaMode>> {
    // Conditional overwrites retain the table schema unless schema merging is enabled.
    let overwrite_schema = options.overwrite_schema_enabled()
        && !matches!(sink_mode, PhysicalSinkMode::OverwriteIf { .. });
    match (options.merge_schema, overwrite_schema) {
        (true, true) => Err(DataFusionError::Plan(
            "Cannot specify both mergeSchema and overwriteSchema options".to_string(),
        )),
        (false, true) => {
            if save_mode != SaveMode::Overwrite {
                Err(DataFusionError::Plan(
                    "overwriteSchema option can only be used with overwrite save mode".to_string(),
                ))
            } else {
                Ok(Some(SchemaMode::Overwrite))
            }
        }
        (true, false) => Ok(Some(SchemaMode::Merge)),
        (false, false) => Ok(None),
    }
}

fn handle_schema_evolution(
    snapshot: &DeltaSnapshot,
    input_schema: &SchemaRef,
    schema_mode: Option<SchemaMode>,
    partition_columns: &[String],
) -> Result<(SchemaRef, Option<Protocol>, Option<Metadata>)> {
    let table_arrow_schema = Arc::new(
        snapshot
            .metadata()
            .parse_schema_arrow()
            .map_err(|e| DataFusionError::External(Box::new(e)))?,
    );

    match schema_mode {
        Some(SchemaMode::Merge) => {
            let merged_schema = merge_schemas(&table_arrow_schema, input_schema)?;
            if merged_schema.fields() != table_arrow_schema.fields() {
                let mut candidate_kernel = StructType::try_from(merged_schema.as_ref())
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                validate_no_duplicate_fields_delta(&candidate_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                validate_void_placement(&candidate_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let current_metadata = snapshot.metadata();
                let current_kernel = StructType::try_from(snapshot.schema())
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let mode = snapshot.effective_column_mapping_mode();
                if matches!(mode, ColumnMappingMode::None) {
                    validate_unmapped_delta_names(&candidate_kernel)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                }
                let type_changes = collect_type_changes(&current_kernel, &candidate_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if !type_changes.is_empty() {
                    for (struct_path, change) in &type_changes {
                        let full_path =
                            [struct_path.as_slice(), change.field_path.as_slice()].concat();
                        validate_no_dependent_expressions(
                            &current_kernel,
                            current_metadata.configuration(),
                            &full_path,
                            DependentMutation::WriteTypeEvolution,
                            &[],
                        )
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    }
                    if !snapshot.table_properties().enable_type_widening() {
                        return Err(DataFusionError::Plan(
                            "Delta type widening schema evolution requires table property \
                             delta.enableTypeWidening=true"
                                .to_string(),
                        ));
                    }
                    if !protocol_can_write_type_widening(snapshot.protocol()) {
                        return Err(DataFusionError::Plan(
                            "Delta type widening schema evolution requires the typeWidening \
                             reader and writer table features"
                                .to_string(),
                        ));
                    }
                    for (field_path, change) in &type_changes {
                        if !is_supported_type_change_for_schema_evolution(
                            snapshot.protocol(),
                            &change.from_type,
                            &change.to_type,
                        ) {
                            return Err(DataFusionError::Plan(format!(
                                "Delta type widening change at {} is not supported for \
                                 schema evolution: {} -> {}",
                                format_type_change_path(field_path, &change.field_path),
                                change.from_type,
                                change.to_type
                            )));
                        }
                    }
                }
                if !type_changes.is_empty()
                    || schema_contains_type_widening_metadata(&current_kernel)
                {
                    candidate_kernel =
                        add_type_widening_metadata(&current_kernel, &candidate_kernel)
                            .map_err(|e| DataFusionError::External(Box::new(e)))?;
                }
                let (final_kernel, updated_metadata) =
                    evolve_schema(&current_kernel, &candidate_kernel, current_metadata, mode)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let (new_proto, proto_upgraded) =
                    protocol_for_implicit_metadata_update(snapshot.protocol(), &updated_metadata)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let final_arrow = Arc::new(
                    Schema::try_from(&final_kernel)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?,
                );
                Ok((
                    final_arrow,
                    proto_upgraded.then_some(new_proto),
                    Some(updated_metadata),
                ))
            } else {
                Ok((table_arrow_schema, None, None))
            }
        }
        Some(SchemaMode::Overwrite) => {
            let nullable_input = nullable_query_schema(input_schema.as_ref());
            let candidate_kernel = StructType::try_from(&nullable_input)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            validate_no_duplicate_fields_delta(&candidate_kernel)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            validate_void_placement(&candidate_kernel)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let current_metadata = snapshot.metadata();
            let current_kernel = StructType::try_from(snapshot.schema())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let mode = snapshot.effective_column_mapping_mode();
            if matches!(mode, ColumnMappingMode::None) {
                validate_unmapped_delta_names(&candidate_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            }
            let resolved_partitions = crate::schema::manager::canonicalize_partition_columns(
                &candidate_kernel,
                partition_columns.to_vec(),
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let (final_kernel, updated_metadata) =
                overwrite_table_schema(&current_kernel, &candidate_kernel, current_metadata, mode)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let updated_metadata = updated_metadata.with_partition_columns(resolved_partitions);
            let (new_proto, proto_upgraded) =
                protocol_for_implicit_metadata_update(snapshot.protocol(), &updated_metadata)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let final_arrow = Arc::new(
                Schema::try_from(&final_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?,
            );
            Ok((
                final_arrow,
                proto_upgraded.then_some(new_proto),
                Some(updated_metadata),
            ))
        }
        None => {
            validate_schema_compatibility(&table_arrow_schema, input_schema)?;
            Ok((table_arrow_schema, None, None))
        }
    }
}

fn merge_schemas(table_schema: &Schema, input_schema: &Schema) -> Result<SchemaRef> {
    let mut field_map: HashMap<String, Field> = HashMap::new();
    let mut field_order: Vec<String> = Vec::new();

    for field in table_schema.fields() {
        let key = delta_col_key(field.name());
        field_map.insert(key.clone(), field.as_ref().clone());
        field_order.push(key);
    }

    for input_field in input_schema.fields() {
        let key = delta_col_key(input_field.name());
        if let Some(existing_field) = field_map.get(&key) {
            let promoted_field =
                DeltaTypeConverter::promote_field_types(existing_field, input_field)?;
            field_map.insert(key, promoted_field);
        } else {
            let new_field = crate::schema::strip_implicit_column_features_arrow_field(
                &nullable_query_field(input_field.as_ref()),
            );
            field_map.insert(key.clone(), new_field);
            field_order.push(key);
        }
    }

    let merged_fields = field_order
        .into_iter()
        .map(|key| {
            field_map.remove(&key).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Field '{key}' missing during schema merge construction",
                ))
            })
        })
        .collect::<Result<Vec<Field>>>()?;

    Ok(Arc::new(Schema::new(merged_fields)))
}

fn validate_schema_compatibility(table_schema: &Schema, input_schema: &Schema) -> Result<()> {
    for input_field in input_schema.fields() {
        match find_arrow_field_ignore_case(table_schema.fields(), input_field.name()) {
            Some((_, table_field)) => {
                if DeltaTypeConverter::validate_field_cast_safety(
                    input_field.as_ref(),
                    table_field.as_ref(),
                    input_field.name(),
                )
                .is_err()
                {
                    return Err(DataFusionError::Plan(format!(
                        "Schema mismatch for field '{}': table has type {:?}, input has type {:?}. Use mergeSchema=true to allow schema evolution.",
                        input_field.name(),
                        table_field.data_type(),
                        input_field.data_type()
                    )));
                }
            }
            None => {
                return Err(DataFusionError::Plan(format!(
                    "Field '{}' not found in table schema. Use mergeSchema=true to allow schema evolution.",
                    input_field.name()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::expect_used, clippy::panic)]
mod tests {
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    use super::*;
    use crate::spec::{DataType, MetadataValue, StructField};

    fn mapped_field(name: &str, physical_name: &str, id: i64, data_type: DataType) -> StructField {
        StructField::new(name, data_type, true).with_metadata([
            ("delta.columnMapping.id", MetadataValue::Number(id)),
            (
                "delta.columnMapping.physicalName",
                MetadataValue::String(physical_name.to_string()),
            ),
        ])
    }

    #[test]
    fn writer_schema_preserves_nested_parquet_field_ids() -> Result<()> {
        let nested = StructType::try_new(vec![mapped_field("rate", "col-rate", 2, DataType::LONG)])
            .expect("nested schema");
        let logical = StructType::try_new(vec![mapped_field(
            "details",
            "col-details",
            1,
            DataType::Struct(Box::new(nested)),
        )])
        .expect("logical schema");
        let context = DeltaWriteContext {
            commit_context: DeltaCommitContext::default(),
            final_schema: logical.clone(),
            effective_column_mapping_mode: ColumnMappingMode::Name,
            initial_actions: Vec::new(),
            schema_actions: Vec::new(),
            operation: None,
            logical_kernel_for_mapping: Some(logical),
            physical_partition_columns: Vec::new(),
        };

        let writer_schema = context.writer_schema()?;
        let details = writer_schema.field_with_name("col-details")?;
        let datafusion::arrow::datatypes::DataType::Struct(children) = details.data_type() else {
            panic!("details must be a struct");
        };
        let rate = children.first().expect("nested rate field");

        assert_eq!(rate.name(), "col-rate");
        assert_eq!(
            rate.metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some("2")
        );
        Ok(())
    }
}
