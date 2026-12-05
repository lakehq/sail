// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use datafusion_common::{DataFusionError, Result, plan_err};
use sail_common_datafusion::column_features::SAIL_WRITE_TARGET_NULLABLE_METADATA_KEY;
use sail_common_datafusion::datasource::{
    MERGE_SOURCE_METRIC_COLUMN, OPERATION_COLUMN, PhysicalSinkMode, TableDefinitionReplace,
};
use sail_common_datafusion::variant::is_variant_storage_field;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::conversion::DeltaTypeConverter;
use crate::delta_log::LogStore;
use crate::lake_source::{DeltaTableDefinitionInput, build_delta_table_definition};
use crate::physical_plan::writer_options::DeltaWriterExecOptions;
use crate::schema::converter::{
    CaseInsensitiveFieldIndex, delta_name_eq, find_field_case_insensitive,
    validate_no_duplicate_case_insensitive_fields,
};
use crate::schema::{
    add_type_widening_metadata, collect_type_changes, column_mapping_mode, evolve_schema,
    format_type_change_path, get_physical_schema, inject_default_expressions,
    inject_generation_expressions, inject_identity_columns,
    is_supported_type_change_for_schema_evolution, normalize_delta_schema,
    protocol_can_write_type_widening, resolve_physical_partition_columns,
    schema_contains_type_widening_metadata, strip_column_mapping_metadata,
};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::{
    Action, ColumnMappingMode, DeltaOperation, DomainMetadata, Metadata, MetadataValue, Protocol,
    SaveMode, StructField, StructType, Transaction, WriteOverwriteScope,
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
    ) -> Result<()> {
        crate::transaction::PROTOCOL
            .can_write_to_protocol(protocol)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        crate::transaction::clustering::validate_clustering_write_target(
            read_snapshot.map(|snapshot| snapshot.protocol()),
            protocol,
            Some(metadata),
            operation.is_table_replace(),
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
    let input_schema =
        strip_column_mapping_metadata(&normalize_delta_schema(&apply_target_nullability(
            &schema_without_writer_metric_columns(
                input_schema,
                options.merge_change_data_preimage.as_deref(),
            ),
            &options.target_nullability,
        )));
    validate_no_duplicate_case_insensitive_fields(&input_schema, "the data to save")?;
    let mut initial_actions: Vec<Action> = Vec::new();
    let mut schema_actions: Vec<Action> = Vec::new();
    let planned_operation = operation_for_sink_mode(table_url, partition_columns, sink_mode);
    let is_table_replace = table_definition_replace.is_some();
    let replaces_metadata = table_definition_replace.is_some_and(|r| r.replace_metadata);
    if is_table_replace && options.overwrite_schema == Some(false) {
        return plan_err!(
            "The option 'overwriteSchema' cannot be set to 'false' when replacing a Delta table"
        );
    }

    let (final_schema, effective_mode, operation, annotated_schema_opt) =
        if !table_exists && let Some((protocol, metadata)) = create_actions {
            let final_schema = normalize_delta_schema(&input_schema);
            let effective_mode = column_mapping_mode(metadata.configuration());
            let annotated_schema_opt = if !matches!(effective_mode, ColumnMappingMode::None) {
                Some(
                    metadata
                        .parse_schema()
                        .map_err(|e| DataFusionError::External(Box::new(e)))?,
                )
            } else {
                None
            };
            initial_actions.push(Action::Protocol(protocol.clone()));
            initial_actions.push(Action::Metadata(metadata.clone()));
            let op = Some(DeltaOperation::Create {
                mode: SaveMode::ErrorIfExists,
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
            kernel_schema =
                apply_column_features_for_create(kernel_schema, options, table_definition_replace)?;
            let built = build_delta_table_definition(DeltaTableDefinitionInput {
                kernel_schema,
                partition_columns: partition_columns.to_vec(),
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
            let op = Some(DeltaOperation::Create {
                mode: if is_table_replace {
                    SaveMode::Overwrite
                } else {
                    SaveMode::ErrorIfExists
                },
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
            let (schema, mut metadata) = handle_schema_evolution(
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
            schema_actions = metadata.into_iter().map(Action::Metadata).collect();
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
    let commit_context = table_snapshot
        .map(|snapshot| DeltaCommitContext::from_snapshot(snapshot.as_ref()))
        .unwrap_or_default();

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

    let (effective_protocol, effective_metadata) = context.effective_protocol_and_metadata();
    if let (Some(protocol), Some(metadata), Some(operation)) = (
        effective_protocol,
        effective_metadata,
        context.operation.as_ref(),
    ) {
        let effective_schema = metadata
            .parse_schema()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        DeltaWriteContext::validate_write_target(
            table_snapshot,
            protocol,
            metadata,
            &effective_schema,
            operation,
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
                if let Some(comment) = column_comments.get(field.name())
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
                    .get(field.name())
                    .or_else(|| {
                        target_nullability
                            .iter()
                            .find(|(key, _)| delta_name_eq(key, field.name()))
                            .map(|(_, value)| value)
                    })
                    .copied()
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
) -> Result<(SchemaRef, Option<Metadata>)> {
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
                let current_metadata = snapshot.metadata();
                let current_kernel = StructType::try_from(snapshot.schema())
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let mode = snapshot.effective_column_mapping_mode();
                let type_changes = collect_type_changes(&current_kernel, &candidate_kernel)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if !type_changes.is_empty() {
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
                let (_final_kernel, updated_metadata) =
                    evolve_schema(&current_kernel, &candidate_kernel, current_metadata, mode)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                Ok((merged_schema, Some(updated_metadata)))
            } else {
                Ok((table_arrow_schema, None))
            }
        }
        Some(SchemaMode::Overwrite) => {
            let candidate_kernel = StructType::try_from(input_schema.as_ref())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let current_metadata = snapshot.metadata();
            let current_kernel = StructType::try_from(snapshot.schema())
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let mode = snapshot.effective_column_mapping_mode();
            let (_final_kernel, updated_metadata) =
                evolve_schema(&current_kernel, &candidate_kernel, current_metadata, mode)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
            let updated_metadata =
                updated_metadata.with_partition_columns(partition_columns.to_vec());
            Ok((input_schema.clone(), Some(updated_metadata)))
        }
        None => {
            validate_schema_compatibility(&table_arrow_schema, input_schema)?;
            Ok((table_arrow_schema, None))
        }
    }
}

fn merge_schemas(table_schema: &Schema, input_schema: &Schema) -> Result<SchemaRef> {
    validate_no_duplicate_case_insensitive_fields(input_schema, "the data to save")?;
    let table_index =
        CaseInsensitiveFieldIndex::try_new(table_schema.fields(), &[], "the table schema")?;
    let mut merged_fields: Vec<Field> = table_schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();

    for input_field in input_schema.fields() {
        if let Some(idx) = table_index.find(table_schema.fields(), input_field.name())? {
            let existing_field = merged_fields.get_mut(idx).ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "Field index {idx} missing during schema merge construction",
                ))
            })?;
            *existing_field =
                DeltaTypeConverter::promote_field_types(existing_field, input_field.as_ref())?;
        } else {
            merged_fields.push(input_field.as_ref().clone());
        }
    }

    Ok(Arc::new(Schema::new(merged_fields)))
}

fn validate_schema_compatibility(table_schema: &Schema, input_schema: &Schema) -> Result<()> {
    validate_no_duplicate_case_insensitive_fields(input_schema, "the data to save")?;
    let table_index =
        CaseInsensitiveFieldIndex::try_new(table_schema.fields(), &[], "the table schema")?;
    for input_field in input_schema.fields() {
        match table_index.find(table_schema.fields(), input_field.name())? {
            Some(idx) => {
                let table_field = table_schema.fields().get(idx).ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "Field index {idx} missing during schema compatibility check"
                    ))
                })?;
                validate_field_compatibility(
                    table_field.as_ref(),
                    input_field.as_ref(),
                    input_field.name(),
                )?;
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

fn validate_field_compatibility(
    table_field: &Field,
    input_field: &Field,
    path: &str,
) -> Result<()> {
    let schema_mismatch = || {
        DataFusionError::Plan(format!(
            "Schema mismatch for field '{path}': table has type {:?}, input has type {:?}. Use mergeSchema=true to allow schema evolution.",
            table_field.data_type(),
            input_field.data_type()
        ))
    };

    let table_is_variant = is_variant_storage_field(table_field);
    let input_is_variant = is_variant_storage_field(input_field);
    if table_is_variant || input_is_variant {
        if table_is_variant
            && (input_is_variant || matches!(input_field.data_type(), ArrowDataType::Null))
        {
            return Ok(());
        }
        return Err(schema_mismatch());
    }

    if table_field.data_type() == input_field.data_type() {
        return Ok(());
    }

    match (table_field.data_type(), input_field.data_type()) {
        (ArrowDataType::Struct(table_fields), ArrowDataType::Struct(input_fields)) => {
            for input_child in input_fields {
                match find_field_case_insensitive(table_fields, input_child.name())? {
                    Some(table_child) => {
                        validate_field_compatibility(
                            table_child,
                            input_child.as_ref(),
                            &format!("{path}.{}", input_child.name()),
                        )?;
                    }
                    None => {
                        return Err(DataFusionError::Plan(format!(
                            "Field '{path}.{}' not found in table schema. Use mergeSchema=true to allow schema evolution.",
                            input_child.name()
                        )));
                    }
                }
            }
            Ok(())
        }
        (ArrowDataType::List(table_elem), ArrowDataType::List(input_elem))
        | (ArrowDataType::LargeList(table_elem), ArrowDataType::LargeList(input_elem))
        | (ArrowDataType::ListView(table_elem), ArrowDataType::ListView(input_elem))
        | (ArrowDataType::LargeListView(table_elem), ArrowDataType::LargeListView(input_elem)) => {
            validate_field_compatibility(
                table_elem.as_ref(),
                input_elem.as_ref(),
                &format!("{path}[]"),
            )
        }
        (
            ArrowDataType::FixedSizeList(table_elem, table_len),
            ArrowDataType::FixedSizeList(input_elem, input_len),
        ) if table_len == input_len => validate_field_compatibility(
            table_elem.as_ref(),
            input_elem.as_ref(),
            &format!("{path}[]"),
        ),
        (ArrowDataType::Map(table_kv, _), ArrowDataType::Map(input_kv, _)) => {
            if let (ArrowDataType::Struct(table_entries), ArrowDataType::Struct(input_entries)) =
                (table_kv.data_type(), input_kv.data_type())
                && let (Some(t_key), Some(t_val), Some(i_key), Some(i_val)) = (
                    table_entries.first(),
                    table_entries.get(1),
                    input_entries.first(),
                    input_entries.get(1),
                )
            {
                validate_field_compatibility(
                    t_key.as_ref(),
                    i_key.as_ref(),
                    &format!("{path}.key"),
                )?;
                validate_field_compatibility(
                    t_val.as_ref(),
                    i_val.as_ref(),
                    &format!("{path}.value"),
                )?;
                return Ok(());
            }
            Err(schema_mismatch())
        }
        _ => {
            if DeltaTypeConverter::validate_cast_safety(
                input_field.data_type(),
                table_field.data_type(),
                path,
            )
            .is_err()
            {
                return Err(schema_mismatch());
            }
            Ok(())
        }
    }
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
