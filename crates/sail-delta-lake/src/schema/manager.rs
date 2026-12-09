// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, Fields as ArrowFields,
};
use indexmap::IndexSet;
use sail_common::spec::SPARK_METADATA_JSON_KEY;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::CatalogTableColumnIdentity;
use sail_common_datafusion::variant::is_variant_storage_field;

use super::delta_col_eq;
use super::mapping::{
    annotate_new_fields_for_column_mapping, annotate_schema_for_overwrite, compute_max_column_id,
};
use crate::spec::{
    ArrayType, CheckpointPolicy, ColumnMappingMode, ColumnMetadataKey, DataType,
    DeltaError as DeltaTableError, DeltaResult, MapType, Metadata, MetadataValue, PrimitiveType,
    Protocol, StructField, StructType, TableFeature, TableProperties, contains_timestampntz,
    contains_variant,
};

/// Check if a Delta StructType schema contains any columns with generation expressions.
pub fn schema_has_generated_columns(schema: &StructType) -> bool {
    schema.fields().any(|f| {
        f.get_config_value(&ColumnMetadataKey::GenerationExpression)
            .is_some()
    })
}

/// Check if a Delta StructType schema contains any columns with current default expressions.
pub fn schema_has_column_defaults(schema: &StructType) -> bool {
    schema.fields().any(|f| {
        f.get_config_value(&ColumnMetadataKey::CurrentDefault)
            .is_some()
    })
}

/// Check if a Delta metadata configuration contains table CHECK constraints.
pub fn configuration_has_check_constraints(configuration: &HashMap<String, String>) -> bool {
    configuration
        .keys()
        .any(|key| is_check_constraint_property(key))
}

pub(crate) fn is_check_constraint_property(key: &str) -> bool {
    const PREFIX: &str = "delta.constraints.";
    key.len() > PREFIX.len()
        && key
            .get(..PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
}

pub fn schema_has_identity_columns(schema: &StructType) -> bool {
    schema.fields().any(|f| {
        f.get_config_value(&ColumnMetadataKey::IdentityStart)
            .is_some()
            && f.get_config_value(&ColumnMetadataKey::IdentityStep)
                .is_some()
            && f.get_config_value(&ColumnMetadataKey::IdentityAllowExplicitInsert)
                .is_some()
    })
}

fn inject_string_column_metadata(
    schema: StructType,
    expressions: &HashMap<String, String>,
    key: ColumnMetadataKey,
) -> StructType {
    let metadata_key = key.as_ref();
    let fields = schema.into_fields().map(|field| {
        let Some((_, expr)) = expressions
            .iter()
            .find(|(k, _)| delta_col_eq(k, &field.name))
        else {
            return field;
        };
        if matches!(
            field.metadata.get(metadata_key),
            Some(MetadataValue::String(existing)) if existing == expr
        ) {
            return field;
        }
        let StructField {
            name,
            data_type,
            nullable,
            mut metadata,
        } = field;
        metadata.insert(
            metadata_key.to_string(),
            MetadataValue::String(expr.clone()),
        );
        StructField {
            name,
            data_type,
            nullable,
            metadata,
        }
    });
    StructType::new_unchecked(fields)
}

pub(crate) fn inject_generation_expressions(
    schema: StructType,
    generation_expressions: &HashMap<String, String>,
) -> StructType {
    inject_string_column_metadata(
        schema,
        generation_expressions,
        ColumnMetadataKey::GenerationExpression,
    )
}

pub(crate) fn inject_default_expressions(
    schema: StructType,
    default_expressions: &HashMap<String, String>,
) -> StructType {
    inject_string_column_metadata(
        schema,
        default_expressions,
        ColumnMetadataKey::CurrentDefault,
    )
}

pub(crate) fn inject_identity_columns(
    schema: StructType,
    identity_columns: &HashMap<String, CatalogTableColumnIdentity>,
) -> StructType {
    let fields = schema.into_fields().map(|field| {
        if let Some((_, identity)) = identity_columns
            .iter()
            .find(|(k, _)| delta_col_eq(k, &field.name))
        {
            let StructField {
                name,
                data_type,
                nullable,
                mut metadata,
            } = field;
            metadata.insert(
                ColumnMetadataKey::IdentityStart.as_ref().to_string(),
                MetadataValue::Number(identity.start),
            );
            metadata.insert(
                ColumnMetadataKey::IdentityStep.as_ref().to_string(),
                MetadataValue::Number(identity.step),
            );
            metadata.insert(
                ColumnMetadataKey::IdentityAllowExplicitInsert
                    .as_ref()
                    .to_string(),
                MetadataValue::Boolean(identity.allow_explicit_insert),
            );
            if let Some(high_water_mark) = identity.high_water_mark {
                metadata.insert(
                    ColumnMetadataKey::IdentityHighWaterMark
                        .as_ref()
                        .to_string(),
                    MetadataValue::Number(high_water_mark),
                );
            }
            StructField {
                name,
                data_type,
                nullable,
                metadata,
            }
        } else {
            field
        }
    });
    StructType::new_unchecked(fields)
}

/// Evolve table schema and update metadata according to column mapping mode.
pub fn evolve_schema(
    existing: &StructType,
    candidate: &StructType,
    metadata: &Metadata,
    mode: ColumnMappingMode,
) -> DeltaResult<(StructType, Metadata)> {
    let updated = if matches!(mode, ColumnMappingMode::Name | ColumnMappingMode::Id) {
        let next_id = metadata
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or_else(|| compute_max_column_id(existing));

        let (annotated, last_id) =
            annotate_new_fields_for_column_mapping(existing, candidate, next_id + 1);

        let meta_with_schema = metadata.clone().with_schema(&annotated)?;
        let meta_with_max = meta_with_schema.add_config_key(
            "delta.columnMapping.maxColumnId".to_string(),
            last_id.to_string(),
        );
        (annotated, meta_with_max)
    } else {
        let meta = metadata.clone().with_schema(candidate)?;
        (candidate.clone(), meta)
    };
    Ok(updated)
}

pub(crate) fn is_implicit_write_column_feature_key(key: &str) -> bool {
    key == ColumnMetadataKey::GenerationExpression.as_ref()
        || key == ColumnMetadataKey::CurrentDefault.as_ref()
        || key == ColumnMetadataKey::ExistsDefault.as_ref()
        || key == ColumnMetadataKey::TypeChanges.as_ref()
        || key == ColumnMetadataKey::IdentityStart.as_ref()
        || key == ColumnMetadataKey::IdentityStep.as_ref()
        || key == ColumnMetadataKey::IdentityHighWaterMark.as_ref()
        || key == ColumnMetadataKey::IdentityAllowExplicitInsert.as_ref()
        || key.starts_with("delta.identity.")
}

pub(crate) fn strip_implicit_column_features_arrow_field(field: &ArrowField) -> ArrowField {
    fn strip_data_type(data_type: &ArrowDataType) -> ArrowDataType {
        match data_type {
            ArrowDataType::Struct(fields) => ArrowDataType::Struct(
                fields
                    .iter()
                    .map(|f| Arc::new(strip_implicit_column_features_arrow_field(f.as_ref())))
                    .collect::<ArrowFields>(),
            ),
            ArrowDataType::List(elem) => ArrowDataType::List(Arc::new(
                strip_implicit_column_features_arrow_field(elem.as_ref()),
            )),
            ArrowDataType::LargeList(elem) => ArrowDataType::LargeList(Arc::new(
                strip_implicit_column_features_arrow_field(elem.as_ref()),
            )),
            ArrowDataType::ListView(elem) => ArrowDataType::ListView(Arc::new(
                strip_implicit_column_features_arrow_field(elem.as_ref()),
            )),
            ArrowDataType::LargeListView(elem) => ArrowDataType::LargeListView(Arc::new(
                strip_implicit_column_features_arrow_field(elem.as_ref()),
            )),
            ArrowDataType::FixedSizeList(elem, len) => ArrowDataType::FixedSizeList(
                Arc::new(strip_implicit_column_features_arrow_field(elem.as_ref())),
                *len,
            ),
            ArrowDataType::Map(entries, sorted) => ArrowDataType::Map(
                Arc::new(strip_implicit_column_features_arrow_field(entries.as_ref())),
                *sorted,
            ),
            ArrowDataType::Dictionary(key, val) => {
                ArrowDataType::Dictionary(key.clone(), Box::new(strip_data_type(val)))
            }
            ArrowDataType::RunEndEncoded(run_ends, values) => ArrowDataType::RunEndEncoded(
                Arc::clone(run_ends),
                Arc::new(strip_implicit_column_features_arrow_field(values.as_ref())),
            ),
            other => other.clone(),
        }
    }

    let cleaned_type = if is_variant_storage_field(field) {
        field.data_type().clone()
    } else {
        strip_data_type(field.data_type())
    };
    let mut cleaned = if &cleaned_type != field.data_type() {
        field.clone().with_data_type(cleaned_type)
    } else {
        field.clone()
    };
    if !cleaned.metadata().is_empty() {
        let mut meta = cleaned.metadata().clone();
        let prev_len = meta.len();
        meta.retain(|k, _| !is_implicit_write_column_feature_key(k));
        let mut changed = meta.len() != prev_len;
        if let Some(spark_json) = meta.get(SPARK_METADATA_JSON_KEY)
            && let Ok(serde_json::Value::Object(mut obj)) =
                serde_json::from_str::<serde_json::Value>(spark_json)
        {
            let obj_len = obj.len();
            obj.retain(|k, _| !is_implicit_write_column_feature_key(k));
            if obj.len() != obj_len {
                changed = true;
                if obj.is_empty() {
                    meta.remove(SPARK_METADATA_JSON_KEY);
                } else if let Ok(serialized) =
                    serde_json::to_string(&serde_json::Value::Object(obj))
                {
                    meta.insert(SPARK_METADATA_JSON_KEY.to_string(), serialized);
                }
            }
        }
        if changed {
            cleaned = cleaned.with_metadata(meta);
        }
    }
    cleaned
}

/// Strip DDL-only column feature metadata (`delta.generationExpression`, `CURRENT_DEFAULT`,
/// `EXISTS_DEFAULT`, `delta.identity.*`, `delta.typeChanges`) from an implicit query-derived
/// write or `overwriteSchema = true` schema while preserving `"delta.invariants"`, `"comment"`,
/// and `DataType::Variant`.
pub fn strip_implicit_write_column_feature_metadata(schema: &StructType) -> StructType {
    fn strip_field(field: &StructField) -> StructField {
        let data_type = strip_type(field.data_type());
        let mut metadata = field.metadata().clone();
        metadata.retain(|k, _| !is_implicit_write_column_feature_key(k));
        StructField {
            name: field.name().clone(),
            data_type,
            nullable: field.is_nullable(),
            metadata,
        }
    }

    fn strip_type(data_type: &DataType) -> DataType {
        match data_type {
            DataType::Struct(st) => DataType::Struct(Box::new(StructType::new_unchecked(
                st.fields().map(strip_field),
            ))),
            DataType::Array(arr) => DataType::Array(Box::new(ArrayType::new(
                strip_type(arr.element_type()),
                arr.contains_null(),
            ))),
            DataType::Map(map) => DataType::Map(Box::new(MapType::new(
                strip_type(map.key_type()),
                strip_type(map.value_type()),
                map.value_contains_null(),
            ))),
            other => other.clone(),
        }
    }

    StructType::new_unchecked(schema.fields().map(strip_field))
}

/// Replace table schema for `overwriteSchema = true`, stripping implicit DDL column features,
/// reusing column-mapping `(id, physicalName)` only for unchanged-type fields while keeping
/// `maxColumnId` monotonic and `metadata.configuration()` (`delta.constraints.*`) intact.
pub fn overwrite_table_schema(
    existing: &StructType,
    candidate: &StructType,
    metadata: &Metadata,
    mode: ColumnMappingMode,
) -> DeltaResult<(StructType, Metadata)> {
    let cleaned = strip_implicit_write_column_feature_metadata(candidate);
    if matches!(mode, ColumnMappingMode::Name | ColumnMappingMode::Id) {
        let base_max = metadata
            .configuration()
            .get("delta.columnMapping.maxColumnId")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0)
            .max(compute_max_column_id(existing));
        let (annotated, last_id) = annotate_schema_for_overwrite(existing, &cleaned, base_max + 1);
        let new_max = base_max.max(last_id);
        let meta_with_schema = metadata.clone().with_schema(&annotated)?;
        let meta_with_max = meta_with_schema.add_config_key(
            "delta.columnMapping.maxColumnId".to_string(),
            new_max.to_string(),
        );
        Ok((annotated, meta_with_max))
    } else {
        let meta = metadata.clone().with_schema(&cleaned)?;
        Ok((cleaned, meta))
    }
}

/// Auto-upgrade protocol during implicit write metadata updates (`mergeSchema = true` /
/// `overwriteSchema = true`) strictly for `VariantType` / `VariantShreddingPreview` (or stable
/// `VariantShredding` when explicitly requested), never auto-enabling `timestampNtz`.
pub fn protocol_for_implicit_metadata_update(
    existing: &Protocol,
    metadata: &Metadata,
) -> DeltaResult<(Protocol, bool)> {
    let schema = metadata.parse_schema()?;
    let has_variant = contains_variant(schema.fields());
    if !has_variant {
        return Ok((existing.clone(), false));
    }
    let needs_variant = !crate::transaction::PROTOCOL.supports_variant_schema(existing);
    let table_properties = TableProperties::from(metadata.configuration().iter());
    let needs_shredding = table_properties.enable_variant_shredding()
        && !crate::transaction::PROTOCOL.supports_variant_shredding(existing);
    if !needs_variant && !needs_shredding {
        return Ok((existing.clone(), false));
    }

    let explicit = explicit_table_features(metadata.configuration())?;
    let mut reader_features = IndexSet::new();
    let mut writer_features = IndexSet::new();
    if needs_variant {
        enable_variant_type_features_for_schema(
            &mut reader_features,
            &mut writer_features,
            &explicit,
        );
    }
    if needs_shredding {
        if explicit.contains(&TableFeature::VariantShredding) {
            enable_variant_shredding_feature(
                &mut reader_features,
                &mut writer_features,
                TableFeature::VariantShredding,
            );
        } else {
            enable_variant_shredding_feature(
                &mut reader_features,
                &mut writer_features,
                TableFeature::VariantShreddingPreview,
            );
        }
    }
    let desired = Protocol::new(
        3,
        7,
        Some(reader_features.into_iter().collect()),
        Some(writer_features.into_iter().collect()),
    );
    let merged = existing
        .merge_upgrade_requirements(&desired)
        .normalize_for_alter();
    let upgraded = merged != *existing;
    Ok((merged, upgraded))
}

pub(crate) fn canonicalize_partition_columns(
    schema: &StructType,
    partition_columns: Vec<String>,
) -> DeltaResult<Vec<String>> {
    let mut resolved_partition_columns = Vec::with_capacity(partition_columns.len());
    for partition_column in partition_columns {
        let mut matches = schema
            .fields()
            .filter(|field| spark_case_insensitive_name_eq(field.name(), &partition_column));
        let field = matches.next().ok_or_else(|| {
            DeltaTableError::schema(format!(
                "partition column `{partition_column}` is not present in the table schema"
            ))
        })?;
        if matches.next().is_some() {
            return Err(DeltaTableError::schema(format!(
                "partition column `{partition_column}` is ambiguous under case-insensitive resolution"
            )));
        }
        if matches!(field.data_type(), DataType::Variant(_)) {
            return Err(DeltaTableError::schema(format!(
                "VARIANT column `{}` cannot be used as a partition column",
                field.name()
            )));
        }
        if matches!(field.data_type(), DataType::Primitive(PrimitiveType::Void)) {
            return Err(DeltaTableError::schema(format!(
                "[DELTA_CANNOT_WRITE_EMPTY_SCHEMA] VOID column `{}` cannot be used as a partition column",
                field.name()
            )));
        }
        resolved_partition_columns.push(field.name().to_string());
    }
    Ok(resolved_partition_columns)
}

/// Build Metadata for table creation from an existing kernel StructType.
pub fn metadata_for_create_with_struct_type(
    schema: StructType,
    partition_columns: Vec<String>,
    created_time: i64,
    mut configuration: HashMap<String, String>,
) -> DeltaResult<Metadata> {
    let resolved_partition_columns = canonicalize_partition_columns(&schema, partition_columns)?;
    Metadata::try_new(
        None,
        configuration.remove("comment"),
        schema,
        resolved_partition_columns,
        created_time,
        configuration,
    )
}

/// Build Protocol for a new table's metadata action by deriving required features from schema
/// and configuration.
pub fn protocol_for_metadata(metadata: &Metadata) -> DeltaResult<Protocol> {
    protocol_for_metadata_with_base(metadata, None)
}

/// Build Protocol for a metadata action, validating and merging any explicit
/// `delta.minReaderVersion` / `delta.minWriterVersion` properties against `existing_protocol`
/// (or the derived protocol when creating a new table).
pub fn protocol_for_metadata_with_base(
    metadata: &Metadata,
    existing_protocol: Option<&Protocol>,
) -> DeltaResult<Protocol> {
    let configuration = metadata.configuration();
    let table_properties = TableProperties::from(configuration.iter());
    let schema = metadata.parse_schema()?;
    let enable_column_mapping = table_properties
        .column_mapping_mode
        .is_some_and(|mode| !matches!(mode, ColumnMappingMode::None));

    let derived = derive_protocol_for_features(
        ProtocolFeatureInputs {
            enable_column_mapping,
            enable_timestamp_ntz: contains_timestampntz(schema.fields()),
            enable_in_commit_timestamps: table_properties.enable_in_commit_timestamps(),
            enable_generated_columns: schema_has_generated_columns(&schema),
            enable_column_defaults: schema_has_column_defaults(&schema),
            enable_identity_columns: schema_has_identity_columns(&schema),
            enable_variant: contains_variant(schema.fields()),
            existing_table: existing_protocol.is_some(),
        },
        configuration,
    )?;
    apply_protocol_version_properties(derived, existing_protocol, configuration)
}

/// Returns `true` if `key` is a Delta protocol directive property (`delta.minReaderVersion`,
/// `delta.minWriterVersion`, or `delta.feature.*`) that belongs to the protocol action rather
/// than `metaData.configuration`.
pub(crate) fn is_delta_protocol_property(key: &str) -> bool {
    key.eq_ignore_ascii_case("delta.minReaderVersion")
        || key.eq_ignore_ascii_case("delta.minWriterVersion")
        || strip_delta_feature_prefix(key).is_some()
}

/// Removes protocol version and table-feature directive properties from `metadata.configuration`.
pub(crate) fn strip_protocol_properties(mut metadata: Metadata) -> Metadata {
    let protocol_keys: Vec<String> = metadata
        .configuration()
        .keys()
        .filter(|key| is_delta_protocol_property(key))
        .cloned()
        .collect();
    for key in protocol_keys {
        metadata = metadata.remove_config_key(&key);
    }
    metadata
}

/// Computes the effective protocol for an existing table after a metadata update (`ALTER` or
/// `REPLACE`).
///
/// Must be called BEFORE [`strip_protocol_properties`] so explicit `delta.minReaderVersion`,
/// `delta.minWriterVersion`, and `delta.feature.*` directives are visible in
/// `metadata.configuration()`.
///
/// Returns `(protocol, upgraded)` where `upgraded` is `true` iff a new `Protocol` action must
/// be emitted in the commit.
pub(crate) fn protocol_for_existing_table(
    existing: &Protocol,
    metadata: &Metadata,
) -> DeltaResult<(Protocol, bool)> {
    let configuration = metadata.configuration();
    let has_explicit_min_version = configuration.keys().any(|key| {
        key.eq_ignore_ascii_case("delta.minReaderVersion")
            || key.eq_ignore_ascii_case("delta.minWriterVersion")
    });
    let desired = protocol_for_metadata_with_base(metadata, Some(existing))?;
    let desired = avoid_stable_type_widening_auto_upgrade_for_preview_tables(
        existing,
        &desired,
        configuration,
    );
    if !has_explicit_min_version && protocol_satisfies_features(existing, &desired) {
        return Ok((existing.clone(), false));
    }
    let merged = existing
        .merge_upgrade_requirements(&desired)
        .normalize_for_alter();
    let upgraded = merged != *existing;
    Ok((merged, upgraded))
}

fn protocol_satisfies_features(existing: &Protocol, required: &Protocol) -> bool {
    let (existing_readers, existing_writers) = existing.table_features_for_upgrade();
    let (required_readers, required_writers) = required.table_features_for_upgrade();
    required_readers
        .iter()
        .all(|feature| existing_readers.contains(feature))
        && required_writers
            .iter()
            .all(|feature| existing_writers.contains(feature))
}

fn protocol_without_feature(protocol: &Protocol, feature: TableFeature) -> Protocol {
    let reader_features = protocol.reader_features().map(|features| {
        features
            .iter()
            .filter(|item| **item != feature)
            .cloned()
            .collect::<Vec<_>>()
    });
    let writer_features = protocol.writer_features().map(|features| {
        features
            .iter()
            .filter(|item| **item != feature)
            .cloned()
            .collect::<Vec<_>>()
    });
    Protocol::new(
        protocol.min_reader_version(),
        protocol.min_writer_version(),
        reader_features,
        writer_features,
    )
}

fn avoid_stable_type_widening_auto_upgrade_for_preview_tables(
    existing: &Protocol,
    desired: &Protocol,
    configuration: &HashMap<String, String>,
) -> Protocol {
    let existing_supports_preview = existing.has_reader_feature(&TableFeature::TypeWideningPreview)
        || existing.has_writer_feature(&TableFeature::TypeWideningPreview);
    let stable_explicitly_requested = configuration
        .keys()
        .any(|key| key.eq_ignore_ascii_case("delta.feature.typeWidening"));

    let desired = if existing_supports_preview && !stable_explicitly_requested {
        protocol_without_feature(desired, TableFeature::TypeWidening)
    } else {
        desired.clone()
    };
    preserve_existing_variant_features(existing, &desired, configuration)
}

fn preserve_existing_variant_features(
    existing: &Protocol,
    desired: &Protocol,
    configuration: &HashMap<String, String>,
) -> Protocol {
    let explicitly_requested = |feature: &str| {
        configuration
            .keys()
            .any(|key| key.eq_ignore_ascii_case(feature))
    };
    let mut desired = desired.clone();
    if existing.has_reader_feature(&TableFeature::VariantTypePreview)
        && !explicitly_requested("delta.feature.variantType")
        && !explicitly_requested("delta.feature.variantShredding")
    {
        desired = protocol_without_feature(&desired, TableFeature::VariantType);
    }
    // Existing stable shredding must not acquire the default preview feature on metadata updates.
    if existing.has_reader_feature(&TableFeature::VariantShredding)
        && !explicitly_requested("delta.feature.variantShredding-preview")
    {
        desired = protocol_without_feature(&desired, TableFeature::VariantShreddingPreview);
    }
    desired
}

fn enable_legacy_writer_features(writer_features: &mut IndexSet<TableFeature>) {
    writer_features.insert(TableFeature::AppendOnly);
    writer_features.insert(TableFeature::Invariants);
}

fn enable_variant_type_feature(
    reader_features: &mut IndexSet<TableFeature>,
    writer_features: &mut IndexSet<TableFeature>,
    feature: TableFeature,
) {
    reader_features.insert(feature.clone());
    writer_features.insert(feature);
}

fn enable_variant_type_features_for_schema(
    reader_features: &mut IndexSet<TableFeature>,
    writer_features: &mut IndexSet<TableFeature>,
    explicit_features: &[TableFeature],
) {
    let feature = if explicit_features.contains(&TableFeature::VariantTypePreview)
        && !explicit_features.contains(&TableFeature::VariantType)
    {
        TableFeature::VariantTypePreview
    } else {
        TableFeature::VariantType
    };
    enable_variant_type_feature(reader_features, writer_features, feature);
}

fn has_variant_shredding_feature(
    reader_features: &IndexSet<TableFeature>,
    writer_features: &IndexSet<TableFeature>,
) -> bool {
    reader_features
        .iter()
        .chain(writer_features)
        .any(|feature| {
            matches!(
                feature,
                TableFeature::VariantShredding | TableFeature::VariantShreddingPreview
            )
        })
}

fn enable_variant_shredding_feature(
    reader_features: &mut IndexSet<TableFeature>,
    writer_features: &mut IndexSet<TableFeature>,
    feature: TableFeature,
) {
    if feature == TableFeature::VariantShredding {
        enable_variant_type_feature(reader_features, writer_features, TableFeature::VariantType);
    }
    reader_features.insert(feature.clone());
    writer_features.insert(feature);
}

const DELTA_FEATURE_PREFIX: &str = "delta.feature.";

fn strip_delta_feature_prefix(key: &str) -> Option<&str> {
    key.as_bytes()
        .get(..DELTA_FEATURE_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(DELTA_FEATURE_PREFIX.as_bytes()))
        .then(|| key.get(DELTA_FEATURE_PREFIX.len()..))
        .flatten()
}

fn explicit_table_features(
    configuration: &HashMap<String, String>,
) -> DeltaResult<Vec<TableFeature>> {
    let mut features = Vec::new();
    for (key, value) in configuration {
        if let Some(name) = strip_delta_feature_prefix(key) {
            let status = value.to_ascii_lowercase();
            if status != "supported" && status != "enabled" {
                return Err(DeltaTableError::generic(format!(
                    "invalid value `{value}` for table feature property `{key}`; \
                     expected \"supported\" or \"enabled\"",
                )));
            }
            let feature = TableFeature::parse_str_name(name).map_err(|_| {
                DeltaTableError::generic(format!(
                    "unknown table feature `{name}` in `{key}` = `{value}`; \
                     check for typos in the feature name",
                ))
            })?;
            features.push(feature);
        }
    }
    Ok(features)
}

fn parse_protocol_version_property(
    configuration: &HashMap<String, String>,
    canonical_key: &str,
    maximum: i32,
) -> DeltaResult<Option<i32>> {
    let value = configuration.get(canonical_key).or_else(|| {
        configuration
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(canonical_key))
            .min_by(|(left, _), (right, _)| left.cmp(right))
            .map(|(_, value)| value)
    });
    let Some(value) = value else {
        return Ok(None);
    };
    value
        .parse::<i32>()
        .ok()
        .filter(|version| (1..=maximum).contains(version))
        .map(Some)
        .ok_or_else(|| {
            DeltaTableError::generic(format!(
                "invalid value for {canonical_key}: expected integer from 1 to {maximum}"
            ))
        })
}

fn apply_protocol_version_properties(
    derived: Protocol,
    existing_protocol: Option<&Protocol>,
    configuration: &HashMap<String, String>,
) -> DeltaResult<Protocol> {
    let requested_reader =
        parse_protocol_version_property(configuration, "delta.minReaderVersion", 3)?;
    let requested_writer =
        parse_protocol_version_property(configuration, "delta.minWriterVersion", 7)?;
    if requested_reader.is_none() && requested_writer.is_none() {
        return Ok(derived);
    }
    let base_reader = existing_protocol
        .map(Protocol::min_reader_version)
        .unwrap_or_else(|| derived.min_reader_version());
    let base_writer = existing_protocol
        .map(Protocol::min_writer_version)
        .unwrap_or_else(|| derived.min_writer_version());
    let reader_version = requested_reader.unwrap_or(base_reader);
    let writer_version = requested_writer.unwrap_or(base_writer);
    // Validate the requested pair before merging can hide an invalid reader/writer dependency.
    if reader_version >= 3 && writer_version < 7 {
        return Err(DeltaTableError::generic(
            "minReaderVersion 3 requires minWriterVersion 7",
        ));
    }
    let version_requirements = Protocol::new(
        reader_version,
        writer_version,
        (reader_version >= 3).then(Vec::new),
        (writer_version >= 7).then(Vec::new),
    );
    let merged = derived.merge_upgrade_requirements(&version_requirements);
    if existing_protocol.is_none() {
        Ok(merged.normalize_for_alter())
    } else {
        Ok(merged)
    }
}

/// Build Protocol for a create/write path based on required table features.
///
/// In addition to the explicitly toggled features, this function scans the table
/// `configuration` for `delta.feature.<name> = "supported"` and
/// `delta.minReaderVersion` / `delta.minWriterVersion` entries and includes
/// the corresponding protocol requirements.
pub fn protocol_for_create(
    enable_column_mapping: bool,
    enable_timestamp_ntz: bool,
    enable_in_commit_timestamps: bool,
    enable_generated_columns: bool,
    enable_column_defaults: bool,
    enable_identity_columns: bool,
    enable_variant: bool,
    configuration: &HashMap<String, String>,
) -> DeltaResult<Protocol> {
    let derived = derive_protocol_for_features(
        ProtocolFeatureInputs {
            enable_column_mapping,
            enable_timestamp_ntz,
            enable_in_commit_timestamps,
            enable_generated_columns,
            enable_column_defaults,
            enable_identity_columns,
            enable_variant,
            existing_table: false,
        },
        configuration,
    )?;
    apply_protocol_version_properties(derived, None, configuration)
}

struct ProtocolFeatureInputs {
    enable_column_mapping: bool,
    enable_timestamp_ntz: bool,
    enable_in_commit_timestamps: bool,
    enable_generated_columns: bool,
    enable_column_defaults: bool,
    enable_identity_columns: bool,
    enable_variant: bool,
    existing_table: bool,
}

fn derive_protocol_for_features(
    inputs: ProtocolFeatureInputs,
    configuration: &HashMap<String, String>,
) -> DeltaResult<Protocol> {
    let ProtocolFeatureInputs {
        enable_column_mapping,
        enable_timestamp_ntz,
        enable_in_commit_timestamps,
        enable_generated_columns,
        enable_column_defaults,
        enable_identity_columns,
        enable_variant,
        existing_table,
    } = inputs;
    let mut reader_features = IndexSet::new();
    let mut writer_features = IndexSet::new();
    let has_check_constraints = configuration_has_check_constraints(configuration);
    let enable_change_data_feed = configuration
        .get("delta.enableChangeDataFeed")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"));
    let table_properties = TableProperties::from(configuration.iter());
    let explicit_features = explicit_table_features(configuration)?;

    if enable_column_mapping {
        reader_features.insert(TableFeature::ColumnMapping);
        writer_features.insert(TableFeature::ColumnMapping);
    }
    if enable_timestamp_ntz {
        reader_features.insert(TableFeature::TimestampWithoutTimezone);
        writer_features.insert(TableFeature::TimestampWithoutTimezone);
    }
    if enable_in_commit_timestamps {
        writer_features.insert(TableFeature::InCommitTimestamp);
    }
    if enable_generated_columns {
        writer_features.insert(TableFeature::GeneratedColumns);
    }
    if enable_column_defaults {
        writer_features.insert(TableFeature::AllowColumnDefaults);
    }
    if enable_identity_columns {
        writer_features.insert(TableFeature::IdentityColumns);
    }
    if enable_variant {
        enable_variant_type_features_for_schema(
            &mut reader_features,
            &mut writer_features,
            &explicit_features,
        );
    }

    // Extract features from `delta.feature.<name> = "supported"|"enabled"` configuration entries.
    // Unknown feature names always produce an error regardless of value.
    for feature in explicit_features {
        match feature {
            TableFeature::VariantShredding | TableFeature::VariantShreddingPreview => {
                enable_variant_shredding_feature(
                    &mut reader_features,
                    &mut writer_features,
                    feature,
                );
            }
            feature => {
                if feature.is_reader_feature() {
                    reader_features.insert(feature.clone());
                }
                writer_features.insert(feature);
            }
        }
    }

    // `delta.enableVariantShredding = "true"` activates the preview feature unless the
    // table explicitly selected a variant-shredding feature.
    if table_properties.enable_variant_shredding()
        && !has_variant_shredding_feature(&reader_features, &writer_features)
    {
        enable_variant_shredding_feature(
            &mut reader_features,
            &mut writer_features,
            TableFeature::VariantShreddingPreview,
        );
    }

    // `delta.enableDeletionVectors = "true"` implicitly activates DeletionVectors.
    // Setting the metadata property is sufficient—`delta.feature.deletionVectors` is
    // not also required.
    if configuration
        .get("delta.enableDeletionVectors")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        reader_features.insert(TableFeature::DeletionVectors);
        writer_features.insert(TableFeature::DeletionVectors);
    }

    // `delta.enableTypeWidening = "true"` enables the stable TypeWidening feature unless
    // the table explicitly uses the preview feature.
    if table_properties.enable_type_widening() {
        let preview_enabled = reader_features.contains(&TableFeature::TypeWideningPreview)
            || writer_features.contains(&TableFeature::TypeWideningPreview);
        if !preview_enabled {
            reader_features.insert(TableFeature::TypeWidening);
            writer_features.insert(TableFeature::TypeWidening);
        }
    }

    // `delta.enableRowTracking = "true"` activates RowTracking. Both RowTracking and
    // Clustering depend on DomainMetadata (`PROTOCOL.md`).
    if table_properties.enable_row_tracking() {
        writer_features.insert(TableFeature::RowTracking);
    }
    if writer_features.contains(&TableFeature::RowTracking)
        || writer_features.contains(&TableFeature::Clustering)
    {
        writer_features.insert(TableFeature::DomainMetadata);
    }

    // `delta.checkpointPolicy = "v2"` implicitly activates V2Checkpoint
    if table_properties.checkpoint_policy() == CheckpointPolicy::V2 {
        reader_features.insert(TableFeature::V2Checkpoint);
        writer_features.insert(TableFeature::V2Checkpoint);
    }

    if existing_table {
        if table_properties.append_only() {
            writer_features.insert(TableFeature::AppendOnly);
        }
        if has_check_constraints {
            writer_features.insert(TableFeature::CheckConstraints);
        }
        if enable_change_data_feed {
            writer_features.insert(TableFeature::ChangeDataFeed);
        }
        if reader_features.is_empty() && writer_features.is_empty() {
            return Ok(Protocol::new(1, 1, None, None));
        }
        let min_reader_version = if reader_features.is_empty() { 1 } else { 3 };
        let reader_features =
            (min_reader_version == 3).then(|| reader_features.into_iter().collect());
        return Ok(Protocol::new(
            min_reader_version,
            7,
            reader_features,
            Some(writer_features.into_iter().collect()),
        ));
    }

    // appendOnly is a legacy writer-v2 feature. On new tables, it is listed explicitly only
    // when another requirement already places the table on the writer-v7 table-features protocol.
    if table_properties.append_only()
        && (!reader_features.is_empty() || !writer_features.is_empty())
    {
        writer_features.insert(TableFeature::AppendOnly);
    }

    if has_check_constraints && !writer_features.is_empty() {
        writer_features.insert(TableFeature::CheckConstraints);
    }

    if reader_features.is_empty() && writer_features.is_empty() {
        let min_writer_version = if enable_change_data_feed {
            4
        } else if has_check_constraints {
            3
        } else {
            2
        };
        return Ok(Protocol::new(1, min_writer_version, None, None));
    }

    if enable_change_data_feed {
        writer_features.insert(TableFeature::ChangeDataFeed);
    }
    enable_legacy_writer_features(&mut writer_features);

    let min_reader_version = if reader_features.is_empty() { 1 } else { 3 };
    let reader_features = (min_reader_version == 3).then(|| reader_features.into_iter().collect());

    Ok(Protocol::new(
        min_reader_version,
        7,
        reader_features,
        Some(writer_features.into_iter().collect()),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::{metadata_for_create_with_struct_type, protocol_for_create, protocol_for_metadata};
    use crate::spec::{
        ColumnMetadataKey, DataType, DeltaResult, Metadata, StructField, StructType, TableFeature,
    };

    #[test]
    fn metadata_for_create_rejects_invalid_partition_columns() -> DeltaResult<()> {
        let cases = [
            (
                "missing column",
                StructType::try_new([StructField::nullable("id", DataType::INTEGER)])?,
                "missing",
                "partition column `missing` is not present in the table schema",
            ),
            (
                "ASCII case-insensitive ambiguity",
                StructType::try_new([
                    StructField::nullable("Category", DataType::STRING),
                    StructField::nullable("category", DataType::STRING),
                ])?,
                "CATEGORY",
                "partition column `CATEGORY` is ambiguous under case-insensitive resolution",
            ),
            (
                "Greek sigma case-insensitive ambiguity",
                StructType::try_new([
                    StructField::nullable("ΣDate", DataType::DATE),
                    StructField::nullable("ςDate", DataType::DATE),
                ])?,
                "σdate",
                "partition column `σdate` is ambiguous under case-insensitive resolution",
            ),
        ];

        for (case, schema, partition_column, expected_message) in cases {
            let result = metadata_for_create_with_struct_type(
                schema,
                vec![partition_column.to_string()],
                0,
                HashMap::new(),
            );
            assert!(
                matches!(&result, Err(error) if error.to_string().contains(expected_message)),
                "{case}: expected {expected_message:?}, got {result:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn protocol_for_create_treats_in_commit_timestamp_as_writer_only() -> DeltaResult<()> {
        let protocol = protocol_for_create(
            false,
            false,
            true,
            false,
            false,
            false,
            false,
            &HashMap::new(),
        )?;
        assert_eq!(protocol.min_reader_version(), 1);
        assert_eq!(protocol.min_writer_version(), 7);
        assert_eq!(protocol.reader_features(), None);
        assert!(protocol.has_writer_feature(&TableFeature::InCommitTimestamp));
        assert!(protocol.has_writer_feature(&TableFeature::AppendOnly));
        assert!(protocol.has_writer_feature(&TableFeature::Invariants));
        Ok(())
    }

    #[test]
    fn protocol_for_create_extracts_explicit_table_features() -> DeltaResult<()> {
        let cases = [
            (
                "deprecated enabled status",
                &[("delta.feature.v2Checkpoint", "enabled")] as &[(&str, &str)],
                TableFeature::V2Checkpoint,
                true,
            ),
            (
                "supported reader-writer feature",
                &[("delta.feature.v2Checkpoint", "supported")],
                TableFeature::V2Checkpoint,
                true,
            ),
            (
                "supported writer-only feature",
                &[
                    ("delta.appendOnly", "true"),
                    ("delta.feature.appendOnly", "supported"),
                ],
                TableFeature::AppendOnly,
                false,
            ),
        ];

        for (case, properties, feature, is_reader_feature) in cases {
            let configuration = properties
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
                .collect::<HashMap<_, _>>();
            let protocol = protocol_for_create(
                false,
                false,
                false,
                false,
                false,
                false,
                false,
                &configuration,
            )?;

            assert_eq!(
                protocol.min_reader_version(),
                if is_reader_feature { 3 } else { 1 },
                "{case}"
            );
            assert_eq!(protocol.min_writer_version(), 7, "{case}");
            assert_eq!(
                protocol.reader_features().is_some(),
                is_reader_feature,
                "{case}"
            );

            let reader_features = protocol.reader_features().unwrap_or(&[]);
            let writer_features = protocol.writer_features().unwrap_or(&[]);
            let reader_feature_set = reader_features.iter().cloned().collect::<HashSet<_>>();
            let writer_feature_set = writer_features.iter().cloned().collect::<HashSet<_>>();
            let expected_reader_features = if is_reader_feature {
                HashSet::from([feature.clone()])
            } else {
                HashSet::new()
            };
            let mut expected_writer_features =
                HashSet::from([TableFeature::AppendOnly, TableFeature::Invariants]);
            expected_writer_features.insert(feature);

            assert_eq!(
                reader_features.len(),
                expected_reader_features.len(),
                "{case}"
            );
            assert_eq!(
                writer_features.len(),
                expected_writer_features.len(),
                "{case}"
            );
            assert_eq!(reader_feature_set, expected_reader_features, "{case}");
            assert_eq!(writer_feature_set, expected_writer_features, "{case}");
        }
        Ok(())
    }

    #[test]
    fn protocol_for_create_activates_variant_type_from_schema() -> DeltaResult<()> {
        let protocol = protocol_for_create(
            false,
            false,
            false,
            false,
            false,
            false,
            true,
            &HashMap::new(),
        )?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::VariantType));
        Ok(())
    }

    #[test]
    fn protocol_for_create_activates_check_constraints_from_configuration() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.constraints.positive_id".to_string(),
            "id > 0".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 1);
        assert_eq!(protocol.min_writer_version(), 3);
        assert_eq!(protocol.reader_features(), None);
        assert_eq!(protocol.writer_features(), None);
        Ok(())
    }

    #[test]
    fn protocol_for_create_adds_check_constraints_to_writer_features() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.constraints.positive_id".to_string(),
            "id > 0".to_string(),
        );
        config.insert("delta.checkpointPolicy".to_string(), "v2".to_string());
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::V2Checkpoint));
        assert!(protocol.has_writer_feature(&TableFeature::V2Checkpoint));
        assert!(protocol.has_writer_feature(&TableFeature::CheckConstraints));
        Ok(())
    }

    #[test]
    fn protocol_for_create_respects_explicit_preview_variant_type() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.feature.variantType-preview".to_string(),
            "supported".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, true, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::VariantTypePreview));
        assert!(protocol.has_writer_feature(&TableFeature::VariantTypePreview));
        assert!(!protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::AppendOnly));
        assert!(protocol.has_writer_feature(&TableFeature::Invariants));
        Ok(())
    }

    #[test]
    fn protocol_for_create_shredding_property_without_variant() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.enableVariantShredding".to_string(),
            "true".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(!protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_reader_feature(&TableFeature::VariantShreddingPreview));
        assert!(protocol.has_writer_feature(&TableFeature::VariantShreddingPreview));
        assert!(protocol.has_writer_feature(&TableFeature::AppendOnly));
        assert!(protocol.has_writer_feature(&TableFeature::Invariants));
        assert!(!protocol.has_reader_feature(&TableFeature::VariantShredding));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantShredding));
        Ok(())
    }

    #[test]
    fn protocol_for_create_shredding_property_with_variant() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.enableVariantShredding".to_string(),
            "true".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, true, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_reader_feature(&TableFeature::VariantShreddingPreview));
        assert!(protocol.has_writer_feature(&TableFeature::VariantShreddingPreview));
        assert!(!protocol.has_reader_feature(&TableFeature::VariantShredding));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantShredding));
        Ok(())
    }

    #[test]
    fn protocol_for_create_stable_shredding_enforces_variant_type_dependency() -> DeltaResult<()> {
        let cases = [
            ("stable shredding", &[] as &[(&str, &str)], false, false),
            (
                "stable shredding with preview VariantType",
                &[("delta.feature.variantType-preview", "supported")],
                true,
                false,
            ),
            (
                "stable and preview shredding",
                &[("delta.feature.variantShredding-preview", "supported")],
                false,
                true,
            ),
        ];

        for (
            case,
            additional_properties,
            includes_preview_variant_type,
            includes_preview_shredding,
        ) in cases
        {
            let mut configuration = HashMap::from([(
                "delta.feature.variantShredding".to_string(),
                "supported".to_string(),
            )]);
            configuration.extend(
                additional_properties
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
            );
            let protocol = protocol_for_create(
                false,
                false,
                false,
                false,
                false,
                false,
                false,
                &configuration,
            )?;

            assert_eq!(protocol.min_reader_version(), 3, "{case}");
            assert_eq!(protocol.min_writer_version(), 7, "{case}");

            let reader_features = protocol.reader_features().unwrap_or(&[]);
            let writer_features = protocol.writer_features().unwrap_or(&[]);
            let reader_feature_set = reader_features.iter().cloned().collect::<HashSet<_>>();
            let writer_feature_set = writer_features.iter().cloned().collect::<HashSet<_>>();
            let mut expected_reader_features =
                HashSet::from([TableFeature::VariantType, TableFeature::VariantShredding]);
            if includes_preview_variant_type {
                expected_reader_features.insert(TableFeature::VariantTypePreview);
            }
            if includes_preview_shredding {
                expected_reader_features.insert(TableFeature::VariantShreddingPreview);
            }
            let mut expected_writer_features = expected_reader_features.clone();
            expected_writer_features.extend([TableFeature::AppendOnly, TableFeature::Invariants]);

            assert_eq!(
                reader_features.len(),
                expected_reader_features.len(),
                "{case}"
            );
            assert_eq!(
                writer_features.len(),
                expected_writer_features.len(),
                "{case}"
            );
            assert_eq!(reader_feature_set, expected_reader_features, "{case}");
            assert_eq!(writer_feature_set, expected_writer_features, "{case}");
        }
        Ok(())
    }

    #[test]
    fn protocol_for_create_stable_shredding_with_variant() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.enableVariantShredding".to_string(),
            "true".to_string(),
        );
        config.insert(
            "delta.feature.variantShredding".to_string(),
            "supported".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, true, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_reader_feature(&TableFeature::VariantShredding));
        assert!(protocol.has_writer_feature(&TableFeature::VariantShredding));
        assert!(!protocol.has_reader_feature(&TableFeature::VariantShreddingPreview));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantShreddingPreview));
        Ok(())
    }

    #[test]
    fn protocol_for_create_preview_shredding_without_variant() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.feature.variantShredding-preview".to_string(),
            "supported".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(!protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(!protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_reader_feature(&TableFeature::VariantShreddingPreview));
        assert!(protocol.has_writer_feature(&TableFeature::VariantShreddingPreview));
        assert!(protocol.has_writer_feature(&TableFeature::AppendOnly));
        assert!(protocol.has_writer_feature(&TableFeature::Invariants));
        Ok(())
    }

    #[test]
    fn protocol_for_create_stable_shredding_with_variant_type() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert(
            "delta.feature.variantShredding".to_string(),
            "supported".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, true, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::VariantType));
        assert!(protocol.has_reader_feature(&TableFeature::VariantShredding));
        assert!(protocol.has_writer_feature(&TableFeature::VariantShredding));
        Ok(())
    }

    #[test]
    fn protocol_for_metadata_activates_schema_and_property_features() -> DeltaResult<()> {
        let schema = StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("event_time", DataType::TIMESTAMP_NTZ),
            StructField::nullable("payload", DataType::unshredded_variant()),
            StructField::nullable("generated_id", DataType::INTEGER)
                .with_metadata([(ColumnMetadataKey::GenerationExpression.as_ref(), "id + 1")]),
        ])?;
        let mut configuration = HashMap::new();
        configuration.insert("delta.enableChangeDataFeed".to_string(), "true".to_string());
        configuration.insert("delta.columnMapping.mode".to_string(), "name".to_string());
        configuration.insert(
            "delta.enableInCommitTimestamps".to_string(),
            "true".to_string(),
        );
        configuration.insert(
            "delta.constraints.positive_id".to_string(),
            "id > 0".to_string(),
        );
        let metadata = Metadata::try_new(None, None, schema, vec![], 0, configuration)?;

        let protocol = protocol_for_metadata(&metadata)?;

        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::ColumnMapping));
        assert!(protocol.has_writer_feature(&TableFeature::ColumnMapping));
        assert!(protocol.has_reader_feature(&TableFeature::TimestampWithoutTimezone));
        assert!(protocol.has_writer_feature(&TableFeature::TimestampWithoutTimezone));
        assert!(protocol.has_writer_feature(&TableFeature::InCommitTimestamp));
        assert!(protocol.has_writer_feature(&TableFeature::ChangeDataFeed));
        assert!(!protocol.has_reader_feature(&TableFeature::ChangeDataFeed));
        assert!(protocol.has_writer_feature(&TableFeature::GeneratedColumns));
        assert!(protocol.has_writer_feature(&TableFeature::CheckConstraints));
        assert!(protocol.has_reader_feature(&TableFeature::VariantType));
        assert!(protocol.has_writer_feature(&TableFeature::VariantType));
        Ok(())
    }

    #[test]
    fn change_data_feed_uses_legacy_writer_protocol_when_no_other_features_are_needed()
    -> DeltaResult<()> {
        for (value, version) in [("true", 4), ("false", 2)] {
            let configuration =
                HashMap::from([("delta.enableChangeDataFeed".to_string(), value.to_string())]);
            let protocol = protocol_for_create(
                false,
                false,
                false,
                false,
                false,
                false,
                false,
                &configuration,
            )?;
            assert_eq!(protocol.min_reader_version(), 1);
            assert_eq!(protocol.min_writer_version(), version);
            assert!(protocol.reader_features().is_none());
            assert!(protocol.writer_features().is_none());
        }
        Ok(())
    }

    #[test]
    fn protocol_for_metadata_keeps_append_only_property_states_on_legacy_protocol()
    -> DeltaResult<()> {
        for append_only_value in [None, Some("false"), Some("true")] {
            let configuration = append_only_value
                .map(|value| ("delta.appendOnly".to_string(), value.to_string()))
                .into_iter()
                .collect::<HashMap<_, _>>();
            let schema = StructType::try_new([StructField::nullable("id", DataType::INTEGER)])?;
            let metadata = Metadata::try_new(None, None, schema, vec![], 0, configuration)?;
            let protocol = protocol_for_metadata(&metadata)?;

            assert_eq!(
                protocol.min_reader_version(),
                1,
                "append-only value {append_only_value:?}"
            );
            assert_eq!(
                protocol.min_writer_version(),
                2,
                "append-only value {append_only_value:?}"
            );
            assert_eq!(
                protocol.reader_features(),
                None,
                "append-only value {append_only_value:?}"
            );
            assert_eq!(
                protocol.writer_features(),
                None,
                "append-only value {append_only_value:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn protocol_for_create_activates_v2_checkpoint_from_checkpoint_policy() -> DeltaResult<()> {
        let mut config = HashMap::new();
        config.insert("delta.checkpointPolicy".to_string(), "v2".to_string());
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::V2Checkpoint));
        assert!(protocol.has_writer_feature(&TableFeature::V2Checkpoint));
        assert!(protocol.has_writer_feature(&TableFeature::AppendOnly));
        assert!(protocol.has_writer_feature(&TableFeature::Invariants));
        Ok(())
    }

    #[test]
    fn protocol_for_create_non_v2_checkpoint_policy_does_not_activate_v2_checkpoint()
    -> DeltaResult<()> {
        for checkpoint_policy in ["classic", "V2"] {
            let configuration = HashMap::from([(
                "delta.checkpointPolicy".to_string(),
                checkpoint_policy.to_string(),
            )]);
            let protocol = protocol_for_create(
                false,
                false,
                false,
                false,
                false,
                false,
                false,
                &configuration,
            )?;

            assert_eq!(protocol.min_reader_version(), 1, "{checkpoint_policy}");
            assert_eq!(protocol.min_writer_version(), 2, "{checkpoint_policy}");
            assert_eq!(protocol.reader_features(), None, "{checkpoint_policy}");
            assert_eq!(protocol.writer_features(), None, "{checkpoint_policy}");
            assert!(!protocol.has_reader_feature(&TableFeature::V2Checkpoint));
            assert!(!protocol.has_writer_feature(&TableFeature::V2Checkpoint));
        }
        Ok(())
    }

    #[test]
    #[expect(clippy::panic)]
    fn protocol_for_create_errors_on_unknown_feature_name() {
        // Typo in the feature name must be caught instead of silently ignored.
        let mut config = HashMap::new();
        config.insert(
            "delta.feature.v2Checkpiont".to_string(), // intentional typo
            "supported".to_string(),
        );
        let Err(err) =
            protocol_for_create(false, false, false, false, false, false, false, &config)
        else {
            panic!("expected protocol_for_create to error on unknown feature name");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("v2Checkpiont"),
            "error message should include the bad feature name: {msg}"
        );
    }

    #[test]
    #[expect(clippy::panic)]
    fn protocol_for_create_errors_on_invalid_feature_value() {
        // Any value other than "supported" or "enabled" must produce an error.
        let mut config = HashMap::new();
        config.insert(
            "delta.feature.v2Checkpoint".to_string(),
            "true".to_string(), // invalid
        );
        let Err(err) =
            protocol_for_create(false, false, false, false, false, false, false, &config)
        else {
            panic!("expected protocol_for_create to error on invalid feature value");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("true"),
            "error message should include the bad value: {msg}"
        );
    }

    #[test]
    fn protocol_for_create_activates_deletion_vectors_from_enable_property() -> DeltaResult<()> {
        // `delta.enableDeletionVectors = true` alone must register the DeletionVectors feature
        // in both reader and writer features.
        let mut config = HashMap::new();
        config.insert(
            "delta.enableDeletionVectors".to_string(),
            "true".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert_eq!(protocol.min_reader_version(), 3);
        assert_eq!(protocol.min_writer_version(), 7);
        assert!(protocol.has_reader_feature(&TableFeature::DeletionVectors));
        assert!(protocol.has_writer_feature(&TableFeature::DeletionVectors));
        Ok(())
    }

    #[test]
    fn protocol_for_create_deletion_vectors_not_activated_when_disabled() -> DeltaResult<()> {
        // `delta.enableDeletionVectors = false` must NOT register the feature.
        let mut config = HashMap::new();
        config.insert(
            "delta.enableDeletionVectors".to_string(),
            "false".to_string(),
        );
        let protocol =
            protocol_for_create(false, false, false, false, false, false, false, &config)?;
        assert!(!protocol.has_reader_feature(&TableFeature::DeletionVectors));
        assert!(!protocol.has_writer_feature(&TableFeature::DeletionVectors));
        Ok(())
    }

    #[test]
    fn preview_type_widening_guard_removes_implicit_stable_upgrade() -> DeltaResult<()> {
        let existing = crate::spec::Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWideningPreview]),
            Some(vec![TableFeature::TypeWideningPreview]),
        );
        let schema = StructType::try_new([StructField::nullable("id", DataType::INTEGER)
            .with_metadata([(ColumnMetadataKey::CurrentDefault.as_ref(), "1")])])?;
        let metadata = Metadata::try_new(
            None,
            None,
            schema,
            vec![],
            0,
            HashMap::from([("delta.enableTypeWidening".to_string(), "true".to_string())]),
        )?;

        let (adjusted, upgraded) = super::protocol_for_existing_table(&existing, &metadata)?;
        assert!(upgraded);
        assert!(!adjusted.has_reader_feature(&TableFeature::TypeWidening));
        assert!(!adjusted.has_writer_feature(&TableFeature::TypeWidening));
        assert!(adjusted.has_writer_feature(&TableFeature::AllowColumnDefaults));
        Ok(())
    }

    #[test]
    fn preview_type_widening_guard_preserves_explicit_stable_request() -> DeltaResult<()> {
        let existing = crate::spec::Protocol::new(
            3,
            7,
            Some(vec![TableFeature::TypeWideningPreview]),
            Some(vec![TableFeature::TypeWideningPreview]),
        );
        let schema = StructType::try_new([StructField::nullable("id", DataType::INTEGER)])?;
        let metadata = Metadata::try_new(
            None,
            None,
            schema,
            vec![],
            0,
            HashMap::from([(
                "delta.feature.typeWidening".to_string(),
                "supported".to_string(),
            )]),
        )?;

        let (adjusted, upgraded) = super::protocol_for_existing_table(&existing, &metadata)?;
        assert!(upgraded);
        assert!(adjusted.has_reader_feature(&TableFeature::TypeWidening));
        assert!(adjusted.has_writer_feature(&TableFeature::TypeWidening));
        Ok(())
    }

    #[test]
    fn append_only_protocol_upgrade_respects_legacy_and_table_feature_versions() -> DeltaResult<()>
    {
        let metadata = metadata_for_create_with_struct_type(
            StructType::try_new([StructField::nullable("id", DataType::INTEGER)])?,
            vec![],
            0,
            HashMap::from([("delta.appendOnly".to_string(), "true".to_string())]),
        )?;

        let (legacy_v2, upgraded) = super::protocol_for_existing_table(
            &crate::spec::Protocol::new(1, 2, None, None),
            &metadata,
        )?;
        assert!(!upgraded);
        assert_eq!(legacy_v2, crate::spec::Protocol::new(1, 2, None, None));

        let (upgraded_v1, upgraded) = super::protocol_for_existing_table(
            &crate::spec::Protocol::new(1, 1, None, None),
            &metadata,
        )?;
        assert!(upgraded);
        assert_eq!(upgraded_v1.min_writer_version(), 7);
        assert!(upgraded_v1.has_writer_feature(&TableFeature::AppendOnly));
        assert!(!upgraded_v1.has_writer_feature(&TableFeature::Invariants));

        let existing_v7 = crate::spec::Protocol::new(
            3,
            7,
            Some(vec![TableFeature::V2Checkpoint]),
            Some(vec![TableFeature::V2Checkpoint]),
        );
        let (merged, upgraded) = super::protocol_for_existing_table(&existing_v7, &metadata)?;
        assert!(upgraded);
        assert!(merged.has_writer_feature(&TableFeature::V2Checkpoint));
        assert!(merged.has_writer_feature(&TableFeature::AppendOnly));
        assert!(!merged.has_writer_feature(&TableFeature::Invariants));
        Ok(())
    }
}
