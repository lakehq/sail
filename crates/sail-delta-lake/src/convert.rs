// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use datafusion::common::scalar::ScalarValue;
use datafusion::execution::TaskContext;
use datafusion_common::{DataFusionError, Result, plan_err};
use futures::{StreamExt, TryStreamExt};
use indexmap::IndexMap;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::ParquetMetaData;
use percent_encoding::percent_decode_str;
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::identity_partition_fields;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    ConversionSnapshot, ConvertSource, LakeSourceConvertToDelta, LakeSourceConvertToDeltaInfo,
    LakeSourceCreateTableColumn, LakeSourceMetadata,
};
use sail_common_datafusion::scan::ObjectStoreParquetReader;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_common_datafusion::variant::variant_top_level_columns;
use sail_data_source::formats::parquet::infer_parquet_file_schema;
use sail_data_source::listing::parse_hive_partition_value;
use sail_data_source::listing::utils::{
    NanosecondTimestamps, is_hidden_path_name, is_metadata_file, try_merge_normalized,
};
use sail_data_source::{canonical_local_path, resolve_table_url};
use url::Url;

use crate::DeltaTableError;
use crate::conversion::scalar::{NULL_PARTITION_VALUE_DATA_PATH, ScalarExt};
use crate::schema::mapping::new_physical_name;
use crate::schema::normalize::{normalize_delta_schema, transform_nested_fields};
use crate::snapshot::DeltaSnapshotConfig;
use crate::spec::utils::encode_path;
use crate::spec::{
    Add, ColumnMappingMode, CommitAction, DataType as DeltaType, DeltaOperation,
    SelectedStatsColumn, StructType, TableProperties, canonicalize_and_validate_table_properties,
    selected_stats_physical_paths,
};
use crate::table::{
    create_logstore_with_object_store, open_table_with_object_store_and_table_config,
};
use crate::transaction::{CommitBuilder, CommitProperties};
use crate::writer::stats::{StatsSelection, create_add};

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn table_url(path: &str, allow_missing_dir: bool) -> Result<Url> {
    let mut url = resolve_table_url(path.to_string())?;
    if url.query().is_some() || url.fragment().is_some() {
        return plan_err!("Delta table locations cannot contain query strings or fragments");
    }
    if url.scheme() == "file" {
        let local = canonical_local_path(&url)?;
        if !local.exists() {
            if !allow_missing_dir {
                return plan_err!("Path does not exist: {path}");
            }
        } else if !local.is_dir() {
            return plan_err!("CONVERT TO DELTA target must be a directory: {path}");
        }
        url = Url::from_directory_path(local)
            .map_err(|_| DataFusionError::Plan("invalid local Delta path".into()))?;
    } else if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

fn relative_path_from_root(root: &Path, full: &Path) -> Option<String> {
    let root_str = root.as_ref();
    let full_str = full.as_ref();
    if root_str.is_empty() {
        Some(full_str.to_string())
    } else {
        let stripped = full_str.strip_prefix(root_str)?;
        let stripped = stripped.strip_prefix('/')?;
        if stripped.is_empty() {
            None
        } else {
            Some(stripped.to_string())
        }
    }
}

fn is_ignored_relative_path(relative: &str) -> bool {
    relative.split('/').any(|segment| {
        segment.is_empty() || is_hidden_path_name(segment) || is_metadata_file(segment)
    })
}

struct DiscoveredParquetFile {
    relative_path: String,
    meta: ObjectMeta,
    partition_values: IndexMap<String, ScalarValue>,
}

struct LoadedParquetFile {
    relative_path: String,
    meta: ObjectMeta,
    partition_values: IndexMap<String, ScalarValue>,
    arrow_schema: SchemaRef,
    parquet_metadata: Arc<ParquetMetaData>,
}

fn parse_hive_partitions(
    relative_path: &str,
    partition_columns: &[LakeSourceCreateTableColumn],
    time_zone: Option<&str>,
    allow_null_partitions: bool,
) -> Result<IndexMap<String, ScalarValue>> {
    let segments: Vec<&str> = relative_path.split('/').collect();
    let dir_segments = &segments[..segments.len().saturating_sub(1)];

    if partition_columns.is_empty() {
        let detected_keys: Vec<String> = dir_segments
            .iter()
            .filter_map(|seg| {
                seg.split_once('=')
                    .map(|(k, _)| percent_decode_str(k).decode_utf8_lossy().into_owned())
            })
            .collect();
        if !detected_keys.is_empty() {
            return plan_err!(
                "Expecting 0 partition column(s): [], but found {} partition column(s): [{}] from parsing the file name: {relative_path}. Please specify PARTITIONED BY.",
                detected_keys.len(),
                detected_keys.join(", ")
            );
        }
        return Ok(IndexMap::new());
    }

    if dir_segments.len() != partition_columns.len() {
        return plan_err!(
            "Expecting {} partition column(s): [{}], but found {} directory level(s) in file path: {relative_path}",
            partition_columns.len(),
            partition_columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            dir_segments.len()
        );
    }

    let mut values = IndexMap::with_capacity(partition_columns.len());
    for (segment, col) in dir_segments.iter().zip(partition_columns.iter()) {
        let Some((key, raw_value)) = segment.split_once('=') else {
            return plan_err!(
                "Failed to parse partition column '{}' from directory segment '{}' in file path: {relative_path}",
                col.name,
                segment
            );
        };
        let decoded_key = percent_decode_str(key).decode_utf8().map_err(|e| {
            DataFusionError::Plan(format!(
                "Invalid UTF-8 in partition column name '{}' in file path '{relative_path}': {e}",
                key
            ))
        })?;
        if !decoded_key.eq_ignore_ascii_case(&col.name) {
            return plan_err!(
                "Partition column mismatch in file path '{relative_path}': expected '{}', found '{decoded_key}'",
                col.name
            );
        }
        let scalar = if raw_value == NULL_PARTITION_VALUE_DATA_PATH || raw_value.is_empty() {
            if !col.nullable && !allow_null_partitions {
                return plan_err!(
                    "Null partition value found for non-nullable partition column '{}' in '{relative_path}'",
                    col.name
                );
            }
            ScalarValue::try_new_null(&col.data_type)?
        } else {
            let field = column_to_field(col);
            parse_hive_partition_value(raw_value, &field, time_zone).map_err(|e| {
                DataFusionError::Plan(format!(
                    "Failed to cast partition value '{raw_value}' for column '{}' to {:?}: {e}",
                    col.name, col.data_type
                ))
            })?
        };
        values.insert(col.name.clone(), scalar);
    }
    Ok(values)
}

fn validate_partition_columns(partition_columns: &[LakeSourceCreateTableColumn]) -> Result<()> {
    let mut seen = HashSet::with_capacity(partition_columns.len());
    for col in partition_columns {
        let lower = col.name.to_ascii_lowercase();
        if !seen.insert(lower) {
            return plan_err!(
                "Duplicate partition column '{}' in PARTITIONED BY",
                col.name
            );
        }
    }
    Ok(())
}

fn validate_columns(columns: &[LakeSourceCreateTableColumn]) -> Result<()> {
    for col in columns {
        if col.default.is_some() || col.generated_always_as.is_some() || col.identity.is_some() {
            return plan_err!(
                "CONVERT TO DELTA does not support column '{}' with a default, generation expression, or identity",
                col.name
            );
        }
    }
    Ok(())
}

fn validate_configuration(configuration: &HashMap<String, String>) -> Result<()> {
    let table_properties = TableProperties::from(configuration.iter());
    let column_mapping_enabled = table_properties
        .column_mapping_mode
        .is_some_and(|mode| !matches!(mode, ColumnMappingMode::None))
        || configuration.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("delta.columnMapping.mode") && !v.eq_ignore_ascii_case("none")
        });
    if column_mapping_enabled {
        return plan_err!(
            "CONVERT TO DELTA does not support tables with delta.columnMapping.mode enabled"
        );
    }
    if let Some((key, _)) = configuration
        .iter()
        .find(|(k, _)| k.to_ascii_lowercase().starts_with("delta.constraints."))
    {
        return plan_err!(
            "CONVERT TO DELTA does not support Delta CHECK constraint property '{key}'"
        );
    }
    Ok(())
}

fn reject_unsupported_data_type(name: &str, data_type: &DataType) -> Result<()> {
    match data_type {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            plan_err!(
                "CONVERT TO DELTA does not support unsigned integer type {:?} in column '{}'",
                data_type,
                name
            )
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            plan_err!(
                "CONVERT TO DELTA does not support nanosecond timestamp type {:?} in column '{}'",
                data_type,
                name
            )
        }
        DataType::Struct(fields) => {
            for field in fields {
                reject_unsupported_data_type(
                    &format!("{name}.{}", field.name()),
                    field.data_type(),
                )?;
            }
            Ok(())
        }
        DataType::List(item)
        | DataType::ListView(item)
        | DataType::LargeList(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => reject_unsupported_data_type(name, item.data_type()),
        DataType::Dictionary(_, value) => reject_unsupported_data_type(name, value),
        DataType::RunEndEncoded(_, value) => reject_unsupported_data_type(name, value.data_type()),
        _ => Ok(()),
    }
}

fn normalize_timestamp_data_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            Some(_),
        ) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            None,
        ) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|field| {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(normalize_timestamp_data_type(field.data_type())),
                    )
                })
                .collect::<Vec<_>>(),
        )),
        DataType::List(item) => DataType::List(Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(normalize_timestamp_data_type(item.data_type())),
        )),
        DataType::LargeList(item) => DataType::LargeList(Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(normalize_timestamp_data_type(item.data_type())),
        )),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(
            Arc::new(
                item.as_ref()
                    .clone()
                    .with_data_type(normalize_timestamp_data_type(item.data_type())),
            ),
            *size,
        ),
        DataType::Map(entries, sorted) => DataType::Map(
            Arc::new(
                entries
                    .as_ref()
                    .clone()
                    .with_data_type(normalize_timestamp_data_type(entries.data_type())),
            ),
            *sorted,
        ),
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(normalize_timestamp_data_type(value)))
        }
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            run_ends.clone(),
            Arc::new(
                values
                    .as_ref()
                    .clone()
                    .with_data_type(normalize_timestamp_data_type(values.data_type())),
            ),
        ),
        _ => data_type.clone(),
    }
}

fn normalize_timestamp_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|field| {
            let new_type = normalize_timestamp_data_type(field.data_type());
            if &new_type == field.data_type() {
                Arc::clone(field)
            } else {
                Arc::new(field.as_ref().clone().with_data_type(new_type))
            }
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn reject_unsupported_schema(schema: &Schema) -> Result<()> {
    for field in schema.fields() {
        reject_unsupported_data_type(field.name(), field.data_type())?;
    }
    Ok(())
}

fn validate_catalog_type_compatibility(
    field_name: &str,
    catalog_type: &DataType,
    file_type: &DataType,
    file_path: &str,
) -> Result<()> {
    match (catalog_type, file_type) {
        (DataType::Struct(cat_fields), DataType::Struct(file_fields)) => {
            validate_catalog_field_compatibility(cat_fields, file_fields, file_path)
        }
        (
            DataType::List(c) | DataType::LargeList(c) | DataType::FixedSizeList(c, _),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
        ) => {
            validate_catalog_type_compatibility(field_name, c.data_type(), f.data_type(), file_path)
        }
        (DataType::Map(c, _), DataType::Map(f, _)) => {
            if let (DataType::Struct(cat_kv), DataType::Struct(file_kv)) =
                (c.data_type(), f.data_type())
                && cat_kv.len() == 2
                && file_kv.len() == 2
            {
                validate_catalog_type_compatibility(
                    &format!("{field_name}.key"),
                    cat_kv[0].data_type(),
                    file_kv[0].data_type(),
                    file_path,
                )?;
                validate_catalog_type_compatibility(
                    &format!("{field_name}.value"),
                    cat_kv[1].data_type(),
                    file_kv[1].data_type(),
                    file_path,
                )?;
                Ok(())
            } else {
                plan_err!(
                    "CONVERT TO DELTA cannot convert Parquet file '{file_path}' because physical field '{field_name}' has type {:?} which is incompatible with catalog type {:?}",
                    file_type,
                    catalog_type
                )
            }
        }
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
        ) => Ok(()),
        (a, b) if a == b => Ok(()),
        _ => plan_err!(
            "CONVERT TO DELTA cannot convert Parquet file '{file_path}' because physical field '{field_name}' has type {:?} which is incompatible with catalog type {:?}",
            file_type,
            catalog_type
        ),
    }
}

fn validate_catalog_field_compatibility(
    catalog_fields: &Fields,
    file_fields: &Fields,
    file_path: &str,
) -> Result<()> {
    for file_field in file_fields {
        let file_lower = file_field.name().to_lowercase();
        if let Some(cat_field) = catalog_fields
            .iter()
            .find(|c| c.name().to_lowercase() == file_lower)
        {
            if cat_field.name() != file_field.name() {
                return plan_err!(
                    "CONVERT TO DELTA cannot convert Parquet file '{file_path}' because physical field '{}' differs in case from catalog column '{}'",
                    file_field.name(),
                    cat_field.name()
                );
            }
            validate_catalog_type_compatibility(
                cat_field.name(),
                cat_field.data_type(),
                file_field.data_type(),
                file_path,
            )?;
        }
    }
    Ok(())
}

fn column_to_field(col: &LakeSourceCreateTableColumn) -> Field {
    let mut field = Field::new(&col.name, col.data_type.clone(), col.nullable);
    let mut metadata: HashMap<String, String> = col
        .metadata
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if let Some(comment) = &col.comment {
        metadata.insert("comment".to_string(), comment.clone());
    }
    if !metadata.is_empty() {
        field = field.with_metadata(metadata);
    }
    field
}

fn build_final_arrow_schema(
    table_columns: Option<&[LakeSourceCreateTableColumn]>,
    partition_columns: &[LakeSourceCreateTableColumn],
    file_schemas: Vec<Schema>,
) -> Result<SchemaRef> {
    if let Some(catalog_columns) = table_columns {
        // Use the catalog schema, placing partition columns after data columns in partition order
        // (matching Spark / Delta Lake layout).
        let mut ordered: Vec<&LakeSourceCreateTableColumn> = catalog_columns.iter().collect();
        ordered.sort_by_cached_key(|col| {
            partition_columns
                .iter()
                .position(|p| p.name.eq_ignore_ascii_case(&col.name))
        });
        let fields: Vec<Field> = ordered
            .into_iter()
            .map(|col| nullable_query_field(&column_to_field(col)))
            .collect();
        return Ok(Arc::new(Schema::new(fields)));
    }

    if file_schemas.is_empty() {
        return plan_err!("No Parquet files found; cannot infer schema for CONVERT TO DELTA");
    }

    let merged_data = try_merge_normalized(file_schemas, NanosecondTimestamps::Report)?;

    let part_names: HashMap<String, &LakeSourceCreateTableColumn> = partition_columns
        .iter()
        .map(|col| (col.name.to_ascii_lowercase(), col))
        .collect();

    let mut fields: Vec<Field> =
        Vec::with_capacity(merged_data.fields().len() + partition_columns.len());
    for field in merged_data.fields() {
        let lower = field.name().to_ascii_lowercase();
        if let Some(part_col) = part_names.get(&lower) {
            if field.data_type() != &part_col.data_type {
                return plan_err!(
                    "Partition column '{}' type {:?} conflicts with Parquet data column type {:?}",
                    part_col.name,
                    part_col.data_type,
                    field.data_type()
                );
            }
            // Partition column will be appended in PARTITIONED BY order below.
            continue;
        }
        fields.push(nullable_query_field(field.as_ref()));
    }
    for part_col in partition_columns {
        fields.push(column_to_field(part_col));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn build_add_action(
    file: &LoadedParquetFile,
    selection: Option<&StatsSelection<'_>>,
) -> Result<Add> {
    let modification_time = file.meta.last_modified.timestamp_millis();
    let size = file.meta.size as i64;
    if let Some(selection) = selection {
        let mut add = create_add(
            &file.partition_values,
            file.relative_path.clone(),
            size,
            file.parquet_metadata.as_ref(),
            selection,
            &HashMap::new(),
        )
        .map_err(external)?;
        add.modification_time = modification_time;
        Ok(add)
    } else {
        Ok(Add {
            path: encode_path(&file.relative_path),
            size,
            partition_values: file
                .partition_values
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        if v.is_null() {
                            None
                        } else {
                            Some(v.serialize().into_owned())
                        },
                    )
                })
                .collect(),
            modification_time,
            data_change: true,
            stats: None,
            tags: None,
            deletion_vector: None,
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        })
    }
}

async fn discover_parquet_files(
    store: &dyn ObjectStore,
    root: &Path,
    partition_columns: &[LakeSourceCreateTableColumn],
    allow_missing_dir: bool,
    effective_time_zone: Option<&str>,
) -> Result<Vec<DiscoveredParquetFile>> {
    // List all candidate Parquet files under the table root.
    let mut discovered = Vec::new();
    let mut listing = store.list(Some(root));
    while let Some(item) = listing.next().await {
        let meta = match item {
            Ok(meta) => meta,
            Err(object_store::Error::NotFound { .. }) if allow_missing_dir => break,
            Err(err) => return Err(err.into()),
        };
        let Some(relative_path) = relative_path_from_root(root, &meta.location) else {
            continue;
        };
        if meta.size == 0 {
            continue;
        }
        if is_ignored_relative_path(&relative_path) {
            continue;
        }
        let partition_values = parse_hive_partitions(
            &relative_path,
            partition_columns,
            effective_time_zone,
            allow_missing_dir,
        )?;
        // Reject unpartitioned catalog Parquet tables with files in subdirectories rather than
        // silently including files excluded by `mergeSchema=false` or skipping readable nested files.
        if allow_missing_dir && partition_columns.is_empty() && relative_path.contains('/') {
            return plan_err!(
                "CONVERT TO DELTA does not support unpartitioned catalog tables with files in subdirectories: '{relative_path}'"
            );
        }
        discovered.push(DiscoveredParquetFile {
            relative_path,
            meta,
            partition_values,
        });
    }

    Ok(discovered)
}

fn discover_iceberg_files(
    snapshot: &mut ConversionSnapshot,
    root: &Path,
) -> Result<Vec<DiscoveredParquetFile>> {
    let mut files = Vec::with_capacity(snapshot.files.len());
    let mut seen = HashSet::new();
    for file in std::mem::take(&mut snapshot.files) {
        let relative_path =
            relative_path_from_root(root, &file.meta.location).ok_or_else(|| {
                DataFusionError::Plan("Iceberg data file is outside the table location".into())
            })?;
        if !seen.insert(file.meta.location.clone()) {
            return plan_err!("Duplicate Iceberg data file '{relative_path}'");
        }
        let mut partition_values = file.partition_values;
        for value in &mut partition_values {
            if let ScalarValue::TimestampMicrosecond(Some(micros), Some(_)) = value {
                // A zone-less Delta partition string is interpreted in the reader's time zone.
                let Some(timestamp) = DateTime::from_timestamp_micros(*micros) else {
                    return plan_err!("Iceberg partition timestamp out of range: {micros}");
                };
                *value =
                    ScalarValue::Utf8(Some(timestamp.to_rfc3339_opts(SecondsFormat::Micros, true)));
            } else if !value.is_null() && value.serialize().is_empty() {
                return plan_err!(
                    "Delta cannot distinguish an empty Iceberg partition string from NULL"
                );
            }
        }
        files.push(DiscoveredParquetFile {
            relative_path,
            meta: file.meta,
            partition_values: snapshot
                .partition_columns
                .iter()
                .cloned()
                .zip(partition_values)
                .collect(),
        });
    }
    Ok(files)
}

// Spark pushes Parquet predicates by case-insensitive physical path even when it
// reads columns by ID. A reused path can therefore filter on a different column.
fn iceberg_name_conflict(current: &Field, stored: &Field) -> bool {
    if current.metadata().get(PARQUET_FIELD_ID_META_KEY)
        != stored.metadata().get(PARQUET_FIELD_ID_META_KEY)
    {
        return true;
    }
    match (current.data_type(), stored.data_type()) {
        (DataType::Struct(fields), DataType::Struct(stored)) => stored.iter().any(|old| {
            fields.iter().any(|field| {
                spark_case_insensitive_name_eq(field.name(), old.name())
                    && iceberg_name_conflict(field, old)
            })
        }),
        (
            DataType::List(item),
            DataType::List(old) | DataType::LargeList(old) | DataType::FixedSizeList(old, _),
        )
        | (DataType::Map(item, _), DataType::Map(old, _)) => iceberg_name_conflict(item, old),
        _ => false,
    }
}

// Iceberg can promote a field without rewriting older files. Delta without type
// widening requires the same primitive type in every live file, even after renames.
fn validate_iceberg_field(
    stored: &Field,
    by_id: &HashMap<&String, &Field>,
    path: &str,
) -> Result<()> {
    let Some(id) = stored.metadata().get(PARQUET_FIELD_ID_META_KEY) else {
        return plan_err!(
            "Missing Iceberg field ID for '{}' in '{path}'",
            stored.name()
        );
    };
    let Some(current) = by_id.get(id) else {
        // Dropped fields are not part of the Delta schema.
        return Ok(());
    };
    let children = match (current.data_type(), stored.data_type()) {
        (DataType::Struct(_), DataType::Struct(fields)) => fields,
        (DataType::List(_), DataType::List(item)) => {
            return validate_iceberg_field(item, by_id, path);
        }
        (DataType::Map(_, _), DataType::Map(entries, _)) => {
            // Only the key and value carry IDs, not the synthetic entries struct.
            let DataType::Struct(fields) = entries.data_type() else {
                return plan_err!("Invalid Iceberg map in '{path}'");
            };
            fields
        }
        (a, b)
            if !a.is_nested()
                && !b.is_nested()
                && DeltaType::try_from(a)? == DeltaType::try_from(b)? =>
        {
            return Ok(());
        }
        (expected, actual) => {
            return plan_err!(
                "Cannot convert Iceberg field '{}' (ID {id}): '{path}' has type {actual}, expected {expected}. Rewrite the data files with the current schema before CONVERT TO DELTA",
                current.name()
            );
        }
    };
    children
        .iter()
        .try_for_each(|field| validate_iceberg_field(field, by_id, path))
}

fn mapped_iceberg_schema(schema: &Schema, files: &[LoadedParquetFile]) -> Result<SchemaRef> {
    let by_id = schema
        .flattened_fields()
        .into_iter()
        .filter_map(|field| Some((field.metadata().get(PARQUET_FIELD_ID_META_KEY)?, field)))
        .collect::<HashMap<_, _>>();
    let current = schema
        .fields()
        .iter()
        .map(|field| (spark_case_insensitive_name_key(field.name()), field))
        .collect::<HashMap<_, _>>();
    let mut conflicts = HashSet::new();
    for file in files {
        for stored in file.arrow_schema.fields() {
            validate_iceberg_field(stored, &by_id, &file.relative_path)?;
            if let Some(field) = current.get(&spark_case_insensitive_name_key(stored.name()))
                && iceberg_name_conflict(field, stored)
            {
                // A fresh root also isolates all conflicting nested paths.
                conflicts.insert(field.name());
            }
        }
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let physical_name = if conflicts.contains(field.name()) {
                new_physical_name()
            } else {
                field.name().clone()
            };
            mapped_iceberg_field(field, physical_name)
        })
        .collect::<Fields>();
    Ok(Arc::new(Schema::new(fields)))
}

// The writer matches paths case-insensitively and emits the Parquet names.
// Select exact paths only. mapped_iceberg_schema isolates names reused for different IDs.
fn iceberg_stats_columns(
    file: &LoadedParquetFile,
    columns: &[SelectedStatsColumn],
) -> Vec<SelectedStatsColumn> {
    let root = DataType::Struct(file.arrow_schema.fields().clone());
    columns
        .iter()
        .filter_map(|column| {
            let leaf = column
                .physical_path
                .path()
                .iter()
                .try_fold(&root, |ty, name| {
                    let DataType::Struct(fields) = ty else {
                        return None;
                    };
                    fields.find(name).map(|(_, field)| field.data_type())
                })?;
            // Parquet bounds may omit NaN, which Spark orders above all finite values.
            let mut column = column.clone();
            column.collect_min_max &= !leaf.is_floating();
            Some(column)
        })
        .collect()
}

fn mapped_iceberg_field(field: &Field, physical_name: String) -> Field {
    let mut mapped = field
        .clone()
        .with_data_type(transform_nested_fields(field.data_type(), |child| {
            mapped_iceberg_field(child, child.name().clone())
        }));
    let metadata = mapped.metadata_mut();
    if let Some(id) = metadata.remove(PARQUET_FIELD_ID_META_KEY) {
        metadata.insert("delta.columnMapping.id", id);
        metadata.insert("delta.columnMapping.physicalName", physical_name);
    }
    if let Some(doc) = metadata.remove("doc") {
        metadata.insert("comment", doc);
    }
    mapped
}

pub(crate) async fn prepare(
    ctx: &TaskContext,
    info: LakeSourceConvertToDeltaInfo,
) -> Result<LakeSourceConvertToDelta> {
    validate_partition_columns(&info.partition_columns)?;
    validate_columns(&info.partition_columns)?;
    if let Some(table_columns) = info.table_columns.as_deref() {
        validate_columns(table_columns)?;
    }
    let effective_time_zone = info
        .properties
        .iter()
        .rev()
        .find_map(|(k, v)| {
            k.eq_ignore_ascii_case("option.timeZone")
                .then_some(v.as_str())
                .filter(|v| !v.is_empty())
        })
        .or_else(|| session_time_zone(ctx.session_config().options()))
        .map(str::to_owned);
    let mut configuration =
        canonicalize_and_validate_table_properties(info.properties).map_err(external)?;
    validate_configuration(&configuration)?;

    let allow_missing_dir = info.table_columns.is_some();
    let url = table_url(&info.path, allow_missing_dir)?;
    let root = Path::from_url_path(url.path())?;
    let runtime = ctx.runtime_env();
    let store = runtime
        .object_store_registry
        .get_store(&url)
        .map_err(external)?;

    // Check if the location is already a Delta table (idempotent no-op).
    match open_table_with_object_store_and_table_config(
        url.clone(),
        store.clone(),
        Default::default(),
        DeltaSnapshotConfig {
            require_files: false,
            ..Default::default()
        },
    )
    .await
    {
        Ok(table) => {
            let snapshot = table.snapshot().map_err(external)?;
            return Ok(LakeSourceConvertToDelta {
                already_delta: true,
                metadata: LakeSourceMetadata {
                    cluster_by: None,
                    schema: snapshot.logical_arrow_schema()?,
                    properties: snapshot
                        .metadata()
                        .configuration()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    partition_by: Some(identity_partition_fields(
                        snapshot.metadata().partition_columns(),
                    )),
                },
                publish: Box::pin(async { Ok(()) }),
                post_commit: Box::pin(async {}),
            });
        }
        Err(
            DeltaTableError::MissingDeltaLog
            | DeltaTableError::InvalidTableLocation(_)
            | DeltaTableError::FileNotFound(_)
            | DeltaTableError::ObjectStore(object_store::Error::NotFound { .. }),
        ) => {}
        Err(error) => return Err(error.into()),
    }

    let mut snapshot = match info.source {
        ConvertSource::Parquet => None,
        ConvertSource::Iceberg => Some(
            ctx.extension::<DataSourceRegistry>()?
                .get_lake_source("iceberg")?
                .conversion_snapshot(ctx, url.clone())
                .await?,
        ),
    };
    let mut discovered = if let Some(snapshot) = &mut snapshot {
        discover_iceberg_files(snapshot, &root)?
    } else {
        discover_parquet_files(
            store.as_ref(),
            &root,
            &info.partition_columns,
            allow_missing_dir,
            effective_time_zone.as_deref(),
        )
        .await?
    };

    // Sort deterministically by relative path so schema merging and log ordering are stable.
    discovered.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));

    if discovered.is_empty() && info.table_columns.is_none() && snapshot.is_none() {
        return plan_err!(
            "No Parquet files found at '{}'; cannot infer schema for CONVERT TO DELTA",
            info.path
        );
    }

    // Read Parquet footers concurrently to extract Arrow schemas and file statistics.
    let footer_read_concurrency: usize = ctx
        .session_config()
        .options()
        .execution
        .meta_fetch_concurrency
        .into();
    let session_tz: Arc<str> =
        Arc::from(session_time_zone(ctx.session_config().options()).unwrap_or("UTC"));
    let mut loaded: Vec<LoadedParquetFile> = futures::stream::iter(discovered)
        .map(|file| {
            let store = Arc::clone(&store);
            let session_tz = Arc::clone(&session_tz);
            async move {
                let mut reader = ObjectStoreParquetReader::new(
                    store,
                    file.meta.location.clone(),
                    file.meta.size,
                    None,
                );
                // Iceberg needs the Parquet field IDs, independent of embedded schema hints.
                let options = ArrowReaderOptions::default()
                    .with_skip_arrow_metadata(info.source == ConvertSource::Iceberg);
                let arrow_metadata = ArrowReaderMetadata::load_async(&mut reader, options)
                    .await
                    .map_err(|e| {
                        DataFusionError::Plan(format!(
                            "Failed to read Parquet metadata for '{}': {e}",
                            file.relative_path
                        ))
                    })?;
                let arrow_schema = if info.source == ConvertSource::Iceberg {
                    arrow_metadata.schema().clone()
                } else {
                    infer_parquet_file_schema(&arrow_metadata, &session_tz)?
                };
                reject_unsupported_schema(&arrow_schema)?;
                let arrow_schema = normalize_timestamp_schema(&arrow_schema);
                Ok::<_, DataFusionError>(LoadedParquetFile {
                    relative_path: file.relative_path,
                    meta: file.meta,
                    partition_values: file.partition_values,
                    arrow_schema,
                    parquet_metadata: arrow_metadata.metadata().clone(),
                })
            }
        })
        .buffered(footer_read_concurrency)
        .try_collect()
        .await?;

    let (arrow_schema, partition_column_names, mapping_mode) = if let Some(snapshot) = &snapshot {
        // Source properties must not opt the new table into Delta features.
        configuration.extend(
            snapshot
                .properties
                .iter()
                .filter(|(key, _)| !key.to_ascii_lowercase().starts_with("delta."))
                .map(|(key, value)| (key.clone(), value.clone())),
        );
        configuration.insert("delta.columnMapping.mode".into(), "id".into());
        configuration.insert(
            "delta.columnMapping.maxColumnId".into(),
            snapshot.last_column_id.to_string(),
        );
        (
            mapped_iceberg_schema(&snapshot.schema, &loaded)?,
            snapshot.partition_columns.clone(),
            ColumnMappingMode::Id,
        )
    } else {
        let file_schemas: Vec<Schema> = loaded
            .iter()
            .map(|f| f.arrow_schema.as_ref().clone())
            .collect();
        let arrow_schema = build_final_arrow_schema(
            info.table_columns.as_deref(),
            &info.partition_columns,
            file_schemas,
        )?;
        let partitions = info
            .partition_columns
            .iter()
            .map(|c| c.name.clone())
            .collect();
        (arrow_schema, partitions, ColumnMappingMode::None)
    };
    reject_unsupported_schema(&arrow_schema)?;

    let normalized_schema = normalize_delta_schema(&arrow_schema);
    if info.table_columns.is_some() {
        for file in &loaded {
            let normalized_file = normalize_delta_schema(&file.arrow_schema);
            validate_catalog_field_compatibility(
                normalized_schema.fields(),
                normalized_file.fields(),
                &file.relative_path,
            )?;
        }
    }
    // Delta requires case-insensitively unique names and valid unmapped column names.
    sail_common_datafusion::column_change::validate_field_names(normalized_schema.fields(), false)?;
    if mapping_mode == ColumnMappingMode::None {
        crate::ddl::validate_unmapped_names(normalized_schema.fields())?;
    }
    let kernel_schema = StructType::try_from(normalized_schema.as_ref()).map_err(external)?;
    if let Some(snapshot) = &snapshot {
        let physical = crate::schema::resolve_physical_partition_columns(
            &kernel_schema,
            &partition_column_names,
            mapping_mode,
        )?;
        if physical != snapshot.partition_columns {
            for file in &mut loaded {
                let values = std::mem::take(&mut file.partition_values);
                file.partition_values =
                    physical.iter().cloned().zip(values.into_values()).collect();
            }
        }
    }
    let non_partition_fields = kernel_schema
        .fields()
        .filter(|field| {
            !partition_column_names
                .iter()
                .any(|part| spark_case_insensitive_name_eq(field.name(), part))
        })
        .cloned()
        .collect::<Vec<_>>();
    let non_partition_kernel_schema =
        StructType::try_new(non_partition_fields).map_err(external)?;

    let mut metadata = crate::schema::metadata_for_create_with_struct_type(
        kernel_schema,
        partition_column_names.clone(),
        Utc::now().timestamp_millis(),
        configuration,
    )
    .map_err(external)?;
    if let Some(comment) = info.comment {
        metadata = metadata.with_description(Some(comment));
    }
    let protocol = crate::schema::protocol_for_metadata(&metadata).map_err(external)?;
    let metadata = crate::schema::manager::strip_protocol_properties(metadata);
    let table_properties = TableProperties::from(metadata.configuration().iter());
    let num_indexed_cols = table_properties.data_skipping_num_indexed_cols();
    let selected_stats_columns = selected_stats_physical_paths(
        &non_partition_kernel_schema,
        &table_properties,
        mapping_mode,
        &[],
    );

    let result_metadata = LakeSourceMetadata {
        cluster_by: None,
        schema: normalized_schema,
        properties: metadata
            .configuration()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        partition_by: Some(identity_partition_fields(metadata.partition_columns())),
    };

    let stats_excluded_columns = variant_top_level_columns(&result_metadata.schema);
    let selection = if info.collect_stats {
        let session_default = ctx
            .session_config()
            .get_extension::<sail_common_datafusion::session::config::SessionConfigService>()
            .map(|service| service.get_option(crate::options::STRING_PREFIX_LENGTH))
            .transpose()?
            .flatten();
        Some(StatsSelection {
            num_indexed_cols,
            string_prefix_length: crate::writer::stats::string_prefix_length(
                &table_properties,
                session_default.as_deref(),
            )?,
            stats_columns: &table_properties.data_skipping_stats_columns,
            selected_stats_columns: Some(&selected_stats_columns),
            stats_excluded_columns: &stats_excluded_columns,
        })
    } else {
        None
    };
    let num_files = loaded.len() as i64;
    let mut actions = Vec::with_capacity(2 + loaded.len());
    actions.push(CommitAction::Protocol(protocol));
    actions.push(CommitAction::Metadata(metadata));
    for file in &loaded {
        let columns;
        let file_selection;
        let stats = if let (Some(_), Some(selection)) = (&snapshot, &selection) {
            columns = iceberg_stats_columns(file, &selected_stats_columns);
            file_selection = StatsSelection {
                selected_stats_columns: Some(&columns),
                ..*selection
            };
            Some(&file_selection)
        } else {
            selection.as_ref()
        };
        actions.push(CommitAction::Add(build_add_action(file, stats)?));
    }

    let operation = DeltaOperation::Convert {
        source_format: snapshot.as_ref().map(|_| "iceberg".into()),
        num_files,
        // History records the supplied partition schema. Iceberg infers its own.
        partition_by: if snapshot.is_some() {
            vec![]
        } else {
            partition_column_names
        },
        collect_stats: info.collect_stats,
    };
    let history_metrics: HashMap<String, serde_json::Value> = [(
        "numConvertedFiles".to_string(),
        serde_json::Value::String(num_files.to_string()),
    )]
    .into_iter()
    .collect();

    let log_store = create_logstore_with_object_store(Arc::clone(&store), url, Default::default())?;
    let commit = CommitBuilder::from(
        CommitProperties::from_session_config(ctx.session_config())?
            .with_operation_metrics(history_metrics),
    )
    .with_actions(actions)
    .build(None, log_store, operation);

    let prepared = commit.into_prepared_commit_future().await?;
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let verify = if let Some(snapshot) = snapshot {
        snapshot.verify
    } else {
        let verify_path = info.path;
        let discovered_snapshot: Vec<_> = loaded
            .into_iter()
            .map(|f| {
                (
                    f.relative_path,
                    f.meta.size,
                    f.meta.last_modified.timestamp_millis(),
                )
            })
            .collect();
        Box::pin(async move {
            // Re-verify the directory listing under the catalog's exclusive publication lock
            // so concurrent writes that landed after discovery cannot be silently omitted from v0.
            let mut current_snapshot = Vec::new();
            let mut listing = store.list(Some(&root));
            while let Some(item) = listing.next().await {
                let meta = match item {
                    Ok(meta) => meta,
                    Err(object_store::Error::NotFound { .. }) if allow_missing_dir => break,
                    Err(err) => return Err(err.into()),
                };
                let Some(relative_path) = relative_path_from_root(&root, &meta.location) else {
                    continue;
                };
                if meta.size == 0 || is_ignored_relative_path(&relative_path) {
                    continue;
                }
                current_snapshot.push((
                    relative_path,
                    meta.size,
                    meta.last_modified.timestamp_millis(),
                ));
            }
            current_snapshot.sort_by(|a, b| a.0.cmp(&b.0));
            if current_snapshot != discovered_snapshot {
                return plan_err!(
                    "Concurrent modification detected under '{verify_path}' during CONVERT TO DELTA; please retry"
                );
            }
            Ok(())
        })
    };
    Ok(LakeSourceConvertToDelta {
        already_delta: false,
        metadata: result_metadata,
        publish: Box::pin(async move {
            verify.await?;
            let post_commit = prepared.await?;
            let _ = sender.send(post_commit);
            Ok(())
        }),
        post_commit: Box::pin(async move {
            if let Ok(post_commit) = receiver.await
                && let Err(error) = post_commit.await
            {
                log::warn!("Delta convert post-commit maintenance failed: {error}");
            }
        }),
    })
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::{ObjectStore, ObjectStoreExt};
    use parquet::arrow::ArrowWriter;

    use super::*;
    use crate::snapshot::DeltaSnapshot;

    fn write_sample_parquet_bytes() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
            Field::new("c", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 10])),
                Arc::new(Int64Array::from(vec![20, 30])),
                Arc::new(StringArray::from(vec!["x", "z"])),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buf
    }

    #[tokio::test]
    async fn convert_strips_protocol_properties_and_respects_stats_config() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let parquet_bytes = write_sample_parquet_bytes();

        // Case 1: delta.dataSkippingNumIndexedCols + protocol directives
        store
            .put(
                &Path::from("conv_num/part-0.parquet"),
                parquet_bytes.clone().into(),
            )
            .await?;

        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let task_ctx = session.task_ctx();

        let prepared = prepare(
            &task_ctx,
            LakeSourceConvertToDeltaInfo {
                source: ConvertSource::Parquet,
                path: "memory:///conv_num".to_string(),
                partition_columns: vec![],
                table_columns: None,
                properties: vec![
                    ("delta.minReaderVersion".to_string(), "1".to_string()),
                    ("delta.minWriterVersion".to_string(), "7".to_string()),
                    (
                        "delta.feature.domainMetadata".to_string(),
                        "supported".to_string(),
                    ),
                    (
                        "delta.dataSkippingNumIndexedCols".to_string(),
                        "1".to_string(),
                    ),
                ],
                comment: None,
                collect_stats: true,
            },
        )
        .await?;
        for (k, _) in &prepared.metadata.properties {
            assert!(
                !k.eq_ignore_ascii_case("delta.minReaderVersion")
                    && !k.eq_ignore_ascii_case("delta.minWriterVersion")
                    && !k.to_ascii_lowercase().starts_with("delta.feature."),
                "protocol property leaked into result metadata: {k}"
            );
        }
        prepared.publish.await?;

        let url = Url::parse("memory:///conv_num/").unwrap();
        let log_store = create_logstore_with_object_store(store.clone(), url, Default::default())?;
        let snapshot = DeltaSnapshot::try_new(
            log_store.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(external)?;
        assert_eq!(snapshot.protocol().min_writer_version(), 7);
        assert!(
            snapshot
                .protocol()
                .has_writer_feature(&crate::spec::TableFeature::DomainMetadata)
        );
        for k in snapshot.metadata().configuration().keys() {
            assert!(
                !k.eq_ignore_ascii_case("delta.minReaderVersion")
                    && !k.eq_ignore_ascii_case("delta.minWriterVersion")
                    && !k.to_ascii_lowercase().starts_with("delta.feature."),
                "protocol property leaked into committed metadata.configuration: {k}"
            );
        }
        assert_eq!(
            snapshot
                .metadata()
                .configuration()
                .get("delta.dataSkippingNumIndexedCols")
                .map(String::as_str),
            Some("1")
        );
        let add = &snapshot.adds()[0];
        let stats: serde_json::Value = serde_json::from_str(add.stats.as_deref().unwrap()).unwrap();
        let min_values = stats["minValues"].as_object().unwrap();
        assert!(min_values.contains_key("a"));
        assert!(!min_values.contains_key("b"));
        assert!(!min_values.contains_key("c"));

        // Case 2: delta.dataSkippingStatsColumns overrides numIndexedCols
        store
            .put(
                &Path::from("conv_cols/part-0.parquet"),
                parquet_bytes.into(),
            )
            .await?;
        let prepared2 = prepare(
            &task_ctx,
            LakeSourceConvertToDeltaInfo {
                source: ConvertSource::Parquet,
                path: "memory:///conv_cols".to_string(),
                partition_columns: vec![],
                table_columns: None,
                properties: vec![
                    (
                        "delta.dataSkippingNumIndexedCols".to_string(),
                        "1".to_string(),
                    ),
                    (
                        "delta.dataSkippingStatsColumns".to_string(),
                        "b".to_string(),
                    ),
                ],
                comment: None,
                collect_stats: true,
            },
        )
        .await?;
        prepared2.publish.await?;

        let url2 = Url::parse("memory:///conv_cols/").unwrap();
        let log_store2 = create_logstore_with_object_store(store, url2, Default::default())?;
        let snapshot2 = DeltaSnapshot::try_new(
            log_store2.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(external)?;
        let add2 = &snapshot2.adds()[0];
        let stats2: serde_json::Value =
            serde_json::from_str(add2.stats.as_deref().unwrap()).unwrap();
        let min_values2 = stats2["minValues"].as_object().unwrap();
        assert!(!min_values2.contains_key("a"));
        assert!(min_values2.contains_key("b"));
        assert!(!min_values2.contains_key("c"));
        Ok(())
    }

    #[tokio::test]
    async fn convert_stats_selection_uses_table_schema_order_and_complex_slots() -> Result<()> {
        use datafusion::arrow::array::{Array, Int32Builder, MapBuilder, StringBuilder};

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let session = SessionContext::new();
        session.register_object_store(&Url::parse("memory:///").unwrap(), store.clone());
        let task_ctx = session.task_ctx();

        // Case A: Parquet file has columns in order (b, a) while catalog schema is (a, b)
        // with delta.dataSkippingNumIndexedCols = '1'. Stats must be collected for `a`, not `b`.
        let reordered_schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Int64, true),
            Field::new("a", DataType::Int64, true),
        ]));
        let reordered_batch = RecordBatch::try_new(
            reordered_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![20, 30])),
                Arc::new(Int64Array::from(vec![1, 10])),
            ],
        )
        .unwrap();
        let mut reordered_buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut reordered_buf, reordered_schema, None).unwrap();
        writer.write(&reordered_batch).unwrap();
        writer.close().unwrap();
        store
            .put(
                &Path::from("conv_reordered/part-0.parquet"),
                reordered_buf.into(),
            )
            .await?;

        let catalog_col = |name: &str, data_type: DataType| LakeSourceCreateTableColumn {
            name: name.to_string(),
            data_type,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
            metadata: Default::default(),
        };
        let prepared_a = prepare(
            &task_ctx,
            LakeSourceConvertToDeltaInfo {
                source: ConvertSource::Parquet,
                path: "memory:///conv_reordered".to_string(),
                partition_columns: vec![],
                table_columns: Some(vec![
                    catalog_col("a", DataType::Int64),
                    catalog_col("b", DataType::Int64),
                ]),
                properties: vec![(
                    "delta.dataSkippingNumIndexedCols".to_string(),
                    "1".to_string(),
                )],
                comment: None,
                collect_stats: true,
            },
        )
        .await?;
        prepared_a.publish.await?;

        let log_store_a = create_logstore_with_object_store(
            store.clone(),
            Url::parse("memory:///conv_reordered/").unwrap(),
            Default::default(),
        )?;
        let snapshot_a = DeltaSnapshot::try_new(
            log_store_a.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(external)?;
        let stats_a: serde_json::Value =
            serde_json::from_str(snapshot_a.adds()[0].stats.as_deref().unwrap()).unwrap();
        let min_a = stats_a["minValues"].as_object().unwrap();
        let max_a = stats_a["maxValues"].as_object().unwrap();
        assert!(min_a.contains_key("a"));
        assert!(max_a.contains_key("a"));
        assert!(!min_a.contains_key("b"));
        assert!(!max_a.contains_key("b"));

        // Case B: MAP<STRING, INT> counts as 1 Delta column slot, not 2 Parquet leaf columns,
        // so with delta.dataSkippingNumIndexedCols = '2' on (m MAP<STRING, INT>, b BIGINT),
        // column `b` still receives minValues/maxValues stats.
        let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        map_builder.keys().append_value("k1");
        map_builder.values().append_value(1);
        map_builder.append(true).unwrap();
        map_builder.keys().append_value("k2");
        map_builder.values().append_value(2);
        map_builder.append(true).unwrap();
        let map_array = Arc::new(map_builder.finish());
        let map_schema = Arc::new(Schema::new(vec![
            Field::new("m", map_array.data_type().clone(), true),
            Field::new("b", DataType::Int64, true),
        ]));
        let map_batch = RecordBatch::try_new(
            map_schema.clone(),
            vec![map_array, Arc::new(Int64Array::from(vec![100, 200]))],
        )
        .unwrap();
        let mut map_buf = Vec::new();
        let mut map_writer = ArrowWriter::try_new(&mut map_buf, map_schema, None).unwrap();
        map_writer.write(&map_batch).unwrap();
        map_writer.close().unwrap();
        store
            .put(&Path::from("conv_map/part-0.parquet"), map_buf.into())
            .await?;

        let prepared_b = prepare(
            &task_ctx,
            LakeSourceConvertToDeltaInfo {
                source: ConvertSource::Parquet,
                path: "memory:///conv_map".to_string(),
                partition_columns: vec![],
                table_columns: None,
                properties: vec![(
                    "delta.dataSkippingNumIndexedCols".to_string(),
                    "2".to_string(),
                )],
                comment: None,
                collect_stats: true,
            },
        )
        .await?;
        prepared_b.publish.await?;

        let log_store_b = create_logstore_with_object_store(
            store,
            Url::parse("memory:///conv_map/").unwrap(),
            Default::default(),
        )?;
        let snapshot_b = DeltaSnapshot::try_new(
            log_store_b.as_ref(),
            DeltaSnapshotConfig::default(),
            None,
            None,
        )
        .await
        .map_err(external)?;
        let stats_b: serde_json::Value =
            serde_json::from_str(snapshot_b.adds()[0].stats.as_deref().unwrap()).unwrap();
        let min_b = stats_b["minValues"].as_object().unwrap();
        let max_b = stats_b["maxValues"].as_object().unwrap();
        assert_eq!(min_b.get("b").and_then(|v| v.as_i64()), Some(100));
        assert_eq!(max_b.get("b").and_then(|v| v.as_i64()), Some(200));
        Ok(())
    }
}
