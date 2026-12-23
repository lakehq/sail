// SPDX-License-Identifier: Apache-2.0
// SPDX-FileNotice: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements. See the NOTICE file distributed with this work for additional information regarding copyright ownership.
// SPDX-FileComment: Credit: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/crates/iceberg/src/spec/manifest/mod.rs
// SPDX-FileAttributionText: Notice: https://github.com/apache/iceberg-rust/blob/dc349284a4204c1a56af47fb3177ace6f9e899a0/NOTICE

use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::types::Value as AvroValue;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{Reader as AvroReader, Schema as AvroSchema, from_value as avro_from_value};
use serde_json::Value as JsonValue;

mod _serde;
mod data_file;
mod entry;
mod metadata;
mod schema;
mod writer;

// Provide data file avro helpers API surface
pub(crate) use _serde::deserialize_optional_vec;
use apache_avro::to_value;
pub use data_file::*;
pub use entry::*;
pub use metadata::*;
pub(crate) use schema::partition_stats_schemas;
pub use writer::*;

use crate::spec::Schema as IcebergSchema;
use crate::spec::avro_utils::create_avro_writer;
use crate::spec::metadata::format::FormatVersion;
use crate::spec::types::{PrimitiveType, StructType, Type};

const AVRO_OBJECT_HEADER: &[u8] = b"Obj\x01";

struct AvroObjectHeader {
    metadata: HashMap<String, Vec<u8>>,
    marker: [u8; 16],
    payload_offset: usize,
}

fn parse_avro_object_header(bytes: &[u8]) -> Result<AvroObjectHeader, String> {
    if !bytes.starts_with(AVRO_OBJECT_HEADER) {
        return Err("Invalid Avro object container magic".to_string());
    }
    let mut cursor = std::io::Cursor::new(&bytes[AVRO_OBJECT_HEADER.len()..]);
    let metadata_schema = AvroSchema::map(AvroSchema::Bytes).build();
    let metadata = GenericDatumReader::builder(&metadata_schema)
        .build()
        .and_then(|reader| reader.read_value(&mut cursor))
        .map_err(|error| format!("Avro object metadata error: {error}"))?;
    let AvroValue::Map(metadata) = metadata else {
        return Err("Avro object metadata is not a map".to_string());
    };
    let metadata = metadata
        .into_iter()
        .map(|(key, value)| match value {
            AvroValue::Bytes(value) => Ok((key, value)),
            _ => Err(format!("Avro object metadata {key:?} is not bytes")),
        })
        .collect::<Result<HashMap<_, _>, String>>()?;
    let mut marker = [0; 16];
    std::io::Read::read_exact(&mut cursor, &mut marker)
        .map_err(|error| format!("Missing Avro object container sync marker: {error}"))?;
    let payload_offset = AVRO_OBJECT_HEADER
        .len()
        .checked_add(
            usize::try_from(cursor.position())
                .map_err(|_| "Avro object header offset exceeds usize".to_string())?,
        )
        .ok_or_else(|| "Avro object header offset overflow".to_string())?;
    Ok(AvroObjectHeader {
        metadata,
        marker,
        payload_offset,
    })
}

fn replace_avro_schema_header_bytes(bytes: &[u8], schema: Vec<u8>) -> Result<Vec<u8>, String> {
    replace_avro_schema_header_bytes_with_limit(bytes, schema, usize::MAX)
}

fn replace_avro_schema_header_bytes_with_limit(
    bytes: &[u8],
    schema: Vec<u8>,
    limit: usize,
) -> Result<Vec<u8>, String> {
    let AvroObjectHeader {
        mut metadata,
        marker,
        payload_offset,
    } = parse_avro_object_header(bytes)?;
    metadata.insert("avro.schema".to_string(), schema);
    let metadata = metadata
        .into_iter()
        .map(|(key, value)| (key, AvroValue::Bytes(value)))
        .collect::<HashMap<_, _>>();
    let metadata_schema = AvroSchema::map(AvroSchema::Bytes).build();
    let mut encoded_metadata = crate::spec::avro_utils::LimitedWriter::new(Vec::new(), limit);
    GenericDatumWriter::builder(&metadata_schema)
        .build()
        .and_then(|writer| writer.write_value(&mut encoded_metadata, AvroValue::Map(metadata)))
        .map_err(|error| format!("Avro header serialization error: {error}"))?;
    let encoded_metadata = encoded_metadata.into_inner();
    let length = AVRO_OBJECT_HEADER
        .len()
        .checked_add(encoded_metadata.len())
        .and_then(|n| n.checked_add(marker.len()))
        .and_then(|n| n.checked_add(bytes.len() - payload_offset))
        .filter(|n| *n <= limit)
        .ok_or_else(|| "Manifest output byte limit exceeded".to_string())?;
    let mut output = Vec::with_capacity(length);
    output.extend_from_slice(AVRO_OBJECT_HEADER);
    output.extend_from_slice(&encoded_metadata);
    output.extend_from_slice(&marker);
    output.extend_from_slice(&bytes[payload_offset..]);
    Ok(output)
}

pub(crate) fn replace_avro_schema_header(
    bytes: &[u8],
    schema: &AvroSchema,
    partition_type: &StructType,
) -> Result<Vec<u8>, String> {
    replace_avro_schema_header_with_limit(bytes, schema, partition_type, usize::MAX)
}

pub(crate) fn replace_avro_schema_header_with_limit(
    bytes: &[u8],
    schema: &AvroSchema,
    partition_type: &StructType,
    limit: usize,
) -> Result<Vec<u8>, String> {
    let mut schema = serde_json::to_value(schema)
        .map_err(|error| format!("Avro schema serialization error: {error}"))?;
    // Typed Avro timestamp schemas discard Iceberg's adjust-to-utc property.
    // Add it only at the final JSON boundary, preserving the encoding adapters.
    for field in partition_type.fields() {
        let adjust_to_utc = match field.field_type.as_ref() {
            Type::Primitive(PrimitiveType::Timestamp | PrimitiveType::TimestampNs) => false,
            Type::Primitive(PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs) => true,
            _ => continue,
        };
        let object = find_avro_field_type(&mut schema, field.id)
            .and_then(non_null_avro_schema)
            .and_then(JsonValue::as_object_mut)
            .ok_or_else(|| {
                format!(
                    "Missing Avro timestamp schema for partition field {}",
                    field.id
                )
            })?;
        object.insert("adjust-to-utc".into(), JsonValue::Bool(adjust_to_utc));
    }
    let mut encoded_schema = crate::spec::avro_utils::LimitedWriter::new(Vec::new(), limit);
    serde_json::to_writer(&mut encoded_schema, &schema)
        .map_err(|error| format!("Avro schema serialization error: {error}"))?;
    replace_avro_schema_header_bytes_with_limit(bytes, encoded_schema.into_inner(), limit)
}

fn find_avro_field_type(schema: &mut JsonValue, field_id: i32) -> Option<&mut JsonValue> {
    match schema {
        JsonValue::Array(branches) => branches
            .iter_mut()
            .find_map(|branch| find_avro_field_type(branch, field_id)),
        JsonValue::Object(object) => {
            let fields = object.get_mut("fields")?.as_array_mut()?;
            for field in fields {
                let is_match = field
                    .get("field-id")
                    .and_then(JsonValue::as_i64)
                    .is_some_and(|id| id == i64::from(field_id));
                if is_match {
                    return field.get_mut("type");
                }
                if let Some(field_type) = field.get_mut("type")
                    && let Some(found) = find_avro_field_type(field_type, field_id)
                {
                    return Some(found);
                }
            }
            None
        }
        _ => None,
    }
}

fn non_null_avro_schema(schema: &mut JsonValue) -> Option<&mut JsonValue> {
    match schema {
        JsonValue::Array(branches) => branches
            .iter_mut()
            .find(|branch| branch.as_str() != Some("null")),
        schema => Some(schema),
    }
}

fn partition_avro_fields(schema: &mut JsonValue, id: i32) -> Result<&mut Vec<JsonValue>, String> {
    let partition_schema = find_avro_field_type(schema, id)
        .ok_or_else(|| format!("Avro schema is missing the partition field (id {id})"))?;
    non_null_avro_schema(partition_schema)
        .and_then(JsonValue::as_object_mut)
        .and_then(|record| record.get_mut("fields"))
        .and_then(JsonValue::as_array_mut)
        .ok_or_else(|| "Avro data file partition field is not a record".to_string())
}

fn fixed_schema_name(schema: &JsonValue) -> Option<(String, String)> {
    let object = schema.as_object()?;
    if object.get("type").and_then(JsonValue::as_str) != Some("fixed") {
        return None;
    }
    let name = object.get("name")?.as_str()?;
    let full_name = if name.contains('.') {
        name.to_string()
    } else if let Some(namespace) = object.get("namespace").and_then(JsonValue::as_str) {
        format!("{namespace}.{name}")
    } else {
        name.to_string()
    };
    Some((name.to_string(), full_name))
}

fn rename_fixed_schema(schema: &mut JsonValue, suffix: usize) -> Result<(), String> {
    let object = schema
        .as_object_mut()
        .ok_or_else(|| "Avro fixed schema must be an object".to_string())?;
    let name = object
        .get("name")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| "Avro fixed schema is missing its name".to_string())?;
    let name = match name.rsplit_once('.') {
        Some((namespace, name)) => format!("{namespace}.{name}_sail_{suffix}"),
        None => format!("{name}_sail_{suffix}"),
    };
    object.insert("name".to_string(), JsonValue::String(name));
    Ok(())
}

fn expand_partition_fixed_references(partition_fields: &mut [JsonValue]) -> Result<(), String> {
    let mut definitions = HashMap::<String, JsonValue>::new();
    let mut occurrences = HashMap::<String, usize>::new();
    for avro_field in partition_fields {
        let Some(field_schema) = avro_field.get_mut("type").and_then(non_null_avro_schema) else {
            continue;
        };
        if let Some(reference) = field_schema.as_str() {
            let Some(definition) = definitions.get(reference) else {
                continue;
            };
            let occurrence = occurrences.entry(reference.to_string()).or_insert(1);
            *occurrence += 1;
            *field_schema = definition.clone();
            rename_fixed_schema(field_schema, *occurrence)?;
            continue;
        }

        let Some((name, full_name)) = fixed_schema_name(field_schema) else {
            continue;
        };
        let occurrence = occurrences.entry(full_name.clone()).or_default();
        *occurrence += 1;
        if let Some(definition) = definitions.get(&full_name) {
            if definition != field_schema {
                return Err(format!(
                    "Avro partition schema contains conflicting definitions for {full_name}"
                ));
            }
            rename_fixed_schema(field_schema, *occurrence)?;
        } else {
            definitions.insert(name, field_schema.clone());
            definitions.insert(full_name, field_schema.clone());
        }
    }
    Ok(())
}

/// Iceberg's generic partition writer encodes fixed ByteBuffers using writeBytes,
/// while UUIDs use writeFixed. Preserve the published header when adapting the reader.
pub(crate) fn stats_avro_physical_header(bytes: &[u8]) -> Result<Option<Vec<u8>>, String> {
    let header = parse_avro_object_header(bytes)?;
    let raw = header
        .metadata
        .get("avro.schema")
        .ok_or("Missing Avro schema")?;
    let mut schema: JsonValue = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
    let fields = partition_avro_fields(&mut schema, 1)?;
    expand_partition_fixed_references(fields)?;
    let mut changed = false;
    for field in fields {
        if let Some(ty) = field.get_mut("type").and_then(non_null_avro_schema)
            && ty["type"] == "fixed"
        {
            if ty["logicalType"] == "uuid" {
                if let Some(object) = ty.as_object_mut() {
                    object.remove("logicalType");
                }
            } else if ty["logicalType"].is_null() {
                *ty = JsonValue::String("bytes".into());
            }
            changed = true;
        }
    }
    if !changed {
        return Ok(None);
    }
    let schema = serde_json::to_vec(&schema).map_err(|e| e.to_string())?;
    replace_avro_schema_header_bytes(bytes, schema).map(Some)
}

fn rewrite_partition_schema(
    schema: &mut JsonValue,
    partition_type: &StructType,
    iceberg_codec: bool,
) -> Result<(), String> {
    let partition_fields = partition_avro_fields(schema, 102)?;
    if iceberg_codec {
        let required_rewrites = partition_type
            .fields()
            .iter()
            .filter(|field| {
                matches!(
                    field.field_type.as_ref(),
                    Type::Primitive(PrimitiveType::Fixed(_) | PrimitiveType::Uuid)
                )
            })
            .count();
        let mut rewritten = 0;
        for avro_field in partition_fields.iter_mut() {
            let Some(field_id) = avro_field
                .get("field-id")
                .and_then(JsonValue::as_i64)
                .and_then(|id| i32::try_from(id).ok())
            else {
                continue;
            };
            let Some(partition_field) = partition_type.field_by_id(field_id) else {
                continue;
            };
            let Type::Primitive(primitive) = partition_field.field_type.as_ref() else {
                continue;
            };
            let Some(field_schema) = avro_field.get_mut("type").and_then(non_null_avro_schema)
            else {
                return Err(format!(
                    "Avro partition field {field_id} is missing its value schema"
                ));
            };
            match primitive {
                PrimitiveType::Fixed(_) => {
                    *field_schema = JsonValue::String("bytes".to_string());
                    rewritten += 1;
                }
                PrimitiveType::Uuid => {
                    if let Some(object) = field_schema.as_object_mut() {
                        object.remove("logicalType");
                    }
                    rewritten += 1;
                }
                _ => {}
            }
        }
        if rewritten != required_rewrites {
            return Err(format!(
                "Avro partition schema contains {rewritten} of {required_rewrites} fixed or UUID fields"
            ));
        }
    }
    expand_partition_fixed_references(partition_fields)
}

fn partition_avro_header(
    bytes: &[u8],
    partition_type: &StructType,
    iceberg_codec: bool,
) -> Result<Vec<u8>, String> {
    let header = parse_avro_object_header(bytes)?;
    let schema = header
        .metadata
        .get("avro.schema")
        .ok_or_else(|| "Avro object header is missing avro.schema metadata".to_string())?;
    let mut schema: JsonValue = serde_json::from_slice(schema)
        .map_err(|error| format!("Avro schema JSON error: {error}"))?;
    rewrite_partition_schema(&mut schema, partition_type, iceberg_codec)?;
    let schema = serde_json::to_vec(&schema)
        .map_err(|error| format!("Avro schema serialization error: {error}"))?;
    replace_avro_schema_header_bytes(bytes, schema)
}

fn decode_avro_values<T, F>(bytes: &[u8], max_entries: usize, decode: &F) -> Result<Vec<T>, String>
where
    F: FnMut(AvroValue) -> Result<T, String> + Clone,
{
    // A codec retry starts with fresh caller state (e.g. row IDs and byte budgets).
    let mut decode = decode.clone();
    AvroReader::new(bytes)
        .map_err(|error| format!("Avro reader error: {error}"))?
        .enumerate()
        .map(|(index, value)| {
            // Each codec attempt has its own counter; fallback must not charge entries twice.
            if index >= max_entries {
                return Err(format!("Manifest entry limit exceeded ({max_entries})"));
            }
            value
                .map_err(|error| format!("Avro read value error: {error}"))
                .and_then(&mut decode)
        })
        .collect()
}

fn decode_iceberg_avro<T, F>(
    bytes: &[u8],
    partition_type: &StructType,
    max_entries: usize,
    decode: F,
) -> Result<Vec<T>, String>
where
    F: FnMut(AvroValue) -> Result<T, String> + Clone,
{
    let (has_named_schema, requires_iceberg_codec) = partition_type.fields().iter().fold(
        (false, false),
        |(has_named_schema, requires_iceberg_codec), field| match field.field_type.as_ref() {
            Type::Primitive(PrimitiveType::Fixed(_) | PrimitiveType::Uuid) => (true, true),
            Type::Primitive(PrimitiveType::Decimal { .. }) => (true, requires_iceberg_codec),
            _ => (has_named_schema, requires_iceberg_codec),
        },
    );
    if !has_named_schema {
        return decode_avro_values(bytes, max_entries, &decode);
    }

    if !requires_iceberg_codec {
        let normalized_header = partition_avro_header(bytes, partition_type, false)?;
        return decode_avro_values(&normalized_header, max_entries, &decode);
    }

    let iceberg_result = partition_avro_header(bytes, partition_type, true)
        .and_then(|encoded_header| decode_avro_values(&encoded_header, max_entries, &decode));
    match iceberg_result {
        Ok(values) => Ok(values),
        Err(iceberg_error) => {
            let standard_result =
                partition_avro_header(bytes, partition_type, false).and_then(|normalized_header| {
                    decode_avro_values(&normalized_header, max_entries, &decode)
                });
            standard_result.map_err(|standard_error| {
                format!(
                    "Iceberg partition decoding failed ({iceberg_error}); standard Avro fallback also failed ({standard_error})"
                )
            })
        }
    }
}

fn validate_data_file_version(file: &DataFile, version: FormatVersion) -> Result<(), String> {
    if version == FormatVersion::V1 {
        if file.content != DataContentType::Data {
            return Err("Iceberg V1 manifests cannot contain delete files".into());
        }
        if !file.equality_ids.is_empty() || file.referenced_data_file.is_some() {
            return Err("Iceberg V1 cannot represent equality_ids or referenced_data_file".into());
        }
    }
    if version < FormatVersion::V3
        && (file.first_row_id.is_some()
            || file.content_offset.is_some()
            || file.content_size_in_bytes.is_some())
    {
        return Err(
            "Iceberg first_row_id, content_offset and content_size_in_bytes require V3".into(),
        );
    }
    Ok(())
}

/// Convert data files to avro bytes and write to writer. Return the bytes written.
pub fn write_data_files_to_avro<W: std::io::Write>(
    writer: &mut W,
    data_files: impl IntoIterator<Item = DataFile>,
    partition_type: &StructType,
    version: FormatVersion,
) -> Result<usize, String> {
    let (declared_schema, encoding_schema) = schema::data_file_schemas(partition_type, version)?;
    let mut avro_writer = create_avro_writer(&encoding_schema, Vec::new())
        .map_err(|error| format!("Avro writer creation error: {error}"))?;

    for data_file in data_files {
        validate_data_file_version(&data_file, version)?;
        let mut serde_df = _serde::DataFileSerde::from_data_file(data_file, partition_type)?;
        if version == FormatVersion::V1 {
            serde_df.block_size_in_bytes.get_or_insert(67_108_864);
        }
        let value = to_value(serde_df)
            .map_err(|e| format!("Avro to_value error: {e}"))?
            .resolve(&encoding_schema)
            .map_err(|e| format!("Avro resolve error: {e}"))?;
        avro_writer
            .append_value(value)
            .map_err(|e| format!("Avro append error: {e}"))?;
    }

    let encoded = avro_writer
        .into_inner()
        .map_err(|e| format!("Avro writer finalize error: {e}"))?;
    let output = replace_avro_schema_header(&encoded, &declared_schema, partition_type)?;
    writer
        .write_all(&output)
        .map_err(|error| format!("Avro output write error: {error}"))?;
    Ok(output.len())
}

/// Parse data files from avro bytes.
pub fn read_data_files_from_avro<R: std::io::Read>(
    reader: &mut R,
    schema: &IcebergSchema,
    partition_spec_id: i32,
    partition_type: &StructType,
    _version: FormatVersion,
) -> Result<Vec<DataFile>, String> {
    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .map_err(|error| format!("Avro input read error: {error}"))?;
    decode_iceberg_avro(&bytes, partition_type, usize::MAX, |value| {
        let serde_df: _serde::DataFileSerde =
            avro_from_value(&value).map_err(|e| format!("Avro decode DataFile error: {e}"))?;
        serde_df.into_data_file(partition_spec_id, partition_type, Some(schema))
    })
}

/// Reference to [`ManifestEntry`].
pub type ManifestEntryRef = Arc<ManifestEntry>;

/// Minimal entry view needed by garbage collection (`expire_snapshots` / `remove_orphan_files`),
/// avoiding decoding partition values and per-column metric/bound maps.
pub(crate) struct ManifestInventoryEntry {
    pub status: ManifestStatus,
    pub content: DataContentType,
    pub file_path: String,
    pub has_key_metadata: bool,
}

fn unwrap_avro_union(value: AvroValue) -> AvroValue {
    match value {
        AvroValue::Union(_, inner) => unwrap_avro_union(*inner),
        other => other,
    }
}

fn extract_inventory_entry(
    value: AvroValue,
    version: FormatVersion,
) -> Result<ManifestInventoryEntry, String> {
    let AvroValue::Record(fields) = unwrap_avro_union(value) else {
        return Err("Avro manifest entry is not a record".to_string());
    };
    let mut status: Option<ManifestStatus> = None;
    let mut data_file_fields: Option<Vec<(String, AvroValue)>> = None;
    for (name, val) in fields {
        match name.as_str() {
            "status" => {
                let AvroValue::Int(code) = unwrap_avro_union(val) else {
                    return Err("Avro manifest entry status must be int".to_string());
                };
                status = Some(match code {
                    0 => ManifestStatus::Existing,
                    1 => ManifestStatus::Added,
                    2 => ManifestStatus::Deleted,
                    other => return Err(format!("Invalid Iceberg manifest status: {other}")),
                });
            }
            "data_file" => {
                let AvroValue::Record(df) = unwrap_avro_union(val) else {
                    return Err("Avro manifest entry data_file is not a record".to_string());
                };
                data_file_fields = Some(df);
            }
            _ => {}
        }
    }
    let status = status.ok_or_else(|| "Missing manifest entry status".to_string())?;
    let data_file_fields =
        data_file_fields.ok_or_else(|| "Missing manifest entry data_file".to_string())?;
    let mut content = DataContentType::Data;
    let mut file_path: Option<String> = None;
    let mut has_key_metadata = false;
    for (name, val) in data_file_fields {
        match name.as_str() {
            "content" => {
                let AvroValue::Int(code) = unwrap_avro_union(val) else {
                    return Err("Avro data_file content must be int".to_string());
                };
                content = match code {
                    0 => DataContentType::Data,
                    1 => DataContentType::PositionDeletes,
                    2 => DataContentType::EqualityDeletes,
                    other => return Err(format!("Invalid Iceberg data file content: {other}")),
                };
            }
            "file_path" => {
                let AvroValue::String(path) = unwrap_avro_union(val) else {
                    return Err("Avro data_file file_path must be string".to_string());
                };
                file_path = Some(path);
            }
            "key_metadata" => {
                has_key_metadata = !matches!(unwrap_avro_union(val), AvroValue::Null);
            }
            _ => {}
        }
    }
    if version == FormatVersion::V1 && content != DataContentType::Data {
        return Err("Iceberg V1 manifests cannot contain delete files".to_string());
    }
    let file_path = file_path.ok_or_else(|| "Missing data_file file_path".to_string())?;
    Ok(ManifestInventoryEntry {
        status,
        content,
        file_path,
        has_key_metadata,
    })
}

/// A manifest contains metadata and a list of entries.
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Manifest {
    /// Metadata about the manifest.
    pub metadata: ManifestMetadata,
    /// Entries in the manifest.
    pub entries: Vec<ManifestEntryRef>,
}

impl Manifest {
    /// Create a new manifest.
    pub fn new(metadata: ManifestMetadata, entries: Vec<ManifestEntry>) -> Self {
        Self {
            metadata,
            entries: entries.into_iter().map(Arc::new).collect(),
        }
    }

    /// Get the entries in the manifest.
    pub fn entries(&self) -> &[ManifestEntryRef] {
        &self.entries
    }

    /// Get the metadata of the manifest.
    pub fn metadata(&self) -> &ManifestMetadata {
        &self.metadata
    }

    /// Consume this Manifest, returning its constituent parts
    pub fn into_parts(self) -> (Vec<ManifestEntryRef>, ManifestMetadata) {
        let Self { entries, metadata } = self;
        (entries, metadata)
    }

    /// Parse manifest metadata and entries from bytes of avro file.
    pub(crate) fn try_from_avro_bytes(
        bs: &[u8],
    ) -> Result<(ManifestMetadata, Vec<ManifestEntry>), String> {
        Self::decode_avro_entries(bs, |entry, _| Ok(entry))
    }

    /// Decode additional entry fields through the same partition codec and typed validation
    /// as normal manifest reads, including the standard-Avro fallback for fixed partitions.
    pub(crate) fn decode_avro_entries<T>(
        bs: &[u8],
        decode: impl Fn(ManifestEntry, &AvroValue) -> Result<T, String>,
    ) -> Result<(ManifestMetadata, Vec<T>), String> {
        Self::decode_avro_entries_with_limit(bs, usize::MAX, |entry, value, _| decode(entry, value))
    }

    /// Bound all records, including deleted entries, before collecting decoded values.
    pub(crate) fn decode_avro_entries_with_limit<T>(
        bs: &[u8],
        max_entries: usize,
        mut decode: impl FnMut(ManifestEntry, &AvroValue, FormatVersion) -> Result<T, String> + Clone,
    ) -> Result<(ManifestMetadata, Vec<T>), String> {
        // Parse manifest metadata from avro user metadata
        let header = parse_avro_object_header(bs)?;
        let metadata = ManifestMetadata::parse_from_avro_meta(&header.metadata)?;

        // For entries, use typed serde model
        let partition_type = metadata
            .partition_spec
            .partition_type(&metadata.schema)
            .map_err(|e| format!("Partition type error: {e}"))?;
        let version = metadata.format_version;
        let partition = &partition_type;
        let table_schema = &metadata.schema;
        let spec_id = metadata.partition_spec.spec_id();
        let entries = decode_iceberg_avro(bs, partition, max_entries, move |value| {
            let entry = match version {
                FormatVersion::V1 => {
                    let entry: _serde::ManifestEntryV1 = avro_from_value(&value)
                        .map_err(|e| format!("Avro decode v1 entry error: {e}"))?;
                    entry.into_entry(spec_id, partition, Some(table_schema))?
                }
                FormatVersion::V2 | FormatVersion::V3 => {
                    let entry: _serde::ManifestEntryV2 = avro_from_value(&value)
                        .map_err(|e| format!("Avro decode entry error: {e}"))?;
                    entry.into_entry(spec_id, partition, Some(table_schema))?
                }
            };
            decode(entry, &value, version)
        })?;

        Ok((metadata, entries))
    }

    /// Parse a manifest from bytes of avro file.
    pub fn parse_avro(bs: &[u8]) -> Result<Self, String> {
        let (metadata, entries) = Self::try_from_avro_bytes(bs)?;
        Ok(Manifest::new(metadata, entries))
    }

    /// Decode only the fields needed for garbage-collection reachability inventories.
    pub(crate) fn decode_inventory_entries(
        bs: &[u8],
    ) -> Result<Vec<ManifestInventoryEntry>, String> {
        let header = parse_avro_object_header(bs)?;
        let metadata = ManifestMetadata::parse_from_avro_meta(&header.metadata)?;
        let partition_type = metadata
            .partition_spec
            .partition_type(&metadata.schema)
            .map_err(|e| format!("Partition type error: {e}"))?;
        let version = metadata.format_version;
        decode_iceberg_avro(bs, &partition_type, usize::MAX, move |value| {
            extract_inventory_entry(value, version)
        })
    }

    pub fn to_avro_bytes_v2(&self) -> Result<Vec<u8>, String> {
        let builder = ManifestWriterBuilder::new(None, None, self.metadata.clone());
        let mut w = builder.build();
        for e in &self.entries {
            w.add_entry(e.as_ref().clone());
        }
        w.to_avro_bytes_v2()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::Arc;

    use apache_avro::{Writer as AvroWriter, to_value};
    use serde_json::{Value as JsonValue, json};

    use super::{read_data_files_from_avro, rewrite_partition_schema, write_data_files_to_avro};
    use crate::spec::types::{NestedField, PrimitiveType, StructType, Type};
    use crate::spec::{
        DataContentType, DataFile, DataFileFormat, FormatVersion, Literal, PrimitiveLiteral, Schema,
    };

    #[test]
    fn data_file_writer_rejects_zero_decimal_precision() {
        let partition_type = StructType::new(vec![Arc::new(NestedField::optional(
            1000,
            "p",
            Type::Primitive(PrimitiveType::Decimal {
                precision: 0,
                scale: 0,
            }),
        ))]);
        let mut output = Vec::new();
        assert_eq!(
            write_data_files_to_avro(&mut output, [], &partition_type, FormatVersion::V2),
            Err("Avro decimal precision must be positive".to_string())
        );
        assert!(output.is_empty());
    }

    #[test]
    fn test_rewrite_partition_schema_preserves_external_record_layout() {
        let partition_type = StructType::new(vec![
            Arc::new(NestedField::optional(
                1000,
                "fixed_value",
                Type::Primitive(PrimitiveType::Fixed(3)),
            )),
            Arc::new(NestedField::optional(
                1001,
                "uuid_value",
                Type::Primitive(PrimitiveType::Uuid),
            )),
            Arc::new(NestedField::optional(
                1002,
                "decimal_value",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 9,
                    scale: 2,
                }),
            )),
        ]);
        let mut schema = json!({
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {"name": "status", "type": "int", "field-id": 0},
                {
                    "name": "data_file",
                    "field-id": 2,
                    "type": {
                        "type": "record",
                        "name": "r2",
                        "fields": [
                            {
                                "name": "partition",
                                "field-id": 102,
                                "type": {
                                    "type": "record",
                                    "name": "r102",
                                    "fields": [
                                        {
                                            "name": "fixed_value",
                                            "field-id": 1000,
                                            "type": [
                                                "null",
                                                {"type": "fixed", "name": "fixed_3", "size": 3}
                                            ]
                                        },
                                        {
                                            "name": "uuid_value",
                                            "field-id": 1001,
                                            "type": {
                                                "type": "fixed",
                                                "name": "uuid_fixed",
                                                "size": 16,
                                                "logicalType": "uuid"
                                            }
                                        },
                                        {
                                            "name": "decimal_value",
                                            "field-id": 1002,
                                            "type": {
                                                "type": "fixed",
                                                "name": "decimal_9_2",
                                                "size": 4,
                                                "logicalType": "decimal",
                                                "precision": 9,
                                                "scale": 2
                                            }
                                        }
                                    ]
                                }
                            },
                            {"name": "referenced_data_file", "field-id": 143, "type": ["null", "string"]}
                        ]
                    }
                }
            ]
        });

        assert_eq!(
            rewrite_partition_schema(&mut schema, &partition_type, true),
            Ok(())
        );

        assert_eq!(schema.pointer("/fields/1/type/name"), Some(&json!("r2")));
        assert_eq!(
            schema.pointer("/fields/1/type/fields/1/field-id"),
            Some(&json!(143))
        );
        assert_eq!(
            schema.pointer("/fields/1/type/fields/0/type/fields/0/type/1"),
            Some(&json!("bytes"))
        );
        assert_eq!(
            schema.pointer("/fields/1/type/fields/0/type/fields/1/type/type"),
            Some(&json!("fixed"))
        );
        assert!(
            schema
                .pointer("/fields/1/type/fields/0/type/fields/1/type/logicalType")
                .is_none()
        );
        assert_eq!(
            schema.pointer("/fields/1/type/fields/0/type/fields/2/type/logicalType"),
            Some(&json!("decimal"))
        );
    }

    #[test]
    fn legacy_nullable_partition_records_remain_readable() -> Result<(), String> {
        let table_schema = Schema::builder()
            .with_fields([Arc::new(NestedField::optional(
                1,
                "p",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()?;
        let partition_type = StructType::new(vec![Arc::new(NestedField::optional(
            1000,
            "p",
            Type::Primitive(PrimitiveType::Long),
        ))]);
        let (_, encoding_schema) =
            super::schema::data_file_schemas(&partition_type, FormatVersion::V2)?;
        let mut schema =
            serde_json::to_value(&encoding_schema).map_err(|error| error.to_string())?;
        let partition = super::find_avro_field_type(&mut schema, 102).ok_or("missing partition")?;
        *partition = json!(["null", partition.clone()]);
        let schema = apache_avro::Schema::parse_str(&schema.to_string())
            .map_err(|error| error.to_string())?;
        let mut file: super::_serde::DataFileSerde = serde_json::from_value(json!({
            "file_path": "data.parquet", "file_format": "PARQUET",
            "record_count": 1, "file_size_in_bytes": 20
        }))
        .map_err(|error| error.to_string())?;
        file.partition = Some(crate::spec::types::RawLiteral::from_struct_values(
            &[Some(Literal::Primitive(PrimitiveLiteral::Long(7)))],
            &partition_type,
        )?);
        let value = to_value(file)
            .and_then(|value| value.resolve(&schema))
            .map_err(|error| error.to_string())?;
        let mut writer = AvroWriter::new(&schema, Vec::new()).map_err(|error| error.to_string())?;
        writer
            .append_value(value)
            .map_err(|error| error.to_string())?;
        let bytes = writer.into_inner().map_err(|error| error.to_string())?;
        let files = read_data_files_from_avro(
            &mut bytes.as_slice(),
            &table_schema,
            0,
            &partition_type,
            FormatVersion::V2,
        )?;
        assert_eq!(
            files[0].partition,
            vec![Some(Literal::Primitive(PrimitiveLiteral::Long(7)))]
        );
        Ok(())
    }

    #[test]
    fn test_read_data_files_falls_back_after_typed_fixed_decode_error() -> Result<(), String> {
        let table_schema = Schema::builder()
            .with_fields([
                Arc::new(NestedField::optional(
                    1,
                    "first_fixed",
                    Type::Primitive(PrimitiveType::Fixed(3)),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "second_fixed",
                    Type::Primitive(PrimitiveType::Fixed(3)),
                )),
            ])
            .build()?;
        let partition_type = StructType::new(vec![
            Arc::new(NestedField::optional(
                1000,
                "first_fixed",
                Type::Primitive(PrimitiveType::Fixed(3)),
            )),
            Arc::new(NestedField::optional(
                1001,
                "second_fixed",
                Type::Primitive(PrimitiveType::Fixed(3)),
            )),
        ]);
        let expected_partition = vec![
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![4, 5, 6]))),
            Some(Literal::Primitive(PrimitiveLiteral::Binary(vec![4, 7, 8]))),
        ];
        let data_file = DataFile {
            content: DataContentType::Data,
            file_path: "data.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: expected_partition.clone(),
            record_count: 1,
            file_size_in_bytes: 1,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let (legacy_schema, _) =
            super::schema::data_file_schemas(&partition_type, FormatVersion::V2)?;
        let mut null_partition_file = data_file.clone();
        null_partition_file.partition = vec![None, None];
        let null_value = to_value(super::_serde::DataFileSerde::from_data_file(
            null_partition_file,
            &partition_type,
        )?)
        .and_then(|value| value.resolve(&legacy_schema))
        .map_err(|error| error.to_string())?;
        let value = to_value(super::_serde::DataFileSerde::from_data_file(
            data_file,
            &partition_type,
        )?)
        .map_err(|error| format!("Avro to_value error: {error}"))?
        .resolve(&legacy_schema)
        .map_err(|error| format!("Avro resolve error: {error}"))?;
        let mut writer = AvroWriter::new(&legacy_schema, Vec::new())
            .map_err(|error| format!("Avro writer creation error: {error}"))?;
        // The first attempt decodes one complete record before failing on fixed values.
        writer
            .append_value(null_value)
            .map_err(|error| error.to_string())?;
        writer
            .append_value(value)
            .map_err(|error| format!("Avro append error: {error}"))?;
        let bytes = writer
            .into_inner()
            .map_err(|error| format!("Avro writer finalize error: {error}"))?;
        let header = super::parse_avro_object_header(&bytes)?;
        let mut header_schema: JsonValue = serde_json::from_slice(
            header
                .metadata
                .get("avro.schema")
                .ok_or_else(|| "Avro schema header metadata is missing".to_string())?,
        )
        .map_err(|error| format!("Avro schema JSON error: {error}"))?;
        let partition_fields = super::partition_avro_fields(&mut header_schema, 102)?;
        let (first_field, remaining_fields) = partition_fields
            .split_first_mut()
            .ok_or_else(|| "First partition field is missing".to_string())?;
        let fixed_definition = first_field
            .get_mut("type")
            .and_then(super::non_null_avro_schema)
            .ok_or_else(|| "First fixed schema is missing".to_string())?
            .clone();
        let second_schema = remaining_fields
            .first_mut()
            .and_then(|field| field.get_mut("type"))
            .and_then(super::non_null_avro_schema)
            .ok_or_else(|| "Second fixed schema is missing".to_string())?;
        *second_schema = fixed_definition;
        let header_schema = serde_json::to_vec(&header_schema)
            .map_err(|error| format!("Avro schema serialization error: {error}"))?;
        let bytes = super::replace_avro_schema_header_bytes(&bytes, header_schema)?;

        let decode = |value| {
            let file: super::_serde::DataFileSerde =
                apache_avro::from_value(&value).map_err(|error| error.to_string())?;
            file.into_data_file(0, &partition_type, Some(&table_schema))
        };
        let iceberg_bytes = super::partition_avro_header(&bytes, &partition_type, true)?;
        let decoded = std::cell::Cell::new(0);
        assert!(
            super::decode_avro_values(&iceberg_bytes, 2, &|value| {
                let file = decode(value)?;
                decoded.set(decoded.get() + 1);
                Ok(file)
            })
            .is_err()
        );
        assert_eq!(decoded.get(), 1);
        // Row lineage and materialization budgets must restart along with the codec.
        let mut ordinal = 0;
        let ordinals = super::decode_iceberg_avro(&bytes, &partition_type, 2, move |value| {
            decode(value)?;
            ordinal += 1;
            Ok(ordinal)
        })?;
        assert_eq!(ordinals, vec![1, 2]);
        assert!(
            super::decode_iceberg_avro(&bytes, &partition_type, 1, decode)
                .err()
                .ok_or("expected entry budget error")?
                .contains("Manifest entry limit exceeded")
        );

        let parsed = read_data_files_from_avro(
            &mut Cursor::new(bytes),
            &table_schema,
            0,
            &partition_type,
            FormatVersion::V2,
        )?;
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].partition, vec![None, None]);
        assert_eq!(parsed[1].partition, expected_partition);
        Ok(())
    }
}
