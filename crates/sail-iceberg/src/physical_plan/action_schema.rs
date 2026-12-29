// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Schema, SchemaRef, UnionFields, UnionMode,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result};
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use serde::{Deserialize, Serialize};

use crate::spec::types::PrimitiveType;
use crate::spec::types::values::{Datum, Literal, PrimitiveLiteral};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, PartitionSpec, Schema as IcebergSchema,
    TableRequirement,
};

pub const COL_ACTION: &str = "action";

static ACTION_FIELDS: LazyLock<Vec<FieldRef>> = LazyLock::new(|| {
    #[expect(
        clippy::unwrap_used,
        reason = "ACTION_FIELDS is a process-global constant."
    )]
    let fields = iceberg_action_fields_build()
        .map_err(|msg| format!("iceberg action fields initialization failed: {msg}"))
        .unwrap();
    fields
});
static ACTION_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| Arc::new(Schema::new((*ACTION_FIELDS).clone())));

#[derive(Debug, Clone, Default, PartialEq)]
pub struct CommitMeta {
    pub table_uri: String,
    pub row_count: u64,
    pub action_summary: Option<crate::operation_metrics::IcebergActionSummary>,
    pub removed_data_file_paths: Vec<String>,
    pub referenced_data_file_paths: Vec<String>,
    pub skip_empty_commit: bool,
    pub requirements: Vec<TableRequirement>,
    pub table_properties: Vec<(String, String)>,
    pub snapshot_properties: BTreeMap<String, String>,
    pub lakehouse_table: Option<LakehouseExecutionContext>,
    pub schema: Option<IcebergSchema>,
    pub writer_schema: Option<IcebergSchema>,
    pub partition_spec: Option<PartitionSpec>,
    /// Minimum total rows required to commit write-time Puffin statistics, when collection is enabled.
    pub write_statistics_min_rows: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitMetaAction {
    pub table_uri: String,
    pub row_count: u64,
    pub action_summary_json: Option<String>,
    pub removed_data_file_paths: Vec<String>,
    #[serde(default)]
    pub referenced_data_file_paths: Vec<String>,
    pub skip_empty_commit: bool,
    /// Requirements are relatively small but hard to trace into Arrow schema; keep as JSON.
    pub requirements_json: String,
    /// Table properties are applied only when bootstrapping new table metadata.
    pub table_properties_json: String,
    /// Per-write annotations, independent of persistent table properties.
    pub snapshot_properties_json: String,
    pub lakehouse_table_json: Option<String>,
    /// Optional Iceberg Schema JSON (rare) to avoid huge Arrow schema.
    pub schema_json: Option<String>,
    /// Schema to validate at commit, before any schema update by this writer.
    pub writer_schema_json: Option<String>,
    /// Optional PartitionSpec JSON (rare) to avoid huge Arrow schema.
    pub partition_spec_json: Option<String>,
    #[serde(default)]
    pub write_statistics_min_rows: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableStatsAction {
    pub field_id: i32,
    /// `None` marks the field as disqualified on this writer partition.
    pub sketch_bytes: Option<serde_bytes::ByteBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PartitionValue {
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    /// Stored as decimal string because `serde_arrow` does not support `i128` natively.
    Int128(String),
    /// Stored as decimal string because `serde_arrow` does not support `u128` natively.
    UInt128(String),
    Binary(Vec<u8>),
    /// The marker payload is required because `serde_arrow` cannot serialize a unit union variant.
    Null(bool),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddFileAction {
    pub content: String,
    pub file_path: String,
    pub file_format: String,
    pub partition: Vec<PartitionValue>,
    pub record_count: u64,
    pub file_size_in_bytes: u64,
    pub column_sizes: BTreeMap<i32, u64>,
    pub value_counts: BTreeMap<i32, u64>,
    pub null_value_counts: BTreeMap<i32, u64>,
    pub nan_value_counts: BTreeMap<i32, u64>,
    pub lower_bounds_json: String,
    pub upper_bounds_json: String,
    pub split_offsets: Vec<i64>,
    pub equality_ids: Vec<i32>,
    pub sort_order_id: Option<i32>,
    pub first_row_id: Option<i64>,
    pub partition_spec_id: i32,
    pub referenced_data_file: Option<String>,
    pub content_offset: Option<i64>,
    pub content_size_in_bytes: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteFileAction {
    pub data_file: AddFileAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExecAction {
    #[serde(rename = "add")]
    Add(AddFileAction),
    #[serde(rename = "delete")]
    Delete(DeleteFileAction),
    #[serde(rename = "commit_meta")]
    CommitMeta(CommitMetaAction),
    #[serde(rename = "table_stats")]
    TableStats(TableStatsAction),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct BoundAction {
    field_id: i32,
    primitive_type: PrimitiveType,
    value: BoundValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value")]
enum BoundValue {
    Boolean(bool),
    Int(i32),
    Long(i64),
    FloatBits(u32),
    DoubleBits(u64),
    Int128(String),
    UInt128(String),
    String(String),
    Binary(Vec<u8>),
}

impl From<&PrimitiveLiteral> for BoundValue {
    fn from(value: &PrimitiveLiteral) -> Self {
        match value {
            PrimitiveLiteral::Boolean(value) => Self::Boolean(*value),
            PrimitiveLiteral::Int(value) => Self::Int(*value),
            PrimitiveLiteral::Long(value) => Self::Long(*value),
            PrimitiveLiteral::Float(value) => Self::FloatBits(value.to_bits()),
            PrimitiveLiteral::Double(value) => Self::DoubleBits(value.to_bits()),
            PrimitiveLiteral::Int128(value) => Self::Int128(value.to_string()),
            PrimitiveLiteral::UInt128(value) => Self::UInt128(value.to_string()),
            PrimitiveLiteral::String(value) => Self::String(value.clone()),
            PrimitiveLiteral::Binary(value) => Self::Binary(value.clone()),
        }
    }
}

impl TryFrom<BoundValue> for PrimitiveLiteral {
    type Error = DataFusionError;

    fn try_from(value: BoundValue) -> Result<Self> {
        match value {
            BoundValue::Boolean(value) => Ok(Self::Boolean(value)),
            BoundValue::Int(value) => Ok(Self::Int(value)),
            BoundValue::Long(value) => Ok(Self::Long(value)),
            BoundValue::FloatBits(value) => Ok(Self::Float(ordered_float::OrderedFloat(
                f32::from_bits(value),
            ))),
            BoundValue::DoubleBits(value) => Ok(Self::Double(ordered_float::OrderedFloat(
                f64::from_bits(value),
            ))),
            BoundValue::Int128(value) => value.parse::<i128>().map(Self::Int128).map_err(|error| {
                DataFusionError::Plan(format!("failed to parse i128 bound literal: {error}"))
            }),
            BoundValue::UInt128(value) => {
                value.parse::<u128>().map(Self::UInt128).map_err(|error| {
                    DataFusionError::Plan(format!("failed to parse u128 bound literal: {error}"))
                })
            }
            BoundValue::String(value) => Ok(Self::String(value)),
            BoundValue::Binary(value) => Ok(Self::Binary(value)),
        }
    }
}

fn encode_bounds(bounds: &std::collections::HashMap<i32, Datum>) -> Result<String> {
    let mut actions = bounds
        .iter()
        .map(|(field_id, datum)| BoundAction {
            field_id: *field_id,
            primitive_type: datum.r#type.clone(),
            value: BoundValue::from(&datum.literal),
        })
        .collect::<Vec<_>>();
    actions.sort_by_key(|action| action.field_id);
    serde_json::to_string(&actions).map_err(|error| DataFusionError::External(Box::new(error)))
}

fn decode_bounds(value: &str) -> Result<std::collections::HashMap<i32, Datum>> {
    let actions = serde_json::from_str::<Vec<BoundAction>>(value)
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    actions
        .into_iter()
        .map(|action| {
            let literal = PrimitiveLiteral::try_from(action.value)?;
            if !action.primitive_type.compatible(&literal) {
                return Err(DataFusionError::Plan(format!(
                    "bound literal is not compatible with Iceberg type {} for field {}",
                    action.primitive_type, action.field_id
                )));
            }
            Ok((action.field_id, Datum::new(action.primitive_type, literal)))
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActionRow {
    pub action: ExecAction,
}

fn partition_value_union_type() -> DataType {
    // serde_arrow 0.14 always creates non-null Union arrays (UnionBuilder::is_nullable = false).
    // The union variants match the PartitionValue enum definition order.
    #[expect(
        clippy::unwrap_used,
        reason = "partition_value_union_type is a process-global constant."
    )]
    let union_fields = UnionFields::try_new(
        [0i8, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        [
            Arc::new(Field::new("Boolean", DataType::Boolean, false)),
            Arc::new(Field::new("Int", DataType::Int32, false)),
            Arc::new(Field::new("Long", DataType::Int64, false)),
            Arc::new(Field::new("Float", DataType::Float32, false)),
            Arc::new(Field::new("Double", DataType::Float64, false)),
            Arc::new(Field::new("String", DataType::Utf8, false)),
            Arc::new(Field::new("Int128", DataType::Utf8, false)),
            Arc::new(Field::new("UInt128", DataType::Utf8, false)),
            Arc::new(Field::new(
                "Binary",
                DataType::List(Arc::new(Field::new("element", DataType::UInt8, false))),
                false,
            )),
            Arc::new(Field::new("Null", DataType::Boolean, false)),
        ],
    )
    .unwrap();
    DataType::Union(union_fields, UnionMode::Dense)
}

fn map_type_i32_u64() -> DataType {
    // Arrow Map is represented as `Map<entries: Struct<keys: Int32, values: UInt64>>`.
    let entries_struct = DataType::Struct(
        vec![
            Arc::new(Field::new("keys", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::UInt64, false)),
        ]
        .into(),
    );
    let entries_field = Arc::new(Field::new("entries", entries_struct, false));
    DataType::Map(entries_field, false)
}

fn iceberg_action_tracing_options()
-> std::result::Result<serde_arrow::schema::TracingOptions, String> {
    use serde_arrow::schema::TracingOptions;

    TracingOptions::default()
        .map_as_struct(false)
        .strings_as_large_utf8(false)
        .sequence_as_large_list(false)
        .overwrite(
            "action.add.column_sizes",
            Field::new("column_sizes", map_type_i32_u64(), false),
        )
        .and_then(|opts| {
            opts.overwrite(
                "action.add.value_counts",
                Field::new("value_counts", map_type_i32_u64(), false),
            )
        })
        .and_then(|opts| {
            opts.overwrite(
                "action.add.null_value_counts",
                Field::new("null_value_counts", map_type_i32_u64(), false),
            )
        })
        .and_then(|opts| {
            opts.overwrite(
                "action.add.nan_value_counts",
                Field::new("nan_value_counts", map_type_i32_u64(), false),
            )
        })
        .and_then(|opts| {
            // serde_arrow 0.14 always produces non-null Union arrays (UnionBuilder::is_nullable
            // is hardcoded to false). Override the partition field so that the static schema
            // matches the actual serialized data, preventing Arrow 58's RecordBatch::try_new
            // from rejecting the nullability mismatch.
            let partition_item =
                Arc::new(Field::new("element", partition_value_union_type(), false));
            opts.overwrite(
                "action.add.partition",
                Field::new("partition", DataType::List(partition_item), false),
            )
        })
        .and_then(|opts| {
            let partition_item =
                Arc::new(Field::new("element", partition_value_union_type(), false));
            opts.overwrite(
                "action.delete.data_file.partition",
                Field::new("partition", DataType::List(partition_item), false),
            )
        })
        .and_then(|opts| {
            opts.overwrite(
                "action.delete.data_file.nan_value_counts",
                Field::new("nan_value_counts", map_type_i32_u64(), false),
            )
        })
        .and_then(|opts| {
            opts.overwrite(
                "action.table_stats.sketch_bytes",
                Field::new("sketch_bytes", DataType::Binary, true),
            )
        })
        .map_err(|e| format!("failed to build serde_arrow tracing options: {e}"))
}

fn iceberg_action_fields_build() -> std::result::Result<Vec<FieldRef>, String> {
    use serde_arrow::schema::SchemaLike;

    Vec::<FieldRef>::from_type::<ActionRow>(iceberg_action_tracing_options()?)
        .map_err(|e| format!("ActionRow schema tracing failed: {e}"))
}

fn iceberg_action_fields() -> Result<&'static Vec<FieldRef>> {
    Ok(&*ACTION_FIELDS)
}

pub fn iceberg_action_schema() -> Result<SchemaRef> {
    Ok(Arc::clone(&*ACTION_SCHEMA))
}

impl From<PrimitiveLiteral> for PartitionValue {
    fn from(p: PrimitiveLiteral) -> Self {
        match p {
            PrimitiveLiteral::Boolean(v) => PartitionValue::Boolean(v),
            PrimitiveLiteral::Int(v) => PartitionValue::Int(v),
            PrimitiveLiteral::Long(v) => PartitionValue::Long(v),
            PrimitiveLiteral::Float(v) => PartitionValue::Float(v.0),
            PrimitiveLiteral::Double(v) => PartitionValue::Double(v.0),
            PrimitiveLiteral::String(v) => PartitionValue::String(v),
            PrimitiveLiteral::Int128(v) => PartitionValue::Int128(v.to_string()),
            PrimitiveLiteral::UInt128(v) => PartitionValue::UInt128(v.to_string()),
            PrimitiveLiteral::Binary(v) => PartitionValue::Binary(v),
        }
    }
}

impl TryFrom<PartitionValue> for PrimitiveLiteral {
    type Error = DataFusionError;

    fn try_from(v: PartitionValue) -> Result<Self> {
        match v {
            PartitionValue::Boolean(x) => Ok(PrimitiveLiteral::Boolean(x)),
            PartitionValue::Int(x) => Ok(PrimitiveLiteral::Int(x)),
            PartitionValue::Long(x) => Ok(PrimitiveLiteral::Long(x)),
            PartitionValue::Float(x) => Ok(PrimitiveLiteral::Float(ordered_float::OrderedFloat(x))),
            PartitionValue::Double(x) => {
                Ok(PrimitiveLiteral::Double(ordered_float::OrderedFloat(x)))
            }
            PartitionValue::String(x) => Ok(PrimitiveLiteral::String(x)),
            PartitionValue::Int128(s) => {
                s.parse::<i128>()
                    .map(PrimitiveLiteral::Int128)
                    .map_err(|e| {
                        DataFusionError::Plan(format!(
                            "failed to parse i128 partition literal: {e}"
                        ))
                    })
            }
            PartitionValue::UInt128(s) => {
                s.parse::<u128>()
                    .map(PrimitiveLiteral::UInt128)
                    .map_err(|e| {
                        DataFusionError::Plan(format!(
                            "failed to parse u128 partition literal: {e}"
                        ))
                    })
            }
            PartitionValue::Binary(x) => Ok(PrimitiveLiteral::Binary(x)),
            PartitionValue::Null(_) => Err(DataFusionError::Internal(
                "null partition marker cannot be converted to a primitive literal".to_string(),
            )),
        }
    }
}

impl TryFrom<DataFile> for AddFileAction {
    type Error = DataFusionError;

    fn try_from(df: DataFile) -> Result<Self> {
        let lower_bounds_json = encode_bounds(&df.lower_bounds)?;
        let upper_bounds_json = encode_bounds(&df.upper_bounds)?;
        let partition = df
            .partition
            .into_iter()
            .map(|opt| match opt {
                None => Ok(PartitionValue::Null(false)),
                Some(Literal::Primitive(p)) => Ok(p.into()),
                Some(other) => Err(DataFusionError::Internal(format!(
                    "unsupported non-primitive partition literal in DataFile: {other:?}"
                ))),
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(AddFileAction {
            content: df.content.as_action_str().to_string(),
            file_path: df.file_path,
            file_format: df.file_format.as_action_str().to_string(),
            partition,
            record_count: df.record_count,
            file_size_in_bytes: df.file_size_in_bytes,
            column_sizes: df.column_sizes.into_iter().collect(),
            value_counts: df.value_counts.into_iter().collect(),
            null_value_counts: df.null_value_counts.into_iter().collect(),
            nan_value_counts: df.nan_value_counts.into_iter().collect(),
            lower_bounds_json,
            upper_bounds_json,
            split_offsets: df.split_offsets,
            equality_ids: df.equality_ids,
            sort_order_id: df.sort_order_id,
            first_row_id: df.first_row_id,
            partition_spec_id: df.partition_spec_id,
            referenced_data_file: df.referenced_data_file,
            content_offset: df.content_offset,
            content_size_in_bytes: df.content_size_in_bytes,
        })
    }
}

pub(super) fn parse_data_file_format(value: &str) -> Result<DataFileFormat> {
    match value {
        "Avro" => Ok(DataFileFormat::Avro),
        "Orc" => Ok(DataFileFormat::Orc),
        "Parquet" => Ok(DataFileFormat::Parquet),
        "Puffin" => Ok(DataFileFormat::Puffin),
        other => Err(DataFusionError::Plan(format!(
            "unknown DataFileFormat string '{other}'"
        ))),
    }
}

impl TryFrom<AddFileAction> for DataFile {
    type Error = DataFusionError;

    fn try_from(a: AddFileAction) -> Result<Self> {
        let content = match a.content.as_str() {
            "Data" => DataContentType::Data,
            "PositionDeletes" => DataContentType::PositionDeletes,
            "EqualityDeletes" => DataContentType::EqualityDeletes,
            other => {
                return Err(DataFusionError::Plan(format!(
                    "unknown DataContentType string '{other}'"
                )));
            }
        };
        let file_format = parse_data_file_format(&a.file_format)?;

        let partition = a
            .partition
            .into_iter()
            .map(|value| match value {
                PartitionValue::Null(_) => Ok(None),
                value => Ok(Some(Literal::Primitive(value.try_into()?))),
            })
            .collect::<Result<Vec<_>>>()?;
        let lower_bounds = decode_bounds(&a.lower_bounds_json)?;
        let upper_bounds = decode_bounds(&a.upper_bounds_json)?;

        Ok(DataFile {
            content,
            file_path: a.file_path,
            file_format,
            partition,
            record_count: a.record_count,
            file_size_in_bytes: a.file_size_in_bytes,
            column_sizes: a.column_sizes.into_iter().collect(),
            value_counts: a.value_counts.into_iter().collect(),
            null_value_counts: a.null_value_counts.into_iter().collect(),
            nan_value_counts: a.nan_value_counts.into_iter().collect(),
            lower_bounds,
            upper_bounds,
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: a.split_offsets,
            equality_ids: a.equality_ids,
            sort_order_id: a.sort_order_id,
            first_row_id: a.first_row_id,
            partition_spec_id: a.partition_spec_id,
            referenced_data_file: a.referenced_data_file,
            content_offset: a.content_offset,
            content_size_in_bytes: a.content_size_in_bytes,
        })
    }
}

pub fn encode_actions(rows: Vec<ActionRow>) -> Result<RecordBatch> {
    // TODO: consolidate the logic once we have corresponding utility functions.
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(iceberg_action_schema()?));
    }
    serde_arrow::to_record_batch(iceberg_action_fields()?, &rows)
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

pub fn encode_add_data_files(data_files: Vec<DataFile>) -> Result<RecordBatch> {
    if data_files.is_empty() {
        return Ok(RecordBatch::new_empty(iceberg_action_schema()?));
    }
    let rows = data_files
        .into_iter()
        .map(|df| {
            Ok(ActionRow {
                action: ExecAction::Add(df.try_into()?),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    encode_actions(rows)
}

pub fn encode_delete_data_files(data_files: Vec<DataFile>) -> Result<RecordBatch> {
    if data_files.is_empty() {
        return Ok(RecordBatch::new_empty(iceberg_action_schema()?));
    }
    let rows = data_files
        .into_iter()
        .map(|df| {
            Ok(ActionRow {
                action: ExecAction::Delete(DeleteFileAction {
                    data_file: df.try_into()?,
                }),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    encode_actions(rows)
}

pub fn encode_commit_meta(meta: CommitMeta) -> Result<RecordBatch> {
    let action_summary_json = meta
        .action_summary
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let requirements_json = serde_json::to_string(&meta.requirements)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let table_properties_json = serde_json::to_string(&meta.table_properties)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let snapshot_properties_json = serde_json::to_string(&meta.snapshot_properties)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let lakehouse_table_json = meta
        .lakehouse_table
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let schema_json = meta
        .schema
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let writer_schema_json = meta
        .writer_schema
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let partition_spec_json = meta
        .partition_spec
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let rows = vec![ActionRow {
        action: ExecAction::CommitMeta(CommitMetaAction {
            table_uri: meta.table_uri,
            row_count: meta.row_count,
            action_summary_json,
            removed_data_file_paths: meta.removed_data_file_paths,
            referenced_data_file_paths: meta.referenced_data_file_paths,
            skip_empty_commit: meta.skip_empty_commit,
            requirements_json,
            table_properties_json,
            snapshot_properties_json,
            lakehouse_table_json,
            schema_json,
            writer_schema_json,
            partition_spec_json,
            write_statistics_min_rows: meta.write_statistics_min_rows,
        }),
    }];
    encode_actions(rows)
}

pub fn encode_table_stats(sketches: Vec<(i32, Option<Vec<u8>>)>) -> Result<RecordBatch> {
    if sketches.is_empty() {
        return Ok(RecordBatch::new_empty(iceberg_action_schema()?));
    }
    let rows = sketches
        .into_iter()
        .map(|(field_id, sketch_bytes)| ActionRow {
            action: ExecAction::TableStats(TableStatsAction {
                field_id,
                sketch_bytes: sketch_bytes.map(serde_bytes::ByteBuf::from),
            }),
        })
        .collect();
    encode_actions(rows)
}

pub fn decode_actions_and_meta_from_batch(
    batch: &RecordBatch,
) -> Result<(Vec<DataFile>, Vec<DataFile>, Vec<CommitMeta>)> {
    let (adds, deletes, meta, _) = decode_writer_output_from_batch(batch)?;
    Ok((adds, deletes, meta))
}

#[expect(clippy::type_complexity)]
pub fn decode_writer_output_from_batch(
    batch: &RecordBatch,
) -> Result<(
    Vec<DataFile>,
    Vec<DataFile>,
    Vec<CommitMeta>,
    Vec<(i32, Option<Vec<u8>>)>,
)> {
    let rows: Vec<ActionRow> = serde_arrow::from_record_batch(batch)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

    let mut adds: Vec<DataFile> = Vec::new();
    let mut deletes: Vec<DataFile> = Vec::new();
    let mut meta = Vec::new();
    let mut table_stats = Vec::new();

    for row in rows {
        match row.action {
            ExecAction::Add(a) => adds.push(a.try_into()?),
            ExecAction::Delete(d) => deletes.push(d.data_file.try_into()?),
            ExecAction::TableStats(s) => {
                table_stats.push((
                    s.field_id,
                    s.sketch_bytes.map(serde_bytes::ByteBuf::into_vec),
                ));
            }
            ExecAction::CommitMeta(m) => {
                let action_summary = m
                    .action_summary_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let requirements: Vec<TableRequirement> =
                    serde_json::from_str(&m.requirements_json)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let table_properties: Vec<(String, String)> =
                    serde_json::from_str(&m.table_properties_json)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let snapshot_properties = serde_json::from_str(&m.snapshot_properties_json)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let lakehouse_table: Option<LakehouseExecutionContext> = m
                    .lakehouse_table_json
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let schema: Option<IcebergSchema> = m
                    .schema_json
                    .as_deref()
                    .map(serde_json::from_str::<IcebergSchema>)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let writer_schema: Option<IcebergSchema> = m
                    .writer_schema_json
                    .as_deref()
                    .map(serde_json::from_str::<IcebergSchema>)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let partition_spec: Option<PartitionSpec> = m
                    .partition_spec_json
                    .as_deref()
                    .map(serde_json::from_str::<PartitionSpec>)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                meta.push(CommitMeta {
                    table_uri: m.table_uri,
                    row_count: m.row_count,
                    action_summary,
                    removed_data_file_paths: m.removed_data_file_paths,
                    referenced_data_file_paths: m.referenced_data_file_paths,
                    skip_empty_commit: m.skip_empty_commit,
                    requirements,
                    table_properties,
                    snapshot_properties,
                    lakehouse_table,
                    schema,
                    writer_schema,
                    partition_spec,
                    write_statistics_min_rows: m.write_statistics_min_rows,
                });
            }
        }
    }

    Ok((adds, deletes, meta, table_stats))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::compute::concat_batches;

    use super::*;

    #[test]
    fn coalesced_batches_preserve_every_writer_commit_meta() -> Result<()> {
        let first = CommitMeta {
            table_uri: "file:///table/".to_string(),
            row_count: 100,
            snapshot_properties: BTreeMap::from([
                ("run.id".to_string(), "CaseValue".to_string()),
                ("empty".to_string(), "".to_string()),
            ]),
            removed_data_file_paths: vec!["data/old.parquet".to_string()],
            skip_empty_commit: true,
            ..Default::default()
        };
        let empty = CommitMeta {
            row_count: 0,
            removed_data_file_paths: vec![],
            ..first.clone()
        };
        for metadata in [vec![first.clone(), empty.clone()], vec![empty, first]] {
            let batches = metadata
                .iter()
                .cloned()
                .map(encode_commit_meta)
                .collect::<Result<Vec<_>>>()?;
            let batch = concat_batches(&iceberg_action_schema()?, &batches)?;
            let (_, _, decoded) = decode_actions_and_meta_from_batch(&batch)?;
            assert_eq!(decoded, metadata);
        }
        Ok(())
    }

    #[test]
    fn bounds_roundtrip_preserves_empty_partial_and_full_maps() -> Result<()> {
        let one = Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1));
        let three = Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3));
        for (lower, upper) in [
            (HashMap::new(), HashMap::new()),
            (HashMap::from([(1, one.clone())]), HashMap::new()),
            (HashMap::from([(1, one)]), HashMap::from([(1, three)])),
        ] {
            assert_eq!(decode_bounds(&encode_bounds(&lower)?)?, lower);
            assert_eq!(decode_bounds(&encode_bounds(&upper)?)?, upper);
        }
        Ok(())
    }

    #[test]
    fn encode_add_and_commit_meta_roundtrip() -> Result<()> {
        let df = DataFile {
            content: DataContentType::Data,
            file_path: "s3://bucket/a.parquet".to_string(),
            file_format: DataFileFormat::Parquet,
            partition: vec![Some(Literal::Primitive(PrimitiveLiteral::Int(1))), None],
            record_count: 10,
            file_size_in_bytes: 123,
            column_sizes: HashMap::from([(1, 10u64)]),
            value_counts: HashMap::from([(1, 10u64)]),
            null_value_counts: HashMap::new(),
            nan_value_counts: HashMap::from([(1, 0)]),
            lower_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(1)),
            )]),
            upper_bounds: HashMap::from([(
                1,
                Datum::new(PrimitiveType::Int, PrimitiveLiteral::Int(3)),
            )]),
            block_size_in_bytes: None,
            key_metadata: None,
            split_offsets: vec![0],
            equality_ids: vec![],
            sort_order_id: None,
            first_row_id: None,
            partition_spec_id: 0,
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };

        let meta = CommitMeta {
            table_uri: "s3://bucket/table".to_string(),
            row_count: 10,
            action_summary: Some(crate::operation_metrics::IcebergActionSummary::new(
                crate::operation_metrics::IcebergOperation::Insert,
            )),
            removed_data_file_paths: vec!["s3://bucket/old.parquet".to_string()],
            referenced_data_file_paths: vec!["s3://bucket/ref.parquet".to_string()],
            skip_empty_commit: true,
            requirements: vec![TableRequirement::NotExist],
            table_properties: vec![],
            snapshot_properties: BTreeMap::from([("run-id".into(), "first".into())]),
            lakehouse_table: None,
            schema: None,
            writer_schema: Some(
                IcebergSchema::builder()
                    .with_schema_id(0)
                    .with_fields([Arc::new(crate::spec::NestedField::optional(
                        1,
                        "id",
                        crate::spec::Type::Primitive(PrimitiveType::Int),
                    ))])
                    .build()
                    .map_err(DataFusionError::Plan)?,
            ),
            partition_spec: None,
            write_statistics_min_rows: Some(10_000),
        };

        let schema = iceberg_action_schema()?;
        let batches = vec![
            encode_add_data_files(vec![df.clone()])?,
            encode_delete_data_files(vec![DataFile {
                content: DataContentType::PositionDeletes,
                referenced_data_file: Some(df.file_path.clone()),
                ..df.clone()
            }])?,
            encode_commit_meta(meta.clone())?,
        ];
        let merged = concat_batches(&schema, &batches)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;

        let (adds, deletes, decoded_meta) = decode_actions_and_meta_from_batch(&merged)?;
        assert_eq!(adds.len(), 1);
        assert_eq!(deletes.len(), 1);
        assert_eq!(adds[0].file_path, df.file_path);
        assert_eq!(adds[0].record_count, df.record_count);
        assert_eq!(adds[0].partition, df.partition);
        assert_eq!(adds[0].nan_value_counts, df.nan_value_counts);
        assert_eq!(adds[0].lower_bounds, df.lower_bounds);
        assert_eq!(adds[0].upper_bounds, df.upper_bounds);
        assert_eq!(deletes[0].content, DataContentType::PositionDeletes);
        assert_eq!(deletes[0].partition, df.partition);
        assert_eq!(
            deletes[0].referenced_data_file.as_deref(),
            Some(df.file_path.as_str())
        );
        assert_eq!(decoded_meta, vec![meta]);
        Ok(())
    }

    #[test]
    fn encode_table_stats_roundtrips_present_empty_and_disqualified() -> Result<()> {
        let schema = iceberg_action_schema()?;
        let entries = vec![
            (1, Some(vec![1u8, 3, 3, 0, 0, 0x1e, 0, 0])),
            (2, Some(Vec::new())),
            (3, None),
        ];
        let batches = vec![
            encode_table_stats(entries.clone())?,
            encode_commit_meta(CommitMeta {
                table_uri: "file:///table/".to_string(),
                row_count: 10,
                write_statistics_min_rows: Some(1),
                ..Default::default()
            })?,
        ];
        let merged = concat_batches(&schema, &batches)
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        let (adds, deletes, meta, decoded_stats) = decode_writer_output_from_batch(&merged)?;
        assert!(adds.is_empty());
        assert!(deletes.is_empty());
        assert_eq!(meta.len(), 1);
        assert_eq!(meta[0].write_statistics_min_rows, Some(1));
        assert_eq!(decoded_stats, entries);
        Ok(())
    }
}
