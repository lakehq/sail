// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use apache_avro::Schema as PhysicalSchema;
use apache_avro::schema::MapSchema;
use apache_avro::types::Value as AvroValue;
use apache_avro::writer::datum::GenericDatumWriter;
use arrow::array::RecordBatch;
use arrow::datatypes::{
    DataType, Field, FieldRef, IntervalUnit, Schema, SchemaRef, TimeUnit, UnionFields,
};
use bytes::Bytes;
use datafusion::arrow_avro::schema::AvroSchema;
use datafusion::arrow_avro::writer::WriterBuilder;
use datafusion::arrow_avro::writer::format::AvroBinaryFormat;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err};
use datafusion_datasource::write::BatchSerializer;
use sail_common::spec::{self, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_sql_analyzer::data_type::parse_spark_json_data_type;
use serde_json::{Value, json};

const CATALYST_TYPE: &str = "spark.sql.catalyst.type";

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

pub(super) fn interval_type(field: &Field) -> Option<(DataType, SparkIntervalMetadata)> {
    let raw = field.metadata().get(CATALYST_TYPE)?;
    let spec::DataType::Interval {
        interval_unit,
        start_field,
        end_field,
    } = parse_spark_json_data_type(raw).ok()?
    else {
        return None;
    };
    let ty = match (field.data_type(), interval_unit) {
        (DataType::Int32, spec::IntervalUnit::YearMonth) => {
            DataType::Interval(IntervalUnit::YearMonth)
        }
        (DataType::Int64, spec::IntervalUnit::DayTime) => DataType::Duration(TimeUnit::Microsecond),
        _ => return None,
    };
    Some((
        ty,
        SparkIntervalMetadata::try_new(interval_unit, start_field, end_field).ok()??,
    ))
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-avro/src/mod.rs
// Like DataFusion, suppress Avro-specific metadata during schema inference,
// but translate Spark's interval annotation first.
pub(super) fn inferred_field(field: &FieldRef) -> Result<FieldRef> {
    let mut output = Field::new(field.name(), field.data_type().clone(), field.is_nullable());
    if let Some((ty, qualifier)) = interval_type(field) {
        output = output.with_data_type(ty);
        output.metadata_mut().insert(
            SAIL_SPARK_INTERVAL_METADATA_KEY.to_owned(),
            qualifier.to_json().map_err(external)?,
        );
    } else {
        use DataType::*;
        let ty = match field.data_type() {
            Struct(fields) => Struct(fields.iter().map(inferred_field).collect::<Result<_>>()?),
            List(item) => List(inferred_field(item)?),
            LargeList(item) => LargeList(inferred_field(item)?),
            FixedSizeList(item, n) => FixedSizeList(inferred_field(item)?, *n),
            Map(entries, sorted) => Map(inferred_field(entries)?, *sorted),
            Union(fields, mode) => Union(
                UnionFields::try_new(
                    fields.iter().map(|(id, _)| id),
                    fields
                        .iter()
                        .map(|(_, f)| inferred_field(f))
                        .collect::<Result<Vec<_>>>()?,
                )?,
                *mode,
            ),
            ty => ty.clone(),
        };
        output = output.with_data_type(ty);
    }
    Ok(Arc::new(output))
}
// SPDX-SnippetEnd

pub(super) fn storage_type(ty: &DataType) -> Option<DataType> {
    match ty {
        DataType::Interval(IntervalUnit::YearMonth) => Some(DataType::Int32),
        DataType::Duration(TimeUnit::Microsecond) => Some(DataType::Int64),
        _ => None,
    }
}

fn annotate(ty: &mut Value, field: &Field) -> Result<()> {
    let ty = if let Value::Array(branches) = ty {
        let Some(branch) = branches.iter_mut().find(|v| *v != "null") else {
            return Ok(());
        };
        branch
    } else {
        ty
    };
    match field.data_type() {
        DataType::Struct(fields) => {
            for (i, child) in fields.iter().enumerate() {
                annotate(&mut ty["fields"][i]["type"], child)?;
            }
        }
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            annotate(&mut ty["items"], item)?
        }
        DataType::Map(entry, _) => {
            if let DataType::Struct(fields) = entry.data_type() {
                annotate(&mut ty["values"], &fields[1])?;
            }
        }
        dt if storage_type(dt).is_some() => {
            let qualifier =
                if let Some(raw) = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY) {
                    let interval = SparkIntervalMetadata::from_json(raw).map_err(external)?;
                    let start = json!(interval.start_field());
                    let end = json!(interval.end_field());
                    if start == end {
                        format!("interval {}", start.as_str().unwrap_or_default())
                    } else {
                        format!(
                            "interval {} to {}",
                            start.as_str().unwrap_or_default(),
                            end.as_str().unwrap_or_default()
                        )
                    }
                } else if matches!(dt, DataType::Interval(_)) {
                    "interval year to month".to_string()
                } else {
                    "interval day to second".to_string()
                };
            let primitive = if matches!(dt, DataType::Interval(_)) {
                "int"
            } else {
                "long"
            };
            *ty = json!({"type": primitive, (CATALYST_TYPE): qualifier});
        }
        _ => {}
    }
    Ok(())
}

/// Arrow's OCF writer regenerates its header without custom primitive
/// annotations. Use Arrow's raw encoder and DataFusion's file orchestration
/// for Spark intervals, adding only the uncompressed OCF envelope here.
pub(super) struct IntervalSerializer {
    storage: SchemaRef,
    header: Vec<u8>,
    sync: [u8; 16],
}

impl IntervalSerializer {
    pub(super) fn new(schema: &Schema) -> Result<Self> {
        let fields = schema
            .fields()
            .iter()
            .map(super::write::writer_field)
            .collect::<Vec<_>>();
        let mut storage = Schema::new(fields);
        let mut avro: Value =
            serde_json::from_str(&AvroSchema::try_from(&storage)?.json_string).map_err(external)?;
        for (i, field) in schema.fields().iter().enumerate() {
            annotate(&mut avro["fields"][i]["type"], field)?;
        }
        let avro = avro.to_string();
        storage
            .metadata
            .insert("avro.schema".to_string(), avro.clone());
        let sync = *uuid::Uuid::new_v4().as_bytes();
        let mut header = b"Obj\x01".to_vec();
        let metadata = AvroValue::Map(
            [(
                "avro.schema".to_string(),
                AvroValue::Bytes(avro.into_bytes()),
            )]
            .into(),
        );
        let map = PhysicalSchema::Map(MapSchema {
            types: Box::new(PhysicalSchema::Bytes),
            attributes: Default::default(),
        });
        GenericDatumWriter::builder(&map)
            .build()
            .map_err(external)?
            .write_value(&mut header, metadata)
            .map_err(external)?;
        header.extend_from_slice(&sync);
        Ok(Self {
            storage: Arc::new(storage),
            header,
            sync,
        })
    }
}

impl BatchSerializer for IntervalSerializer {
    fn serialize(&self, batch: RecordBatch, initial: bool) -> Result<Bytes> {
        let mut bytes = if initial { self.header.clone() } else { vec![] };
        if batch.num_rows() != 0 {
            let batch = super::write::writer_batch(&batch, &self.storage)?;
            let mut encoder = WriterBuilder::new(self.storage.as_ref().clone())
                .build_encoder::<AvroBinaryFormat>()
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            encoder
                .encode(&batch)
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            let payload = encoder.flush();
            let long = GenericDatumWriter::builder(&PhysicalSchema::Long)
                .build()
                .map_err(external)?;
            long.write_value(&mut bytes, batch.num_rows() as i64)
                .map_err(external)?;
            long.write_value(&mut bytes, payload.bytes().len() as i64)
                .map_err(external)?;
            bytes.extend_from_slice(payload.bytes());
            bytes.extend_from_slice(&self.sync);
        }
        Ok(bytes.into())
    }
}
