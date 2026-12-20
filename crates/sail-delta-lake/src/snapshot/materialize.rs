// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, MapArray, StringArray, StructArray, new_empty_array,
};
use datafusion::arrow::datatypes::{
    Field, Fields, Schema as ArrowSchema, SchemaRef as ArrowSchemaRef,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::scalar::ScalarValue;
use sail_common::datetime::timezone::SparkTimeZone;

use super::DeltaSnapshot;
use crate::conversion::parse_optional_partition_value_with_timezone;
use crate::spec::fields::{
    FIELD_NAME_PARTITION_VALUES_PARSED, FIELD_NAME_STATS, FIELD_NAME_STATS_PARSED,
};
use crate::spec::{
    Add, ColumnMappingMode, ColumnName, DataType, DeltaError as DeltaTableError, DeltaResult,
    StructField, StructType, TableProperties, clustering_columns, parse_stats_json_array,
    stats_schema,
};

impl DeltaSnapshot {
    pub(crate) fn build_files_batch_from_adds(&self, adds: &[Add]) -> DeltaResult<RecordBatch> {
        self.build_files_batch_from_adds_with_timezone(adds, &SparkTimeZone::FixedOffset(0))
    }

    pub(crate) fn build_files_batch_from_adds_with_timezone(
        &self,
        adds: &[Add],
        session_tz: &SparkTimeZone,
    ) -> DeltaResult<RecordBatch> {
        let raw = encode_snapshot_add_rows(adds)?;
        parse_scan_row_columns(raw, self, session_tz)
    }

    pub(super) fn build_active_files_batch(&self) -> DeltaResult<RecordBatch> {
        self.build_files_batch_from_adds(self.adds())
    }

    pub(super) fn build_empty_files_batch(&self) -> DeltaResult<RecordBatch> {
        self.build_files_batch_from_adds(&[])
    }

    pub(super) fn reparse_files_batch_partitions(
        &self,
        base: &RecordBatch,
        session_tz: &SparkTimeZone,
    ) -> DeltaResult<RecordBatch> {
        let partition_columns = self.metadata().partition_columns();
        if partition_columns.is_empty() {
            return Ok(base.clone());
        }
        let table_schema = self.metadata().parse_schema()?;
        let Some(partition_schema) = partition_struct_type(&table_schema, partition_columns)?
        else {
            return Ok(base.clone());
        };
        let mode = self.effective_column_mapping_mode();
        let partition_array = parse_partition_values_array_with_timezone(
            base,
            &partition_schema,
            "partitionValues",
            mode,
            session_tz,
        )?;
        let mut fields = base.schema().fields().to_vec();
        let mut columns = base.columns().to_vec();
        if let Some(idx) = fields
            .iter()
            .position(|f| f.name() == FIELD_NAME_PARTITION_VALUES_PARSED)
            && let (Some(field_slot), Some(column_slot)) =
                (fields.get_mut(idx), columns.get_mut(idx))
        {
            *field_slot = Arc::new(Field::new(
                FIELD_NAME_PARTITION_VALUES_PARSED,
                partition_array.data_type().to_owned(),
                false,
            ));
            *column_slot = Arc::new(partition_array);
        }
        Ok(RecordBatch::try_new(
            Arc::new(ArrowSchema::new(fields)),
            columns,
        )?)
    }
}

fn snapshot_add_fields() -> DeltaResult<Vec<Arc<Field>>> {
    crate::spec::add_struct_type()
        .fields()
        .map(|field| {
            Field::try_from(field).map(Arc::new).map_err(|e| {
                DeltaTableError::generic(format!(
                    "snapshot add schema should convert to Arrow: {e}"
                ))
            })
        })
        .collect()
}

fn encode_snapshot_add_rows(rows: &[Add]) -> DeltaResult<RecordBatch> {
    let owned_rows = rows.to_vec();
    let fields = snapshot_add_fields()?;
    serde_arrow::to_record_batch(&fields, &owned_rows).map_err(DeltaTableError::generic_err)
}

pub(crate) fn stats_arrow_schema(
    table_schema: &StructType,
    partition_columns: &[String],
    table_properties: &TableProperties,
    column_mapping_mode: ColumnMappingMode,
    required_physical_columns: &[ColumnName],
) -> DeltaResult<ArrowSchemaRef> {
    let non_partition_fields: Vec<StructField> = table_schema
        .fields()
        .filter(|field| !partition_columns.contains(field.name()))
        .cloned()
        .collect();
    let non_partition_schema = StructType::try_new(non_partition_fields)?;
    let stats_struct = stats_schema(
        &non_partition_schema,
        table_properties,
        column_mapping_mode,
        required_physical_columns,
    )?;
    Ok(Arc::new(ArrowSchema::try_from(&stats_struct)?))
}

pub(crate) fn partition_struct_type(
    table_schema: &StructType,
    partition_columns: &[String],
) -> DeltaResult<Option<StructType>> {
    if partition_columns.is_empty() {
        return Ok(None);
    }
    let fields = partition_columns
        .iter()
        .map(|col| {
            table_schema
                .fields()
                .find(|field| field.name() == col)
                .cloned()
                .ok_or_else(|| DeltaTableError::missing_column(col))
        })
        .collect::<DeltaResult<Vec<_>>>()?;
    Ok(Some(StructType::try_new(fields)?))
}

fn parse_scan_row_columns(
    raw: RecordBatch,
    snapshot: &DeltaSnapshot,
    session_tz: &SparkTimeZone,
) -> DeltaResult<RecordBatch> {
    let mut fields = raw.schema().fields().to_vec();
    let mut columns = raw.columns().to_vec();
    let mode = snapshot.effective_column_mapping_mode();
    let partition_columns = snapshot.metadata().partition_columns();
    let stats_col = raw.schema_ref().column_with_name(FIELD_NAME_STATS);
    let table_schema = if stats_col.is_some() || !partition_columns.is_empty() {
        Some(snapshot.metadata().parse_schema()?)
    } else {
        None
    };

    if let Some((stats_idx, _)) = stats_col
        && let Some(table_schema) = table_schema.as_ref()
    {
        let clustering_columns =
            clustering_columns(snapshot.protocol(), snapshot.domain_metadata())?;
        let arrow_stats_schema = stats_arrow_schema(
            table_schema,
            partition_columns,
            snapshot.table_properties(),
            mode,
            &clustering_columns,
        )?;
        let stats_batch = raw.project(&[stats_idx])?;
        let stats_json = stats_batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DeltaTableError::schema("expected Utf8 stats column when parsing stats".to_string())
            })?;
        let stats_array = Arc::new(parse_stats_json_array(stats_json, &arrow_stats_schema)?);
        fields.push(Arc::new(Field::new(
            FIELD_NAME_STATS_PARSED,
            stats_array.data_type().to_owned(),
            true,
        )));
        columns.push(stats_array);
    }

    if let Some(table_schema) = table_schema.as_ref()
        && let Some(partition_schema) = partition_struct_type(table_schema, partition_columns)?
    {
        let partition_array = parse_partition_values_array_with_timezone(
            &raw,
            &partition_schema,
            "partitionValues",
            mode,
            session_tz,
        )?;
        fields.push(Arc::new(Field::new(
            FIELD_NAME_PARTITION_VALUES_PARSED,
            partition_array.data_type().to_owned(),
            false,
        )));
        columns.push(Arc::new(partition_array));
    }

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        columns,
    )?)
}

#[cfg(test)]
pub(crate) fn parse_partition_values_array(
    batch: &RecordBatch,
    partition_schema: &StructType,
    path: &str,
    column_mapping_mode: ColumnMappingMode,
) -> DeltaResult<StructArray> {
    parse_partition_values_array_with_timezone(
        batch,
        partition_schema,
        path,
        column_mapping_mode,
        &SparkTimeZone::FixedOffset(0),
    )
}

pub(crate) fn parse_partition_values_array_with_timezone(
    batch: &RecordBatch,
    partition_schema: &StructType,
    path: &str,
    column_mapping_mode: ColumnMappingMode,
    session_tz: &SparkTimeZone,
) -> DeltaResult<StructArray> {
    let partitions = map_array_from_path(batch, path)?;
    let num_rows = partitions.len();

    let mut raw_collected: HashMap<String, Vec<Option<String>>> = partition_schema
        .fields()
        .map(|field| {
            (
                field.physical_name(column_mapping_mode).to_string(),
                Vec::with_capacity(num_rows),
            )
        })
        .collect();

    for row in 0..num_rows {
        if partitions.is_null(row) {
            for field in partition_schema.fields() {
                let physical_name = field.physical_name(column_mapping_mode);
                raw_collected
                    .get_mut(physical_name)
                    .ok_or_else(|| DeltaTableError::schema("partition field missing".to_string()))?
                    .push(None);
            }
            continue;
        }
        let raw_values = collect_partition_row(&partitions.value(row))?;

        for field in partition_schema.fields() {
            if !matches!(field.data_type(), DataType::Primitive(_)) {
                return Err(DeltaTableError::generic(
                    "nested partitioning values are not supported",
                ));
            }
            let physical_name = field.physical_name(column_mapping_mode);
            let value = raw_values.get(physical_name).and_then(Clone::clone);
            raw_collected
                .get_mut(physical_name)
                .ok_or_else(|| DeltaTableError::schema("partition field missing".to_string()))?
                .push(value);
        }
    }

    let arrow_fields: Fields = Fields::from(
        partition_schema
            .fields()
            .map(|field| {
                Field::try_from(&field.make_physical(column_mapping_mode))
                    .map(|field| field.with_nullable(true))
            })
            .collect::<Result<Vec<Field>, _>>()?,
    );

    let columns: Vec<ArrayRef> = partition_schema
        .fields()
        .zip(arrow_fields.iter())
        .map(|(field, arrow_field)| {
            let physical_name = field.physical_name(column_mapping_mode);
            let raw_values = raw_collected
                .get(physical_name)
                .ok_or_else(|| DeltaTableError::schema("partition field missing".to_string()))?;
            let arrow_dt = arrow_field.data_type();
            let scalar_values: Vec<ScalarValue> = raw_values
                .iter()
                .map(|value| {
                    parse_optional_partition_value_with_timezone(
                        value.as_deref(),
                        arrow_dt,
                        session_tz,
                    )
                    .map_err(|e| {
                        DeltaTableError::generic(format!("partition value parse error: {e}"))
                    })
                })
                .collect::<DeltaResult<Vec<_>>>()?;
            let array = if scalar_values.is_empty() {
                new_empty_array(arrow_dt)
            } else {
                ScalarValue::iter_to_array(scalar_values)
                    .map_err(|e| DeltaTableError::generic(format!("scalar to array error: {e}")))?
            };
            let array = if array.data_type() != arrow_dt {
                datafusion::arrow::compute::cast(&array, arrow_dt)
                    .map_err(|e| DeltaTableError::generic(format!("cast error: {e}")))?
            } else {
                array
            };
            Ok(Arc::new(array) as ArrayRef)
        })
        .collect::<DeltaResult<Vec<_>>>()?;

    Ok(StructArray::try_new(
        arrow_fields,
        columns,
        partitions.nulls().cloned(),
    )?)
}

fn map_array_from_path<'a>(batch: &'a RecordBatch, path: &str) -> DeltaResult<&'a MapArray> {
    let mut segments = path.split('.');
    let first = segments
        .next()
        .ok_or_else(|| DeltaTableError::generic("partition column path must not be empty"))?;

    let mut current: &dyn Array = batch
        .column_by_name(first)
        .map(|column| column.as_ref())
        .ok_or_else(|| {
            DeltaTableError::schema(format!("{first} column not found when parsing partitions"))
        })?;

    for segment in segments {
        let struct_array = current
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                DeltaTableError::schema(format!("Expected struct column while traversing {path}"))
            })?;
        current = struct_array
            .column_by_name(segment)
            .map(|column| column.as_ref())
            .ok_or_else(|| {
                DeltaTableError::schema(format!(
                    "{segment} column not found while traversing {path}"
                ))
            })?;
    }

    current
        .as_any()
        .downcast_ref::<MapArray>()
        .ok_or_else(|| DeltaTableError::schema(format!("Column {path} is not a map")))
}

fn collect_partition_row(value: &StructArray) -> DeltaResult<HashMap<String, Option<String>>> {
    let keys = value
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DeltaTableError::schema("map key column is not Utf8".to_string()))?;
    let values = value
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DeltaTableError::schema("map value column is not Utf8".to_string()))?;

    let mut result = HashMap::with_capacity(keys.len());
    for (key, value) in keys.iter().zip(values.iter()) {
        if let Some(key) = key {
            result.insert(key.to_string(), value.map(|entry| entry.to_string()));
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, Int32Array};
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};

    use super::{encode_snapshot_add_rows, parse_partition_values_array};
    use crate::spec::{Add, ColumnMappingMode, DeltaError, DeltaResult, StructType};

    fn mapped_field(logical_name: &str, physical_name: &str) -> Field {
        Field::new(logical_name, ArrowDataType::Int32, true).with_metadata(HashMap::from([(
            "delta.columnMapping.physicalName".to_string(),
            physical_name.to_string(),
        )]))
    }

    #[test]
    fn mapped_partition_array_does_not_fallback_to_a_colliding_logical_name() -> DeltaResult<()> {
        let partition_schema = StructType::try_from(&Schema::new(vec![
            mapped_field("source", "col-source"),
            mapped_field("col-source", "col-target"),
        ]))?;
        let action = Add {
            path: "part-00000.parquet".to_string(),
            partition_values: HashMap::from([("col-source".to_string(), Some("10".to_string()))]),
            size: 1,
            data_change: true,
            ..Default::default()
        };
        let batch = encode_snapshot_add_rows(&[action])?;

        let parsed = parse_partition_values_array(
            &batch,
            &partition_schema,
            "partitionValues",
            ColumnMappingMode::Name,
        )?;
        let source = parsed
            .column_by_name("col-source")
            .and_then(|array| array.as_any().downcast_ref::<Int32Array>())
            .ok_or_else(|| DeltaError::schema("source partition field missing"))?;
        let target = parsed
            .column_by_name("col-target")
            .and_then(|array| array.as_any().downcast_ref::<Int32Array>())
            .ok_or_else(|| DeltaError::schema("target partition field missing"))?;

        assert_eq!(source.value(0), 10);
        assert!(target.is_null(0));
        Ok(())
    }
}
