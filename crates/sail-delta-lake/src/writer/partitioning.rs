// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::scalar::ScalarValue;
use indexmap::IndexMap;

use crate::conversion::ScalarExt;
use crate::spec::DeltaError as DeltaTableError;

/// A contiguous range of rows that share the same partition values.
#[derive(Debug)]
pub struct PartitionRange {
    pub start: usize,
    pub end: usize,
    pub partition_values: IndexMap<String, ScalarValue>,
}

/// Detect contiguous partition ranges from an input batch.
///
/// The input is expected to be grouped by `physical_partition_columns` (typically guaranteed by
/// the planner via `SortExec` on partition columns). This function does **not** sort; it only
/// detects boundaries where the partition key changes.
pub(crate) fn partition_ranges(
    logical_partition_columns: &[String],
    physical_partition_columns: &[String],
    values: &RecordBatch,
) -> Result<Vec<PartitionRange>, DeltaTableError> {
    let mut partitions = Vec::new();

    if values.num_rows() == 0 {
        return Ok(partitions);
    }
    if logical_partition_columns.len() != physical_partition_columns.len() {
        return Err(DeltaTableError::schema(
            "logical and physical partition column counts do not match",
        ));
    }

    if logical_partition_columns.is_empty() {
        partitions.push(PartitionRange {
            start: 0,
            end: values.num_rows(),
            partition_values: IndexMap::new(),
        });
        return Ok(partitions);
    }

    let schema = values.schema();
    let partition_indices: Vec<usize> = physical_partition_columns
        .iter()
        .map(|name| {
            schema.index_of(name).map_err(|_| {
                DeltaTableError::schema(format!("Partition column '{name}' not found in batch"))
            })
        })
        .collect::<Result<_, _>>()?;

    // Build comparable rows for partition columns (no sorting, just detect contiguous groups).
    let partition_arrays: Vec<ArrayRef> = partition_indices
        .iter()
        .map(|&idx| values.column(idx).clone())
        .collect();
    let sort_fields = partition_arrays
        .iter()
        .map(|a| SortField::new(a.data_type().clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)
        .map_err(|e| DeltaTableError::generic(format!("failed to create RowConverter: {e}")))?;
    let rows = converter.convert_columns(&partition_arrays).map_err(|e| {
        DeltaTableError::generic(format!("failed to convert partition columns: {e}"))
    })?;

    let mut start = 0usize;
    let mut prev = rows.row(0);
    for i in 1..rows.num_rows() {
        let cur = rows.row(i);
        if cur != prev {
            push_partition_range(
                &mut partitions,
                values,
                logical_partition_columns,
                physical_partition_columns,
                &partition_indices,
                start,
                i,
            )?;
            start = i;
            prev = cur;
        }
    }
    push_partition_range(
        &mut partitions,
        values,
        logical_partition_columns,
        physical_partition_columns,
        &partition_indices,
        start,
        rows.num_rows(),
    )?;

    Ok(partitions)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/writer/record_batch.rs
fn push_partition_range(
    out: &mut Vec<PartitionRange>,
    values: &RecordBatch,
    logical_partition_columns: &[String],
    physical_partition_columns: &[String],
    partition_indices: &[usize],
    start: usize,
    end: usize,
) -> Result<(), DeltaTableError> {
    let len = end.saturating_sub(start);
    if len == 0 {
        return Ok(());
    }

    // Extract partition key values from the first row in the range.
    let partition_key_iter = partition_indices
        .iter()
        .zip(logical_partition_columns)
        .map(|(&idx, name)| {
            let col = values.column(idx);
            let value = ScalarValue::from_array(col.as_ref(), start)
                .ok_or_else(|| DeltaTableError::generic("failed to parse partition value"))?;
            // Delta readers recover binary partitions from the UTF-8 bytes of the log
            // string. Leave escaping to JSON so these bytes match the Parquet column.
            let value = match value {
                ScalarValue::Binary(Some(bytes))
                | ScalarValue::LargeBinary(Some(bytes))
                | ScalarValue::BinaryView(Some(bytes))
                | ScalarValue::FixedSizeBinary(_, Some(bytes)) => String::from_utf8(bytes)
                    .map(|value| ScalarValue::Utf8(Some(value)))
                    .map_err(|_| {
                        DeltaTableError::schema("Binary partition values must be valid UTF-8")
                    })?,
                other => other,
            };
            // Empty partition values become null in the log even if omitted from Parquet.
            if !values.schema_ref().field(idx).is_nullable() && value.serialize().is_empty() {
                return Err(DeltaTableError::schema(format!(
                    "[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: {name}"
                )));
            }
            Ok(value)
        })
        .collect::<Result<Vec<_>, _>>()?;

    let partition_values = physical_partition_columns
        .iter()
        .cloned()
        .zip(partition_key_iter)
        .collect();

    out.push(PartitionRange {
        start,
        end,
        partition_values,
    });

    Ok(())
}
// SPDX-SnippetEnd

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::*;
    use crate::spec::DeltaResult;

    #[test]
    fn partition_ranges_extract_and_emit_physical_partition_keys() -> DeltaResult<()> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("col-physical", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("us"), Some("us")])) as ArrayRef,
            ],
        )
        .map_err(DeltaTableError::generic_err)?;

        let ranges = partition_ranges(
            &["region".to_string()],
            &["col-physical".to_string()],
            &batch,
        )?;

        assert_eq!(ranges.len(), 1);
        assert_eq!(
            ranges[0]
                .partition_values
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["col-physical".to_string()]
        );
        assert_eq!(
            ranges[0].partition_values.get("col-physical"),
            Some(&ScalarValue::Utf8(Some("us".to_string())))
        );
        assert_eq!(ranges[0].partition_values.get("region"), None);
        Ok(())
    }
}
