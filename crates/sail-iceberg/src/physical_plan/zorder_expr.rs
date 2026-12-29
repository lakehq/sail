// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter};
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BinaryBuilder, RecordBatch};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Float32Type, Float64Type, Int32Type, Int64Type, Schema, TimeUnit,
    TimestampMicrosecondType, TimestampNanosecondType,
};
use datafusion::logical_expr::ColumnarValue;
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::{Result, exec_err, plan_err};

/// Iceberg interleaves ordered bytes directly, without scaling to per-file bounds.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct IcebergZOrderExpr {
    inputs: Vec<Arc<dyn PhysicalExpr>>,
    var_length: u32,
    max_output_size: u32,
}

impl IcebergZOrderExpr {
    pub fn try_new(
        inputs: Vec<Arc<dyn PhysicalExpr>>,
        var_length: u32,
        max_output_size: u32,
    ) -> Result<Self> {
        if inputs.is_empty() || var_length == 0 || max_output_size == 0 {
            return plan_err!("Iceberg ZOrder requires input columns and positive byte widths");
        }
        Ok(Self {
            inputs,
            var_length,
            max_output_size,
        })
    }

    pub fn var_length(&self) -> u32 {
        self.var_length
    }

    pub fn max_output_size(&self) -> u32 {
        self.max_output_size
    }

    fn width(&self, data_type: &DataType) -> Result<usize> {
        match data_type {
            DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Boolean
            | DataType::Date32
            | DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _) => Ok(8),
            DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => {
                Ok(self.var_length.min(self.max_output_size) as usize)
            }
            _ => plan_err!("Unsupported Iceberg ZOrder type: {data_type}"),
        }
    }
}

impl Display for IcebergZOrderExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "zorder(")?;
        for (i, input) in self.inputs.iter().enumerate() {
            if i != 0 {
                write!(f, ", ")?;
            }
            write!(f, "{input}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for IcebergZOrderExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        for input in &self.inputs {
            self.width(&input.data_type(input_schema)?)?;
        }
        Ok(DataType::Binary)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let columns = self
            .inputs
            .iter()
            .map(|expr| expr.evaluate(batch)?.into_array(batch.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        let widths = columns
            .iter()
            .map(|col| self.width(col.data_type()))
            .collect::<Result<Vec<_>>>()?;
        let length = widths
            .iter()
            .sum::<usize>()
            .min(self.max_output_size as usize);
        let capacity = batch.num_rows().saturating_mul(length);
        if capacity > i32::MAX as usize {
            return exec_err!("Iceberg ZOrder keys exceed the Arrow binary array size limit");
        }
        let mut keys = BinaryBuilder::with_capacity(batch.num_rows(), capacity);
        if batch.num_rows() > 0 {
            let mut values: Vec<_> = widths.into_iter().map(|n| vec![0u8; n]).collect();
            let mut key = vec![0; length];
            for row in 0..batch.num_rows() {
                for (column, bytes) in columns.iter().zip(&mut values) {
                    ordered_bytes(column.as_ref(), row, self.var_length as usize, bytes)?;
                }
                interleave(&values, &mut key);
                keys.append_value(&key);
            }
        }
        Ok(ColumnarValue::Array(Arc::new(keys.finish())))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self::try_new(
            children,
            self.var_length,
            self.max_output_size,
        )?))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetAttributionText: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/spark/v4.1/spark/src/main/java/org/apache/iceberg/spark/actions/SparkZOrderUDF.java#L98-L351
// SPDX-SnippetAttributionText: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/util/ZOrderByteUtils.java#L54-L151
fn ordered_bytes(column: &dyn Array, row: usize, var_length: usize, out: &mut [u8]) -> Result<()> {
    out.fill(0);
    if column.is_null(row) {
        return Ok(());
    }
    let integer = |n: i64| (n ^ i64::MIN).to_be_bytes();
    let float = |v: f64| {
        let bits = if v.is_nan() { f64::NAN } else { v }.to_bits();
        (bits ^ if bits >> 63 == 0 { 1 << 63 } else { u64::MAX }).to_be_bytes()
    };
    fn utf8_prefix(s: &str, len: usize) -> &[u8] {
        &s.as_bytes()[..s.floor_char_boundary(len)]
    }
    let src: &[u8] = match column.data_type() {
        DataType::Int32 => &integer(i64::from(column.as_primitive::<Int32Type>().value(row))),
        DataType::Int64 => &integer(column.as_primitive::<Int64Type>().value(row)),
        DataType::Date32 => &integer(i64::from(column.as_primitive::<Date32Type>().value(row))),
        DataType::Timestamp(unit, tz) => {
            let micros = match unit {
                TimeUnit::Microsecond => {
                    column.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Nanosecond => column
                    .as_primitive::<TimestampNanosecondType>()
                    .value(row)
                    .div_euclid(1000),
                _ => return exec_err!("Unsupported timestamp unit in Iceberg ZOrder: {unit:?}"),
            };
            // Spark casts timestamps with time zone to epoch seconds and NTZ to micros.
            &integer(if tz.is_some() {
                micros.div_euclid(1_000_000)
            } else {
                micros
            })
        }
        DataType::Float32 => &float(f64::from(column.as_primitive::<Float32Type>().value(row))),
        DataType::Float64 => &float(column.as_primitive::<Float64Type>().value(row)),
        DataType::Boolean => &[if column.as_boolean().value(row) {
            0x81
        } else {
            0
        }],
        DataType::Utf8 => utf8_prefix(column.as_string::<i32>().value(row), var_length),
        DataType::LargeUtf8 => utf8_prefix(column.as_string::<i64>().value(row), var_length),
        DataType::Utf8View => utf8_prefix(column.as_string_view().value(row), var_length),
        DataType::Binary => column.as_binary::<i32>().value(row),
        DataType::LargeBinary => column.as_binary::<i64>().value(row),
        DataType::BinaryView => column.as_binary_view().value(row),
        DataType::FixedSizeBinary(_) => column.as_fixed_size_binary().value(row),
        t => return exec_err!("Unsupported Iceberg ZOrder type: {t}"),
    };
    let n = src.len().min(out.len());
    out[..n].copy_from_slice(&src[..n]);
    Ok(())
}
// SPDX-SnippetEnd

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/util/ZOrderByteUtils.java#L157-L218
fn interleave(values: &[Vec<u8>], key: &mut [u8]) {
    key.fill(0);
    let mut index = 0;
    for byte in 0..key.len() {
        for bit in (0..8).rev() {
            for value in values {
                if let Some(b) = value.get(byte) {
                    key[index / 8] |= ((b >> bit) & 1) << (7 - index % 8);
                    index += 1;
                    if index == key.len() * 8 {
                        return;
                    }
                }
            }
        }
    }
}
// SPDX-SnippetEnd
