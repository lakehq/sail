// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, ListArray, MapArray, StructArray, UInt32Array,
    new_null_array,
};
use datafusion::arrow::buffer::{Buffer, OffsetBuffer};
use datafusion::arrow::compute::{concat, take};
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::arrow_avro::reader::Decoder;
use datafusion_common::{Result, internal_datafusion_err, internal_err};

use super::FromAvro;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowOutcome {
    Decoded,
    NullInput,
    Malformed,
}

#[derive(Default)]
struct DecodedBatch {
    parts: Vec<ArrayRef>,
    outcomes: Vec<RowOutcome>,
}

/// A failed decode leaves partial values in the builders. Replay the rows since the
/// last checkpoint in a fresh decoder, then keep using that decoder once it is flushed.
/// Flush-only failures are isolated separately.
///
/// Returns the successfully decoded values, if any, and the outcome of every input row.
pub(super) fn decode_rows(
    function: &FromAvro,
    input: &BinaryArray,
) -> Result<(Option<ArrayRef>, Vec<RowOutcome>)> {
    let mut decoder = function.prepared.build_decoder(input.len())?;
    let mut pending_rows = Vec::new();
    let mut batch = DecodedBatch {
        outcomes: Vec::with_capacity(input.len()),
        ..DecodedBatch::default()
    };
    for (row, datum) in input.iter().enumerate() {
        let Some(datum) = datum else {
            batch.outcomes.push(RowOutcome::NullInput);
            continue;
        };
        match decoder.decode(datum) {
            Ok(_) => {
                pending_rows.push(row);
                batch.outcomes.push(RowOutcome::Decoded);
            }
            Err(error) => {
                function.malformed_record(error)?;
                batch.outcomes.push(RowOutcome::Malformed);
                decoder = function.prepared.build_decoder(input.len())?;
                replay_rows(&mut decoder, input, &pending_rows)?;
                flush_checkpoint(function, &mut decoder, input, &pending_rows, &mut batch)?;
                pending_rows.clear();
            }
        }
    }
    flush_checkpoint(function, &mut decoder, input, &pending_rows, &mut batch)?;
    let decoded = match batch.parts.as_slice() {
        [] => None,
        [part] => Some(Arc::clone(part)),
        parts => Some(concat(
            &parts.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        )?),
    };
    Ok((decoded, batch.outcomes))
}

fn replay_rows(decoder: &mut Decoder, input: &BinaryArray, rows: &[usize]) -> Result<()> {
    for &row in rows {
        decoder.decode(input.value(row)).map_err(|error| {
            internal_datafusion_err!("previously decoded Avro row failed during replay: {error}")
        })?;
    }
    Ok(())
}

/// arrow-avro checks enum indices and UTF-8 while flushing, after decode succeeds.
/// Bisect only failing checkpoints; successful portions stay batched and ordered.
/// Leaves the decoder empty and ready for more rows.
fn flush_checkpoint(
    function: &FromAvro,
    decoder: &mut Decoder,
    input: &BinaryArray,
    rows: &[usize],
    batch: &mut DecodedBatch,
) -> Result<()> {
    match decoder.flush() {
        Ok(Some(mut decoded)) => {
            if decoded.num_rows() != rows.len() {
                return internal_err!("Avro checkpoint row count does not match decoded rows");
            }
            let mut column = decoded.remove_column(0);
            if function.prepared.needs_restore {
                column = restore_column(&column, &function.prepared.output_type)?;
            }
            // arrow-avro reserves space for 1,024 values per field. Malformed rows can split
            // a batch into thousands of small parts, which all stay in memory until the end.
            column.shrink_to_fit();
            batch.parts.push(column);
            Ok(())
        }
        Ok(None) if rows.is_empty() => Ok(()),
        Ok(None) => internal_err!("Avro decoder did not flush pending rows"),
        Err(error) => {
            function.malformed_record(error)?;
            // A failed flush empties only some of the builders.
            *decoder = function.prepared.build_decoder(decoder.batch_size())?;
            match rows {
                [] => internal_err!("empty Avro checkpoint failed to flush"),
                [row] => {
                    batch.outcomes[*row] = RowOutcome::Malformed;
                    Ok(())
                }
                _ => {
                    let (left, right) = rows.split_at(rows.len() / 2);
                    for part in [left, right] {
                        replay_rows(decoder, input, part)?;
                        flush_checkpoint(function, decoder, input, part, batch)?;
                    }
                    Ok(())
                }
            }
        }
    }
}

/// Undo the wire-compatible substitutions in prepare_decoder_schema before
/// concatenation. Keep timestamps and decimals in their original units until
/// the batch has been validated.
fn restore_column(column: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    if let DataType::Union(fields, _) = column.data_type() {
        let (id, _) = fields
            .iter()
            .find(|(_, field)| !field.data_type().is_null())
            .ok_or_else(|| internal_datafusion_err!("Avro union has no value branch"))?;
        // Restore inner unions first. Arrow cannot take a null parent from a
        // struct that still has dense union children with non-nullable branches.
        let union = column.as_union();
        let values = restore_column(union.child(id), target)?;
        // The decoder appends each selected value once, in row order.
        if values.len() == union.len() {
            return Ok(values);
        }
        let indices = UInt32Array::from_iter(
            (0..union.len())
                .map(|i| (union.type_id(i) == id).then(|| union.value_offset(i) as u32)),
        );
        return Ok(take(values.as_ref(), &indices, None)?);
    }
    let nulls = column.nulls().cloned();
    match (column.data_type(), target) {
        (DataType::Struct(_), DataType::Null) => Ok(new_null_array(target, column.len())),
        (DataType::Struct(_), DataType::Binary) => Ok(Arc::new(BinaryArray::new(
            OffsetBuffer::new_zeroed(column.len()),
            Buffer::default(),
            nulls,
        ))),
        (DataType::Struct(source), DataType::Struct(fields)) => {
            if source.len() != fields.len() {
                return internal_err!("Avro record field count changed during decoding");
            }
            let mut children = Vec::with_capacity(fields.len());
            let mut restored_fields = Vec::with_capacity(fields.len());
            for (child, field) in column.as_struct().columns().iter().zip(fields) {
                let (field, child) = restore_field(child, field)?;
                restored_fields.push(field);
                children.push(child);
            }
            Ok(Arc::new(StructArray::try_new_with_length(
                restored_fields.into(),
                children,
                nulls,
                column.len(),
            )?))
        }
        (DataType::List(_), DataType::List(item)) => {
            let list = column.as_list::<i32>();
            let (field, values) = restore_field(list.values(), item)?;
            Ok(Arc::new(ListArray::try_new(
                field,
                list.offsets().clone(),
                values,
                nulls,
            )?))
        }
        (DataType::Map(..), DataType::Map(entries, ordered)) => {
            let map = column.as_map();
            let entry_array: ArrayRef = Arc::new(map.entries().clone());
            let (field, values) = restore_field(&entry_array, entries)?;
            Ok(Arc::new(MapArray::try_new(
                field,
                map.offsets().clone(),
                values.as_struct().clone(),
                nulls,
                *ordered,
            )?))
        }
        _ => Ok(Arc::clone(column)),
    }
}

fn restore_field(column: &ArrayRef, field: &FieldRef) -> Result<(FieldRef, ArrayRef)> {
    let values = restore_column(column, field.data_type())?;
    if values.data_type() == field.data_type() {
        return Ok((Arc::clone(field), values));
    }
    let field = field
        .as_ref()
        .clone()
        .with_data_type(values.data_type().clone());
    Ok((Arc::new(field), values))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scalar::avro::options::{AvroParseMode, FromAvroOptions};

    #[test]
    fn checkpoint_parts_release_unused_builder_capacity() -> Result<()> {
        let plain = r#"{"type":"record","name":"R","fields":[
            {"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
        let nullable = r#"{"type":"record","name":"R","fields":[
            {"name":"id","type":"long"},{"name":"name","type":["null","string"]}]}"#;
        for (schema, datum) in [
            (plain, &b"\x02\x02a"[..]),
            (nullable, &b"\x02\x02\x02a"[..]),
        ] {
            let options = FromAvroOptions {
                mode: AvroParseMode::Permissive,
            };
            let function = FromAvro::try_new("UTC".into(), schema.to_string(), options)?;
            let input = BinaryArray::from(vec![datum]);
            let mut batch = DecodedBatch::default();
            let mut decoder = function.prepared.build_decoder(input.len())?;
            replay_rows(&mut decoder, &input, &[0])?;
            flush_checkpoint(&function, &mut decoder, &input, &[0], &mut batch)?;

            assert_eq!(batch.parts.len(), 1);
            let size = batch.parts[0].get_buffer_memory_size();
            assert!(size < 1024, "one row keeps {size} bytes for {schema}");
        }
        Ok(())
    }
}
