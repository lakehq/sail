// SPDX-License-Identifier: Apache-2.0

//! Spark-compatible coercion of JSON values into `STRING` fields.
//!
//! Arrow's JSON decoder requires a JSON string for `Utf8` / `LargeUtf8` /
//! `Utf8View` columns. Spark's reader instead returns the raw JSON text of
//! objects, arrays, numbers, and booleans. This module rewrites those values
//! into JSON strings before decoding so mixed-shape fields can be read as
//! strings without failing the scan.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, BufRead, Read};

use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::json::ReaderBuilder;
use serde_json::value::RawValue;

/// Returns whether any field in `schema` is a string type, including nested fields.
pub fn schema_contains_string(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| data_type_contains_string(field.data_type()))
}

fn data_type_contains_string(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => data_type_contains_string(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_contains_string(field.data_type())),
        DataType::Dictionary(_, values) => data_type_contains_string(values),
        DataType::RunEndEncoded(_, values) => data_type_contains_string(values.data_type()),
        _ => false,
    }
}

fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Builds an Arrow JSON reader that accepts Spark-style primitive-to-string coercion.
pub fn json_reader_builder(schema: SchemaRef, batch_size: usize) -> ReaderBuilder {
    ReaderBuilder::new(schema)
        .with_batch_size(batch_size)
        .with_coerce_primitive(true)
}

/// Rewrites newline-delimited JSON so `STRING` fields receive JSON strings.
///
/// Invalid JSON is returned unchanged so the Arrow decoder can report the original error.
#[cfg(test)]
pub fn coerce_ndjson_bytes<'a>(schema: &Schema, input: &'a [u8]) -> Cow<'a, [u8]> {
    if input.is_empty() || !schema_contains_string(schema) {
        return Cow::Borrowed(input);
    }

    let mut output = Vec::with_capacity(input.len());
    let mut changed = false;
    let mut start = 0;
    while start < input.len() {
        let end = input[start..]
            .iter()
            .position(|&b| b == b'\n')
            .map(|offset| start + offset + 1)
            .unwrap_or(input.len());
        let line = &input[start..end];
        match coerce_ndjson_line(schema, line) {
            Cow::Borrowed(_) => output.extend_from_slice(line),
            Cow::Owned(coerced) => {
                changed = true;
                output.extend_from_slice(&coerced);
            }
        }
        start = end;
    }

    if changed {
        Cow::Owned(output)
    } else {
        Cow::Borrowed(input)
    }
}

fn coerce_ndjson_line<'a>(schema: &Schema, line: &'a [u8]) -> Cow<'a, [u8]> {
    let (body, newline) = split_newline(line);
    if body.iter().all(u8::is_ascii_whitespace) {
        return Cow::Borrowed(line);
    }

    let Ok(raw) = serde_json::from_slice::<&RawValue>(body) else {
        return Cow::Borrowed(line);
    };

    match coerce_raw_value_for_schema(schema, raw) {
        Ok(Cow::Borrowed(_)) => Cow::Borrowed(line),
        Ok(Cow::Owned(coerced)) => {
            let mut out = coerced.into_bytes();
            out.extend_from_slice(newline);
            Cow::Owned(out)
        }
        Err(_) => Cow::Borrowed(line),
    }
}

fn split_newline(line: &[u8]) -> (&[u8], &[u8]) {
    if let Some(stripped) = line.strip_suffix(b"\n") {
        if let Some(stripped) = stripped.strip_suffix(b"\r") {
            (stripped, b"\r\n")
        } else {
            (stripped, b"\n")
        }
    } else {
        (line, b"")
    }
}

fn coerce_raw_value_for_schema<'a>(
    schema: &Schema,
    raw: &'a RawValue,
) -> Result<Cow<'a, str>, serde_json::Error> {
    coerce_raw_value(&DataType::Struct(schema.fields().clone()), raw)
}

fn coerce_raw_value<'a>(
    data_type: &DataType,
    raw: &'a RawValue,
) -> Result<Cow<'a, str>, serde_json::Error> {
    let text = raw.get();
    if is_string_type(data_type) {
        return coerce_string_field(raw);
    }

    match data_type {
        DataType::Struct(fields) => coerce_struct(fields, raw),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _) => coerce_list(field.data_type(), raw),
        DataType::Map(field, _) => coerce_map(field.data_type(), raw),
        DataType::Dictionary(_, values) => coerce_raw_value(values, raw),
        DataType::RunEndEncoded(_, values) => coerce_raw_value(values.data_type(), raw),
        _ => Ok(Cow::Borrowed(text)),
    }
}

fn coerce_string_field(raw: &RawValue) -> Result<Cow<'_, str>, serde_json::Error> {
    let text = raw.get().trim();
    if text.starts_with('"') || text == "null" {
        return Ok(Cow::Borrowed(raw.get()));
    }
    let encoded = serde_json::to_string(raw.get())?;
    Ok(Cow::Owned(encoded))
}

fn coerce_struct<'a>(
    fields: &datafusion::arrow::datatypes::Fields,
    raw: &'a RawValue,
) -> Result<Cow<'a, str>, serde_json::Error> {
    let text = raw.get().trim();
    if !text.starts_with('{') {
        return Ok(Cow::Borrowed(raw.get()));
    }

    let mut object: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw.get())?;
    let mut changed = false;
    for field in fields {
        let Some(value) = object.get_mut(field.name()) else {
            continue;
        };
        match coerce_raw_value(field.data_type(), value)? {
            Cow::Borrowed(_) => {}
            Cow::Owned(coerced) => {
                *value = RawValue::from_string(coerced)?;
                changed = true;
            }
        }
    }

    if changed {
        Ok(Cow::Owned(serde_json::to_string(&object)?))
    } else {
        Ok(Cow::Borrowed(raw.get()))
    }
}

fn coerce_list<'a>(
    element_type: &DataType,
    raw: &'a RawValue,
) -> Result<Cow<'a, str>, serde_json::Error> {
    if !data_type_contains_string(element_type) {
        return Ok(Cow::Borrowed(raw.get()));
    }
    let text = raw.get().trim();
    if !text.starts_with('[') {
        return Ok(Cow::Borrowed(raw.get()));
    }

    let mut items: Vec<Box<RawValue>> = serde_json::from_str(raw.get())?;
    let mut changed = false;
    for item in &mut items {
        match coerce_raw_value(element_type, item)? {
            Cow::Borrowed(_) => {}
            Cow::Owned(coerced) => {
                *item = RawValue::from_string(coerced)?;
                changed = true;
            }
        }
    }

    if changed {
        Ok(Cow::Owned(serde_json::to_string(&items)?))
    } else {
        Ok(Cow::Borrowed(raw.get()))
    }
}

fn coerce_map<'a>(
    entries_type: &DataType,
    raw: &'a RawValue,
) -> Result<Cow<'a, str>, serde_json::Error> {
    let DataType::Struct(fields) = entries_type else {
        return Ok(Cow::Borrowed(raw.get()));
    };
    let Some(value_field) = fields
        .iter()
        .find(|field| field.name() == "value")
        .or_else(|| fields.get(1))
    else {
        return Ok(Cow::Borrowed(raw.get()));
    };
    if !data_type_contains_string(value_field.data_type()) {
        return Ok(Cow::Borrowed(raw.get()));
    }

    let text = raw.get().trim();
    if !text.starts_with('{') {
        return Ok(Cow::Borrowed(raw.get()));
    }

    let mut object: BTreeMap<String, Box<RawValue>> = serde_json::from_str(raw.get())?;
    let mut changed = false;
    for value in object.values_mut() {
        match coerce_raw_value(value_field.data_type(), value)? {
            Cow::Borrowed(_) => {}
            Cow::Owned(coerced) => {
                *value = RawValue::from_string(coerced)?;
                changed = true;
            }
        }
    }

    if changed {
        Ok(Cow::Owned(serde_json::to_string(&object)?))
    } else {
        Ok(Cow::Borrowed(raw.get()))
    }
}

/// A [`BufRead`] adapter that rewrites JSON `STRING` fields as records are read.
pub struct CoercingJsonReader<R> {
    inner: R,
    schema: SchemaRef,
    coerce: bool,
    line: Vec<u8>,
    out: Vec<u8>,
    out_pos: usize,
}

impl<R> CoercingJsonReader<R> {
    pub fn new(inner: R, schema: SchemaRef) -> Self {
        let coerce = schema_contains_string(schema.as_ref());
        Self {
            inner,
            schema,
            coerce,
            line: Vec::new(),
            out: Vec::new(),
            out_pos: 0,
        }
    }
}

impl<R: BufRead> CoercingJsonReader<R> {
    fn fill_coerced(&mut self) -> io::Result<&[u8]> {
        while self.out_pos >= self.out.len() {
            self.line.clear();
            let read = self.inner.read_until(b'\n', &mut self.line)?;
            if read == 0 {
                self.out.clear();
                self.out_pos = 0;
                return Ok(&[]);
            }
            match coerce_ndjson_line(self.schema.as_ref(), &self.line) {
                Cow::Borrowed(_) => {
                    self.out.clear();
                    self.out.extend_from_slice(&self.line);
                }
                Cow::Owned(coerced) => self.out = coerced,
            }
            self.out_pos = 0;
        }
        Ok(&self.out[self.out_pos..])
    }
}

impl<R: Read> Read for CoercingJsonReader<R>
where
    R: BufRead,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !self.coerce {
            return self.inner.read(buf);
        }
        let available = self.fill_buf()?;
        let n = available.len().min(buf.len());
        buf[..n].copy_from_slice(&available[..n]);
        self.consume(n);
        Ok(n)
    }
}

impl<R: BufRead> BufRead for CoercingJsonReader<R> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if !self.coerce {
            return self.inner.fill_buf();
        }
        self.fill_coerced()
    }

    fn consume(&mut self, amt: usize) {
        if !self.coerce {
            self.inner.consume(amt);
            return;
        }
        self.out_pos = (self.out_pos + amt).min(self.out.len());
    }
}

/// Rewrites complete NDJSON records from a byte stream.
pub fn coerce_ndjson_stream(
    schema: SchemaRef,
    input: futures::stream::BoxStream<'static, datafusion_common::Result<bytes::Bytes>>,
) -> futures::stream::BoxStream<'static, datafusion_common::Result<bytes::Bytes>> {
    use futures::StreamExt;

    if !schema_contains_string(schema.as_ref()) {
        return input;
    }

    async_stream::try_stream! {
        let mut input = input;
        let mut pending = Vec::new();
        while let Some(chunk) = input.next().await {
            pending.extend_from_slice(&chunk?);
            while let Some(newline) = pending.iter().position(|&b| b == b'\n') {
                let line = pending.drain(..=newline).collect::<Vec<_>>();
                let coerced = match coerce_ndjson_line(schema.as_ref(), &line) {
                    Cow::Borrowed(_) => bytes::Bytes::from(line),
                    Cow::Owned(coerced) => bytes::Bytes::from(coerced),
                };
                yield coerced;
            }
        }
        if !pending.is_empty() {
            let coerced = match coerce_ndjson_line(schema.as_ref(), &pending) {
                Cow::Borrowed(_) => bytes::Bytes::from(pending),
                Cow::Owned(coerced) => bytes::Bytes::from(coerced),
            };
            yield coerced;
        }
    }
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion_common::Result;

    use super::*;

    fn string_schema(data_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("payload", data_type, true),
        ]))
    }

    fn read_payloads(schema: SchemaRef, input: &str) -> Result<Vec<Option<String>>> {
        let coerced = coerce_ndjson_bytes(schema.as_ref(), input.as_bytes());
        let reader = json_reader_builder(schema, 1024)
            .build(Cursor::new(coerced.as_ref()))
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let mut values = Vec::new();
        for batch in reader {
            let batch =
                batch.map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
            values.extend(payload_values(&batch)?);
        }
        Ok(values)
    }

    fn payload_values(batch: &RecordBatch) -> Result<Vec<Option<String>>> {
        let column = batch.column(1);
        match column.data_type() {
            DataType::Utf8 => {
                let array = column.as_string::<i32>();
                Ok((0..array.len())
                    .map(|i| array.is_valid(i).then(|| array.value(i).to_string()))
                    .collect())
            }
            DataType::LargeUtf8 => {
                let array = column.as_string::<i64>();
                Ok((0..array.len())
                    .map(|i| array.is_valid(i).then(|| array.value(i).to_string()))
                    .collect())
            }
            DataType::Utf8View => {
                let array = column.as_string_view();
                Ok((0..array.len())
                    .map(|i| array.is_valid(i).then(|| array.value(i).to_string()))
                    .collect())
            }
            other => Err(datafusion_common::DataFusionError::Internal(format!(
                "unexpected payload type {other:?}"
            ))),
        }
    }

    #[test]
    fn mixed_string_object_array_and_null_rows() -> Result<()> {
        let input = concat!(
            "{\"id\": 1, \"payload\": {\"state\": \"WAITING\"}}\n",
            "{\"id\": 2, \"payload\": \"plain text\"}\n",
            "{\"id\": 3, \"payload\": [1, 2]}\n",
            "{\"id\": 4, \"payload\": null}\n",
        );
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let values = read_payloads(string_schema(data_type), input)?;
            assert_eq!(
                values,
                vec![
                    Some("{\"state\": \"WAITING\"}".to_string()),
                    Some("plain text".to_string()),
                    Some("[1, 2]".to_string()),
                    None,
                ]
            );
        }
        Ok(())
    }

    #[test]
    fn nested_object_and_array_preserve_raw_json_text() -> Result<()> {
        let input = concat!(
            "{\"id\": 1, \"payload\": {\"outer\": {\"inner\": [1, {\"k\": \"v\"}]}}}\n",
            "{\"id\": 2, \"payload\": [[1, 2], {\"a\": true}]}\n",
        );
        let values = read_payloads(string_schema(DataType::Utf8), input)?;
        assert_eq!(
            values,
            vec![
                Some("{\"outer\": {\"inner\": [1, {\"k\": \"v\"}]}}".to_string()),
                Some("[[1, 2], {\"a\": true}]".to_string()),
            ]
        );
        Ok(())
    }

    #[test]
    fn primitive_values_become_raw_string_text() -> Result<()> {
        let input = concat!(
            "{\"id\": 1, \"payload\": 12}\n",
            "{\"id\": 2, \"payload\": 2E0}\n",
            "{\"id\": 3, \"payload\": true}\n",
            "{\"id\": 4, \"payload\": false}\n",
        );
        let values = read_payloads(string_schema(DataType::Utf8), input)?;
        assert_eq!(
            values,
            vec![
                Some("12".to_string()),
                Some("2E0".to_string()),
                Some("true".to_string()),
                Some("false".to_string()),
            ]
        );
        Ok(())
    }

    #[test]
    fn nested_struct_and_array_string_fields() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "meta",
                DataType::Struct(Fields::from(vec![Field::new(
                    "payload",
                    DataType::Utf8,
                    true,
                )])),
                true,
            ),
            Field::new(
                "items",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));
        let input = "{\"meta\": {\"payload\": {\"state\": \"WAITING\"}}, \"items\": [\"a\", {\"b\": 1}, [2]]}\n";
        let coerced = coerce_ndjson_bytes(schema.as_ref(), input.as_bytes());
        let reader = json_reader_builder(schema, 8)
            .build(Cursor::new(coerced.as_ref()))
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let batches = reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        assert_eq!(batches.len(), 1);
        let meta = batches[0].column(0).as_struct();
        let payload = meta
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal("expected string payload".to_string())
            })?;
        assert_eq!(payload.value(0), "{\"state\": \"WAITING\"}");
        let items = batches[0].column(1).as_list::<i32>();
        let values = items
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal("expected string items".to_string())
            })?;
        assert_eq!(values.value(0), "a");
        assert_eq!(values.value(1), "{\"b\": 1}");
        assert_eq!(values.value(2), "[2]");
        Ok(())
    }

    #[test]
    fn already_string_rows_are_left_unchanged() {
        let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, true)]);
        let input = b"{\"payload\": \"plain text\"}\n";
        let coerced = coerce_ndjson_bytes(&schema, input);
        assert!(matches!(coerced, Cow::Borrowed(_)));
        assert_eq!(coerced.as_ref(), input);
    }

    #[test]
    fn map_values_that_are_strings_accept_objects() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "attrs",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", DataType::Utf8, false),
                        Field::new("value", DataType::Utf8, true),
                    ])),
                    false,
                )),
                false,
            ),
            true,
        )]));
        let input = "{\"attrs\": {\"state\": {\"code\": 1}, \"name\": \"ok\"}}\n";
        let coerced = coerce_ndjson_bytes(schema.as_ref(), input.as_bytes());
        let reader = json_reader_builder(schema, 8)
            .build(Cursor::new(coerced.as_ref()))
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        let batches = reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
        assert_eq!(batches.len(), 1);
        let map = batches[0].column(0).as_map();
        let values = map
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "expected string map values".to_string(),
                )
            })?;
        let collected = (0..values.len())
            .map(|i| values.value(i).to_string())
            .collect::<Vec<_>>();
        assert!(collected.iter().any(|value| value == "{\"code\": 1}"));
        assert!(collected.iter().any(|value| value == "ok"));
        Ok(())
    }

    #[test]
    fn schema_without_strings_skips_rewrite() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, true)]);
        let input = b"{\"id\": 1}\n";
        let coerced = coerce_ndjson_bytes(&schema, input);
        assert!(matches!(coerced, Cow::Borrowed(_)));
    }
}
