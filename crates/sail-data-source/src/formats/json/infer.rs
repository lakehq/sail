// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
use datafusion::arrow::error::ArrowError;
use datafusion_common::{DataFusionError, Result};
use serde_json::Value;

use crate::formats::corrupt::{BomState, repair_lossy_utf8};
use crate::options::ParseMode;

const READ_CHUNK_SIZE: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
enum InferredType {
    Null,
    Boolean,
    Int64,
    Float64,
    Utf8,
    List(Box<InferredType>),
    Struct(BTreeMap<String, InferredType>),
}

impl InferredType {
    fn from_json(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Boolean,
            Value::Number(n) => {
                if n.as_i64().is_some() {
                    Self::Int64
                } else {
                    Self::Float64
                }
            }
            Value::String(_) => Self::Utf8,
            Value::Array(items) => {
                let mut elem = Self::Null;
                for item in items {
                    elem = merge_inferred_type(elem, Self::from_json(item));
                }
                Self::List(Box::new(elem))
            }
            Value::Object(map) => {
                let mut fields = BTreeMap::new();
                for (name, v) in map {
                    let inferred = Self::from_json(v);
                    match fields.get_mut(name) {
                        Some(existing) => {
                            let prev = std::mem::replace(existing, Self::Null);
                            *existing = merge_inferred_type(prev, inferred);
                        }
                        None => {
                            fields.insert(name.clone(), inferred);
                        }
                    }
                }
                Self::Struct(fields)
            }
        }
    }

    fn into_field(self, name: &str, drop_field_if_all_null: bool) -> Option<Field> {
        let data_type = match self {
            Self::Null => {
                if drop_field_if_all_null {
                    return None;
                }
                DataType::Utf8
            }
            Self::Boolean => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
            Self::List(inner) => {
                let item = inner.into_field("element", drop_field_if_all_null)?;
                DataType::List(Arc::new(item))
            }
            Self::Struct(map) => {
                let fields = map
                    .into_iter()
                    .filter_map(|(k, v)| v.into_field(&k, drop_field_if_all_null))
                    .collect::<Vec<_>>();
                if fields.is_empty() && drop_field_if_all_null {
                    return None;
                }
                DataType::Struct(Fields::from(fields))
            }
        };
        Some(Field::new(name, data_type, true))
    }
}

fn merge_inferred_type(a: InferredType, b: InferredType) -> InferredType {
    use InferredType::*;
    match (a, b) {
        (Null, other) | (other, Null) => other,
        (Boolean, Boolean) => Boolean,
        (Int64, Int64) => Int64,
        (Float64, Float64) | (Int64, Float64) | (Float64, Int64) => Float64,
        (Utf8, _) | (_, Utf8) => Utf8,
        (List(x), List(y)) => List(Box::new(merge_inferred_type(*x, *y))),
        (Struct(mut left), Struct(right)) => {
            for (name, ty) in right {
                match left.get_mut(&name) {
                    Some(existing) => {
                        let prev = std::mem::replace(existing, Null);
                        *existing = merge_inferred_type(prev, ty);
                    }
                    None => {
                        left.insert(name, ty);
                    }
                }
            }
            Struct(left)
        }
        _ => Utf8,
    }
}

#[derive(Debug)]
pub(crate) struct NdjsonSchemaInference {
    mode: ParseMode,
    corrupt_column_name: String,
    drop_field_if_all_null: bool,
    remaining_records: usize,
    fields: BTreeMap<String, InferredType>,
    has_corrupt_record: bool,
}

impl NdjsonSchemaInference {
    pub(crate) fn new(
        mode: ParseMode,
        corrupt_column_name: String,
        drop_field_if_all_null: bool,
        max_records: usize,
    ) -> Self {
        Self {
            mode,
            corrupt_column_name,
            drop_field_if_all_null,
            remaining_records: max_records,
            fields: BTreeMap::new(),
            has_corrupt_record: false,
        }
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.remaining_records == 0
    }

    pub(crate) fn ingest_reader<R: Read>(&mut self, mut reader: R) -> Result<()> {
        if self.remaining_records == 0 {
            return Ok(());
        }
        let mut bom = BomState::Pending { matched: 0 };
        let mut line_buf: Vec<u8> = Vec::new();
        let mut chunk = [0_u8; READ_CHUNK_SIZE];

        loop {
            let read = reader
                .read(&mut chunk)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            if read == 0 {
                if let Some(leftover) = bom.finish() {
                    line_buf.extend_from_slice(leftover);
                }
                if !line_buf.is_empty() {
                    self.process_raw_line(&line_buf)?;
                    line_buf.clear();
                }
                break;
            }
            let data = &chunk[..read];
            let mut pos = match bom.consume(data) {
                Some((replayed, next_pos)) => {
                    if let Some(bytes) = replayed {
                        line_buf.extend_from_slice(bytes);
                    }
                    next_pos
                }
                None => continue,
            };

            while pos < data.len() {
                if self.remaining_records == 0 {
                    return Ok(());
                }
                match memchr::memchr2(b'\n', b'\r', &data[pos..]) {
                    Some(end) => {
                        if line_buf.is_empty() {
                            self.process_raw_line(&data[pos..pos + end])?;
                        } else {
                            line_buf.extend_from_slice(&data[pos..pos + end]);
                            self.process_raw_line(&line_buf)?;
                            line_buf.clear();
                        }
                        pos += end + 1;
                    }
                    None => {
                        line_buf.extend_from_slice(&data[pos..]);
                        break;
                    }
                }
            }
            if self.remaining_records == 0 {
                break;
            }
        }
        Ok(())
    }

    fn process_raw_line(&mut self, raw: &[u8]) -> Result<()> {
        let line = repair_lossy_utf8(raw);
        let trimmed = line.trim_matches(|c: char| c <= ' ');
        if trimmed.is_empty() {
            return Ok(());
        }
        if self.remaining_records == 0 {
            return Ok(());
        }
        self.remaining_records -= 1;

        match serde_json::from_str::<Value>(trimmed) {
            Ok(Value::Object(map)) => {
                for (key, value) in map {
                    let inferred = InferredType::from_json(&value);
                    match self.fields.get_mut(&key) {
                        Some(existing) => {
                            let prev = std::mem::replace(existing, InferredType::Null);
                            *existing = merge_inferred_type(prev, inferred);
                        }
                        None => {
                            self.fields.insert(key, inferred);
                        }
                    }
                }
            }
            Ok(Value::Null) => {
                if self.mode == ParseMode::FailFast {
                    return Err(DataFusionError::ArrowError(
                        Box::new(ArrowError::JsonError(
                            "Malformed JSON record during schema inference: null".to_string(),
                        )),
                        None,
                    ));
                }
            }
            Ok(_) => match self.mode {
                ParseMode::Permissive => self.has_corrupt_record = true,
                ParseMode::DropMalformed => {}
                ParseMode::FailFast => {
                    return Err(DataFusionError::ArrowError(
                        Box::new(ArrowError::JsonError(format!(
                            "Malformed JSON record during schema inference: {trimmed}"
                        ))),
                        None,
                    ));
                }
            },
            Err(err) => match self.mode {
                ParseMode::Permissive => self.has_corrupt_record = true,
                ParseMode::DropMalformed => {}
                ParseMode::FailFast => {
                    return Err(DataFusionError::ArrowError(
                        Box::new(ArrowError::JsonError(format!(
                            "Malformed JSON record during schema inference: {err}"
                        ))),
                        None,
                    ));
                }
            },
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Schema {
        let mut out_fields = BTreeMap::new();
        for (name, ty) in self.fields {
            if let Some(field) = ty.into_field(&name, self.drop_field_if_all_null) {
                out_fields.insert(name, field);
            }
        }
        if self.mode == ParseMode::Permissive
            && self.has_corrupt_record
            && !self.corrupt_column_name.is_empty()
            && !out_fields.contains_key(&self.corrupt_column_name)
        {
            out_fields.insert(
                self.corrupt_column_name.clone(),
                Field::new(self.corrupt_column_name, DataType::Utf8, true),
            );
        }
        Schema::new(out_fields.into_values().collect::<Vec<_>>())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    fn infer(
        input: &[u8],
        mode: ParseMode,
        corrupt_col: &str,
        drop_null: bool,
        max_records: usize,
    ) -> Result<Schema> {
        let mut engine =
            NdjsonSchemaInference::new(mode, corrupt_col.to_string(), drop_null, max_records);
        engine.ingest_reader(Cursor::new(input))?;
        Ok(engine.finish())
    }

    #[test]
    fn test_infer_ndjson_permissive_corrupt_and_null_handling() -> Result<()> {
        let data =
            b"\xef\xbb\xbf{\"id\": 1}\nnull\n123\nbad line\n{\"id\": 2, \"name\": \"Bob\"}\n";
        let schema = infer(data, ParseMode::Permissive, "_corrupt_record", false, 1000)?;
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["_corrupt_record", "id", "name"]
        );
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
        assert_eq!(schema.field(1).data_type(), &DataType::Int64);
        assert_eq!(schema.field(2).data_type(), &DataType::Utf8);

        // `null` line alone does not add corrupt column.
        let schema = infer(
            b"{\"id\": 1}\nnull\n",
            ParseMode::Permissive,
            "_corrupt_record",
            false,
            1000,
        )?;
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id"]
        );

        // Custom corrupt name sorts alphabetically like Spark.
        let schema = infer(
            b"{\"id\": 1}\nbad\n",
            ParseMode::Permissive,
            "z_corrupt",
            false,
            1000,
        )?;
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "z_corrupt"]
        );

        // DropMalformed ignores corrupt rows without adding corrupt column.
        let schema = infer(
            data,
            ParseMode::DropMalformed,
            "_corrupt_record",
            false,
            1000,
        )?;
        assert_eq!(
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "name"]
        );

        // FailFast rejects malformed rows.
        assert!(infer(data, ParseMode::FailFast, "_corrupt_record", false, 1000).is_err());

        // Incompatible types (object + int) widen to Utf8.
        let schema = infer(
            b"{\"x\": {\"a\": 1}}\n{\"x\": 2}\n",
            ParseMode::Permissive,
            "_corrupt_record",
            false,
            1000,
        )?;
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
        Ok(())
    }
}
