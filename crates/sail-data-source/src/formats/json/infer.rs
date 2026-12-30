// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use bigdecimal::BigDecimal;
use datafusion_common::{Result, exec_err};
use sail_common::spec::SAIL_LIST_FIELD_NAME;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::json::from_json::FromJsonOptions;
use serde_json::value::RawValue;

use super::decode::{Object, ReadOptions, normalize, objects};
use crate::options::ParseMode;
use crate::options::r#gen::JsonReadOptions;

#[derive(Default)]
enum Inferred {
    #[default]
    Empty,
    Scalar(DataType),
    Array(Box<Inferred>),
    Struct(BTreeMap<String, Inferred>),
}

pub(super) struct Inference<'a> {
    options: &'a JsonReadOptions,
    formats: FromJsonOptions,
    fields: BTreeMap<String, Inferred>,
}

impl<'a> Inference<'a> {
    pub(super) fn new(options: &'a JsonReadOptions) -> Result<Self> {
        Ok(Self {
            options,
            formats: ReadOptions::from(options).formats()?,
            fields: BTreeMap::new(),
        })
    }

    pub(super) fn observe(&mut self, line: &str) -> Result<()> {
        let line = normalize(line, self.options.allow_non_numeric_numbers, true);
        match objects(&line) {
            Ok(rows) => {
                for row in rows {
                    observe_fields(&mut self.fields, row, self.options, &self.formats, 0)?;
                }
            }
            Err(e) => {
                match crate::options::parsers::parse_parse_mode("mode", &self.options.mode)? {
                    ParseMode::FailFast => {
                        return exec_err!("Malformed JSON record during schema inference: {e}");
                    }
                    ParseMode::Permissive => {
                        self.fields.insert(
                            self.options.column_name_of_corrupt_record.clone(),
                            Inferred::Scalar(DataType::Utf8),
                        );
                    }
                    ParseMode::DropMalformed => {}
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Schema {
        Schema::new(finish_fields(
            self.fields,
            self.options.drop_field_if_all_null,
        ))
    }
}

fn finish_fields(fields: BTreeMap<String, Inferred>, drop_null: bool) -> Fields {
    fields
        .into_iter()
        .filter_map(|(name, kind)| Some(Field::new(name, kind.finish(drop_null)?, true)))
        .collect()
}

fn observe_fields(
    fields: &mut BTreeMap<String, Inferred>,
    obj: Object<'_>,
    options: &JsonReadOptions,
    formats: &FromJsonOptions,
    depth: usize,
) -> Result<()> {
    for (name, raw) in obj {
        fields
            .entry(name)
            .or_default()
            .observe(raw.get(), options, formats, depth)?;
    }
    Ok(())
}

impl Inferred {
    fn observe(
        &mut self,
        raw: &str,
        options: &JsonReadOptions,
        formats: &FromJsonOptions,
        depth: usize,
    ) -> Result<()> {
        // Each borrowed RawValue starts a new serde decoder, so its normal
        // recursion limit cannot bound recursion across nested fields.
        if depth >= 128 {
            return exec_err!("JSON schema inference exceeded the nesting limit of 128");
        }
        if raw == "null" || raw == "\"\"" {
            return Ok(());
        }
        if raw.starts_with('{') {
            if matches!(self, Self::Empty) {
                *self = Self::Struct(BTreeMap::new());
            }
            if let Self::Struct(fields) = self
                && let Ok(obj) = serde_json::from_str::<Object>(raw)
            {
                return observe_fields(fields, obj, options, formats, depth + 1);
            }
        }
        if raw.starts_with('[') {
            if matches!(self, Self::Empty) {
                *self = Self::Array(Box::default());
            }
            if let Self::Array(child) = self
                && let Ok(items) = serde_json::from_str::<Vec<&RawValue>>(raw)
            {
                for item in items {
                    child.observe(item.get(), options, formats, depth + 1)?;
                }
                return Ok(());
            }
        }
        let new = if raw.starts_with('"') {
            let s = serde_json::from_str::<String>(raw).unwrap_or_default();
            if options.prefers_decimal
                && let Some(d) = decimal(&s)?
            {
                d
            } else if options.infer_timestamp && formats.timestamp_micros(&s, false).is_some() {
                DataType::Timestamp(
                    TimeUnit::Microsecond,
                    Some(arrow_timezone_label(&options.time_zone).into()),
                )
            } else {
                DataType::Utf8
            }
        } else if options.primitives_as_string || raw.starts_with(['[', '{']) {
            DataType::Utf8
        } else if raw == "true" || raw == "false" {
            DataType::Boolean
        } else if raw.parse::<i64>().is_ok() {
            DataType::Int64
        } else if options.prefers_decimal || !raw.contains(['.', 'e', 'E']) {
            decimal(raw)?.unwrap_or(DataType::Float64)
        } else {
            DataType::Float64
        };
        *self = Self::Scalar(match self {
            Self::Empty => new,
            Self::Scalar(old) => merge_scalar(old, &new),
            _ => DataType::Utf8,
        });
        Ok(())
    }

    fn finish(self, drop_null: bool) -> Option<DataType> {
        match self {
            Self::Empty => (!drop_null).then_some(DataType::Utf8),
            Self::Scalar(t) => Some(t),
            Self::Array(child) => Some(DataType::List(Arc::new(Field::new(
                SAIL_LIST_FIELD_NAME,
                child.finish(drop_null)?,
                true,
            )))),
            Self::Struct(fields) => {
                let fields = finish_fields(fields, drop_null);
                (!fields.is_empty()).then_some(DataType::Struct(fields))
            }
        }
    }
}

fn decimal(raw: &str) -> Result<Option<DataType>> {
    let Ok(d) = raw.parse::<BigDecimal>() else {
        return Ok(None);
    };
    let scale = d.fractional_digit_count();
    if d.digits() > 38 || scale > 38 {
        return Ok(None);
    }
    if scale < 0 {
        return exec_err!("Negative scale is not allowed: '{scale}'");
    }
    let precision = (d.digits() as u8).max(scale as u8);
    Ok(Some(DataType::Decimal128(precision, scale as i8)))
}

fn merge_scalar(a: &DataType, b: &DataType) -> DataType {
    if a == b {
        return a.clone();
    }
    if !a.is_numeric() || !b.is_numeric() {
        return DataType::Utf8;
    }
    let parts = |t: &DataType| match t {
        DataType::Int64 => Some((20, 0)),
        DataType::Decimal128(p, s) => Some((*p - *s as u8, *s as u8)),
        _ => None,
    };
    if let (Some((l, s)), Some((r, t))) = (parts(a), parts(b)) {
        let scale = s.max(t);
        let p = l.max(r) + scale;
        if p <= 38 {
            return DataType::Decimal128(p, scale as i8);
        }
    }
    DataType::Float64
}
