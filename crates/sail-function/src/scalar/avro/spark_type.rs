// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Fields, TimeUnit};
use datafusion_common::{Result, internal_err};
use sail_common::spec::{
    SAIL_LIST_FIELD_NAME, SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
};

use super::options::AvroParseMode;

/// Derives the Spark-compatible Arrow `DataType` from the Arrow type produced by `arrow-avro`.
pub(super) fn spark_data_type_from_avro(
    data_type: &DataType,
    mode: AvroParseMode,
    session_timezone: &Arc<str>,
) -> Result<DataType> {
    // Spark makes every nested value nullable in PERMISSIVE mode.
    let is_nullable = |field: &Field| {
        field.is_nullable() || field.data_type().is_null() || mode == AvroParseMode::Permissive
    };
    match data_type {
        DataType::FixedSizeBinary(_) => Ok(DataType::Binary),
        DataType::Dictionary(_, _) => Ok(DataType::Utf8),
        DataType::Timestamp(TimeUnit::Millisecond | TimeUnit::Microsecond, timezone) => {
            Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                timezone.as_ref().map(|_| Arc::clone(session_timezone)),
            ))
        }
        DataType::List(item) => {
            let element_type = spark_data_type_from_avro(item.data_type(), mode, session_timezone)?;
            Ok(DataType::List(Arc::new(Field::new(
                SAIL_LIST_FIELD_NAME,
                element_type,
                is_nullable(item),
            ))))
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(entry_fields) = entries.data_type() else {
                return internal_err!(
                    "expected Struct entries inside Avro Map, got {}",
                    entries.data_type()
                );
            };
            let Some(value_field) = entry_fields.get(1) else {
                return internal_err!("Avro Map entries struct is missing value field");
            };
            let value_type =
                spark_data_type_from_avro(value_field.data_type(), mode, session_timezone)?;
            // Spark/Arrow map invariant: `entries` struct and `key` are always non-nullable.
            let entries_field = Arc::new(Field::new(
                SAIL_MAP_FIELD_NAME,
                DataType::Struct(Fields::from(vec![
                    Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
                    Field::new(
                        SAIL_MAP_VALUE_FIELD_NAME,
                        value_type,
                        is_nullable(value_field),
                    ),
                ])),
                false,
            ));
            Ok(DataType::Map(entries_field, false))
        }
        DataType::Struct(fields) => {
            let spark_fields = fields
                .iter()
                .map(|field| {
                    let field_type =
                        spark_data_type_from_avro(field.data_type(), mode, session_timezone)?;
                    Ok(Field::new(
                        field.name().clone(),
                        field_type,
                        is_nullable(field),
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(DataType::Struct(Fields::from(spark_fields)))
        }
        DataType::Union(..) => internal_err!("unexpected Avro union after schema validation"),
        other => Ok(other.clone()),
    }
}
