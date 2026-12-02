// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION, DataType, Field, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion_common::{Result, not_impl_err};
use sail_common_datafusion::data_type::map_dictionaries;

/// Returns the schema that the files record for data of the schema.
///
/// A file records a dictionary only for strings and binary values, with keys
/// of at least 32 bits, and the type of the values in place of every other
/// dictionary. Readers that take the data types from the Arrow schema in a
/// file create dictionaries only from the byte arrays of Parquet, and create
/// one dictionary for the rows that they read together, which can be all rows
/// of a row group. These rows can come from batches with dictionaries of
/// their own, and can have more values together than narrow keys can refer to.
/// The columns of the Parquet schema do not depend on the dictionaries,
/// and the rows are written with the keys that they have.
pub(super) fn file_schema(schema: &SchemaRef) -> SchemaRef {
    let fields = schema.fields().iter().map(|field| {
        let data_type = map_dictionaries(field.data_type(), &recorded_dictionary);
        field.as_ref().clone().with_data_type(data_type)
    });
    Arc::new(Schema::new_with_metadata(
        fields.collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// Returns the data type that a file records for a dictionary of the values.
fn recorded_dictionary(keys: &DataType, values: DataType) -> DataType {
    let byte_array = matches!(
        values,
        DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    );
    if !byte_array {
        return values;
    }
    let keys = match keys {
        DataType::Int8 | DataType::Int16 => DataType::Int32,
        DataType::UInt8 | DataType::UInt16 => DataType::UInt32,
        keys => keys.clone(),
    };
    DataType::Dictionary(Box::new(keys), Box::new(values))
}

/// Checks that the columns can be written to Parquet files.
///
/// The Arrow writer has no Parquet representation for some data types,
/// and it fails or panics for them when the Parquet schema is created or
/// when the first rows are encoded. A write is therefore rejected
/// before it starts if one of its columns has such a data type.
pub(super) fn check_file_columns<'a>(columns: impl IntoIterator<Item = &'a Field>) -> Result<()> {
    for column in columns {
        if let Some(data_type) = find_unsupported_type(column.data_type()) {
            let name = column.name();
            return if data_type == column.data_type() {
                not_impl_err!(
                    "Parquet write does not support the data type {data_type} of column {name}"
                )
            } else {
                not_impl_err!(
                    "Parquet write does not support the data type {data_type} in column {name}"
                )
            };
        }
    }
    Ok(())
}

/// Returns whether `(precision, scale)` is a valid Arrow decimal of at most
/// `max_precision` digits that Parquet can represent (`1 <= precision <= max_precision`
/// and `0 <= scale <= precision`).
fn valid_parquet_decimal(precision: u8, scale: i8, max_precision: u8) -> bool {
    (1..=max_precision).contains(&precision) && scale >= 0 && (scale as u8) <= precision
}

/// Returns the data type that cannot be written to a Parquet file,
/// if the data type is or contains one.
///
/// These are invalid Arrow data types and valid Arrow data types that the
/// Arrow writer or reader of the `parquet` crate fails or panics for.
/// The tests fail when the Arrow writer and this function disagree.
fn find_unsupported_type(data_type: &DataType) -> Option<&DataType> {
    let unsupported = match data_type {
        DataType::Union(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => true,
        DataType::Decimal32(precision, scale) => {
            !valid_parquet_decimal(*precision, *scale, DECIMAL32_MAX_PRECISION)
        }
        DataType::Decimal64(precision, scale) => {
            !valid_parquet_decimal(*precision, *scale, DECIMAL64_MAX_PRECISION)
        }
        DataType::Decimal128(precision, scale) => {
            !valid_parquet_decimal(*precision, *scale, DECIMAL128_MAX_PRECISION)
        }
        DataType::Decimal256(precision, scale) => {
            !valid_parquet_decimal(*precision, *scale, DECIMAL256_MAX_PRECISION)
        }
        DataType::FixedSizeBinary(length) => *length <= 0,
        DataType::Time32(unit) => !matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        DataType::Time64(unit) => !matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond),
        DataType::Struct(fields) => {
            if fields.is_empty() {
                true
            } else {
                return fields
                    .iter()
                    .find_map(|field| find_unsupported_type(field.data_type()));
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => return find_unsupported_type(field.data_type()),
        DataType::FixedSizeList(field, size) => {
            if *size < 0 {
                true
            } else {
                return find_unsupported_type(field.data_type());
            }
        }
        DataType::RunEndEncoded(run_ends, field) => {
            if run_ends.is_nullable() || !run_ends.data_type().is_run_ends_type() {
                true
            } else {
                return find_unsupported_type(field.data_type());
            }
        }
        DataType::Map(field, _) => match field.data_type() {
            DataType::Struct(fields) if !field.is_nullable() && fields.len() == 2 => {
                if unencoded_nullable(&fields[0]) {
                    true
                } else {
                    return fields
                        .iter()
                        .find_map(|field| find_unsupported_type(field.data_type()));
                }
            }
            _ => true,
        },
        DataType::Dictionary(key, value) => {
            if !key.is_dictionary_key_type() {
                true
            } else {
                return find_unsupported_type(value);
            }
        }
        _ => false,
    };
    unsupported.then_some(data_type)
}

/// Returns the logical nullability of a field after unwrapping dictionary and run-end encodings.
pub(super) fn unencoded_nullable(field: &Field) -> bool {
    let mut nullable = field.is_nullable();
    let mut data_type = field.data_type();
    loop {
        match data_type {
            DataType::Dictionary(_, value) => data_type = value,
            DataType::RunEndEncoded(_, value) => {
                nullable |= value.is_nullable();
                data_type = value.data_type();
            }
            _ => return nullable,
        }
    }
}
