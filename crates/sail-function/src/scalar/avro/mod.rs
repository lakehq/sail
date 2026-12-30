// SPDX-License-Identifier: Apache-2.0

//! The Spark Avro functions: `from_avro`, `to_avro` and `schema_of_avro`.

pub mod decode;
pub mod encode;
pub mod from_avro;
pub mod schema;
pub mod schema_of_avro;
pub mod to_avro;

use datafusion_common::ScalarValue;

/// The text of a constant string argument. `None` for a SQL `NULL`.
pub(crate) fn constant_string(value: &ScalarValue) -> Option<Option<String>> {
    match value {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Some(v.clone())
        }
        ScalarValue::Null => Some(None),
        _ => None,
    }
}
