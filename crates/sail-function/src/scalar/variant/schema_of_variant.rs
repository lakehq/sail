// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::{exec_datafusion_err, exec_err, internal_err};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use parquet_variant::Variant;
use parquet_variant_compute::VariantArray;

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::variant::utils::helper::{try_field_as_variant_array, try_parse_variant_scalar};
use crate::utils::schema_inference::{InferredType, TypeMerger, merge_decimals};

/// Returns the schema (type string) of a variant value using Spark type names.
///
/// Examples:
/// - `schema_of_variant(parse_json('42'))` → `"BIGINT"`
/// - `schema_of_variant(parse_json('{"a":1}'))` → `"OBJECT<a: BIGINT>"`
/// - `schema_of_variant(parse_json('[1,2]'))` → `"ARRAY<BIGINT>"`
///
/// <https://spark.apache.org/docs/latest/api/sql/index.html#schema_of_variant>
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfVariantUdf {
    signature: Signature,
}

impl SchemaOfVariantUdf {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl Default for SchemaOfVariantUdf {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for SchemaOfVariantUdf {
    fn name(&self) -> &str {
        "schema_of_variant"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [arg] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Utf8,
            arg.is_nullable() || arg.data_type().is_null(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let variant_field = args
            .arg_fields
            .first()
            .ok_or_else(|| exec_datafusion_err!("expected 1 argument field type"))?;

        try_field_as_variant_array(variant_field.as_ref())?;

        let [variant_arg] = args.args.as_slice() else {
            return exec_err!("expected 1 argument");
        };

        let out = match variant_arg {
            ColumnarValue::Scalar(scalar_variant) => {
                if scalar_variant.is_null() {
                    return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
                }
                let variant_array = try_parse_variant_scalar(scalar_variant)?;
                if variant_array.is_null(0) {
                    ColumnarValue::Scalar(ScalarValue::Utf8(None))
                } else {
                    let variant = variant_array.value(0);
                    let schema = variant_to_spark_type(&variant);
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some(schema)))
                }
            }
            ColumnarValue::Array(variant_array) => {
                let variant_array = VariantArray::try_new(variant_array.as_ref())?;
                let mut builder =
                    arrow::array::StringBuilder::with_capacity(variant_array.len(), 0);
                for v in variant_array.iter() {
                    match v {
                        Some(variant) => {
                            let schema = variant_to_spark_type(&variant);
                            builder.append_value(schema);
                        }
                        None => builder.append_null(),
                    }
                }
                let result = builder.finish();
                ColumnarValue::Array(Arc::new(result) as ArrayRef)
            }
        };

        Ok(out)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            return Err(invalid_arg_count_exec_err(
                "schema_of_variant",
                (1, 1),
                arg_types.len(),
            ));
        }
        Ok(vec![arg_types[0].clone()])
    }
}

/// Convert a Variant value to its Spark type string representation.
pub(crate) fn variant_to_spark_type(variant: &Variant) -> String {
    variant_type_to_spark_type(&variant_to_inferred_type(variant))
}

pub(crate) fn variant_to_inferred_type(variant: &Variant) -> InferredType {
    match variant {
        Variant::Null => InferredType::Null,
        Variant::BooleanTrue | Variant::BooleanFalse => InferredType::Boolean,
        Variant::Int8(_) | Variant::Int16(_) | Variant::Int32(_) | Variant::Int64(_) => {
            InferredType::Long
        }
        Variant::Float(_) => InferredType::Float,
        Variant::Double(_) => InferredType::Double,
        Variant::Decimal4(d) => decimal_type(d.integer() as i128, d.scale()),
        Variant::Decimal8(d) => decimal_type(d.integer() as i128, d.scale()),
        Variant::Decimal16(d) => decimal_type(d.integer(), d.scale()),
        Variant::String(_) | Variant::ShortString(_) => InferredType::String,
        Variant::Binary(_) => InferredType::Binary,
        Variant::Date(_) => InferredType::Date,
        Variant::TimestampMicros(_) | Variant::TimestampNanos(_) => InferredType::Timestamp,
        Variant::TimestampNtzMicros(_) | Variant::TimestampNtzNanos(_) => {
            InferredType::TimestampNtz
        }
        Variant::Time(_) | Variant::Uuid(_) => InferredType::String,
        Variant::Object(obj) => {
            let mut fields = Vec::with_capacity(obj.len());
            for (name, value) in obj.iter() {
                fields.push((name.to_string(), variant_to_inferred_type(&value)));
            }
            fields.sort_by(|a, b| a.0.cmp(&b.0));
            InferredType::Struct(fields)
        }
        Variant::List(list) => {
            let mut element_type = InferredType::Null;
            for element in list.iter() {
                element_type =
                    merge_variant_types(element_type, variant_to_inferred_type(&element));
            }
            InferredType::Array(Box::new(element_type))
        }
    }
}

pub(crate) fn merge_variant_types(left: InferredType, right: InferredType) -> InferredType {
    left.merge_with(right, &VariantTypeMerger)
}

struct VariantTypeMerger;

impl TypeMerger for VariantTypeMerger {
    fn merge_atomic(&self, left: InferredType, right: InferredType) -> InferredType {
        use InferredType::*;

        // Spark uses JsonInferSchema.compatibleType for numeric VARIANT values.
        match (left, right) {
            (Long, Float) | (Float, Long) => Float,
            (Double, Long | Float | Decimal(_, _))
            | (Long | Float | Decimal(_, _), Double)
            | (Float, Decimal(_, _))
            | (Decimal(_, _), Float) => Double,
            // Every Variant integer is inferred as BIGINT. Spark reserves 20
            // integral digits when combining BIGINT with a decimal schema.
            (Long, Decimal(p, s)) | (Decimal(p, s), Long) => merge_decimals(20, 0, p, s),
            (Decimal(p1, s1), Decimal(p2, s2)) => merge_decimals(p1, s1, p2, s2),
            _ => Variant,
        }
    }
}

pub(crate) fn variant_type_to_spark_type(inferred: &InferredType) -> String {
    inferred.to_ddl("OBJECT")
}

/// Compute the decimal precision from the integer value and scale.
fn decimal_type(mut integer: i128, mut scale: u8) -> InferredType {
    while scale > 0 && integer % 10 == 0 {
        integer /= 10;
        scale -= 1;
    }
    let abs = integer.unsigned_abs();
    let int_digits = if abs == 0 {
        1u8
    } else {
        // Number of decimal digits in the integer part
        let mut d = 0u8;
        let mut n = abs;
        while n > 0 {
            d += 1;
            n /= 10;
        }
        d
    };
    let precision = int_digits.max(scale);
    InferredType::Decimal(precision, scale)
}
