// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, OffsetSizeTrait, PrimitiveArray, StringViewArray,
};
use datafusion::arrow::compute::kernels::length::{bit_length, length};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Int64Type};
use datafusion_common::{Result, exec_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;

use crate::error::generic_internal_err;

/// Spark measures the byte length of both string and binary data, unlike DataFusion's
/// `octet_length` and `bit_length`, whose signatures accept string data only. Feeding them
/// binary data coerces it to UTF-8 first, which rejects data that is not valid UTF-8.
///
/// The Arrow kernels already measure both, from the offset buffer alone, and already wrap
/// on overflow the way Spark does. They return `Int64` for the large variants, whereas Spark
/// always returns `Int32`.
macro_rules! define_length_udf {
    ($udf:ident, $name:expr_2021, $kernel:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: Signature,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $udf {
            pub fn new() -> Self {
                Self {
                    signature: Signature::uniform(
                        1,
                        vec![
                            DataType::Utf8,
                            DataType::LargeUtf8,
                            DataType::Utf8View,
                            DataType::Binary,
                            DataType::LargeBinary,
                            DataType::BinaryView,
                        ],
                        Volatility::Immutable,
                    ),
                }
            }
        }

        impl ScalarUDFImpl for $udf {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Err(generic_internal_err(
                    $name,
                    "`return_type` should not be called; `return_field_from_args` is used instead",
                ))
            }

            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
                Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                make_scalar_function(|args: &[ArrayRef]| into_int32($kernel(&args[0])?), vec![])(
                    &args.args,
                )
            }
        }
    };
}

define_length_udf!(OctetLength, "spark_octet_length", length);
define_length_udf!(BitLength, "spark_bit_length", bit_length);

/// Spark-compatible `length` (`character_length` / `char_length` / `len`) with fast
/// ASCII and UTF-8 non-continuation byte counting.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CharLength {
    signature: Signature,
    aliases: Vec<String>,
}

impl Default for CharLength {
    fn default() -> Self {
        Self::new()
    }
}

impl CharLength {
    pub fn new() -> Self {
        Self {
            signature: Signature::uniform(
                1,
                vec![
                    DataType::Utf8View,
                    DataType::Utf8,
                    DataType::LargeUtf8,
                    DataType::Binary,
                    DataType::LargeBinary,
                    DataType::BinaryView,
                ],
                Volatility::Immutable,
            ),
            aliases: vec![
                String::from("character_length"),
                String::from("char_length"),
                String::from("len"),
            ],
        }
    }
}

impl ScalarUDFImpl for CharLength {
    fn name(&self) -> &str {
        "length"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Err(generic_internal_err(
            "length",
            "`return_type` should not be called; `return_field_from_args` is used instead",
        ))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(self.name(), DataType::Int32, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(spark_char_length, vec![])(&args.args)
    }
}

#[inline]
fn utf8_char_count(bytes: &[u8]) -> i32 {
    // In valid UTF-8, continuation bytes match `10xxxxxx`.
    // In a 64-bit word `w`, bit 7 of each byte is set iff `w & 0x80` is set and `(w << 1) & 0x80`
    // is clear: `(w & !(w << 1)) & 0x8080_8080_8080_8080`.
    const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
    let mut cont = 0usize;
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let w = u64::from_ne_bytes(*chunk);
        if (w & HIGH_BITS) != 0 {
            cont += ((w & !(w << 1)) & HIGH_BITS).count_ones() as usize;
        }
    }
    for &b in remainder {
        cont += usize::from((b & 0xC0) == 0x80);
    }
    (bytes.len() - cont) as i32
}

fn generic_string_char_length<O: OffsetSizeTrait>(
    array: &datafusion::arrow::array::GenericStringArray<O>,
    raw: &ArrayRef,
) -> Result<ArrayRef> {
    if array.is_ascii() {
        return into_int32(length(raw.as_ref())?);
    }
    let nulls = array.nulls().cloned();
    let values: Vec<i32> = (0..array.len())
        .map(|i| {
            // SAFETY: `i < array.len()`.
            let s = unsafe { array.value_unchecked(i) };
            utf8_char_count(s.as_bytes())
        })
        .collect();
    Ok(Arc::new(PrimitiveArray::<Int32Type>::new(
        values.into(),
        nulls,
    )))
}

fn string_view_char_length(array: &StringViewArray) -> ArrayRef {
    const HIGH_BITS_128: u128 = 0x8080_8080_8080_8080_8080_8080_8080_8080;
    let nulls = array.nulls().cloned();
    let has_nulls = array.null_count() > 0;
    let values: Vec<i32> = array
        .views()
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            if has_nulls && array.is_null(i) {
                return 0;
            }
            let len = v as u32 as usize;
            if len <= 12 {
                // Bytes 4..16 hold the inline string (zero-padded beyond `len`).
                let payload = v >> 32;
                if (payload & HIGH_BITS_128) == 0 {
                    len as i32
                } else {
                    let cont = ((payload & !(payload << 1)) & HIGH_BITS_128).count_ones() as usize;
                    (len - cont) as i32
                }
            } else {
                // SAFETY: `i < array.len()` and non-null.
                let s = unsafe { array.value_unchecked(i) };
                utf8_char_count(s.as_bytes())
            }
        })
        .collect();
    Arc::new(PrimitiveArray::<Int32Type>::new(values.into(), nulls))
}

fn spark_char_length(args: &[ArrayRef]) -> Result<ArrayRef> {
    match args[0].data_type() {
        DataType::Utf8 => generic_string_char_length::<i32>(args[0].as_string::<i32>(), &args[0]),
        DataType::LargeUtf8 => {
            generic_string_char_length::<i64>(args[0].as_string::<i64>(), &args[0])
        }
        DataType::Utf8View => Ok(string_view_char_length(args[0].as_string_view())),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
            into_int32(length(args[0].as_ref())?)
        }
        other => exec_err!("Unsupported data type {other:?} for function `length`"),
    }
}

/// The large variants measure into `Int64`; Spark returns `Int32` for every input type.
/// The conversion truncates rather than nullifying, so a value whose length overflows
/// `Int32` wraps, which is what Spark does.
fn into_int32(lengths: ArrayRef) -> Result<ArrayRef> {
    match lengths.data_type() {
        DataType::Int64 => {
            let lengths: PrimitiveArray<Int32Type> = lengths
                .as_primitive::<Int64Type>()
                .unary(|length| length as i32);
            Ok(Arc::new(lengths))
        }
        _ => Ok(lengths),
    }
}
