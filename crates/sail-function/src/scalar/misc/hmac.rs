// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, LargeBinaryArray, LargeStringArray, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::{
    as_binary_array, as_binary_view_array, as_large_binary_array, as_large_string_array,
    as_null_array, as_string_array, as_string_view_array,
};
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use hmac::{KeyInit, Mac};
use md5::Md5;
use sha1::Sha1;
use sha2::{Sha224, Sha256, Sha384, Sha512};

/// `hmac(key, message[, algorithm])`, which returns the keyed-hash message
/// authentication code as raw binary, matching Spark's Hmac expression.
///
/// Supports 2 or 3 arguments; the default algorithm is SHA-256.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Hmac {
    signature: Signature,
}

impl Default for Hmac {
    fn default() -> Self {
        Self::new()
    }
}

impl Hmac {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Hmac {
    fn name(&self) -> &str {
        "hmac"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { mut args, .. } = args;

        // Validate argument count: must be 2 or 3.
        if args.len() < 2 || args.len() > 3 {
            return Err(DataFusionError::Plan(format!(
                "hmac: expected 2 or 3 arguments, got {}",
                args.len()
            )));
        }

        // Pad missing algorithm argument with the default "SHA-256".
        if args.len() == 2 {
            args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                "SHA-256".to_string(),
            ))));
        }

        // Spark implicitly casts the algorithm argument to a string.
        args[2] = args[2].cast_to(&DataType::Utf8, None)?;

        // If all arguments are scalar, the result is a scalar.
        let is_scalar = args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));

        // Convert the arguments into arrays of equal length.
        // Scalar arguments are broadcast to the length of the array arguments.
        let arrays = ColumnarValue::values_to_arrays(&args)?;

        // Compute the HMAC for each row.
        let result = compute_hmac(&arrays)?;

        if is_scalar {
            // All inputs were scalar: return a scalar result.
            let scalar = ScalarValue::try_from_array(&result, 0)?;
            Ok(ColumnarValue::Scalar(scalar))
        } else {
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

/// Normalizes an algorithm name to its canonical form.
///
/// Accepts case-insensitive names and unhyphenated Spark aliases:
/// `sha256`, `SHA-256`, `SHA256` -> `Some("SHA-256")`
/// `sha1`, `SHA-1`, `SHA1` -> `Some("SHA-1")`
/// `md5`, `MD5` -> `Some("MD5")`
/// `sha384`, `SHA384` -> `Some("SHA-384")`
/// `sha512`, `SHA512` -> `Some("SHA-512")`
/// `sha224`, `SHA224` -> `Some("SHA-224")`
/// Returns `None` for unsupported names.
fn normalize_algorithm_name(algorithm: &str) -> Option<&'static str> {
    // Spark uppercases the name and accepts both hyphenated and unhyphenated forms.
    // It does not trim surrounding whitespace, so neither do we.
    let s = algorithm.to_uppercase();
    match s.as_str() {
        "SHA-224" | "SHA224" => Some("SHA-224"),
        "SHA-256" | "SHA256" => Some("SHA-256"),
        "SHA-384" | "SHA384" => Some("SHA-384"),
        "SHA-512" | "SHA512" => Some("SHA-512"),
        "SHA-1" | "SHA1" => Some("SHA-1"),
        "MD5" => Some("MD5"),
        _ => None,
    }
}

/// Computes the HMAC for every row, returning the raw MAC bytes as a `BinaryArray`.
///
/// Rows with a NULL key, message, or algorithm produce NULL. A non-NULL empty key
/// or an unsupported algorithm name is an error.
fn compute_hmac(arrays: &[ArrayRef]) -> Result<ArrayRef> {
    // arrays[0] = key, arrays[1] = message, arrays[2] = algorithm.
    let key_values = binary_row_values(&arrays[0])?;
    let message_values = binary_row_values(&arrays[1])?;
    let algorithm_values = algorithm_row_values(&arrays[2])?;

    let mut result_values: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_values.len());

    for i in 0..key_values.len() {
        // 1. Check for NULLs first: if any input is NULL, result is NULL.
        if key_values[i].is_none() || message_values[i].is_none() || algorithm_values[i].is_none() {
            result_values.push(None);
            continue;
        }

        // 2. Normalize the algorithm name (case-insensitive, accept aliases).
        let raw_algorithm = match algorithm_values[i].as_deref() {
            Some(s) => s,
            None => unreachable!("algorithm value must be non-None at this point"),
        };
        let algorithm = match normalize_algorithm_name(raw_algorithm) {
            Some(canonical) => canonical,
            None => {
                return Err(DataFusionError::Plan(format!(
                    "hmac: unsupported algorithm '{raw_algorithm}'. Supported: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5"
                )));
            }
        };

        // 3. The canonical algorithm is guaranteed supported by normalize_algorithm_name.

        // 4. Reject empty non-NULL keys.
        let key = match key_values[i].as_deref() {
            Some(s) => s,
            None => unreachable!("key value must be non-None at this point"),
        };
        if key.is_empty() {
            return Err(DataFusionError::Plan("hmac: empty key".to_string()));
        }

        // 5. Compute HMAC for valid (non-NULL) inputs.
        let message = match message_values[i].as_deref() {
            Some(s) => s,
            None => unreachable!("message value must be non-None at this point"),
        };
        let result_bytes = hmac_compute(key, message, algorithm)?;
        result_values.push(Some(result_bytes));
    }

    // Build a BinaryArray from the result values.
    let mut builder = BinaryBuilder::new();
    for value in result_values {
        match value {
            Some(bytes) => builder.append_value(bytes),
            None => builder.append_null(),
        }
    }
    let output = builder.finish();
    Ok(Arc::new(output))
}

/// Extracts the key/message bytes for each row.
///
/// The array may hold strings (converted to their UTF-8 bytes), binaries,
/// large binaries, or nulls. Any other value type is an error.
fn binary_row_values(arr: &ArrayRef) -> Result<Vec<Option<Vec<u8>>>> {
    if let Ok(a) = as_string_array(arr) {
        return Ok(string_array_to_binary_values(a));
    }
    if let Ok(a) = as_string_view_array(arr) {
        return Ok(string_view_array_to_binary_values(a));
    }
    if let Ok(a) = as_binary_array(arr) {
        return Ok(binary_array_to_binary_values(a));
    }
    if let Ok(a) = as_large_string_array(arr) {
        return Ok(large_string_array_to_binary_values(a));
    }
    if let Ok(a) = as_large_binary_array(arr) {
        return Ok(large_binary_array_to_binary_values(a));
    }
    if let Ok(a) = as_binary_view_array(arr) {
        return Ok(binary_view_array_to_binary_values(a));
    }
    // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
    if as_null_array(arr).is_ok() {
        let values: Vec<Option<Vec<u8>>> = (0..arr.len()).map(|_| None).collect();
        return Ok(values);
    }
    Err(DataFusionError::Plan(
        "hmac: key and message must be string or binary values".to_string(),
    ))
}

/// Converts the values of a `StringArray` into per-row binary values.
fn string_array_to_binary_values(a: &StringArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).as_bytes().to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `BinaryArray` into per-row binary values.
fn binary_array_to_binary_values(a: &BinaryArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `LargeStringArray` into per-row binary values.
fn large_string_array_to_binary_values(a: &LargeStringArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).as_bytes().to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `LargeBinaryArray` into per-row binary values.
fn large_binary_array_to_binary_values(a: &LargeBinaryArray) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `BinaryViewArray` into per-row binary values.
fn binary_view_array_to_binary_values(
    a: &datafusion::arrow::array::BinaryViewArray,
) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_vec())
            }
        })
        .collect()
}

/// Converts the values of a `StringViewArray` into per-row binary values.
fn string_view_array_to_binary_values(
    a: &datafusion::arrow::array::StringViewArray,
) -> Vec<Option<Vec<u8>>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).as_bytes().to_vec())
            }
        })
        .collect()
}

/// Extracts the algorithm name for each row.
///
/// The array may hold strings or nulls. Any other value type is an error.
fn algorithm_row_values(arr: &ArrayRef) -> Result<Vec<Option<String>>> {
    if let Ok(a) = as_string_array(arr) {
        return Ok(string_array_to_algorithm_names(a));
    }
    if let Ok(a) = as_string_view_array(arr) {
        return Ok(string_view_array_to_algorithm_names(a));
    }
    if let Ok(a) = as_large_string_array(arr) {
        return Ok(large_string_array_to_algorithm_names(a));
    }
    // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
    if as_null_array(arr).is_ok() {
        let values: Vec<Option<String>> = (0..arr.len()).map(|_| None).collect();
        return Ok(values);
    }
    Err(DataFusionError::Plan(
        "hmac: algorithm must be a string".to_string(),
    ))
}

/// Converts the values of a `StringArray` into per-row algorithm names.
fn string_array_to_algorithm_names(a: &StringArray) -> Vec<Option<String>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_string())
            }
        })
        .collect()
}

/// Converts the values of a `LargeStringArray` into per-row algorithm names.
fn large_string_array_to_algorithm_names(a: &LargeStringArray) -> Vec<Option<String>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_string())
            }
        })
        .collect()
}

/// Converts the values of a `StringViewArray` into per-row algorithm names.
fn string_view_array_to_algorithm_names(
    a: &datafusion::arrow::array::StringViewArray,
) -> Vec<Option<String>> {
    (0..a.len())
        .map(|i| {
            if a.is_null(i) {
                None
            } else {
                Some(a.value(i).to_string())
            }
        })
        .collect()
}

/// Private helper that computes HMAC-SHA*x given key bytes and message bytes.
///
/// Used by the scalar and array per-row paths in `invoke_with_args`.
/// Supports all 6 supported algorithms: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5.
/// Does NOT truncate SHA-256 to get SHA-224; uses the actual SHA-224 digest.
fn hmac_compute(key_bytes: &[u8], msg_bytes: &[u8], algorithm: &str) -> Result<Vec<u8>> {
    let result_bytes = match algorithm {
        "SHA-224" => {
            let mut mac = hmac::Hmac::<Sha224>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-256" => {
            let mut mac = hmac::Hmac::<Sha256>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-384" => {
            let mut mac = hmac::Hmac::<Sha384>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-512" => {
            let mut mac = hmac::Hmac::<Sha512>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "SHA-1" => {
            let mut mac = hmac::Hmac::<Sha1>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        "MD5" => {
            let mut mac = hmac::Hmac::<Md5>::new_from_slice(key_bytes)
                .map_err(|e| DataFusionError::Internal(e.to_string()))?;
            mac.update(msg_bytes);
            let ct = mac.finalize();
            let result = ct.into_bytes();
            result.as_slice().to_vec()
        }
        _ => {
            return Err(DataFusionError::Plan(format!(
                "hmac: unsupported algorithm '{algorithm}'"
            )));
        }
    };
    Ok(result_bytes)
}
