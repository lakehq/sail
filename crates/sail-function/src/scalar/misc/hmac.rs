// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryBuilder, BinaryViewArray, LargeBinaryArray,
    LargeStringArray, StringArray, StringViewArray,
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
    let keys = BytesColumn::try_new(&arrays[0])?;
    let messages = BytesColumn::try_new(&arrays[1])?;
    let algorithms = StrColumn::try_new(&arrays[2])?;

    let mut builder = BinaryBuilder::with_capacity(keys.len(), keys.len() * 32);
    for i in 0..keys.len() {
        // 1. A NULL key, message or algorithm yields a NULL result. This is
        // checked before the algorithm is validated.
        let (Some(key), Some(message), Some(raw_algorithm)) =
            (keys.value(i), messages.value(i), algorithms.value(i))
        else {
            builder.append_null();
            continue;
        };

        // 2. Normalize the algorithm name (case-insensitive, accept aliases).
        let algorithm = match normalize_algorithm_name(raw_algorithm) {
            Some(canonical) => canonical,
            None => {
                return Err(DataFusionError::Plan(format!(
                    "hmac: unsupported algorithm '{raw_algorithm}'. Supported: SHA-224, SHA-256, SHA-384, SHA-512, SHA-1, MD5"
                )));
            }
        };

        // 3. Reject empty non-NULL keys.
        if key.is_empty() {
            return Err(DataFusionError::Plan("hmac: empty key".to_string()));
        }

        // 4. Compute HMAC for valid (non-NULL) inputs.
        builder.append_value(hmac_compute(key, message, algorithm)?);
    }

    Ok(Arc::new(builder.finish()))
}

/// Borrowed per-row view over a string or binary column.
///
/// The variants hold references into the Arrow arrays, so reading a value
/// never copies the underlying bytes.
enum BytesColumn<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
    Null(usize),
}

impl<'a> BytesColumn<'a> {
    /// The array may hold strings, binaries, large strings/binaries, or nulls.
    /// Any other value type is an error.
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        // Keep the dispatch order of the previous `binary_row_values` helper.
        if let Ok(a) = as_string_array(arr) {
            return Ok(Self::Utf8(a));
        }
        if let Ok(a) = as_string_view_array(arr) {
            return Ok(Self::Utf8View(a));
        }
        if let Ok(a) = as_binary_array(arr) {
            return Ok(Self::Binary(a));
        }
        if let Ok(a) = as_large_string_array(arr) {
            return Ok(Self::LargeUtf8(a));
        }
        if let Ok(a) = as_large_binary_array(arr) {
            return Ok(Self::LargeBinary(a));
        }
        if let Ok(a) = as_binary_view_array(arr) {
            return Ok(Self::BinaryView(a));
        }
        // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
        if as_null_array(arr).is_ok() {
            return Ok(Self::Null(arr.len()));
        }
        Err(DataFusionError::Plan(
            "hmac: key and message must be string or binary values".to_string(),
        ))
    }

    fn len(&self) -> usize {
        match self {
            Self::Utf8(a) => a.len(),
            Self::LargeUtf8(a) => a.len(),
            Self::Utf8View(a) => a.len(),
            Self::Binary(a) => a.len(),
            Self::LargeBinary(a) => a.len(),
            Self::BinaryView(a) => a.len(),
            Self::Null(len) => *len,
        }
    }

    fn value(&self, i: usize) -> Option<&[u8]> {
        match self {
            Self::Utf8(a) => (!a.is_null(i)).then(|| a.value(i).as_bytes()),
            Self::LargeUtf8(a) => (!a.is_null(i)).then(|| a.value(i).as_bytes()),
            Self::Utf8View(a) => (!a.is_null(i)).then(|| a.value(i).as_bytes()),
            Self::Binary(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::LargeBinary(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::BinaryView(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::Null(_) => None,
        }
    }
}

/// Borrowed per-row view over a string column holding algorithm names.
enum StrColumn<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Null,
}

impl<'a> StrColumn<'a> {
    /// The array may hold strings or nulls. Any other value type is an error.
    fn try_new(arr: &'a ArrayRef) -> Result<Self> {
        if let Ok(a) = as_string_array(arr) {
            return Ok(Self::Utf8(a));
        }
        if let Ok(a) = as_string_view_array(arr) {
            return Ok(Self::Utf8View(a));
        }
        if let Ok(a) = as_large_string_array(arr) {
            return Ok(Self::LargeUtf8(a));
        }
        // Null arrays (e.g., produced by broadcasting a NULL scalar) are all null.
        if as_null_array(arr).is_ok() {
            return Ok(Self::Null);
        }
        Err(DataFusionError::Plan(
            "hmac: algorithm must be a string".to_string(),
        ))
    }

    fn value(&self, i: usize) -> Option<&str> {
        match self {
            Self::Utf8(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::LargeUtf8(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::Utf8View(a) => (!a.is_null(i)).then(|| a.value(i)),
            Self::Null => None,
        }
    }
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
