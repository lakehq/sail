// SPDX-License-Identifier: Apache-2.0

// HMAC known-answer and compatibility tests for Sail.
// Uses ordinary #[test] functions (not the test_function! macro, which is restricted
// to crate::scalar::string).

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, Result, ScalarValue};
use datafusion_expr::{ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};

use crate::scalar::misc::hmac::Hmac;

/// Known-answer HMAC values for key="key" and message="message".
const SHA224: &str = "A0B5EECAE3F74F0561A8DA6F389F78F1A3895C8C183C31C1756D7925";
const SHA256: &str = "6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A";
const SHA384: &str = "0FD3AE3237BE98C64A075B7394989FC6789F31788FADA42EADA85EE6698BDE2FEAE20B66271B67544B9062C773B2D86F";
const SHA512: &str = "E477384D7CA229DD1426E64B63EBF2D36EBD6D7E669A6735424E72EA6C01D3F8B56EB39C36D8232F5427999B8D1A3F9CD1128FC69F4D75B434216810FA367E98";
const SHA1: &str = "2088DF74D5F2146B48146CAF4965377E9D0BE3A4";
const MD5: &str = "4E4748E62B463521F6775FBF921234B5";

/// HMAC-SHA256 for key="key", message="other".
const SHA256_OTHER: &str = "A11107395894AFE963B4342C4E53551F93B6CA203C3DA12796E58643DDFD5B55";

fn decode_hex(value: &str) -> Vec<u8> {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| match std::str::from_utf8(pair.as_slice()) {
            Ok(s) => match u8::from_str_radix(s, 16) {
                Ok(b) => b,
                Err(_) => unreachable!("valid hex"),
            },
            Err(_) => unreachable!("hex is ASCII"),
        })
        .collect()
}

fn invoke(args: Vec<ColumnarValue>) -> Result<ColumnarValue> {
    let number_rows = args
        .iter()
        .find_map(|arg| match arg {
            ColumnarValue::Array(array) => Some(array.len()),
            ColumnarValue::Scalar(_) => None,
        })
        .unwrap_or(1);
    let hmac = Hmac::new();
    let return_field = hmac.return_field_from_args(ReturnFieldArgs {
        arg_fields: &[],
        scalar_arguments: &[],
    })?;
    hmac.invoke_with_args(ScalarFunctionArgs {
        args,
        arg_fields: vec![],
        number_rows,
        return_field,
        config_options: Arc::new(ConfigOptions::default()),
    })
}

fn invoke_scalar(
    key: ScalarValue,
    message: ScalarValue,
    algorithm: Option<&str>,
) -> Result<ColumnarValue> {
    let mut args = vec![ColumnarValue::Scalar(key), ColumnarValue::Scalar(message)];
    if let Some(algorithm) = algorithm {
        args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            algorithm.to_string(),
        ))));
    }
    invoke(args)
}

fn scalar_bytes(value: ColumnarValue) -> Option<Vec<u8>> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Binary(bytes)) => bytes,
        _ => unreachable!("expected a binary scalar result"),
    }
}

fn binary_array(value: ColumnarValue, number_rows: usize) -> Result<BinaryArray> {
    let array = value.to_array(number_rows)?;
    Ok(array
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| DataFusionError::Plan("expected binary array".to_string()))?
        .clone())
}

#[test]
fn hmac_two_args_default_sha256() -> Result<()> {
    let result = invoke_scalar(
        ScalarValue::Utf8(Some("key".to_string())),
        ScalarValue::Utf8(Some("message".to_string())),
        None,
    )?;
    assert!(matches!(result, ColumnarValue::Scalar(_)));
    assert_eq!(scalar_bytes(result), Some(decode_hex(SHA256)));
    Ok(())
}

#[test]
fn hmac_known_answers_for_all_algorithms() -> Result<()> {
    for (algorithm, expected) in [
        ("SHA-224", SHA224),
        ("SHA-256", SHA256),
        ("SHA-384", SHA384),
        ("SHA-512", SHA512),
        ("SHA-1", SHA1),
        ("MD5", MD5),
    ] {
        let result = invoke_scalar(
            ScalarValue::Utf8(Some("key".to_string())),
            ScalarValue::Utf8(Some("message".to_string())),
            Some(algorithm),
        )?;
        assert_eq!(
            scalar_bytes(result),
            Some(decode_hex(expected)),
            "unexpected HMAC for algorithm {algorithm}"
        );
    }
    Ok(())
}

#[test]
fn hmac_algorithm_names_are_case_insensitive_and_accept_aliases() -> Result<()> {
    for (algorithm, expected) in [
        ("sha224", SHA224),
        ("SHA224", SHA224),
        ("Sha-224", SHA224),
        ("sha256", SHA256),
        ("SHA256", SHA256),
        ("Sha-256", SHA256),
        ("sha384", SHA384),
        ("SHA384", SHA384),
        ("sha512", SHA512),
        ("SHA512", SHA512),
        ("sha1", SHA1),
        ("SHA1", SHA1),
        ("SHA-1", SHA1),
        ("md5", MD5),
        ("Md5", MD5),
    ] {
        let result = invoke_scalar(
            ScalarValue::Utf8(Some("key".to_string())),
            ScalarValue::Utf8(Some("message".to_string())),
            Some(algorithm),
        )?;
        assert_eq!(
            scalar_bytes(result),
            Some(decode_hex(expected)),
            "unexpected HMAC for algorithm alias {algorithm}"
        );
    }
    Ok(())
}

#[test]
fn hmac_accepts_binary_inputs() -> Result<()> {
    let result = invoke_scalar(
        ScalarValue::Binary(Some(b"key".to_vec())),
        ScalarValue::Binary(Some(b"message".to_vec())),
        None,
    )?;
    assert_eq!(scalar_bytes(result), Some(decode_hex(SHA256)));
    Ok(())
}

#[test]
fn hmac_null_key() -> Result<()> {
    let result = invoke_scalar(
        ScalarValue::Null,
        ScalarValue::Utf8(Some("message".to_string())),
        Some("SHA-256"),
    )?;
    assert!(
        matches!(result, ColumnarValue::Scalar(s) if s.is_null()),
        "NULL key should produce NULL result"
    );
    Ok(())
}

#[test]
fn hmac_null_message() -> Result<()> {
    let result = invoke_scalar(
        ScalarValue::Utf8(Some("key".to_string())),
        ScalarValue::Null,
        Some("SHA-256"),
    )?;
    assert!(
        matches!(result, ColumnarValue::Scalar(s) if s.is_null()),
        "NULL message should produce NULL result"
    );
    Ok(())
}

#[test]
fn hmac_null_algorithm() -> Result<()> {
    let result = invoke(vec![
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("key".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("message".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Null),
    ])?;
    assert!(
        matches!(result, ColumnarValue::Scalar(s) if s.is_null()),
        "NULL algorithm should produce NULL result"
    );
    Ok(())
}

#[test]
fn hmac_null_propagates_before_algorithm_validation() -> Result<()> {
    let result = invoke_scalar(
        ScalarValue::Null,
        ScalarValue::Utf8(Some("message".to_string())),
        Some("UNSUPPORTED"),
    )?;
    assert!(
        matches!(result, ColumnarValue::Scalar(s) if s.is_null()),
        "NULL key + unsupported algorithm should produce NULL result, not error"
    );
    Ok(())
}

#[test]
fn hmac_empty_key_error() {
    match invoke_scalar(
        ScalarValue::Utf8(Some(String::new())),
        ScalarValue::Utf8(Some("message".to_string())),
        Some("SHA-256"),
    ) {
        Err(err) => {
            assert!(
                err.to_string().contains("empty key"),
                "expected an error about the empty key, got: {err}"
            );
        }
        Ok(_) => unreachable!("expected an error for empty key"),
    }

    match invoke_scalar(
        ScalarValue::Utf8(Some(String::new())),
        ScalarValue::Utf8(Some("message".to_string())),
        None,
    ) {
        Err(err) => {
            assert!(
                err.to_string().contains("empty key"),
                "expected an error about the empty key, got: {err}"
            );
        }
        Ok(_) => unreachable!("expected an error for empty key"),
    }
}

#[test]
fn hmac_unsupported_algorithm_error() {
    match invoke_scalar(
        ScalarValue::Utf8(Some("key".to_string())),
        ScalarValue::Utf8(Some("message".to_string())),
        Some("UNSUPPORTED"),
    ) {
        Err(err) => {
            assert!(
                err.to_string().contains("UNSUPPORTED"),
                "expected an error containing the unsupported algorithm name, got: {err}"
            );
        }
        Ok(_) => unreachable!("expected an error for unsupported algorithm"),
    }
}

#[test]
fn hmac_array_execution_with_nulls() -> Result<()> {
    let keys: ArrayRef = Arc::new(StringArray::from(vec![Some("key"), Some("key"), None]));
    let messages: ArrayRef = Arc::new(StringArray::from(vec![
        Some("message"),
        Some("message"),
        Some("message"),
    ]));
    let result = invoke(vec![
        ColumnarValue::Array(keys),
        ColumnarValue::Array(messages),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("SHA-256".to_string()))),
    ])?;
    assert!(matches!(result, ColumnarValue::Array(_)));
    let result = binary_array(result, 3)?;
    assert_eq!(result.len(), 3);
    assert_eq!(result.value(0).to_vec(), decode_hex(SHA256));
    assert_eq!(result.value(1).to_vec(), decode_hex(SHA256));
    assert!(result.is_null(2));
    Ok(())
}

#[test]
fn hmac_broadcasts_scalars_for_array_execution() -> Result<()> {
    let messages: ArrayRef = Arc::new(StringArray::from(vec!["message", "other"]));
    let result = invoke(vec![
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("key".to_string()))),
        ColumnarValue::Array(messages),
    ])?;
    let result = binary_array(result, 2)?;
    assert_eq!(result.value(0).to_vec(), decode_hex(SHA256));
    assert_eq!(result.value(1).to_vec(), decode_hex(SHA256_OTHER));
    Ok(())
}

#[test]
fn hmac_accepts_string_view_arrays() -> Result<()> {
    let keys: ArrayRef = Arc::new(StringViewArray::from_iter_values(vec!["key"]));
    let messages: ArrayRef = Arc::new(StringViewArray::from_iter_values(vec!["message"]));
    let algorithms: ArrayRef = Arc::new(StringViewArray::from_iter_values(vec!["SHA-256"]));
    let result = invoke(vec![
        ColumnarValue::Array(keys),
        ColumnarValue::Array(messages),
        ColumnarValue::Array(algorithms),
    ])?;
    let result = binary_array(result, 1)?;
    assert_eq!(result.value(0).to_vec(), decode_hex(SHA256));
    Ok(())
}

#[test]
fn hmac_accepts_binary_view_arrays() -> Result<()> {
    let keys: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(vec![&b"key"[..]]));
    let messages: ArrayRef = Arc::new(BinaryViewArray::from_iter_values(vec![&b"message"[..]]));
    let result = invoke(vec![
        ColumnarValue::Array(keys),
        ColumnarValue::Array(messages),
    ])?;
    let result = binary_array(result, 1)?;
    assert_eq!(result.value(0).to_vec(), decode_hex(SHA256));
    Ok(())
}

#[test]
fn hmac_accepts_large_string_and_binary_arrays() -> Result<()> {
    let keys: ArrayRef = Arc::new(LargeStringArray::from_iter_values(vec!["key"]));
    let messages: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(vec![&b"message"[..]]));
    let result = invoke(vec![
        ColumnarValue::Array(keys),
        ColumnarValue::Array(messages),
    ])?;
    let result = binary_array(result, 1)?;
    assert_eq!(result.value(0).to_vec(), decode_hex(SHA256));
    Ok(())
}

#[test]
fn hmac_return_field_is_nullable_binary() -> Result<()> {
    let field = Hmac::new().return_field_from_args(ReturnFieldArgs {
        arg_fields: &[],
        scalar_arguments: &[],
    })?;
    assert_eq!(field.data_type(), &DataType::Binary);
    assert!(field.is_nullable());
    Ok(())
}

#[test]
fn hmac_accepts_binary_algorithm() -> Result<()> {
    // The algorithm is supplied as a Binary scalar holding the bytes "SHA-256".
    // It must produce the same digest as the 2-argument default form.
    let result = invoke(vec![
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("key".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("message".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Binary(Some(b"SHA-256".to_vec()))),
    ])?;
    assert!(matches!(result, ColumnarValue::Scalar(_)));
    assert_eq!(scalar_bytes(result), Some(decode_hex(SHA256)));
    Ok(())
}

#[test]
fn hmac_null_non_string_algorithm_returns_null() -> Result<()> {
    // A NULL non-string algorithm (Int32) must produce a NULL result, not an error.
    let result = invoke(vec![
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("key".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("message".to_string()))),
        ColumnarValue::Scalar(ScalarValue::Int32(None)),
    ])?;
    assert!(
        matches!(result, ColumnarValue::Scalar(s) if s.is_null()),
        "NULL non-string algorithm should produce NULL result, not an error"
    );
    Ok(())
}
