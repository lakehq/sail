// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::iter::Peekable;
use std::str::Chars;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, MapArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{
    DataFusionError, Result, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::function::Hint;
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use datafusion_functions::downcast_arg;
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::SparkTimeZone;

use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::exec::StringColumnAccessor;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{
    extract_map_row0_entries, parse_structured_timestamp,
};
use crate::utils::schema_inference::{
    InferredType, TypeMerger, merge_decimals, type_coercion, validation,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfJson {
    signature: Signature,
    session_timezone: Arc<str>,
    timestamp_ntz: bool,
}

impl Default for SchemaOfJson {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaOfJson {
    pub const SCHEMA_OF_JSON_NAME: &'static str = "schema_of_json";

    pub fn new() -> Self {
        SchemaOfJson {
            signature: Signature::user_defined(Volatility::Immutable),
            session_timezone: Arc::from("UTC"),
            timestamp_ntz: false,
        }
    }

    pub fn with_session_timezone(mut self, session_timezone: Arc<str>) -> Self {
        self.session_timezone = session_timezone;
        self
    }

    pub fn session_timezone(&self) -> &Arc<str> {
        &self.session_timezone
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn timestamp_ntz(&self) -> bool {
        self.timestamp_ntz
    }
}

impl ScalarUDFImpl for SchemaOfJson {
    fn name(&self) -> &str {
        Self::SCHEMA_OF_JSON_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        // `schema_of_json` only accepts a foldable, non-null input and always
        // produces a DDL string, so the result is never null. Spark marks the
        // output of a successful foldable call as non-nullable.
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        validation::validate_literal_args(self.name(), &args.args)?;
        let session_timezone = Arc::clone(&self.session_timezone);
        let timestamp_ntz = self.timestamp_ntz;
        let hints = vec![Hint::AcceptsSingular, Hint::AcceptsSingular];
        make_scalar_function(
            move |inner_args| {
                schema_of_json_inner(inner_args, session_timezone.as_ref(), timestamp_ntz)
            },
            hints,
        )(&args.args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        type_coercion::coerce_types(self.name(), arg_types, false)
    }
}

fn schema_of_json_inner(
    args: &[ArrayRef],
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<ArrayRef> {
    validation::validate_args_len(SchemaOfJson::SCHEMA_OF_JSON_NAME, args)?;
    let Some(first_arg) = args.first() else {
        return Err(DataFusionError::Execution(
            "No value passed into input".to_string(),
        ));
    };
    let rows = StringColumnAccessor::try_from_array(first_arg.as_ref())?;
    let options = if let Some(arg) = args.get(1) {
        let unpacked = unpack_if_encoded(arg)?;
        let map_array = downcast_arg!(&unpacked, MapArray);
        SchemaOfJsonOptions::from_map(map_array, session_timezone, timestamp_ntz)?
    } else {
        SchemaOfJsonOptions::try_default(session_timezone, timestamp_ntz)?
    };
    let type_ddl = if rows.len() == 0 {
        return Err(DataFusionError::Execution(
            "No value passed into input".to_string(),
        ));
    } else {
        let Some(json_str) = rows.value_at(0) else {
            // Spark rejects a null `json` argument with a DATATYPE_MISMATCH at
            // analysis time, since the input must be a foldable, non-null value.
            return plan_err!(
                "For function `{}`, the json must not be null",
                SchemaOfJson::SCHEMA_OF_JSON_NAME
            );
        };
        if json_str.is_empty() {
            "STRING".to_string()
        } else {
            infer_json_schema_type(json_str, &options)?
        }
    };
    Ok(Arc::new(StringArray::from(vec![type_ddl])))
}

fn infer_json_schema_type(json_string: &str, options: &SchemaOfJsonOptions) -> Result<String> {
    if json_string.trim().is_empty() {
        return Ok("STRING".to_string());
    }
    let mut parser = JsonSchemaParser::new(json_string, options);
    // Content after the first JSON value is ignored, matching Spark.
    let inferred = parser.parse_value()?;
    Ok(inferred.canonicalized_ddl())
}

/// The maximum precision of Spark's `DecimalType`.
const MAX_DECIMAL_PRECISION: usize = 38;

/// A parser that infers the Spark type of a literal JSON string, mirroring
/// the Jackson lexing behavior that Spark relies on for `schema_of_json`,
/// including features that strict JSON parsers reject: single-quoted strings,
/// unquoted field names, and non-numeric numbers (`NaN` and `Infinity`).
struct JsonSchemaParser<'a> {
    chars: Peekable<Chars<'a>>,
    options: &'a SchemaOfJsonOptions,
}

impl<'a> JsonSchemaParser<'a> {
    fn new(json: &'a str, options: &'a SchemaOfJsonOptions) -> Self {
        JsonSchemaParser {
            chars: json.chars().peekable(),
            options,
        }
    }

    fn skip_whitespace(&mut self) {
        while matches!(self.chars.peek(), Some(' ' | '\t' | '\n' | '\r')) {
            self.chars.next();
        }
    }

    fn expect_char(&mut self, expected: char) -> Result<()> {
        match self.chars.next() {
            Some(c) if c == expected => Ok(()),
            Some(c) => exec_err!("expected `{expected}` but found `{c}`"),
            None => exec_err!("expected `{expected}` but found end of input"),
        }
    }

    fn expect_literal(&mut self, literal: &str) -> Result<()> {
        for expected in literal.chars() {
            match self.chars.next() {
                Some(c) if c == expected => {}
                Some(c) => return exec_err!("invalid character `{c}` in literal `{literal}`"),
                None => return exec_err!("unexpected end of input in literal `{literal}`"),
            }
        }
        Ok(())
    }

    fn parse_value(&mut self) -> Result<InferredType> {
        self.skip_whitespace();
        match self.chars.peek().copied() {
            None => exec_err!("unexpected end of input when parsing a JSON value"),
            Some('{') => self.parse_object(),
            Some('[') => self.parse_array(),
            Some('"') => {
                let value = self.parse_string('"')?;
                Ok(self.infer_string_type(&value))
            }
            Some('\'') if self.options.allow_single_quotes => {
                let value = self.parse_string('\'')?;
                Ok(self.infer_string_type(&value))
            }
            Some('t') => {
                self.expect_literal("true")?;
                Ok(self.as_primitive(InferredType::Boolean))
            }
            Some('f') => {
                self.expect_literal("false")?;
                Ok(self.as_primitive(InferredType::Boolean))
            }
            Some('n') => {
                self.expect_literal("null")?;
                Ok(InferredType::Null)
            }
            Some('N') if self.options.allow_non_numeric_numbers => {
                self.expect_literal("NaN")?;
                Ok(self.as_primitive(InferredType::Double))
            }
            Some('I') if self.options.allow_non_numeric_numbers => {
                self.expect_literal("Infinity")?;
                Ok(self.as_primitive(InferredType::Double))
            }
            Some(sign @ ('-' | '+')) => {
                self.chars.next();
                if self.chars.peek() == Some(&'I') && self.options.allow_non_numeric_numbers {
                    self.expect_literal("Infinity")?;
                    Ok(self.as_primitive(InferredType::Double))
                } else if sign == '-' {
                    let number = self.parse_number(true)?;
                    Ok(self.as_primitive(number))
                } else {
                    // A `+` sign is only valid before `Infinity`.
                    exec_err!("unexpected character `+` when parsing a JSON value")
                }
            }
            Some(c) if c.is_ascii_digit() => {
                let number = self.parse_number(false)?;
                Ok(self.as_primitive(number))
            }
            Some(c) => exec_err!("unexpected character `{c}` when parsing a JSON value"),
        }
    }

    /// Coerces a scalar primitive to `STRING` when the `primitivesAsString`
    /// option is enabled, matching Spark's `JsonInferSchema`. Strings, structs,
    /// and arrays are unaffected.
    fn as_primitive(&self, inferred: InferredType) -> InferredType {
        if self.options.primitives_as_string {
            InferredType::String
        } else {
            inferred
        }
    }

    /// Infers the type of a parsed JSON string: `TIMESTAMP` when the
    /// `inferTimestamp` option is enabled and the value matches a recognized
    /// timestamp/date pattern, otherwise `STRING`. Spark infers timestamps from
    /// strings independently of `primitivesAsString`.
    fn infer_string_type(&self, value: &str) -> InferredType {
        if !self.options.infer_timestamp {
            return InferredType::String;
        }
        if self.options.timestamp_ntz
            && parse_structured_timestamp(
                value,
                TimeUnit::Microsecond,
                false,
                self.options.timestamp_ntz_format.as_ref(),
                &self.options.timezone,
            )
            .is_ok()
        {
            return InferredType::TimestampNtz;
        }
        if parse_structured_timestamp(
            value,
            TimeUnit::Microsecond,
            true,
            self.options.timestamp_format.as_ref(),
            &self.options.timezone,
        )
        .is_ok()
        {
            return InferredType::Timestamp;
        }
        InferredType::String
    }

    fn parse_object(&mut self) -> Result<InferredType> {
        self.expect_char('{')?;
        let mut fields: Vec<(String, InferredType)> = Vec::new();
        self.skip_whitespace();
        if self.chars.peek() == Some(&'}') {
            self.chars.next();
            return Ok(InferredType::Struct(fields));
        }
        loop {
            self.skip_whitespace();
            let name = match self.chars.peek().copied() {
                Some('"') => self.parse_string('"')?,
                Some('\'') if self.options.allow_single_quotes => self.parse_string('\'')?,
                Some(c) if self.options.allow_unquoted_field_names && is_unquoted_name_char(c) => {
                    self.parse_unquoted_name()
                }
                Some(c) => {
                    return exec_err!("unexpected character `{c}` when parsing a field name");
                }
                None => return exec_err!("unexpected end of input when parsing a field name"),
            };
            self.skip_whitespace();
            self.expect_char(':')?;
            let value = self.parse_value()?;
            fields.push((name, value));
            self.skip_whitespace();
            match self.chars.next() {
                Some(',') => {}
                Some('}') => break,
                Some(c) => return exec_err!("expected `,` or `}}` but found `{c}`"),
                None => return exec_err!("unexpected end of input when parsing an object"),
            }
        }
        // Spark sorts struct fields by name during inference and keeps
        // duplicate names.
        fields.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(InferredType::Struct(fields))
    }

    fn parse_array(&mut self) -> Result<InferredType> {
        self.expect_char('[')?;
        let mut element = InferredType::Null;
        self.skip_whitespace();
        if self.chars.peek() == Some(&']') {
            self.chars.next();
            return Ok(InferredType::Array(Box::new(element)));
        }
        loop {
            let value = self.parse_value()?;
            element = merge_types(element, value);
            self.skip_whitespace();
            match self.chars.next() {
                Some(',') => {}
                Some(']') => break,
                Some(c) => return exec_err!("expected `,` or `]` but found `{c}`"),
                None => return exec_err!("unexpected end of input when parsing an array"),
            }
        }
        Ok(InferredType::Array(Box::new(element)))
    }

    /// Parses a string enclosed in the given quote character and returns its
    /// decoded value. Single-quoted strings additionally allow the `\'`
    /// escape, matching Jackson.
    fn parse_string(&mut self, quote: char) -> Result<String> {
        self.expect_char(quote)?;
        let mut value = String::new();
        loop {
            match self.chars.next() {
                None => return exec_err!("unexpected end of input when parsing a string"),
                Some(c) if c == quote => return Ok(value),
                Some('\\') => value.push(self.parse_escape(quote)?),
                Some(c) if (c as u32) < 0x20 => {
                    return exec_err!("unescaped control character in a string");
                }
                Some(c) => value.push(c),
            }
        }
    }

    fn parse_escape(&mut self, quote: char) -> Result<char> {
        match self.chars.next() {
            Some('"') => Ok('"'),
            Some('\\') => Ok('\\'),
            Some('/') => Ok('/'),
            Some('b') => Ok('\u{0008}'),
            Some('f') => Ok('\u{000C}'),
            Some('n') => Ok('\n'),
            Some('r') => Ok('\r'),
            Some('t') => Ok('\t'),
            Some('\'') if quote == '\'' => Ok('\''),
            Some('u') => {
                let code = self.parse_unicode_escape()?;
                match code {
                    0xD800..=0xDBFF => {
                        // A high surrogate must be followed by a low surrogate.
                        if self.chars.next() != Some('\\') || self.chars.next() != Some('u') {
                            return exec_err!("unpaired surrogate in a unicode escape");
                        }
                        let low = self.parse_unicode_escape()?;
                        if !(0xDC00..=0xDFFF).contains(&low) {
                            return exec_err!("unpaired surrogate in a unicode escape");
                        }
                        let c = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                        char::from_u32(c).ok_or_else(|| {
                            DataFusionError::Execution("invalid unicode escape".to_string())
                        })
                    }
                    0xDC00..=0xDFFF => exec_err!("unpaired surrogate in a unicode escape"),
                    _ => char::from_u32(code).ok_or_else(|| {
                        DataFusionError::Execution("invalid unicode escape".to_string())
                    }),
                }
            }
            Some(c) => exec_err!("invalid escape character `{c}` in a string"),
            None => exec_err!("unexpected end of input in a string escape"),
        }
    }

    fn parse_unicode_escape(&mut self) -> Result<u32> {
        let mut code = 0;
        for _ in 0..4 {
            let digit = self
                .chars
                .next()
                .and_then(|c| c.to_digit(16))
                .ok_or_else(|| {
                    DataFusionError::Execution("invalid unicode escape in a string".to_string())
                })?;
            code = code * 16 + digit;
        }
        Ok(code)
    }

    fn parse_unquoted_name(&mut self) -> String {
        let mut name = String::new();
        while let Some(c) = self.chars.peek().copied() {
            if is_unquoted_name_char(c) {
                name.push(c);
                self.chars.next();
            } else {
                break;
            }
        }
        name
    }

    /// Parses a number; the leading `-` sign must already be consumed.
    /// Mirrors Spark's number type inference: integral values that fit in a
    /// long are `BIGINT`, wider integral values are `DECIMAL(p, 0)` up to the
    /// maximum precision, and everything else is `DOUBLE`.
    fn parse_number(&mut self, negative: bool) -> Result<InferredType> {
        let mut digits = String::new();
        while let Some(c) = self.chars.peek().copied() {
            if c.is_ascii_digit() {
                digits.push(c);
                self.chars.next();
            } else {
                break;
            }
        }
        if digits.is_empty() {
            return exec_err!("a number must contain at least one digit");
        }
        if digits.len() > 1 && digits.starts_with('0') && !self.options.allow_numeric_leading_zeros
        {
            return exec_err!("leading zeros are not allowed in numbers");
        }
        let mut fraction = String::new();
        let mut exponent: Option<i64> = None;
        if self.chars.peek() == Some(&'.') {
            self.chars.next();
            while matches!(self.chars.peek(), Some(c) if c.is_ascii_digit()) {
                fraction.push(self.chars.next().unwrap_or_default());
            }
            if fraction.is_empty() {
                return exec_err!("a number cannot end with a decimal point");
            }
        }
        if matches!(self.chars.peek(), Some('e' | 'E')) {
            self.chars.next();
            let mut text = String::new();
            if matches!(self.chars.peek(), Some('-' | '+')) {
                text.push(self.chars.next().unwrap_or_default());
            }
            let mut exponent_digits = 0;
            while matches!(self.chars.peek(), Some(c) if c.is_ascii_digit()) {
                text.push(self.chars.next().unwrap_or_default());
                exponent_digits += 1;
            }
            if exponent_digits == 0 {
                return exec_err!("an exponent must contain at least one digit");
            }
            // An exponent too large for `i64` cannot produce a valid decimal
            // scale anyway.
            exponent = Some(text.parse::<i64>().unwrap_or(i64::MAX));
        }
        if !fraction.is_empty() || exponent.is_some() {
            // Spark infers a decimal type for floating-point numbers when the
            // `prefersDecimal` option is set, using the precision and scale
            // of the value interpreted as a Java `BigDecimal`: the scale is
            // the number of fraction digits minus the exponent (a negative
            // scale is an error), and the precision counts the unscaled
            // digits without leading zeros, floored at the scale.
            if self.options.prefers_decimal {
                let mut significant = digits.clone();
                significant.push_str(&fraction);
                let significant = significant.trim_start_matches('0');
                let scale = (fraction.len() as i64).saturating_sub(exponent.unwrap_or(0));
                if scale < 0 {
                    return plan_err!("Negative scale is not allowed: '{scale}'");
                }
                let precision = (significant.len() as i64).max(1).max(scale);
                if precision <= MAX_DECIMAL_PRECISION as i64 {
                    return Ok(InferredType::Decimal(precision as u8, scale as u8));
                }
            }
            return Ok(InferredType::Double);
        }
        let value = if negative {
            format!("-{digits}")
        } else {
            digits.clone()
        };
        // Leading zeros do not count toward the decimal precision.
        let digit_count = digits.trim_start_matches('0').len().max(1);
        if value.parse::<i64>().is_ok() {
            Ok(InferredType::Long)
        } else if digit_count <= MAX_DECIMAL_PRECISION {
            Ok(InferredType::Decimal(digit_count as u8, 0))
        } else {
            Ok(InferredType::Double)
        }
    }
}

/// The characters that Jackson accepts in unquoted field names: ASCII
/// alphanumeric characters, `_$@#*+-`, and all non-ASCII characters.
fn is_unquoted_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || matches!(c, '_' | '$' | '@' | '#' | '*' | '+' | '-')
        || !c.is_ascii()
}

/// Returns the most specific type that both types can be promoted to,
/// mirroring Spark's `JsonInferSchema.compatibleType`.
fn merge_types(left: InferredType, right: InferredType) -> InferredType {
    left.merge_with(right, &JsonTypeMerger)
}

struct JsonTypeMerger;

impl TypeMerger for JsonTypeMerger {
    fn merge_atomic(&self, left: InferredType, right: InferredType) -> InferredType {
        use InferredType::*;
        match (left, right) {
            (Long, Double) | (Double, Long) => Double,
            // A long is at most `DECIMAL(20, 0)` when promoted to a decimal.
            (Long, Decimal(p, s)) | (Decimal(p, s), Long) => merge_decimals(p.max(20), s, 20, 0),
            (Double, Decimal(_, _)) | (Decimal(_, _), Double) => Double,
            (Decimal(p1, s1), Decimal(p2, s2)) => merge_decimals(p1, s1, p2, s2),
            _ => String,
        }
    }
}

#[derive(Debug, Default)]
enum ModeOptions {
    #[default]
    Permissive,
    FailFast,
    DropMalformed,
}

impl ModeOptions {
    /// Mirrors Spark's `ParseMode.fromString`: the value is matched
    /// case-insensitively and an unrecognized mode falls back to `PERMISSIVE`
    /// instead of erroring.
    fn from_str(value: &str) -> Self {
        match value.to_uppercase().as_str() {
            "FAILFAST" => ModeOptions::FailFast,
            "DROPMALFORMED" => ModeOptions::DropMalformed,
            _ => ModeOptions::Permissive,
        }
    }
}

#[derive(Debug)]
struct SchemaOfJsonOptions {
    mode: ModeOptions,
    allow_unquoted_field_names: bool,
    allow_single_quotes: bool,
    allow_non_numeric_numbers: bool,
    prefers_decimal: bool,
    allow_numeric_leading_zeros: bool,
    primitives_as_string: bool,
    infer_timestamp: bool,
    timestamp_format: Option<DateTimeFormat>,
    timestamp_ntz_format: Option<DateTimeFormat>,
    timezone: SparkTimeZone,
    timestamp_ntz: bool,
}

impl SchemaOfJsonOptions {
    fn try_default(session_timezone: &str, timestamp_ntz: bool) -> Result<Self> {
        let timezone =
            SparkTimeZone::parse(session_timezone).map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(SchemaOfJsonOptions {
            mode: ModeOptions::default(),
            allow_unquoted_field_names: false,
            allow_single_quotes: true,
            allow_non_numeric_numbers: true,
            prefers_decimal: false,
            allow_numeric_leading_zeros: false,
            primitives_as_string: false,
            infer_timestamp: false,
            timestamp_format: None,
            timestamp_ntz_format: None,
            timezone,
            timestamp_ntz,
        })
    }

    fn from_map(map_array: &MapArray, session_timezone: &str, timestamp_ntz: bool) -> Result<Self> {
        let mut self_opts = Self::try_default(session_timezone, timestamp_ntz)?;
        let Some(entries) = extract_map_row0_entries(map_array)? else {
            return plan_err!("schema_of_json options must not be null");
        };

        // Case-insensitive map where last duplicate key wins, rejecting null keys/values.
        let mut effective: BTreeMap<String, (String, String)> = BTreeMap::new();
        for (key, value) in entries {
            let (Some(k), Some(v)) = (key, value) else {
                return Err(DataFusionError::Plan(
                    "Unexpected null options key or value in `schema_of_json`".to_string(),
                ));
            };
            effective.insert(k.to_lowercase(), (k, v));
        }

        let mut tz_override: Option<String> = None;
        for (lower_key, (orig_key, value)) in &effective {
            match lower_key.as_str() {
                "mode" => self_opts.mode = ModeOptions::from_str(value),
                "allowunquotedfieldnames" => {
                    self_opts.allow_unquoted_field_names =
                        Self::parse_boolean_option(orig_key, value)?;
                }
                "allowsinglequotes" => {
                    self_opts.allow_single_quotes = Self::parse_boolean_option(orig_key, value)?;
                }
                "allownonnumericnumbers" => {
                    self_opts.allow_non_numeric_numbers =
                        Self::parse_boolean_option(orig_key, value)?;
                }
                "prefersdecimal" => {
                    self_opts.prefers_decimal = Self::parse_boolean_option(orig_key, value)?;
                }
                "allownumericleadingzeros" => {
                    self_opts.allow_numeric_leading_zeros =
                        Self::parse_boolean_option(orig_key, value)?;
                }
                "primitivesasstring" => {
                    self_opts.primitives_as_string = Self::parse_boolean_option(orig_key, value)?;
                }
                "infertimestamp" => {
                    self_opts.infer_timestamp = Self::parse_boolean_option(orig_key, value)?;
                }
                "timestampformat" => {
                    self_opts.timestamp_format = Some(DateTimeFormat::for_parsing(value)?);
                }
                "timestampntzformat" => {
                    self_opts.timestamp_ntz_format = Some(DateTimeFormat::for_parsing(value)?);
                }
                "timezone" => {
                    tz_override = Some(value.clone());
                }
                "allowcomments"
                | "allowbackslashescapinganycharacter"
                | "allowunquotedcontrolchars"
                | "dropfieldifallnull"
                    if Self::parse_boolean_option(orig_key, value)? =>
                {
                    return Err(DataFusionError::NotImplemented(format!(
                        "`{}` does not support the option `{orig_key}`",
                        SchemaOfJson::SCHEMA_OF_JSON_NAME,
                    )));
                }
                _ => {}
            }
        }
        if let Some(tz_str) = tz_override {
            self_opts.timezone =
                SparkTimeZone::parse(&tz_str).map_err(|e| exec_datafusion_err!("{e}"))?;
        }
        Ok(self_opts)
    }

    fn parse_boolean_option(key: &str, value: &str) -> Result<bool> {
        match value.to_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => plan_err!(
                "Invalid boolean value `{value}` for option `{key}` in `{}`",
                SchemaOfJson::SCHEMA_OF_JSON_NAME
            ),
        }
    }
}
