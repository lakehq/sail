// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;

/// Spark-compatible `CAST` / `TRY_CAST` from `TIMESTAMP_LTZ` to numeric/decimal types (`tag 110`).
/// Full kernel populated in `M3` (`cast.rs` / `timestamp_numeric.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampToNumeric {
    target_type: DataType,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl TimestampToNumeric {
    pub fn new(target_type: DataType, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            target_type,
            ansi_mode,
            is_try,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

impl ScalarUDFImpl for TimestampToNumeric {
    fn name(&self) -> &str {
        "spark_timestamp_to_numeric"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()))
            || self.is_try
            || !matches!(
                self.target_type,
                DataType::Int64 | DataType::Float16 | DataType::Float32 | DataType::Float64
            );
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`spark_timestamp_to_numeric` kernel is wired in Milestone M3")
    }
}

/// Spark-compatible `CAST` / `TRY_CAST` from `TIME` to integral/decimal types (`tag 111`).
/// Full kernel populated in `M3` (`cast.rs` / `timestamp_numeric.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToNumeric {
    target_type: DataType,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl TimeToNumeric {
    pub fn new(target_type: DataType, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            target_type,
            ansi_mode,
            is_try,
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

impl ScalarUDFImpl for TimeToNumeric {
    fn name(&self) -> &str {
        "spark_time_to_numeric"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()))
            || self.is_try
            || matches!(
                self.target_type,
                DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16
            )
            || matches!(
                self.target_type,
                DataType::Decimal32(..)
                    | DataType::Decimal64(..)
                    | DataType::Decimal128(..)
                    | DataType::Decimal256(..)
            );
        Ok(Arc::new(Field::new(
            self.name(),
            self.target_type.clone(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`spark_time_to_numeric` kernel is wired in Milestone M3")
    }
}

/// Spark-compatible `CAST` / `TRY_CAST` from `TIME` to `TIMESTAMP_LTZ` / `TIMESTAMP_NTZ` (`tag 112`).
/// Full kernel populated in `M3` (`cast.rs` / `timestamp_numeric.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimeToTimestamp {
    timezone: Option<Arc<str>>,
    is_ltz: bool,
    precision: u8,
    current_date_days: Option<i32>,
    signature: Signature,
}

impl TimeToTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, precision: u8) -> Self {
        Self {
            timezone,
            is_ltz,
            precision,
            current_date_days: None,
            signature: Signature::any(1, Volatility::Stable),
        }
    }

    pub fn with_current_date_days(mut self, current_date_days: Option<i32>) -> Self {
        self.current_date_days = current_date_days;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn precision(&self) -> u8 {
        self.precision
    }

    pub fn current_date_days(&self) -> Option<i32> {
        self.current_date_days
    }

    fn output_unit(&self) -> TimeUnit {
        match self.precision {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            _ => TimeUnit::Nanosecond,
        }
    }
}

impl ScalarUDFImpl for TimeToTimestamp {
    fn name(&self) -> &str {
        "spark_time_to_timestamp"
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
        let nullable = args
            .arg_fields
            .first()
            .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        let dt = DataType::Timestamp(self.output_unit(), self.is_ltz.then(|| Arc::from("UTC")));
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`spark_time_to_timestamp` kernel is wired in Milestone M3")
    }
}
