// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Decimal128Array, Int32Array, PrimitiveBuilder};
use arrow::datatypes::{DataType, DurationMicrosecondType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use sail_common::spec::{
    DayTimeIntervalField, SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata,
};
use sail_common::utils::datetime::{MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MINUTE};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::make_date::{
    decimal_sec_arg_forces_nullable, extract_decimal_sec_arg, extract_int32_arg, finish_columnar,
    int32_arg_forces_nullable,
};

// Spark's `MakeDTInterval` uses `DecimalType(Decimal.MAX_LONG_DIGITS, 6)` = `Decimal(18, 6)`.
const SECS_PRECISION: u8 = 18;

/// Sail-owned `make_dt_interval([days[, hours[, mins[, secs]]]])` (`tag 134`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMakeDtInterval {
    ansi_mode: bool,
    signature: Signature,
}

impl Default for SparkMakeDtInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMakeDtInterval {
    pub fn new() -> Self {
        Self {
            ansi_mode: true,
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                Volatility::Immutable,
            ),
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for SparkMakeDtInterval {
    fn name(&self) -> &str {
        "make_dt_interval"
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
        if args.arg_fields.len() > 4 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (0, 4),
                args.arg_fields.len(),
            ));
        }
        let nullable = args
            .arg_fields
            .iter()
            .take(3)
            .any(|f| int32_arg_forces_nullable(f.as_ref()))
            || args
                .arg_fields
                .get(3)
                .is_some_and(|f| decimal_sec_arg_forces_nullable(f.as_ref(), SECS_PRECISION));
        let metadata_json = SparkIntervalMetadata::DayTime {
            start_field: DayTimeIntervalField::Day,
            end_field: DayTimeIntervalField::Second,
        }
        .to_json()
        .map_err(|e| exec_datafusion_err!("{e}"))?;
        let mut metadata = HashMap::with_capacity(1);
        metadata.insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), metadata_json);
        Ok(Arc::new(
            Field::new(
                self.name(),
                DataType::Duration(TimeUnit::Microsecond),
                nullable,
            )
            .with_metadata(metadata),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() > 4 {
            return Err(invalid_arg_count_exec_err(self.name(), (0, 4), args.len()));
        }

        if number_rows == 0 {
            let empty = PrimitiveBuilder::<DurationMicrosecondType>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(Arc::new(empty)));
        }

        if args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(
                Some(0),
            )));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };

        let days = optional_int32_arg(args.first(), self.ansi_mode, eval_rows)?;
        let hours = optional_int32_arg(args.get(1), self.ansi_mode, eval_rows)?;
        let mins = optional_int32_arg(args.get(2), self.ansi_mode, eval_rows)?;
        let secs = optional_decimal_sec_arg(args.get(3), self.ansi_mode, eval_rows)?;

        let mut builder = PrimitiveBuilder::<DurationMicrosecondType>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            if days.as_ref().is_some_and(|a| a.is_null(i))
                || hours.as_ref().is_some_and(|a| a.is_null(i))
                || mins.as_ref().is_some_and(|a| a.is_null(i))
                || secs.as_ref().is_some_and(|a| a.is_null(i))
            {
                builder.append_null();
                continue;
            }

            let d = days.as_ref().map_or(0, |a| a.value(i));
            let h = hours.as_ref().map_or(0, |a| a.value(i));
            let mi = mins.as_ref().map_or(0, |a| a.value(i));
            let sec_unscaled = secs.as_ref().map_or(0_i128, |a| a.value(i));

            let total_micros_i128 = i128::from(d) * i128::from(MICROS_PER_DAY)
                + i128::from(h) * i128::from(MICROS_PER_HOUR)
                + i128::from(mi) * i128::from(MICROS_PER_MINUTE)
                + sec_unscaled;
            let Ok(total_micros) = i64::try_from(total_micros_i128) else {
                return exec_err!(
                    "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals."
                );
            };
            builder.append_value(total_micros);
        }

        finish_columnar(Arc::new(builder.finish()), all_scalars)
    }
}

fn optional_int32_arg(
    arg: Option<&ColumnarValue>,
    ansi_mode: bool,
    eval_rows: usize,
) -> Result<Option<Int32Array>> {
    arg.map(|c| extract_int32_arg(c, ansi_mode, eval_rows))
        .transpose()
}

fn optional_decimal_sec_arg(
    arg: Option<&ColumnarValue>,
    ansi_mode: bool,
    eval_rows: usize,
) -> Result<Option<Decimal128Array>> {
    arg.map(|c| extract_decimal_sec_arg(c, SECS_PRECISION, ansi_mode, eval_rows))
        .transpose()
}
