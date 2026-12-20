// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, PrimitiveBuilder};
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, IntervalYearMonthType};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::spec::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata, YearMonthIntervalField,
};

use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::make_date::coerce_int32_arg_type;
use crate::scalar::datetime::utils::common::{
    cast_arg_to_int32, int_arg_forces_nullable, wrap_columnar_output,
};

const MONTHS_PER_YEAR: i32 = 12;

/// Sail-owned `make_ym_interval([years[, months]])`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeYmInterval {
    ansi_mode: bool,
    signature: Signature,
}

impl Default for MakeYmInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl MakeYmInterval {
    pub fn new() -> Self {
        Self {
            ansi_mode: true,
            signature: Signature::user_defined(Volatility::Immutable),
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

impl ScalarUDFImpl for MakeYmInterval {
    fn name(&self) -> &str {
        "spark_make_ym_interval"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                arg_types.len(),
            ));
        }
        Ok(arg_types.iter().map(coerce_int32_arg_type).collect())
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if args.arg_fields.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                args.arg_fields.len(),
            ));
        }
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| int_arg_forces_nullable(f.as_ref()));
        let metadata_json = SparkIntervalMetadata::YearMonth {
            start_field: YearMonthIntervalField::Year,
            end_field: YearMonthIntervalField::Month,
        }
        .to_json()
        .map_err(|e| exec_datafusion_err!("{e}"))?;
        let mut metadata = HashMap::with_capacity(1);
        metadata.insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), metadata_json);
        Ok(Arc::new(
            Field::new(
                self.name(),
                DataType::Interval(IntervalUnit::YearMonth),
                nullable,
            )
            .with_metadata(metadata),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        if args.len() > 2 {
            return Err(invalid_arg_count_exec_err(
                "make_ym_interval",
                (0, 2),
                args.len(),
            ));
        }
        if number_rows == 0 {
            let empty = PrimitiveBuilder::<IntervalYearMonthType>::with_capacity(0).finish();
            return Ok(ColumnarValue::Array(Arc::new(empty)));
        }
        if args.is_empty() {
            return Ok(ColumnarValue::Scalar(ScalarValue::IntervalYearMonth(Some(
                0,
            ))));
        }

        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let eval_rows = if all_scalars { 1 } else { number_rows };

        let years = args
            .first()
            .map(|c| cast_arg_to_int32(c, self.ansi_mode, eval_rows, self.name()))
            .transpose()?;
        let months = args
            .get(1)
            .map(|c| cast_arg_to_int32(c, self.ansi_mode, eval_rows, self.name()))
            .transpose()?;

        let mut builder = PrimitiveBuilder::<IntervalYearMonthType>::with_capacity(eval_rows);
        for i in 0..eval_rows {
            if years.as_ref().is_some_and(|a| a.is_null(i))
                || months.as_ref().is_some_and(|a| a.is_null(i))
            {
                builder.append_null();
                continue;
            }
            let y = years.as_ref().map_or(0, |a| a.value(i));
            let m = months.as_ref().map_or(0, |a| a.value(i));
            let Some(total_months) = y
                .checked_mul(MONTHS_PER_YEAR)
                .and_then(|total| total.checked_add(m))
            else {
                return exec_err!(
                    "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with intervals."
                );
            };
            builder.append_value(total_months);
        }

        wrap_columnar_output(Arc::new(builder.finish()), all_scalars)
    }
}
