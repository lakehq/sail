// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, new_null_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowTimestampType, DataType, Decimal128Type, Field, FieldRef, Float64Type, Int64Type, TimeUnit,
};
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::calendar::ticks_per_second;
use sail_common_datafusion::data_type::unpacked_values_nullable;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::scalar::datetime::utils::common::{
    unpack_array_if_encoded, with_time_array, with_timestamp_array, wrap_columnar_output,
};

fn eval_temporal_to_numeric(
    fn_name: &str,
    args: &ScalarFunctionArgs,
    target_type: &DataType,
    null_on_error: bool,
    is_time: bool,
) -> Result<ColumnarValue> {
    let [arg] = args.args.as_slice() else {
        return Err(invalid_arg_count_exec_err(fn_name, (1, 1), args.args.len()));
    };
    let is_scalar = matches!(arg, ColumnarValue::Scalar(_));
    let rows = if is_scalar { 1 } else { args.number_rows };
    let unpacked = unpack_array_if_encoded(&arg.to_array(rows)?)?;
    if unpacked.data_type() == &DataType::Null {
        return wrap_columnar_output(new_null_array(target_type, unpacked.len()), is_scalar);
    }

    let (ticks, unit): (Int64Array, TimeUnit) = if is_time {
        with_time_array!(&unpacked, |_T, arr, unit| {
            Ok((arr.unary::<_, Int64Type>(i64::from), unit))
        })?
    } else {
        match unpacked.data_type() {
            DataType::Timestamp(_, None) => {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIMESTAMP_NTZ to {target_type}"
                );
            }
            DataType::Timestamp(_, Some(_)) => with_timestamp_array!(&unpacked, |T, arr| {
                Ok((
                    Int64Array::new(arr.values().clone(), arr.nulls().cloned()),
                    <T as ArrowTimestampType>::UNIT,
                ))
            })?,
            other => {
                return Err(unsupported_data_type_exec_err(
                    fn_name,
                    "TIMESTAMP_LTZ",
                    other,
                ));
            }
        }
    };

    let factor = ticks_per_second(unit);
    let src_scale: i8 = match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 3,
        TimeUnit::Microsecond => 6,
        TimeUnit::Nanosecond => 9,
    };
    let opts = CastOptions {
        safe: null_on_error,
        ..Default::default()
    };

    let out_arr: ArrayRef = match target_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let secs = if factor == 1 {
                ticks
            } else {
                ticks.unary::<_, Int64Type>(|t| t.div_euclid(factor))
            };
            if target_type == &DataType::Int64 {
                Arc::new(secs)
            } else {
                cast_with_options(&secs, target_type, &opts).map_err(|e| {
                    exec_datafusion_err!(
                        "[CAST_OVERFLOW] Cannot cast temporal value to \"{target_type}\": {e}"
                    )
                })?
            }
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            if is_time {
                return exec_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast TIME to {target_type}"
                );
            }
            let f64_arr: Float64Array =
                ticks.unary::<_, Float64Type>(|t| (t as f64) / (factor as f64));
            if target_type == &DataType::Float64 {
                Arc::new(f64_arr)
            } else {
                cast_with_options(&f64_arr, target_type, &opts)?
            }
        }
        DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => {
            let dec128: Decimal128Array = ticks
                .unary::<_, Decimal128Type>(i128::from)
                .with_precision_and_scale(20, src_scale)?;
            cast_with_options(&dec128, target_type, &opts).map_err(|e| {
                exec_datafusion_err!(
                    "[NUMERIC_VALUE_OUT_OF_RANGE] Cannot represent temporal value as {target_type}: {e}"
                )
            })?
        }
        other => {
            return Err(unsupported_data_type_exec_err(
                fn_name,
                if is_time {
                    "integral or decimal target"
                } else {
                    "numeric or decimal target"
                },
                other,
            ));
        }
    };
    wrap_columnar_output(out_arr, is_scalar)
}

macro_rules! define_temporal_to_numeric_udf {
    ($name:ident, $sql:expr_2021, $is_time:expr_2021, $extra_null:expr_2021) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $name {
            target_type: DataType,
            ansi_mode: bool,
            is_try: bool,
            signature: Signature,
        }
        impl $name {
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
        impl ScalarUDFImpl for $name {
            fn name(&self) -> &str {
                $sql
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _: &[DataType]) -> Result<DataType> {
                internal_err!(
                    "`return_type` should not be called; `return_field_from_args` is used instead"
                )
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                let in_null = args
                    .arg_fields
                    .first()
                    .is_none_or(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
                let nullable =
                    in_null || self.is_try || ($extra_null)(&self.target_type, self.ansi_mode);
                Ok(Arc::new(Field::new(
                    self.name(),
                    self.target_type.clone(),
                    nullable,
                )))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                eval_temporal_to_numeric(
                    self.name(),
                    &args,
                    &self.target_type,
                    self.null_on_error(),
                    $is_time,
                )
            }
        }
    };
}

define_temporal_to_numeric_udf!(
    TimestampToNumeric,
    "spark_timestamp_to_numeric",
    false,
    |dt: &DataType, _: bool| !matches!(
        dt,
        DataType::Int64 | DataType::Float16 | DataType::Float32 | DataType::Float64
    )
);

define_temporal_to_numeric_udf!(
    TimeToNumeric,
    "spark_time_to_numeric",
    true,
    |dt: &DataType, ansi: bool| (!ansi && matches!(dt, DataType::UInt32 | DataType::UInt64))
        || matches!(
            dt,
            DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::Decimal32(..)
                | DataType::Decimal64(..)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
);
