// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ListArray, StructArray, TimestampMicrosecondArray};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion_common::cast::as_timestamp_microsecond_array;
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::scalar::datetime::utils::common::unpack_columnar_to_array;

/// Computes Spark `window` candidates at execute time, so the plan stays bounded
/// regardless of the `windowDuration / slideDuration` ratio. For each input
/// timestamp the UDF returns the list of overlapping windows that contain it; a
/// null timestamp produces an empty list, so a downstream `explode` drops the row.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WindowBuckets {
    signature: Signature,
    window_duration: i64,
    slide_duration: i64,
    start_time: i64,
}

impl WindowBuckets {
    pub fn new(window_duration: i64, slide_duration: i64, start_time: i64) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            window_duration,
            slide_duration,
            start_time,
        }
    }

    pub fn window_duration(&self) -> i64 {
        self.window_duration
    }

    pub fn slide_duration(&self) -> i64 {
        self.slide_duration
    }

    pub fn start_time(&self) -> i64 {
        self.start_time
    }
}

impl ScalarUDFImpl for WindowBuckets {
    fn name(&self) -> &str {
        "window_buckets"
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
        let tz = if let [field] = args.arg_fields
            && let DataType::Timestamp(TimeUnit::Microsecond, tz) =
                unwrap_dictionary_and_ree(field.data_type())
        {
            tz.clone()
        } else {
            let types = args
                .arg_fields
                .iter()
                .map(|f| f.data_type())
                .collect::<Vec<_>>();
            return plan_err!(
                "window_buckets expects a single Timestamp(Microsecond, *) argument, got {types:?}"
            );
        };
        let field_type = DataType::Timestamp(TimeUnit::Microsecond, tz);
        let item = DataType::Struct(Fields::from(vec![
            Field::new("start", field_type.clone(), true),
            Field::new("end", field_type, true),
        ]));
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(Field::new("item", item, true))),
            false,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            ..
        } = args;
        let time = match args.as_slice() {
            [t] => t,
            _ => return exec_err!("window_buckets requires 1 argument"),
        };
        if self.window_duration <= 0 || self.slide_duration <= 0 {
            return exec_err!("window_buckets durations must be positive");
        }
        let array = unpack_columnar_to_array(time, number_rows)?;
        let times = as_timestamp_microsecond_array(&array)?;

        let DataType::List(item_field) = return_field.data_type() else {
            return exec_err!("window_buckets return type must be List<Struct>");
        };
        let DataType::Struct(struct_fields) = item_field.data_type() else {
            return exec_err!("window_buckets return type must be List<Struct>");
        };
        let tz = match struct_fields.first().map(|f| f.data_type()) {
            Some(DataType::Timestamp(TimeUnit::Microsecond, tz)) => tz.clone(),
            _ => return exec_err!("window_buckets bucket field type must be Timestamp(us, *)"),
        };

        let win_dur = i128::from(self.window_duration);
        let slide_dur = i128::from(self.slide_duration);
        let start_t = i128::from(self.start_time);
        let n = (win_dur + slide_dur - 1) / slide_dur;
        let mut starts: Vec<i64> = Vec::new();
        let mut ends: Vec<i64> = Vec::new();
        let mut offsets: Vec<i32> = Vec::with_capacity(times.len() + 1);
        offsets.push(0);

        for i in 0..times.len() {
            if !times.is_null(i) {
                let ts = i128::from(times.value(i));
                let offset_us = (ts - start_t).rem_euclid(slide_dur);
                let last_start = ts - offset_us;
                for j in 0..n {
                    let ws = last_start - j * slide_dur;
                    let we = ws + win_dur;
                    if ws <= ts
                        && ts < we
                        && let (Ok(ws_i64), Ok(we_i64)) = (i64::try_from(ws), i64::try_from(we))
                    {
                        starts.push(ws_i64);
                        ends.push(we_i64);
                    }
                }
            }
            let next_off = i32::try_from(starts.len()).map_err(|_| {
                exec_datafusion_err!("window_buckets output exceeds Arrow List capacity")
            })?;
            offsets.push(next_off);
        }

        let start_arr = TimestampMicrosecondArray::from(starts).with_timezone_opt(tz.clone());
        let end_arr = TimestampMicrosecondArray::from(ends).with_timezone_opt(tz);

        let struct_arr = StructArray::try_new(
            struct_fields.clone(),
            vec![Arc::new(start_arr), Arc::new(end_arr)],
            None,
        )?;

        let list = ListArray::try_new(
            item_field.clone(),
            OffsetBuffer::new(offsets.into()),
            Arc::new(struct_arr),
            None,
        )?;

        Ok(ColumnarValue::Array(Arc::new(list)))
    }
}
