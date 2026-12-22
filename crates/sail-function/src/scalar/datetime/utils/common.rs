// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, LargeStringArray, PrimitiveArray, RunArray, StringArray,
    StringViewArray, UInt64Array, new_empty_array, new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{cast, take};
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowNativeType, ArrowPrimitiveType, DataType, Date32Type, Date64Type,
    Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, RunEndIndexType,
    Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, NANOS_PER_SECOND,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::string::utils::memo::StrMemo;

/// Spark evaluation mode shared across parsing and arithmetic UDFs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EvalMode {
    Legacy,
    Ansi,
    Try,
}

impl EvalMode {
    #[inline]
    pub const fn from_flags(ansi_mode: bool, is_try: bool) -> Self {
        if is_try {
            Self::Try
        } else if ansi_mode {
            Self::Ansi
        } else {
            Self::Legacy
        }
    }

    #[inline]
    pub const fn is_safe(self) -> bool {
        !matches!(self, Self::Ansi)
    }

    #[inline]
    pub const fn is_ansi(self) -> bool {
        matches!(self, Self::Ansi)
    }

    #[inline]
    pub const fn is_try(self) -> bool {
        matches!(self, Self::Try)
    }
}

/// Supported units for `timestampadd` and `timestampdiff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimestampUnit {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
}

pub(crate) fn parse_timestamp_unit(
    unit: &str,
    fn_name: &str,
    allow_day_of_year: bool,
) -> Result<TimestampUnit> {
    let trimmed = unit.trim();
    let norm = trimmed
        .get(..8)
        .filter(|p| p.eq_ignore_ascii_case("SQL_TSI_"))
        .and_then(|_| trimmed.get(8..))
        .unwrap_or(trimmed);
    if norm.eq_ignore_ascii_case("MICROSECOND") || norm.eq_ignore_ascii_case("FRAC_SECOND") {
        Ok(TimestampUnit::Microsecond)
    } else if norm.eq_ignore_ascii_case("MILLISECOND") || norm.eq_ignore_ascii_case("MILLI_SECOND")
    {
        Ok(TimestampUnit::Millisecond)
    } else if norm.eq_ignore_ascii_case("SECOND") {
        Ok(TimestampUnit::Second)
    } else if norm.eq_ignore_ascii_case("MINUTE") {
        Ok(TimestampUnit::Minute)
    } else if norm.eq_ignore_ascii_case("HOUR") {
        Ok(TimestampUnit::Hour)
    } else if norm.eq_ignore_ascii_case("DAY")
        || (allow_day_of_year && norm.eq_ignore_ascii_case("DAYOFYEAR"))
    {
        Ok(TimestampUnit::Day)
    } else if norm.eq_ignore_ascii_case("WEEK") {
        Ok(TimestampUnit::Week)
    } else if norm.eq_ignore_ascii_case("MONTH") {
        Ok(TimestampUnit::Month)
    } else if norm.eq_ignore_ascii_case("QUARTER") {
        Ok(TimestampUnit::Quarter)
    } else if norm.eq_ignore_ascii_case("YEAR") {
        Ok(TimestampUnit::Year)
    } else {
        exec_err!(
            "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `{fn_name}` is invalid: got \"{unit}\"."
        )
    }
}

/// Parses a Spark `TIME` unit (`HOUR`/`MINUTE`/`SECOND`/`MILLISECOND`/`MICROSECOND`) into its
/// nanosecond step size (shared by `time_diff` and `time_trunc`), matching JVM Spark's
/// `toUpperCase(Locale.ROOT)` Unicode case folding (e.g. Turkish dotless `'ı'`).
#[inline]
pub(crate) fn parse_time_unit_nanos(unit: &str) -> Option<i64> {
    fn match_ascii(s: &str) -> Option<i64> {
        if s.eq_ignore_ascii_case("MICROSECOND") {
            Some(NANOS_PER_MICRO)
        } else if s.eq_ignore_ascii_case("MILLISECOND") {
            Some(NANOS_PER_MILLI)
        } else if s.eq_ignore_ascii_case("SECOND") {
            Some(NANOS_PER_SECOND)
        } else if s.eq_ignore_ascii_case("MINUTE") {
            Some(60 * NANOS_PER_SECOND)
        } else if s.eq_ignore_ascii_case("HOUR") {
            Some(3_600 * NANOS_PER_SECOND)
        } else {
            None
        }
    }
    if unit.is_ascii() {
        match_ascii(unit)
    } else {
        match_ascii(&unit.to_uppercase())
    }
}

fn unpack_scalar_if_encoded(scalar: ScalarValue) -> ScalarValue {
    match scalar {
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            unpack_scalar_if_encoded(*inner)
        }
        other => other,
    }
}

fn unpack_scalar_ref_if_encoded(mut scalar: &ScalarValue) -> &ScalarValue {
    loop {
        match scalar {
            ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
                scalar = inner.as_ref();
            }
            other => return other,
        }
    }
}

fn unpack_dict_take<K: ArrowDictionaryKeyType>(array: &ArrayRef) -> Result<ArrayRef> {
    let dict = array.as_dictionary_opt::<K>().ok_or_else(|| {
        exec_datafusion_err!("expected DictionaryArray, got {}", array.data_type())
    })?;
    unpack_array_if_encoded(&take(dict.values().as_ref(), dict.keys(), None)?)
}

/// O(N) linear expansion of a `RunArray` into physical indices before `take`.
fn unpack_run_take<R: RunEndIndexType>(array: &ArrayRef) -> Result<ArrayRef> {
    let run = array
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| exec_datafusion_err!("expected RunArray, got {}", array.data_type()))?;
    let len = run.len();
    let offset = run.offset();
    let mut indices = Vec::with_capacity(len);
    let mut prev_end = 0usize;
    for (phys_idx, end_native) in run.run_ends().values().iter().enumerate() {
        let end = end_native.as_usize();
        if end <= offset {
            prev_end = end;
            continue;
        }
        let start = prev_end.max(offset);
        let stop = end.min(offset.saturating_add(len));
        if start < stop {
            indices.resize(indices.len() + (stop - start), phys_idx as u64);
        }
        prev_end = end;
        if indices.len() >= len {
            break;
        }
    }
    let idx_array = UInt64Array::from(indices);
    unpack_array_if_encoded(&take(run.values().as_ref(), &idx_array, None)?)
}

/// Unpacks an Arrow array when wrapped in `Dictionary` or `RunEndEncoded` via Arrow's native
/// `cast` (with a `take` fallback for `Union` leaves, which `arrow::compute::cast` rejects as a
/// cast target).
pub fn unpack_array_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type());
    if leaf == array.data_type() {
        return Ok(Arc::clone(array));
    }
    if matches!(leaf, DataType::Union(_, _)) {
        return match array.data_type() {
            DataType::Dictionary(k, _) => match k.as_ref() {
                DataType::Int8 => unpack_dict_take::<Int8Type>(array),
                DataType::Int16 => unpack_dict_take::<Int16Type>(array),
                DataType::Int32 => unpack_dict_take::<Int32Type>(array),
                DataType::Int64 => unpack_dict_take::<Int64Type>(array),
                DataType::UInt8 => unpack_dict_take::<UInt8Type>(array),
                DataType::UInt16 => unpack_dict_take::<UInt16Type>(array),
                DataType::UInt32 => unpack_dict_take::<UInt32Type>(array),
                DataType::UInt64 => unpack_dict_take::<UInt64Type>(array),
                other => exec_err!("unsupported dictionary key type: {other}"),
            },
            DataType::RunEndEncoded(re, _) => match re.data_type() {
                DataType::Int16 => unpack_run_take::<Int16Type>(array),
                DataType::Int32 => unpack_run_take::<Int32Type>(array),
                DataType::Int64 => unpack_run_take::<Int64Type>(array),
                other => exec_err!("unsupported RunEndEncoded index type: {other}"),
            },
            _ => Ok(Arc::clone(array)),
        };
    }
    Ok(cast(array.as_ref(), leaf)?)
}

pub fn unpack_if_encoded(arg: ColumnarValue) -> Result<ColumnarValue> {
    match arg {
        ColumnarValue::Scalar(s) => Ok(ColumnarValue::Scalar(unpack_scalar_if_encoded(s))),
        ColumnarValue::Array(a) => Ok(ColumnarValue::Array(unpack_array_if_encoded(&a)?)),
    }
}

/// Unpacks `Dictionary` and `RunEndEncoded` wrappers before materializing a scalar to
/// `num_rows`, avoiding `Int16` run-end overflow when `num_rows > i16::MAX`.
pub(crate) fn unpack_columnar_to_array(col: &ColumnarValue, num_rows: usize) -> Result<ArrayRef> {
    match col {
        ColumnarValue::Scalar(s) => unpack_scalar_ref_if_encoded(s).to_array_of_size(num_rows),
        ColumnarValue::Array(arr) => unpack_array_if_encoded(arr),
    }
}

fn run_array_all_null<R: RunEndIndexType>(arr: &dyn Array) -> bool {
    let Some(run) = arr.as_any().downcast_ref::<RunArray<R>>() else {
        return false;
    };
    let len = run.len();
    if len == 0 {
        return true;
    }
    let vals = run.values();
    if !vals.is_nullable() {
        return false;
    }
    let offset = run.offset();
    let end_limit = offset.saturating_add(len);
    let mut prev_end = 0usize;
    for (phys_idx, end_native) in run.run_ends().values().iter().enumerate() {
        let end = end_native.as_usize();
        if end > offset && prev_end < end_limit && vals.is_valid(phys_idx) {
            return false;
        }
        prev_end = end;
        if prev_end >= end_limit {
            break;
        }
    }
    true
}

#[inline]
fn array_is_all_null(a: &dyn Array) -> bool {
    if a.is_empty() {
        return true;
    }
    if !a.is_nullable() {
        return false;
    }
    match a.data_type() {
        DataType::Null => true,
        DataType::RunEndEncoded(re, _) => match re.data_type() {
            DataType::Int16 => run_array_all_null::<Int16Type>(a),
            DataType::Int32 => run_array_all_null::<Int32Type>(a),
            DataType::Int64 => run_array_all_null::<Int64Type>(a),
            _ => a.logical_null_count() == a.len(),
        },
        DataType::Dictionary(_, _) | DataType::Union(_, _) => a.logical_null_count() == a.len(),
        _ => a.null_count() == a.len(),
    }
}

#[inline]
pub fn is_empty_or_any_all_null<C: Borrow<ColumnarValue>>(number_rows: usize, cols: &[C]) -> bool {
    number_rows == 0
        || cols.iter().any(|col| match col.borrow() {
            ColumnarValue::Scalar(s) => s.is_null(),
            ColumnarValue::Array(a) => array_is_all_null(a.as_ref()),
        })
}

pub fn short_circuit_empty_or_null(
    args: &[ColumnarValue],
    number_rows: usize,
    return_type: &DataType,
) -> Result<Option<ColumnarValue>> {
    if number_rows == 0 {
        return Ok(Some(ColumnarValue::Array(new_empty_array(return_type))));
    }
    if !is_empty_or_any_all_null(number_rows, args) {
        return Ok(None);
    }
    if args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_))) {
        Ok(Some(ColumnarValue::Scalar(ScalarValue::try_new_null(
            return_type,
        )?)))
    } else {
        Ok(Some(ColumnarValue::Array(new_null_array(
            return_type,
            number_rows,
        ))))
    }
}

pub fn scalar_str_ref(scalar: &ScalarValue) -> Result<Option<&str>> {
    match scalar {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Ok(v.as_deref())
        }
        ScalarValue::Dictionary(_, inner) | ScalarValue::RunEndEncoded(_, _, inner) => {
            scalar_str_ref(inner.as_ref())
        }
        ScalarValue::Null => Ok(None),
        other => exec_err!("expected string scalar, got {}", other.data_type()),
    }
}

/// Panic-free string column reader over `Utf8`, `LargeUtf8`, `Utf8View`, `Null`, and string
/// scalars. Encoded (`Dictionary` / `RunEndEncoded`) arrays are unpacked once on construction.
pub enum StringArgAccessor {
    Scalar { value: Option<String>, len: usize },
    Null { len: usize },
    Utf8(StringArray),
    LargeUtf8(LargeStringArray),
    Utf8View(StringViewArray),
}

impl StringArgAccessor {
    pub fn try_from_array(array: &ArrayRef) -> Result<Self> {
        let unpacked = unpack_array_if_encoded(array)?;
        match unpacked.data_type() {
            DataType::Null => Ok(Self::Null {
                len: unpacked.len(),
            }),
            DataType::Utf8 => unpacked
                .as_string_opt::<i32>()
                .cloned()
                .map(Self::Utf8)
                .ok_or_else(|| exec_datafusion_err!("expected StringArray")),
            DataType::LargeUtf8 => unpacked
                .as_string_opt::<i64>()
                .cloned()
                .map(Self::LargeUtf8)
                .ok_or_else(|| exec_datafusion_err!("expected LargeStringArray")),
            DataType::Utf8View => unpacked
                .as_string_view_opt()
                .cloned()
                .map(Self::Utf8View)
                .ok_or_else(|| exec_datafusion_err!("expected StringViewArray")),
            other => exec_err!("expected string array, got {other}"),
        }
    }

    pub fn try_from_columnar(col: &ColumnarValue, number_rows: usize) -> Result<Self> {
        match col {
            ColumnarValue::Array(array) => Self::try_from_array(array),
            ColumnarValue::Scalar(scalar) => Ok(Self::Scalar {
                value: scalar_str_ref(scalar)?.map(str::to_owned),
                len: number_rows,
            }),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::Scalar { len, .. } | Self::Null { len } => *len,
            Self::Utf8(a) => a.len(),
            Self::LargeUtf8(a) => a.len(),
            Self::Utf8View(a) => a.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn value_at(&self, row: usize) -> Option<&str> {
        match self {
            Self::Scalar { value, len } => (row < *len).then_some(value.as_deref()).flatten(),
            Self::Null { .. } => None,
            Self::Utf8(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
            Self::LargeUtf8(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
            Self::Utf8View(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
        }
    }

    #[inline]
    pub fn is_all_null(&self) -> bool {
        match self {
            Self::Scalar { value, len } => *len == 0 || value.is_none(),
            Self::Null { .. } => true,
            Self::Utf8(a) => a.null_count() == a.len(),
            Self::LargeUtf8(a) => a.null_count() == a.len(),
            Self::Utf8View(a) => a.null_count() == a.len(),
        }
    }

    /// Returns `Some(value)` when this accessor holds a constant scalar string.
    #[inline]
    pub fn as_scalar_str(&self) -> Option<Option<&str>> {
        match self {
            Self::Scalar { value, .. } => Some(value.as_deref()),
            Self::Null { .. } => Some(None),
            _ => None,
        }
    }
}

#[inline]
pub fn is_valid_spark_timezone_const(tz: &str) -> Result<SparkTimeZone> {
    SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}"))
}

#[inline]
pub(crate) fn resolve_optional_spark_tz(
    parsed: Option<SparkTimeZone>,
    raw: Option<&str>,
    config: &ConfigOptions,
) -> Result<SparkTimeZone> {
    if let Some(tz) = parsed {
        return Ok(tz);
    }
    match raw {
        Some(tz) => is_valid_spark_timezone_const(tz),
        None => Ok(session_spark_time_zone(config)),
    }
}

#[inline]
pub(crate) fn resolve_required_spark_tz(
    parsed: Option<SparkTimeZone>,
    raw: &str,
) -> Result<SparkTimeZone> {
    match parsed {
        Some(tz) => Ok(tz),
        None => is_valid_spark_timezone_const(raw),
    }
}

#[inline]
pub(crate) fn wrap_columnar_output(array: ArrayRef, is_scalar: bool) -> Result<ColumnarValue> {
    if is_scalar {
        if array.is_empty() {
            return internal_err!("cannot convert empty array to scalar output");
        }
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

/// Expands a binary `(left, right)` pair into equal-length unpacked arrays.
pub(crate) fn expand_binary_arrays(
    left: &ColumnarValue,
    right: &ColumnarValue,
    number_rows: usize,
) -> Result<(ArrayRef, ArrayRef, bool)> {
    let all_scalars = matches!(
        (left, right),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_))
    );
    let rows = if all_scalars { 1 } else { number_rows };
    let l = unpack_columnar_to_array(left, rows)?;
    let r = unpack_columnar_to_array(right, rows)?;
    if l.len() != r.len() {
        return exec_err!(
            "binary datetime arrays must have equal length, got {} and {}",
            l.len(),
            r.len()
        );
    }
    Ok((l, r, all_scalars))
}

pub(crate) enum DateCol {
    Null,
    Date32(PrimitiveArray<Date32Type>),
    Date64(PrimitiveArray<Date64Type>),
}

impl DateCol {
    pub(crate) fn from_array(array: &ArrayRef, fn_name: &str) -> Result<Self> {
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Date32 => Ok(Self::Date32(to_primitive_array(array, "date", fn_name)?)),
            DataType::Date64 => Ok(Self::Date64(to_primitive_array(array, "date", fn_name)?)),
            other => exec_err!("`{fn_name}` expects DATE argument, got {other}"),
        }
    }

    pub(crate) fn from_col(col: &ColumnarValue, rows: usize, fn_name: &str) -> Result<Self> {
        let array = unpack_columnar_to_array(col, rows)?;
        Self::from_array(&array, fn_name)
    }

    #[inline]
    pub(crate) fn days_at(&self, idx: usize) -> Option<i64> {
        match self {
            Self::Null => None,
            Self::Date32(a) => (idx < a.len() && a.is_valid(idx)).then(|| i64::from(a.value(idx))),
            Self::Date64(a) => {
                (idx < a.len() && a.is_valid(idx)).then(|| a.value(idx).div_euclid(MILLIS_PER_DAY))
            }
        }
    }
}

pub(crate) enum TimeCol {
    Null,
    Second(PrimitiveArray<Time32SecondType>),
    Millisecond(PrimitiveArray<Time32MillisecondType>),
    Microsecond(PrimitiveArray<Time64MicrosecondType>),
    Nanosecond(PrimitiveArray<Time64NanosecondType>),
}

impl TimeCol {
    pub(crate) fn from_array(array: &ArrayRef, fn_name: &str) -> Result<Self> {
        match array.data_type() {
            DataType::Null => Ok(Self::Null),
            DataType::Time32(TimeUnit::Second) => {
                Ok(Self::Second(to_primitive_array(array, "time", fn_name)?))
            }
            DataType::Time32(TimeUnit::Millisecond) => Ok(Self::Millisecond(to_primitive_array(
                array, "time", fn_name,
            )?)),
            DataType::Time64(TimeUnit::Microsecond) => Ok(Self::Microsecond(to_primitive_array(
                array, "time", fn_name,
            )?)),
            DataType::Time64(TimeUnit::Nanosecond) => Ok(Self::Nanosecond(to_primitive_array(
                array, "time", fn_name,
            )?)),
            other => exec_err!("`{fn_name}` expects TIME argument, got {other}"),
        }
    }

    #[inline]
    pub(crate) fn nanos_at(&self, idx: usize) -> Result<Option<i64>> {
        let raw = match self {
            Self::Null => return Ok(None),
            Self::Second(a) => {
                if idx >= a.len() || a.is_null(idx) {
                    return Ok(None);
                }
                i64::from(a.value(idx)).checked_mul(NANOS_PER_SECOND)
            }
            Self::Millisecond(a) => {
                if idx >= a.len() || a.is_null(idx) {
                    return Ok(None);
                }
                i64::from(a.value(idx)).checked_mul(NANOS_PER_MILLI)
            }
            Self::Microsecond(a) => {
                if idx >= a.len() || a.is_null(idx) {
                    return Ok(None);
                }
                a.value(idx).checked_mul(NANOS_PER_MICRO)
            }
            Self::Nanosecond(a) => {
                if idx >= a.len() || a.is_null(idx) {
                    return Ok(None);
                }
                Some(a.value(idx))
            }
        };
        let Some(ns) = raw.filter(|&v| (0..NANOS_PER_DAY).contains(&v)) else {
            return exec_err!("[DATETIME_OVERFLOW] TIME value out of valid range [0, 1 day)");
        };
        Ok(Some(ns))
    }
}

#[inline]
pub(crate) fn parse_spark_tz_cached<'a>(
    memo: &mut StrMemo<'a, SparkTimeZone>,
    tz: &'a str,
) -> Result<SparkTimeZone> {
    memo.get_or_try_insert_ref(tz, is_valid_spark_timezone_const)
        .copied()
}

#[inline]
pub fn make_timestamp_scalar(ticks: i64, unit: TimeUnit, tz: Option<Arc<str>>) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(ticks), tz),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(ticks), tz),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(ticks), tz),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(ticks), tz),
    }
}

/// Dispatches a [`TimeUnit`] to its concrete Arrow timestamp type.
macro_rules! with_timestamp_unit {
    ($unit:expr, |$ty:ident| $body:expr) => {
        match $unit {
            ::arrow::datatypes::TimeUnit::Second => {
                type $ty = ::arrow::datatypes::TimestampSecondType;
                $body
            }
            ::arrow::datatypes::TimeUnit::Millisecond => {
                type $ty = ::arrow::datatypes::TimestampMillisecondType;
                $body
            }
            ::arrow::datatypes::TimeUnit::Microsecond => {
                type $ty = ::arrow::datatypes::TimestampMicrosecondType;
                $body
            }
            ::arrow::datatypes::TimeUnit::Nanosecond => {
                type $ty = ::arrow::datatypes::TimestampNanosecondType;
                $body
            }
        }
    };
}

/// Safely downcasts an Arrow `Timestamp` array to `&PrimitiveArray<T>` via `as_primitive_opt`.
macro_rules! with_timestamp_array {
    ($array:expr, |$ty:ident, $arr:ident| $body:expr) => {{
        let __arr = $array;
        match ::arrow::array::Array::data_type(__arr) {
            ::arrow::datatypes::DataType::Timestamp(__unit, _) => {
                $crate::scalar::datetime::utils::common::with_timestamp_unit!(*__unit, |$ty| {
                    let $arr: &::arrow::array::PrimitiveArray<$ty> =
                        ::arrow::array::AsArray::as_primitive_opt::<$ty>(__arr).ok_or_else(
                            || {
                                ::datafusion_common::exec_datafusion_err!(
                                    "expected Timestamp({:?}) primitive array, got {}",
                                    __unit,
                                    ::arrow::array::Array::data_type(__arr)
                                )
                            },
                        )?;
                    $body
                })
            }
            __other => ::datafusion_common::exec_err!("expected Timestamp array, got {__other}"),
        }
    }};
}

/// Safely downcasts an Arrow `Time32`/`Time64` array to `&PrimitiveArray<T>` via `as_primitive_opt`.
macro_rules! with_time_array {
    ($array:expr, |$ty:ident, $arr:ident, $unit:ident| $body:expr) => {{
        let __arr = $array;
        match ::arrow::array::Array::data_type(__arr) {
            ::arrow::datatypes::DataType::Time32(::arrow::datatypes::TimeUnit::Second) => {
                type $ty = ::arrow::datatypes::Time32SecondType;
                let $unit = ::arrow::datatypes::TimeUnit::Second;
                let $arr: &::arrow::array::PrimitiveArray<$ty> =
                    ::arrow::array::AsArray::as_primitive_opt::<$ty>(__arr).ok_or_else(|| {
                        ::datafusion_common::exec_datafusion_err!(
                            "expected TIME(Second) array, got {}",
                            ::arrow::array::Array::data_type(__arr)
                        )
                    })?;
                $body
            }
            ::arrow::datatypes::DataType::Time32(::arrow::datatypes::TimeUnit::Millisecond) => {
                type $ty = ::arrow::datatypes::Time32MillisecondType;
                let $unit = ::arrow::datatypes::TimeUnit::Millisecond;
                let $arr: &::arrow::array::PrimitiveArray<$ty> =
                    ::arrow::array::AsArray::as_primitive_opt::<$ty>(__arr).ok_or_else(|| {
                        ::datafusion_common::exec_datafusion_err!(
                            "expected TIME(Millisecond) array, got {}",
                            ::arrow::array::Array::data_type(__arr)
                        )
                    })?;
                $body
            }
            ::arrow::datatypes::DataType::Time64(::arrow::datatypes::TimeUnit::Microsecond) => {
                type $ty = ::arrow::datatypes::Time64MicrosecondType;
                let $unit = ::arrow::datatypes::TimeUnit::Microsecond;
                let $arr: &::arrow::array::PrimitiveArray<$ty> =
                    ::arrow::array::AsArray::as_primitive_opt::<$ty>(__arr).ok_or_else(|| {
                        ::datafusion_common::exec_datafusion_err!(
                            "expected TIME(Microsecond) array, got {}",
                            ::arrow::array::Array::data_type(__arr)
                        )
                    })?;
                $body
            }
            ::arrow::datatypes::DataType::Time64(::arrow::datatypes::TimeUnit::Nanosecond) => {
                type $ty = ::arrow::datatypes::Time64NanosecondType;
                let $unit = ::arrow::datatypes::TimeUnit::Nanosecond;
                let $arr: &::arrow::array::PrimitiveArray<$ty> =
                    ::arrow::array::AsArray::as_primitive_opt::<$ty>(__arr).ok_or_else(|| {
                        ::datafusion_common::exec_datafusion_err!(
                            "expected TIME(Nanosecond) array, got {}",
                            ::arrow::array::Array::data_type(__arr)
                        )
                    })?;
                $body
            }
            __other => ::datafusion_common::exec_err!("expected TIME array, got {__other}"),
        }
    }};
}

pub(crate) use with_time_array;
pub(crate) use with_timestamp_array;
pub(crate) use with_timestamp_unit;

pub fn timestamp_ticks_and_nulls(
    array: &ArrayRef,
) -> Result<(&[i64], Option<&NullBuffer>, TimeUnit)> {
    with_timestamp_array!(array, |T, arr| {
        Ok((
            arr.values().as_ref(),
            arr.nulls(),
            <T as arrow::datatypes::ArrowTimestampType>::UNIT,
        ))
    })
}

pub fn finish_timestamp_array(
    values: ScalarBuffer<i64>,
    nulls: Option<NullBuffer>,
    unit: TimeUnit,
    tz: Option<Arc<str>>,
) -> ArrayRef {
    match unit {
        TimeUnit::Second => Arc::new(
            PrimitiveArray::<TimestampSecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Millisecond => Arc::new(
            PrimitiveArray::<TimestampMillisecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Microsecond => Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
        TimeUnit::Nanosecond => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::new(values, nulls).with_timezone_opt(tz),
        ),
    }
}

pub fn to_primitive_array<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    arg_name: &str,
    fn_name: &str,
) -> Result<PrimitiveArray<T>> {
    array.as_primitive_opt::<T>().cloned().ok_or_else(|| {
        exec_datafusion_err!(
            "Unsupported {arg_name} array type {} for Spark function `{fn_name}`",
            array.data_type()
        )
    })
}

/// Reads a `Decimal128` column as its raw unscaled `i128` values.
pub(crate) fn to_decimal128_array(
    col: &ColumnarValue,
    arg_name: &str,
    fn_name: &str,
    number_rows: usize,
) -> Result<PrimitiveArray<Decimal128Type>> {
    match col {
        ColumnarValue::Array(array) => {
            to_primitive_array::<Decimal128Type>(array, arg_name, fn_name)
        }
        ColumnarValue::Scalar(ScalarValue::Decimal128(Some(value), _, _)) => {
            Ok(PrimitiveArray::<Decimal128Type>::from_value(
                *value,
                number_rows,
            ))
        }
        other => {
            exec_err!("Unsupported {arg_name} arg {other:?} for Spark function `{fn_name}`")
        }
    }
}

pub(crate) fn to_int32_array(
    col: &ColumnarValue,
    arg_name: &str,
    fn_name: &str,
    number_rows: usize,
) -> Result<Int32Array> {
    match col {
        ColumnarValue::Array(array) => to_primitive_array::<Int32Type>(array, arg_name, fn_name),
        ColumnarValue::Scalar(ScalarValue::Int32(Some(value))) => {
            Ok(Int32Array::from_value(*value, number_rows))
        }
        other => {
            exec_err!("Unsupported {arg_name} arg {other:?} for Spark function `{fn_name}`")
        }
    }
}

#[inline]
pub(crate) fn time_tick_i64<T: Into<i64>>(v: T) -> i64 {
    v.into()
}

/// Mirrors Spark's `INVALID_PARAMETER_VALUE.TIME_UNIT` for `time_diff` and `time_trunc`.
pub(crate) fn invalid_time_unit_err<T>(fn_name: &str, unit: &str) -> Result<T> {
    exec_err!(
        "[INVALID_PARAMETER_VALUE.TIME_UNIT] The value of parameter(s) `unit` in `{fn_name}` is \
         invalid: expects one of the units 'HOUR', 'MINUTE', 'SECOND', 'MILLISECOND', \
         'MICROSECOND', but got ''{unit}''."
    )
}
