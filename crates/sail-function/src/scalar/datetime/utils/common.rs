// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, Int64Array, LargeStringArray, PrimitiveArray,
    PrimitiveBuilder, RunArray, StringArray, StringViewArray, UInt64Array, new_empty_array,
    new_null_array,
};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute::{CastOptions, cast, cast_with_options, take};
use arrow::datatypes::{
    ArrowDictionaryKeyType, ArrowPrimitiveType, DataType, Date32Type, Date64Type, Field, Int8Type,
    Int16Type, Int32Type, Int64Type, RunEndIndexType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err,
};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::MILLIS_PER_DAY;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;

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

fn unpack_run_take<R: RunEndIndexType>(array: &ArrayRef) -> Result<ArrayRef> {
    let run = array
        .as_any()
        .downcast_ref::<RunArray<R>>()
        .ok_or_else(|| exec_datafusion_err!("expected RunArray, got {}", array.data_type()))?;
    let indices =
        UInt64Array::from_iter_values((0..run.len()).map(|i| run.get_physical_index(i) as u64));
    unpack_array_if_encoded(&take(run.values().as_ref(), &indices, None)?)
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
        ColumnarValue::Scalar(s) => {
            Ok(unpack_scalar_if_encoded(s.clone()).to_array_of_size(num_rows)?)
        }
        ColumnarValue::Array(arr) => unpack_array_if_encoded(arr),
    }
}

#[inline]
pub fn is_empty_or_any_all_null<C: Borrow<ColumnarValue>>(number_rows: usize, cols: &[C]) -> bool {
    number_rows == 0
        || cols.iter().any(|col| match col.borrow() {
            ColumnarValue::Scalar(s) => s.is_null(),
            ColumnarValue::Array(a) => a.is_empty() || a.logical_null_count() == a.len(),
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

/// Bounded per-batch string lookup cache with a 1-slot MRU fast path and clear-on-overflow
/// eviction (capped at `4096` entries by default to prevent unbounded dictionary OOM).
pub struct StrMemo<V> {
    max_entries: usize,
    entries: Vec<(Arc<str>, V)>,
    index: HashMap<Arc<str>, usize>,
    last_idx: Option<usize>,
}

impl<V> Default for StrMemo<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> StrMemo<V> {
    pub const DEFAULT_MAX_ENTRIES: usize = 4096;

    pub fn new() -> Self {
        Self::with_max_entries(Self::DEFAULT_MAX_ENTRIES)
    }

    fn with_max_entries(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            entries: Vec::new(),
            index: HashMap::new(),
            last_idx: None,
        }
    }

    /// Looks up `key`, calling `parse` on cache miss. Errors are never cached.
    #[inline]
    pub fn get_or_try_insert(
        &mut self,
        key: &str,
        parse: impl FnOnce(&str) -> Result<V>,
    ) -> Result<&V> {
        let hit_idx = if let Some(idx) = self.last_idx
            && self
                .entries
                .get(idx)
                .is_some_and(|(k, _)| k.as_ref() == key)
        {
            Some(idx)
        } else if let Some(&idx) = self.index.get(key) {
            self.last_idx = Some(idx);
            Some(idx)
        } else {
            None
        };
        let idx = match hit_idx {
            Some(idx) => idx,
            None => {
                let value = parse(key)?;
                if self.entries.len() >= self.max_entries {
                    self.entries.clear();
                    self.index.clear();
                    self.last_idx = None;
                }
                let idx = self.entries.len();
                let arc_key: Arc<str> = Arc::from(key);
                self.entries.push((Arc::clone(&arc_key), value));
                self.index.insert(arc_key, idx);
                self.last_idx = Some(idx);
                idx
            }
        };
        self.entries
            .get(idx)
            .map(|(_, v)| v)
            .ok_or_else(|| internal_datafusion_err!("StrMemo entry missing after insert"))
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
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            array.as_ref(),
            0,
        )?))
    } else {
        Ok(ColumnarValue::Array(array))
    }
}

/// Returns `true` when coercing `field` to a Spark integral (`INT` / `BIGINT`) parameter can
/// introduce `NULL`, matching Spark `Cast.forceNullable(_, IntegralType)` (string or fractional
/// including decimal inputs, or already-nullable inputs).
pub(crate) fn int_arg_forces_nullable(field: &Field) -> bool {
    let dt = field.data_type();
    if field.is_nullable() || dt.is_null() || unpacked_values_nullable(dt) {
        return true;
    }
    let leaf = unwrap_dictionary_and_ree(dt);
    leaf.is_string() || leaf.is_floating() || leaf.is_decimal()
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

trait IntArgType: ArrowPrimitiveType {
    const SQL_TYPE: &'static str;
    const ARG_NAME: &'static str;
    fn scalar_fast(scalar: &ScalarValue) -> Option<Self::Native>;
    fn parse_ansi(s: &str) -> Option<Self::Native>;
    fn parse_legacy(s: &str) -> Option<Self::Native>;
}

impl IntArgType for Int32Type {
    const SQL_TYPE: &'static str = "INT";
    const ARG_NAME: &'static str = "delta";

    #[inline]
    fn scalar_fast(scalar: &ScalarValue) -> Option<i32> {
        match scalar {
            ScalarValue::Int32(Some(v)) => Some(*v),
            _ => None,
        }
    }

    #[inline]
    fn parse_ansi(s: &str) -> Option<i32> {
        s.parse::<i32>().ok()
    }

    #[inline]
    fn parse_legacy(s: &str) -> Option<i32> {
        parse_spark_legacy_string_to_i64(s).and_then(|v| i32::try_from(v).ok())
    }
}

impl IntArgType for Int64Type {
    const SQL_TYPE: &'static str = "BIGINT";
    const ARG_NAME: &'static str = "quantity";

    #[inline]
    fn scalar_fast(scalar: &ScalarValue) -> Option<i64> {
        match scalar {
            ScalarValue::Int64(Some(v)) => Some(*v),
            _ => None,
        }
    }

    #[inline]
    fn parse_ansi(s: &str) -> Option<i64> {
        s.parse::<i64>().ok()
    }

    #[inline]
    fn parse_legacy(s: &str) -> Option<i64> {
        parse_spark_legacy_string_to_i64(s)
    }
}

fn cast_arg_to_int<T: IntArgType>(
    col: &ColumnarValue,
    ansi_mode: bool,
    rows: usize,
    fn_name: &str,
) -> Result<PrimitiveArray<T>> {
    if let ColumnarValue::Scalar(s) = col {
        let inner = unpack_scalar_ref_if_encoded(s);
        if let Some(v) = T::scalar_fast(inner) {
            return Ok(PrimitiveArray::<T>::from_value(v, rows));
        }
        if inner.is_null() {
            return Ok(PrimitiveArray::<T>::new_null(rows));
        }
    }
    if unwrap_dictionary_and_ree(&col.data_type()).is_string() {
        let acc = StringArgAccessor::try_from_columnar(col, rows)?;
        let mut b = PrimitiveBuilder::<T>::with_capacity(rows);
        for i in 0..rows {
            let Some(s) = acc.value_at(i) else {
                b.append_null();
                continue;
            };
            if ansi_mode {
                let v = T::parse_ansi(s.trim_matches(|c: char| c <= ' ' || c == '\x7f'))
                    .ok_or_else(|| {
                        exec_datafusion_err!(
                            "[CAST_INVALID_INPUT] The value '{s}' of the type \"STRING\" cannot be cast to \"{}\" because it is malformed.",
                            T::SQL_TYPE
                        )
                    })?;
                b.append_value(v);
            } else {
                b.append_option(T::parse_legacy(s));
            }
        }
        return Ok(b.finish());
    }
    let unpacked = unpack_columnar_to_array(col, rows)?;
    if unpacked.data_type() == &DataType::Null {
        return Ok(PrimitiveArray::<T>::new_null(rows));
    }
    if unpacked.data_type() == &T::DATA_TYPE {
        return to_primitive_array::<T>(&unpacked, T::ARG_NAME, fn_name);
    }
    if !unpacked.data_type().is_numeric() {
        return exec_err!(
            "Unsupported {} parameter type: {}",
            T::SQL_TYPE,
            unpacked.data_type()
        );
    }
    let casted = cast_with_options(
        unpacked.as_ref(),
        &T::DATA_TYPE,
        &CastOptions {
            safe: !ansi_mode,
            ..Default::default()
        },
    )
    .map_err(|e| {
        if T::DATA_TYPE == DataType::Int64 && matches!(unpacked.data_type(), DataType::UInt64) {
            exec_datafusion_err!("[CAST_OVERFLOW] Cannot cast UINT64 to BIGINT: {e}")
        } else {
            exec_datafusion_err!(
                "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] Cannot cast {} to {}: {e}",
                unpacked.data_type(),
                T::SQL_TYPE
            )
        }
    })?;
    to_primitive_array::<T>(&casted, T::ARG_NAME, fn_name)
}

pub(crate) fn cast_arg_to_int32(
    col: &ColumnarValue,
    ansi_mode: bool,
    rows: usize,
    fn_name: &str,
) -> Result<Int32Array> {
    cast_arg_to_int::<Int32Type>(col, ansi_mode, rows, fn_name)
}

pub(crate) fn cast_arg_to_int64(
    col: &ColumnarValue,
    ansi_mode: bool,
    rows: usize,
    fn_name: &str,
) -> Result<Int64Array> {
    cast_arg_to_int::<Int64Type>(col, ansi_mode, rows, fn_name)
}

#[inline]
pub fn parse_spark_tz_cached(memo: &mut StrMemo<SparkTimeZone>, tz: &str) -> Result<SparkTimeZone> {
    memo.get_or_try_insert(tz, is_valid_spark_timezone_const)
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
