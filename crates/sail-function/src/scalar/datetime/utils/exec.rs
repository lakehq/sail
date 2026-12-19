// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::collections::HashMap;

use datafusion::arrow::array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use datafusion::arrow::array::{
    Array, AsArray, DictionaryArray, LargeStringArray, RunArray, StringArray, StringViewArray,
};
use datafusion::arrow::datatypes::{ArrowDictionaryKeyType, DataType, RunEndIndexType, TimeUnit};
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::ColumnarValue;
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, NANOS_PER_DAY, SECONDS_PER_DAY,
};
use sail_common::datetime::parse::extract_trailing_tz;
use sail_common::datetime::timezone::SparkTimeZone;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SpecialDatetimeKind {
    Epoch,
    Now,
    Today,
    Tomorrow,
    Yesterday,
}

/// Parses Spark 4.3.0 `DateTimeUtils.extractSpecialValue` shorthand strings (`epoch`, `now`,
/// `today`, `tomorrow`, `yesterday` with optional valid trailing timezone suffix, except `now`
/// which forbids a trailing timezone).
pub(crate) fn parse_special_datetime_kind(value: &str) -> Option<SpecialDatetimeKind> {
    let (word, trailing_tz) = extract_trailing_tz(value)?;
    let kind = if word.eq_ignore_ascii_case("epoch") {
        SpecialDatetimeKind::Epoch
    } else if word.eq_ignore_ascii_case("now") {
        if !trailing_tz.is_empty() {
            return None;
        }
        SpecialDatetimeKind::Now
    } else if word.eq_ignore_ascii_case("today") {
        SpecialDatetimeKind::Today
    } else if word.eq_ignore_ascii_case("tomorrow") {
        SpecialDatetimeKind::Tomorrow
    } else if word.eq_ignore_ascii_case("yesterday") {
        SpecialDatetimeKind::Yesterday
    } else {
        return None;
    };
    if !trailing_tz.is_empty() && SparkTimeZone::parse(trailing_tz).is_err() {
        return None;
    }
    Some(kind)
}

/// Evaluates `DateTimeUtils.convertSpecialDate(input, zoneId)`.
pub(crate) fn evaluate_special_date(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
) -> Option<i32> {
    let kind = parse_special_datetime_kind(value)?;
    match kind {
        SpecialDatetimeKind::Epoch => Some(0),
        SpecialDatetimeKind::Now | SpecialDatetimeKind::Today => {
            zone.current_date_days(now_utc_micros)
        }
        SpecialDatetimeKind::Tomorrow => zone.current_date_days(now_utc_micros)?.checked_add(1),
        SpecialDatetimeKind::Yesterday => zone.current_date_days(now_utc_micros)?.checked_sub(1),
    }
}

/// Evaluates `DateTimeUtils.convertSpecialTimestamp` (`is_ltz == true`) or
/// `DateTimeUtils.convertSpecialTimestampNTZ` (`is_ltz == false`) scaled to `unit`.
pub(crate) fn evaluate_special_timestamp(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
    is_ltz: bool,
    unit: TimeUnit,
) -> Option<i64> {
    let kind = parse_special_datetime_kind(value)?;
    if kind == SpecialDatetimeKind::Epoch {
        return Some(0);
    }
    let scale_from_micros = |us: i64| -> Option<i64> {
        match unit {
            TimeUnit::Second => Some(us.div_euclid(1_000_000)),
            TimeUnit::Millisecond => Some(us.div_euclid(1_000)),
            TimeUnit::Microsecond => Some(us),
            TimeUnit::Nanosecond => us.checked_mul(1_000),
        }
    };
    if kind == SpecialDatetimeKind::Now {
        let us = if is_ltz {
            now_utc_micros
        } else {
            zone.utc_to_local_micros(now_utc_micros)?
        };
        return scale_from_micros(us);
    }
    let base_days = zone.current_date_days(now_utc_micros)?;
    let target_days = match kind {
        SpecialDatetimeKind::Today => base_days,
        SpecialDatetimeKind::Tomorrow => base_days.checked_add(1)?,
        SpecialDatetimeKind::Yesterday => base_days.checked_sub(1)?,
        SpecialDatetimeKind::Epoch | SpecialDatetimeKind::Now => base_days,
    };
    if is_ltz {
        zone.days_to_utc_ticks(target_days, unit)
    } else {
        let ticks_per_day = match unit {
            TimeUnit::Second => i128::from(SECONDS_PER_DAY),
            TimeUnit::Millisecond => i128::from(MILLIS_PER_DAY),
            TimeUnit::Microsecond => i128::from(MICROS_PER_DAY),
            TimeUnit::Nanosecond => i128::from(NANOS_PER_DAY),
        };
        i64::try_from(i128::from(target_days) * ticks_per_day).ok()
    }
}

/// Returns `zone`'s current local date (`Date32` epoch days) at `now_utc_micros`.
#[inline]
pub(crate) fn local_date_for_utc_micros(now_utc_micros: i64, zone: &SparkTimeZone) -> i32 {
    zone.current_date_days(now_utc_micros).unwrap_or(0)
}

/// Returns `true` when `number_rows == 0` or any required input is guaranteed all-`NULL`,
/// allowing callers to return an empty/null result without compiling scalar format or timezone
/// metadata.
#[inline]
pub(crate) fn is_empty_or_any_all_null<C: Borrow<ColumnarValue>>(
    number_rows: usize,
    cols: &[C],
) -> bool {
    if number_rows == 0 {
        return true;
    }
    cols.iter().any(|col| match col.borrow() {
        ColumnarValue::Scalar(s) => s.is_null(),
        ColumnarValue::Array(a) => a.is_empty() || a.logical_null_count() == a.len(),
    })
}

/// Extracts a borrowed `&str` from any string `ScalarValue` (including `Dictionary` and
/// `RunEndEncoded` wrappers), returning `Ok(None)` when the scalar is `NULL`.
pub(crate) fn scalar_string_value(scalar: &ScalarValue) -> Result<Option<&str>> {
    match scalar {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => {
            Ok(v.as_deref())
        }
        ScalarValue::Dictionary(_, inner) => scalar_string_value(inner.as_ref()),
        ScalarValue::RunEndEncoded(_, _, inner) => scalar_string_value(inner.as_ref()),
        ScalarValue::Null => Ok(None),
        other => exec_err!("expected string scalar, got {}", other.data_type()),
    }
}

pub(crate) enum DictKeyView<'a> {
    I8(&'a DictionaryArray<Int8Type>),
    I16(&'a DictionaryArray<Int16Type>),
    I32(&'a DictionaryArray<Int32Type>),
    I64(&'a DictionaryArray<Int64Type>),
    U8(&'a DictionaryArray<UInt8Type>),
    U16(&'a DictionaryArray<UInt16Type>),
    U32(&'a DictionaryArray<UInt32Type>),
    U64(&'a DictionaryArray<UInt64Type>),
}

impl<'a> DictKeyView<'a> {
    pub(crate) fn try_new(array: &'a dyn Array, key_type: &DataType) -> Result<Self> {
        fn downcast<K: ArrowDictionaryKeyType>(array: &dyn Array) -> Result<&DictionaryArray<K>> {
            array
                .as_any()
                .downcast_ref::<DictionaryArray<K>>()
                .ok_or_else(|| {
                    datafusion_common::exec_datafusion_err!(
                        "failed to downcast DictionaryArray with key {:?}",
                        K::DATA_TYPE
                    )
                })
        }
        match key_type {
            DataType::Int8 => Ok(Self::I8(downcast::<Int8Type>(array)?)),
            DataType::Int16 => Ok(Self::I16(downcast::<Int16Type>(array)?)),
            DataType::Int32 => Ok(Self::I32(downcast::<Int32Type>(array)?)),
            DataType::Int64 => Ok(Self::I64(downcast::<Int64Type>(array)?)),
            DataType::UInt8 => Ok(Self::U8(downcast::<UInt8Type>(array)?)),
            DataType::UInt16 => Ok(Self::U16(downcast::<UInt16Type>(array)?)),
            DataType::UInt32 => Ok(Self::U32(downcast::<UInt32Type>(array)?)),
            DataType::UInt64 => Ok(Self::U64(downcast::<UInt64Type>(array)?)),
            other => exec_err!("unsupported dictionary key type: {other}"),
        }
    }

    #[inline]
    pub(crate) fn key_at(&self, row: usize) -> Option<usize> {
        match self {
            Self::I8(d) => d.key(row),
            Self::I16(d) => d.key(row),
            Self::I32(d) => d.key(row),
            Self::I64(d) => d.key(row),
            Self::U8(d) => d.key(row),
            Self::U16(d) => d.key(row),
            Self::U32(d) => d.key(row),
            Self::U64(d) => d.key(row),
        }
    }

    #[inline]
    pub(crate) fn values(&self) -> &'a dyn Array {
        match self {
            Self::I8(d) => d.values().as_ref(),
            Self::I16(d) => d.values().as_ref(),
            Self::I32(d) => d.values().as_ref(),
            Self::I64(d) => d.values().as_ref(),
            Self::U8(d) => d.values().as_ref(),
            Self::U16(d) => d.values().as_ref(),
            Self::U32(d) => d.values().as_ref(),
            Self::U64(d) => d.values().as_ref(),
        }
    }
}

pub(crate) enum ReeIndexView<'a> {
    I16(&'a RunArray<Int16Type>),
    I32(&'a RunArray<Int32Type>),
    I64(&'a RunArray<Int64Type>),
}

impl<'a> ReeIndexView<'a> {
    pub(crate) fn try_new(array: &'a dyn Array, index_type: &DataType) -> Result<Self> {
        fn downcast<R: RunEndIndexType>(array: &dyn Array) -> Result<&RunArray<R>> {
            array.as_any().downcast_ref::<RunArray<R>>().ok_or_else(|| {
                datafusion_common::exec_datafusion_err!(
                    "failed to downcast RunArray with index {:?}",
                    R::DATA_TYPE
                )
            })
        }
        match index_type {
            DataType::Int16 => Ok(Self::I16(downcast::<Int16Type>(array)?)),
            DataType::Int32 => Ok(Self::I32(downcast::<Int32Type>(array)?)),
            DataType::Int64 => Ok(Self::I64(downcast::<Int64Type>(array)?)),
            other => exec_err!("unsupported RunEndEncoded index type: {other}"),
        }
    }

    #[inline]
    pub(crate) fn physical_index(&self, logical_row: usize) -> usize {
        match self {
            Self::I16(r) => r.get_physical_index(logical_row),
            Self::I32(r) => r.get_physical_index(logical_row),
            Self::I64(r) => r.get_physical_index(logical_row),
        }
    }

    #[inline]
    pub(crate) fn values(&self) -> &'a dyn Array {
        match self {
            Self::I16(r) => r.values().as_ref(),
            Self::I32(r) => r.values().as_ref(),
            Self::I64(r) => r.values().as_ref(),
        }
    }
}

/// Zero-copy borrowed string reader covering `Utf8`, `LargeUtf8`, `Utf8View`, `Dictionary`,
/// `RunEndEncoded`, and scalar string values.
pub(crate) enum StringColumnAccessor<'a> {
    Scalar {
        value: Option<&'a str>,
        len: usize,
    },
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Dictionary {
        keys: DictKeyView<'a>,
        values: Box<StringColumnAccessor<'a>>,
    },
    RunEndEncoded {
        runs: ReeIndexView<'a>,
        values: Box<StringColumnAccessor<'a>>,
        len: usize,
    },
}

impl<'a> StringColumnAccessor<'a> {
    #[inline]
    pub(crate) fn try_new(array: &'a dyn Array) -> Result<Self> {
        Self::try_from_array(array)
    }

    pub(crate) fn try_from_array(array: &'a dyn Array) -> Result<Self> {
        match array.data_type() {
            DataType::Utf8 => array
                .as_string_opt::<i32>()
                .map(Self::Utf8)
                .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected StringArray")),
            DataType::LargeUtf8 => array
                .as_string_opt::<i64>()
                .map(Self::LargeUtf8)
                .ok_or_else(|| {
                    datafusion_common::exec_datafusion_err!("expected LargeStringArray")
                }),
            DataType::Utf8View => array
                .as_string_view_opt()
                .map(Self::Utf8View)
                .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected StringViewArray")),
            DataType::Dictionary(key_type, _) => {
                let keys = DictKeyView::try_new(array, key_type)?;
                let values = Box::new(Self::try_from_array(keys.values())?);
                Ok(Self::Dictionary { keys, values })
            }
            DataType::RunEndEncoded(run_ends, _) => {
                let runs = ReeIndexView::try_new(array, run_ends.data_type())?;
                let values = Box::new(Self::try_from_array(runs.values())?);
                Ok(Self::RunEndEncoded {
                    runs,
                    values,
                    len: array.len(),
                })
            }
            other => exec_err!("expected string array, got {other}"),
        }
    }

    pub(crate) fn try_from_columnar(col: &'a ColumnarValue, number_rows: usize) -> Result<Self> {
        match col {
            ColumnarValue::Array(array) => Self::try_from_array(array.as_ref()),
            ColumnarValue::Scalar(scalar) => Ok(Self::Scalar {
                value: scalar_string_value(scalar)?,
                len: number_rows,
            }),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Scalar { len, .. } => *len,
            Self::Utf8(a) => a.len(),
            Self::LargeUtf8(a) => a.len(),
            Self::Utf8View(a) => a.len(),
            Self::Dictionary { keys, .. } => match keys {
                DictKeyView::I8(d) => d.len(),
                DictKeyView::I16(d) => d.len(),
                DictKeyView::I32(d) => d.len(),
                DictKeyView::I64(d) => d.len(),
                DictKeyView::U8(d) => d.len(),
                DictKeyView::U16(d) => d.len(),
                DictKeyView::U32(d) => d.len(),
                DictKeyView::U64(d) => d.len(),
            },
            Self::RunEndEncoded { len, .. } => *len,
        }
    }

    #[inline]
    pub(crate) fn value_at(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Scalar { value, len } => (row < *len).then_some(*value).flatten(),
            Self::Utf8(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
            Self::LargeUtf8(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
            Self::Utf8View(a) => (row < a.len() && a.is_valid(row)).then(|| a.value(row)),
            Self::Dictionary { keys, values } => {
                let k = keys.key_at(row)?;
                values.value_at(k)
            }
            Self::RunEndEncoded { runs, values, len } => {
                if row >= *len {
                    return None;
                }
                let phys = runs.physical_index(row);
                values.value_at(phys)
            }
        }
    }

    #[inline]
    pub(crate) fn is_null_at(&self, row: usize) -> bool {
        self.value_at(row).is_none()
    }

    /// Returns the dictionary values cardinality when `self` is a `Dictionary` column, enabling
    /// $O(1)$ key-indexed slot caching.
    #[inline]
    pub(crate) fn dict_values_len(&self) -> Option<usize> {
        match self {
            Self::Dictionary { values, .. } => Some(values.len()),
            _ => None,
        }
    }

    /// Returns `(dict_key_slot, value)` when `self` is a `Dictionary` column and row `row` is non-null.
    #[inline]
    pub(crate) fn dict_key_and_value(&self, row: usize) -> Option<(usize, &'a str)> {
        match self {
            Self::Dictionary { keys, values } => {
                let k = keys.key_at(row)?;
                let s = values.value_at(k)?;
                Some((k, s))
            }
            _ => None,
        }
    }
}

/// Zero-allocation per-batch parser cache combining:
/// 1. $O(1)$ `DictionaryArray` key-slot table when backed by a dictionary column;
/// 2. 1-slot byte-equality MRU register for consecutive identical strings;
/// 3. Bounded `64`-entry `HashMap<&'a str, usize>` for repeated dynamic metadata values.
pub(crate) struct StringMetadataCache<'a, V> {
    arena: Vec<V>,
    scratch: Option<V>,
    dict_slots: Option<Vec<Option<usize>>>,
    mru: Option<(&'a str, usize)>,
    map: HashMap<&'a str, usize>,
}

impl<'a, V> StringMetadataCache<'a, V> {
    const MAX_MAP_ENTRIES: usize = 64;

    pub(crate) fn new(accessor: &StringColumnAccessor<'a>) -> Self {
        let dict_cap = accessor.dict_values_len();
        Self {
            arena: Vec::with_capacity(dict_cap.unwrap_or(0).min(Self::MAX_MAP_ENTRIES)),
            scratch: None,
            dict_slots: dict_cap.map(|n| vec![None; n]),
            mru: None,
            map: HashMap::new(),
        }
    }

    #[inline]
    pub(crate) fn for_column(accessor: &StringColumnAccessor<'a>) -> Self {
        Self::new(accessor)
    }

    #[inline]
    pub(crate) fn get_or_try_parse(
        &mut self,
        accessor: &StringColumnAccessor<'a>,
        row: usize,
        mut parse_fn: impl FnMut(&'a str) -> Result<V>,
    ) -> Result<Option<&V>> {
        if let Some(slots) = self.dict_slots.as_mut() {
            let Some((key_idx, raw)) = accessor.dict_key_and_value(row) else {
                return Ok(None);
            };
            if let Some(Some(arena_idx)) = slots.get(key_idx).copied() {
                return Ok(self.arena.get(arena_idx));
            }
            let parsed = parse_fn(raw)?;
            let arena_idx = self.arena.len();
            self.arena.push(parsed);
            if let Some(slot) = slots.get_mut(key_idx) {
                *slot = Some(arena_idx);
            }
            return Ok(self.arena.get(arena_idx));
        }

        let Some(raw) = accessor.value_at(row) else {
            return Ok(None);
        };
        if let Some((last_key, arena_idx)) = self.mru
            && last_key.as_bytes() == raw.as_bytes()
        {
            return Ok(self.arena.get(arena_idx));
        }
        if let Some(&arena_idx) = self.map.get(raw) {
            self.mru = Some((raw, arena_idx));
            return Ok(self.arena.get(arena_idx));
        }
        let parsed = parse_fn(raw)?;
        if self.map.len() < Self::MAX_MAP_ENTRIES {
            let arena_idx = self.arena.len();
            self.arena.push(parsed);
            self.map.insert(raw, arena_idx);
            self.mru = Some((raw, arena_idx));
            return Ok(self.arena.get(arena_idx));
        }
        self.scratch = Some(parsed);
        Ok(self.scratch.as_ref())
    }

    #[inline]
    pub(crate) fn get_or_try_insert(
        &mut self,
        accessor: &StringColumnAccessor<'a>,
        row: usize,
        parse_fn: impl FnMut(&'a str) -> Result<V>,
    ) -> Result<&V> {
        self.get_or_try_parse(accessor, row, parse_fn)?
            .ok_or_else(|| datafusion_common::exec_datafusion_err!("unexpected null metadata row"))
    }
}
