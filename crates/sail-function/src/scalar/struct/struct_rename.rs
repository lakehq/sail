// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, DictionaryArray, FixedSizeListArray, GenericListViewArray,
    OffsetSizeTrait, PrimitiveArray, RunArray, StructArray, UInt64Array, downcast_integer,
    make_array, new_empty_array, new_null_array,
};
use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowNativeType, DataType, Field, FieldRef, Fields, Int16Type, Int32Type, Int64Type,
    RunEndIndexType,
};
use datafusion::arrow::util::display::FormatOptions;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::expr::{Cast, TryCast};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility, cast, lit, try_cast,
};
use sail_common_datafusion::array::encoding::unpack_encoded_array;
use sail_common_datafusion::data_type::{
    has_unique_field_names, list_element_field, struct_names_aligned_and_unique,
    struct_names_same_unique_set, unwrap_dictionary_and_ree,
};
use sail_common_datafusion::utils::scalar::scalar_from_array;

/// Returns whether two Arrow data types are compatible physical representations of
/// UTF-8 string or binary data that can be converted without changing logical values.
pub fn is_compatible_string_or_binary_storage(a: &DataType, b: &DataType) -> bool {
    matches!(
        (a, b),
        (
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) | (
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
    )
}

/// Spark-compatible "rename struct fields by position".
///
/// DataFusion only allows casting between structs that share at least one
/// field name. Spark allows positional casts between structs of matching arity
/// even when no names overlap (e.g. `CAST(struct(x, x) AS struct<f1:T, f2:T>)`).
///
/// This UDF takes a single input column and a target type (including nested
/// `Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `LargeListView`,
/// `Map`, and `Dictionary` containers) and returns the same underlying values
/// with nested field definitions rewritten positionally to match the target,
/// normalizing compatible string/binary leaf storage (`Utf8`/`LargeUtf8`/`Utf8View`
/// and `Binary`/`LargeBinary`/`BinaryView`) when needed. When the input type
/// already matches `target_type` and `prepare_for_cast` is false, it returns the
/// input value directly without copying. If general leaf type casts are needed,
/// callers wrap the result in a regular CAST after the rename. An optional boolean
/// literal prepares hidden nested storage for a subsequent strict cast. Ordinary
/// rename callers do not request this extra work.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StructRename {
    signature: Signature,
    target_type: DataType,
    target_metadata: BTreeMap<String, String>,
}

impl StructRename {
    pub fn new(target_type: DataType) -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
            target_type,
            target_metadata: BTreeMap::new(),
        }
    }

    pub fn with_target_metadata<I, K, V>(mut self, metadata: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.target_metadata = metadata
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        self
    }

    pub fn target_type(&self) -> &DataType {
        &self.target_type
    }

    pub fn target_metadata(&self) -> &BTreeMap<String, String> {
        &self.target_metadata
    }
}

impl ScalarUDFImpl for StructRename {
    fn name(&self) -> &str {
        "spark_struct_rename"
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
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        let field = Field::new(self.name(), self.target_type.clone(), nullable);
        let field = if self.target_metadata.is_empty() {
            field
        } else {
            field.with_metadata(self.target_metadata.clone())
        };
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (input, prepare_for_cast) = match args.args.as_slice() {
            [input] => (input, false),
            [
                input,
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(prepare))),
            ] => (input, *prepare),
            _ => {
                return exec_err!(
                    "spark_struct_rename expects an input and an optional boolean literal"
                );
            }
        };
        if !prepare_for_cast && input.data_type() == self.target_type {
            return Ok(input.clone());
        }
        let arr = input.to_array(args.number_rows)?;
        let renamed = rename_positionally(&arr, &self.target_type, prepare_for_cast)?;
        Ok(ColumnarValue::Array(renamed))
    }
}

/// Recursively rebuild `arr` so that nested container fields match `target_type`
/// positionally, converting compatible string/binary leaf storage when needed.
fn rename_positionally(
    arr: &ArrayRef,
    target_type: &DataType,
    prepare_for_cast: bool,
) -> Result<ArrayRef> {
    // Taking the visible rows removes hidden child values from null and sliced parents.
    let visible;
    let arr = if prepare_for_cast && has_hidden_children(arr) {
        let indices =
            UInt64Array::from_iter((0..arr.len()).map(|i| arr.is_valid(i).then_some(i as u64)));
        visible = datafusion::arrow::compute::take(arr.as_ref(), &indices, None)?;
        &visible
    } else {
        arr
    };
    match (arr.data_type(), target_type) {
        (source_type, target_type) if !prepare_for_cast && source_type == target_type => {
            Ok(Arc::clone(arr))
        }
        (DataType::Struct(src_fields), DataType::Struct(tgt_fields)) => {
            if src_fields.len() != tgt_fields.len() {
                return exec_err!(
                    "spark_struct_rename: struct field count mismatch: {} vs {}",
                    src_fields.len(),
                    tgt_fields.len()
                );
            }
            let src = arr.as_struct();
            let new_columns: Vec<ArrayRef> = src
                .columns()
                .iter()
                .zip(tgt_fields.iter())
                .map(|(c, tgt)| rename_positionally(c, tgt.data_type(), prepare_for_cast))
                .collect::<Result<_>>()?;
            let new_fields: Fields = tgt_fields
                .iter()
                .zip(new_columns.iter())
                .map(|(target_field, column)| {
                    Arc::new(
                        target_field
                            .as_ref()
                            .clone()
                            .with_data_type(column.data_type().clone()),
                    )
                })
                .collect();
            let renamed = StructArray::try_new_with_length(
                new_fields,
                new_columns,
                src.nulls().cloned(),
                src.len(),
            )?;
            Ok(Arc::new(renamed))
        }
        (DataType::List(src_field), DataType::List(tgt_field)) => {
            rename_list::<i32>(arr, src_field, tgt_field, prepare_for_cast)
        }
        (DataType::LargeList(src_field), DataType::LargeList(tgt_field)) => {
            rename_list::<i64>(arr, src_field, tgt_field, prepare_for_cast)
        }
        (DataType::FixedSizeList(_, src_size), DataType::FixedSizeList(tgt_field, tgt_size)) => {
            if src_size != tgt_size {
                return exec_err!(
                    "spark_struct_rename: fixed-size list length mismatch: {} vs {}",
                    src_size,
                    tgt_size
                );
            }
            let src = arr
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "spark_struct_rename: expected FixedSizeListArray".to_string(),
                    )
                })?;
            let new_values =
                rename_positionally(src.values(), tgt_field.data_type(), prepare_for_cast)?;
            let new_field = Arc::new(
                tgt_field
                    .as_ref()
                    .clone()
                    .with_data_type(new_values.data_type().clone()),
            );
            let renamed = FixedSizeListArray::try_new_with_length(
                new_field,
                *tgt_size,
                new_values,
                src.nulls().cloned(),
                src.len(),
            )?;
            Ok(Arc::new(renamed))
        }
        (DataType::Map(src_entry, src_sorted), DataType::Map(tgt_entry, tgt_sorted)) => {
            if src_sorted != tgt_sorted {
                return exec_err!(
                    "spark_struct_rename: map sortedness mismatch: {} vs {}",
                    src_sorted,
                    tgt_sorted
                );
            }
            let compacted;
            let src = if let DataType::Struct(src_kv) = src_entry.data_type()
                && let [sk, sv] = src_kv.as_ref()
                && sk.data_type().is_null()
                && sv.data_type().is_null()
                && !arr.as_map().entries().is_empty()
            {
                let indices = UInt64Array::from_iter(
                    (0..arr.len()).map(|i| arr.is_valid(i).then_some(i as u64)),
                );
                compacted = datafusion::arrow::compute::take(arr.as_ref(), &indices, None)?;
                compacted.as_map()
            } else {
                arr.as_map()
            };
            // Maps are list-of-struct under the hood; recurse into the entries struct.
            let entries = src.entries();
            let new_entries_arr = rename_positionally(
                &(Arc::new(entries.clone()) as ArrayRef),
                tgt_entry.data_type(),
                prepare_for_cast,
            )?;
            let new_entries_struct = new_entries_arr
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "spark_struct_rename: map entries must be Struct".to_string(),
                    )
                })?;
            let new_entry_field = Arc::new(
                tgt_entry
                    .as_ref()
                    .clone()
                    .with_data_type(new_entries_struct.data_type().clone()),
            );
            let renamed = datafusion::arrow::array::MapArray::try_new(
                new_entry_field,
                src.offsets().clone(),
                new_entries_struct.clone(),
                src.nulls().cloned(),
                *tgt_sorted,
            )?;
            Ok(Arc::new(renamed))
        }
        (DataType::ListView(_), DataType::ListView(tgt_field)) => {
            rename_list_view::<i32>(arr, tgt_field, prepare_for_cast)
        }
        (DataType::LargeListView(_), DataType::LargeListView(tgt_field)) => {
            rename_list_view::<i64>(arr, tgt_field, prepare_for_cast)
        }
        (DataType::Dictionary(src_key, _), DataType::Dictionary(tgt_key, tgt_val)) => {
            if src_key != tgt_key {
                return exec_err!(
                    "spark_struct_rename: dictionary key type mismatch: {src_key} vs {tgt_key}"
                );
            }
            macro_rules! rename_dict {
                ($k:ty) => {{
                    let src = arr
                        .as_any()
                        .downcast_ref::<DictionaryArray<$k>>()
                        .ok_or_else(|| {
                            datafusion_common::DataFusionError::Internal(
                                "spark_struct_rename: expected DictionaryArray".to_string(),
                            )
                        })?;
                    if prepare_for_cast {
                        let occ = src.occupancy();
                        let used = occ.count_set_bits();
                        if used < src.values().len() {
                            type KeyNative =
                                <$k as datafusion::arrow::datatypes::ArrowPrimitiveType>::Native;
                            let mut keep_indices = Vec::with_capacity(used);
                            let mut remap = vec![KeyNative::default(); src.values().len()];
                            for old_idx in occ.set_indices() {
                                let new_idx = keep_indices.len();
                                if let Some(slot) = remap.get_mut(old_idx) {
                                    *slot = KeyNative::usize_as(new_idx);
                                }
                                keep_indices.push(old_idx as u64);
                            }
                            let compacted_values = datafusion::arrow::compute::take(
                                src.values().as_ref(),
                                &UInt64Array::from(keep_indices),
                                None,
                            )?;
                            let new_keys = src
                                .keys()
                                .unary(|k| remap.get(k.as_usize()).copied().unwrap_or_default());
                            let new_values =
                                rename_positionally(&compacted_values, tgt_val, prepare_for_cast)?;
                            return Ok(Arc::new(DictionaryArray::<$k>::try_new(
                                new_keys, new_values,
                            )?) as ArrayRef);
                        }
                    }
                    let new_values = rename_positionally(src.values(), tgt_val, prepare_for_cast)?;
                    Ok(Arc::new(DictionaryArray::<$k>::try_new(
                        src.keys().clone(),
                        new_values,
                    )?) as ArrayRef)
                }};
            }
            downcast_integer! {
                src_key.as_ref() => (rename_dict),
                other => exec_err!("spark_struct_rename: unsupported dictionary key type: {other}")
            }
        }
        (DataType::Dictionary(_, _), target_type) => {
            let unpacked = unpack_encoded_array(arr)?;
            rename_positionally(&unpacked, target_type, prepare_for_cast)
        }
        (DataType::RunEndEncoded(src_re, _), DataType::RunEndEncoded(tgt_re, tgt_val)) => {
            if src_re.data_type() != tgt_re.data_type() {
                return exec_err!(
                    "spark_struct_rename: run_ends type mismatch: {} vs {}",
                    src_re.data_type(),
                    tgt_re.data_type()
                );
            }
            match src_re.data_type() {
                DataType::Int16 => {
                    rename_run_array::<Int16Type>(arr, tgt_re, tgt_val, prepare_for_cast)
                }
                DataType::Int32 => {
                    rename_run_array::<Int32Type>(arr, tgt_re, tgt_val, prepare_for_cast)
                }
                DataType::Int64 => {
                    rename_run_array::<Int64Type>(arr, tgt_re, tgt_val, prepare_for_cast)
                }
                other => exec_err!("spark_struct_rename: unsupported run_ends type: {other}"),
            }
        }
        (DataType::RunEndEncoded(_, _), target_type) => {
            let unpacked = unpack_encoded_array(arr)?;
            rename_positionally(&unpacked, target_type, prepare_for_cast)
        }
        (source_type, target_type) if source_type == target_type => Ok(Arc::clone(arr)),
        (DataType::Null, target_type) => {
            if arr.is_empty() {
                Ok(new_empty_array(target_type))
            } else {
                Ok(new_null_array(target_type, arr.len()))
            }
        }
        (source_type, target_type)
            if is_compatible_string_or_binary_storage(source_type, target_type) =>
        {
            const STRICT_CAST_OPTIONS: CastOptions<'static> = CastOptions {
                safe: false,
                format_options: FormatOptions::new(),
            };
            Ok(cast_with_options(arr, target_type, &STRICT_CAST_OPTIONS)?)
        }
        (source_type, target_type) => {
            exec_err!("spark_struct_rename: leaf type mismatch: {source_type} vs {target_type}")
        }
    }
}

fn rename_run_array<K: RunEndIndexType>(
    arr: &ArrayRef,
    tgt_run_ends: &FieldRef,
    tgt_val: &FieldRef,
    prepare_for_cast: bool,
) -> Result<ArrayRef> {
    let src = arr.as_any().downcast_ref::<RunArray<K>>().ok_or_else(|| {
        datafusion_common::DataFusionError::Internal(
            "spark_struct_rename: expected RunArray".to_string(),
        )
    })?;
    let new_values =
        rename_positionally(&src.values_slice(), tgt_val.data_type(), prepare_for_cast)?;
    let run_ends = PrimitiveArray::<K>::from_iter_values(src.run_ends().sliced_values());
    let new_run = RunArray::<K>::try_new(&run_ends, new_values.as_ref())?;
    let desired_val = Arc::new(
        tgt_val
            .as_ref()
            .clone()
            .with_data_type(new_values.data_type().clone()),
    );
    let desired_dt = DataType::RunEndEncoded(Arc::clone(tgt_run_ends), desired_val);
    if new_run.data_type() == &desired_dt {
        Ok(Arc::new(new_run))
    } else {
        let data = new_run
            .into_data()
            .into_builder()
            .data_type(desired_dt)
            .build()?;
        Ok(make_array(data))
    }
}

fn rename_list<O: OffsetSizeTrait>(
    arr: &ArrayRef,
    src_field: &FieldRef,
    tgt_field: &FieldRef,
    prepare_for_cast: bool,
) -> Result<ArrayRef> {
    let compacted;
    let src = if src_field.data_type().is_null()
        && !tgt_field.is_nullable()
        && !arr.as_list::<O>().values().is_empty()
    {
        let indices =
            UInt64Array::from_iter((0..arr.len()).map(|i| arr.is_valid(i).then_some(i as u64)));
        compacted = datafusion::arrow::compute::take(arr.as_ref(), &indices, None)?;
        compacted.as_list::<O>()
    } else {
        arr.as_list::<O>()
    };
    let new_values = rename_positionally(src.values(), tgt_field.data_type(), prepare_for_cast)?;
    let new_field = Arc::new(
        tgt_field
            .as_ref()
            .clone()
            .with_data_type(new_values.data_type().clone()),
    );
    let renamed = datafusion::arrow::array::GenericListArray::<O>::try_new(
        new_field,
        src.offsets().clone(),
        new_values,
        src.nulls().cloned(),
    )?;
    Ok(Arc::new(renamed))
}

fn rename_list_view<O: OffsetSizeTrait>(
    arr: &ArrayRef,
    tgt_field: &FieldRef,
    prepare_for_cast: bool,
) -> Result<ArrayRef> {
    let src = arr.as_list_view::<O>();
    let (offsets, sizes, values) = if prepare_for_cast {
        let mut new_offsets = Vec::with_capacity(src.len());
        let mut new_sizes = Vec::with_capacity(src.len());
        let mut gather_indices = Vec::new();
        let values_len = src.values().len();
        for i in 0..src.len() {
            if src.is_valid(i) {
                let off = src.value_offset(i).as_usize();
                let sz = src.value_size(i).as_usize();
                let cur = O::from_usize(gather_indices.len()).ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "spark_struct_rename: ListView compacted offset overflow".to_string(),
                    )
                })?;
                new_offsets.push(cur);
                new_sizes.push(src.value_size(i));
                let end = off.saturating_add(sz).min(values_len);
                gather_indices.extend((off..end).map(|j| j as u64));
            } else {
                new_offsets.push(O::zero());
                new_sizes.push(O::zero());
            }
        }
        let compacted_values = datafusion::arrow::compute::take(
            src.values().as_ref(),
            &UInt64Array::from(gather_indices),
            None,
        )?;
        (
            ScalarBuffer::from(new_offsets),
            ScalarBuffer::from(new_sizes),
            compacted_values,
        )
    } else {
        (
            src.offsets().clone(),
            src.sizes().clone(),
            Arc::clone(src.values()),
        )
    };
    let new_values = rename_positionally(&values, tgt_field.data_type(), prepare_for_cast)?;
    let new_field = Arc::new(
        tgt_field
            .as_ref()
            .clone()
            .with_data_type(new_values.data_type().clone()),
    );
    let renamed = GenericListViewArray::<O>::try_new(
        new_field,
        offsets,
        sizes,
        new_values,
        src.nulls().cloned(),
    )?;
    Ok(Arc::new(renamed))
}

fn has_hidden_children(arr: &ArrayRef) -> bool {
    fn uses_all_values<O: OffsetSizeTrait>(offsets: &OffsetBuffer<O>, len: usize) -> bool {
        offsets.first().as_usize() == 0 && offsets.last().as_usize() == len
    }

    if arr.null_count() > 0 && arr.data_type().is_nested() {
        return true;
    }
    match arr.data_type() {
        DataType::List(_) => {
            let list = arr.as_list::<i32>();
            !uses_all_values(list.offsets(), list.values().len())
        }
        DataType::LargeList(_) => {
            let list = arr.as_list::<i64>();
            !uses_all_values(list.offsets(), list.values().len())
        }
        DataType::Map(_, _) => {
            let map = arr.as_map();
            !uses_all_values(map.offsets(), map.entries().len())
        }
        _ => false,
    }
}

fn data_type_contains_struct(dt: &DataType) -> bool {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Struct(_) | DataType::Map(..) => true,
        other => {
            list_element_field(other).is_some_and(|f| data_type_contains_struct(f.data_type()))
        }
    }
}

fn is_encoded_to_unencoded_struct_cast(from: &DataType, to: &DataType) -> bool {
    let incompatible_encoding = match (from, to) {
        (DataType::Dictionary(..), DataType::Dictionary(..)) => false,
        (DataType::RunEndEncoded(..), DataType::RunEndEncoded(..)) => false,
        (DataType::Dictionary(..) | DataType::RunEndEncoded(..), _) => true,
        _ => false,
    };
    incompatible_encoding && data_type_contains_struct(to)
}

fn all_nested_structs_native_castable(
    from: &DataType,
    to: &DataType,
    allow_reorder_by_name: bool,
) -> bool {
    all_nested_structs_native_castable_inner(from, to, allow_reorder_by_name, false)
}

fn all_nested_structs_native_castable_inner(
    from: &DataType,
    to: &DataType,
    mut allow_reorder_by_name: bool,
    inside_nested: bool,
) -> bool {
    if is_encoded_to_unencoded_struct_cast(from, to) {
        if inside_nested {
            return false;
        }
        // DataFusion's `requires_nested_struct_cast` is `false` when `from` is `Dictionary` or
        // `RunEndEncoded`, so Arrow unpacks and casts `Struct` fields positionally rather than by name.
        allow_reorder_by_name = false;
    }
    if let (DataType::Dictionary(_, a), DataType::Dictionary(_, b)) = (from, to) {
        return all_nested_structs_native_castable_inner(
            a,
            b,
            allow_reorder_by_name,
            inside_nested,
        );
    }
    if let (DataType::RunEndEncoded(_, a), DataType::RunEndEncoded(_, b)) = (from, to) {
        return all_nested_structs_native_castable_inner(
            a.data_type(),
            b.data_type(),
            allow_reorder_by_name,
            inside_nested,
        );
    }
    match (
        unwrap_dictionary_and_ree(from),
        unwrap_dictionary_and_ree(to),
    ) {
        (DataType::Struct(a), DataType::Struct(b)) => {
            if !allow_reorder_by_name || struct_names_aligned_and_unique(a, b) {
                struct_names_aligned_and_unique(a, b)
                    && a.iter().zip(b.iter()).all(|(fa, fb)| {
                        all_nested_structs_native_castable_inner(
                            fa.data_type(),
                            fb.data_type(),
                            allow_reorder_by_name,
                            true,
                        )
                    })
            } else if struct_names_same_unique_set(a, b) {
                let b_by_name: BTreeMap<&str, &FieldRef> =
                    b.iter().map(|f| (f.name().as_str(), f)).collect();
                a.iter().all(|fa| {
                    b_by_name.get(fa.name().as_str()).is_some_and(|fb| {
                        all_nested_structs_native_castable_inner(
                            fa.data_type(),
                            fb.data_type(),
                            allow_reorder_by_name,
                            true,
                        )
                    })
                })
            } else {
                false
            }
        }
        (DataType::Struct(_), _) | (_, DataType::Struct(_)) => false,
        (from_list, to_list)
            if let (Some(a), Some(b)) =
                (list_element_field(from_list), list_element_field(to_list)) =>
        {
            all_nested_structs_native_castable_inner(
                a.data_type(),
                b.data_type(),
                allow_reorder_by_name,
                true,
            )
        }
        (DataType::Map(a, a_sorted), DataType::Map(b, b_sorted)) => {
            if let (DataType::Struct(akv), DataType::Struct(bkv)) = (a.data_type(), b.data_type())
                && let ([ak, av], [bk, bv]) = (akv.as_ref(), bkv.as_ref())
            {
                a_sorted == b_sorted
                    && all_nested_structs_native_castable_inner(
                        ak.data_type(),
                        bk.data_type(),
                        allow_reorder_by_name,
                        true,
                    )
                    && all_nested_structs_native_castable_inner(
                        av.data_type(),
                        bv.data_type(),
                        allow_reorder_by_name,
                        true,
                    )
            } else {
                a_sorted == b_sorted
                    && all_nested_structs_native_castable_inner(
                        a.data_type(),
                        b.data_type(),
                        allow_reorder_by_name,
                        true,
                    )
            }
        }
        _ => true,
    }
}

/// Returns `true` when every `Struct` pair at matching nesting positions has identical,
/// unique field names (and neither side introduces a `Struct` where the other does not).
pub fn all_nested_structs_aligned_and_unique(from: &DataType, to: &DataType) -> bool {
    all_nested_structs_native_castable(from, to, false)
}

/// Returns `true` when Arrow's native name-based `cast` can coerce `from` to `to` directly without
/// `StructRename` (i.e. every `Struct` pair shares the exact same unique field name set, whether
/// aligned or reordered).
pub fn all_nested_structs_coercible_by_name(from: &DataType, to: &DataType) -> bool {
    all_nested_structs_native_castable(from, to, true)
}

/// Replaces duplicate struct field names at any nesting level with temporary unique positional
/// names so Arrow's name-based struct `cast` preserves every field independently.
pub fn unique_struct_field_names(data_type: &DataType) -> DataType {
    let nested = |field: &FieldRef| {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(unique_struct_field_names(field.data_type())),
        )
    };
    match data_type {
        DataType::Struct(fields) => {
            let mut names = HashSet::with_capacity(fields.len());
            let duplicate = fields
                .iter()
                .any(|field| !names.insert(field.name().as_str()));
            DataType::Struct(
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| {
                        let field = nested(field);
                        if duplicate {
                            Arc::new(
                                field
                                    .as_ref()
                                    .clone()
                                    .with_name(format!("__sail_cast_{index}")),
                            )
                        } else {
                            field
                        }
                    })
                    .collect(),
            )
        }
        DataType::List(field) => DataType::List(nested(field)),
        DataType::LargeList(field) => DataType::LargeList(nested(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(nested(field), *size),
        DataType::ListView(field) => DataType::ListView(nested(field)),
        DataType::LargeListView(field) => DataType::LargeListView(nested(field)),
        DataType::Map(field, sorted) => DataType::Map(nested(field), *sorted),
        DataType::Dictionary(key, val) => {
            DataType::Dictionary(key.clone(), Box::new(unique_struct_field_names(val)))
        }
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), nested(values))
        }
        _ => data_type.clone(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StructCastMode {
    Positional,
    Coercion,
}

/// Builds a target type carrying the field names from `to` while retaining the physical leaf
/// types, container encodings, child nullability, and child metadata from `from`.
pub fn build_rename_target_type(from: &DataType, to: &DataType) -> DataType {
    build_rename_target_type_with_mode(from, to, to, StructCastMode::Positional)
}

fn build_rename_target_type_with_mode(
    from: &DataType,
    orig_to: &DataType,
    unique_to: &DataType,
    mode: StructCastMode,
) -> DataType {
    let rebuild_child = |src: &FieldRef,
                         orig_tgt: &FieldRef,
                         uniq_tgt: &FieldRef,
                         name: &str,
                         promote_nullable: bool| {
        let child_dt = build_rename_target_type_with_mode(
            src.data_type(),
            orig_tgt.data_type(),
            uniq_tgt.data_type(),
            mode,
        );
        let nullable = src.is_nullable()
            || (promote_nullable
                && !matches!(
                    child_dt,
                    DataType::Dictionary(..) | DataType::RunEndEncoded(..)
                )
                && sail_common_datafusion::data_type::unpacked_values_nullable(src.data_type()));
        Arc::new(Field::new(name, child_dt, nullable).with_metadata(src.metadata().clone()))
    };
    match (from, orig_to, unique_to) {
        (
            DataType::Dictionary(k, src_val),
            DataType::Dictionary(_, orig_tgt_val),
            DataType::Dictionary(_, uniq_tgt_val),
        ) => DataType::Dictionary(
            k.clone(),
            Box::new(build_rename_target_type_with_mode(
                src_val,
                orig_tgt_val,
                uniq_tgt_val,
                mode,
            )),
        ),
        (DataType::Dictionary(_, src_val), orig_tgt, uniq_tgt)
            if data_type_contains_struct(orig_tgt) =>
        {
            build_rename_target_type_with_mode(src_val, orig_tgt, uniq_tgt, mode)
        }
        (DataType::Dictionary(k, src_val), orig_tgt, uniq_tgt) => DataType::Dictionary(
            k.clone(),
            Box::new(build_rename_target_type_with_mode(
                src_val, orig_tgt, uniq_tgt, mode,
            )),
        ),
        (
            DataType::RunEndEncoded(re, src_val),
            DataType::RunEndEncoded(_, orig_tgt_val),
            DataType::RunEndEncoded(_, uniq_tgt_val),
        ) => DataType::RunEndEncoded(
            Arc::clone(re),
            rebuild_child(
                src_val,
                orig_tgt_val,
                uniq_tgt_val,
                uniq_tgt_val.name(),
                true,
            ),
        ),
        (DataType::RunEndEncoded(_, src_val), orig_tgt, uniq_tgt)
            if data_type_contains_struct(orig_tgt) =>
        {
            build_rename_target_type_with_mode(src_val.data_type(), orig_tgt, uniq_tgt, mode)
        }
        (DataType::RunEndEncoded(re, src_val), orig_tgt, uniq_tgt) => {
            DataType::RunEndEncoded(
                Arc::clone(re),
                Arc::new(src_val.as_ref().clone().with_data_type(
                    build_rename_target_type_with_mode(
                        src_val.data_type(),
                        orig_tgt,
                        uniq_tgt,
                        mode,
                    ),
                )),
            )
        }
        (src, DataType::Dictionary(_, orig_tgt_val), DataType::Dictionary(_, uniq_tgt_val))
            if mode == StructCastMode::Coercion =>
        {
            build_rename_target_type_with_mode(src, orig_tgt_val, uniq_tgt_val, mode)
        }
        (
            src,
            DataType::RunEndEncoded(_, orig_tgt_val),
            DataType::RunEndEncoded(_, uniq_tgt_val),
        ) if mode == StructCastMode::Coercion => build_rename_target_type_with_mode(
            src,
            orig_tgt_val.data_type(),
            uniq_tgt_val.data_type(),
            mode,
        ),
        (
            DataType::Struct(src_fields),
            DataType::Struct(orig_tgt_fields),
            DataType::Struct(uniq_tgt_fields),
        ) if src_fields.len() == orig_tgt_fields.len()
            && orig_tgt_fields.len() == uniq_tgt_fields.len() =>
        {
            if mode == StructCastMode::Coercion
                && struct_names_same_unique_set(src_fields, orig_tgt_fields)
            {
                let tgt_by_name: BTreeMap<&str, (&FieldRef, &FieldRef)> = orig_tgt_fields
                    .iter()
                    .zip(uniq_tgt_fields.iter())
                    .map(|(orig_f, uniq_f)| (orig_f.name().as_str(), (orig_f, uniq_f)))
                    .collect();
                DataType::Struct(
                    src_fields
                        .iter()
                        .map(|src_f| match tgt_by_name.get(src_f.name().as_str()) {
                            Some((orig_tgt_f, uniq_tgt_f)) => {
                                rebuild_child(src_f, orig_tgt_f, uniq_tgt_f, src_f.name(), true)
                            }
                            None => Arc::clone(src_f),
                        })
                        .collect(),
                )
            } else {
                DataType::Struct(
                    src_fields
                        .iter()
                        .zip(orig_tgt_fields.iter().zip(uniq_tgt_fields.iter()))
                        .map(|(src_f, (orig_tgt_f, uniq_tgt_f))| {
                            rebuild_child(src_f, orig_tgt_f, uniq_tgt_f, uniq_tgt_f.name(), true)
                        })
                        .collect(),
                )
            }
        }
        (DataType::List(src), orig_to_list, uniq_to_list)
            if let (Some(orig_tgt), Some(uniq_tgt)) = (
                list_element_field(orig_to_list),
                list_element_field(uniq_to_list),
            ) =>
        {
            DataType::List(rebuild_child(
                src,
                orig_tgt,
                uniq_tgt,
                uniq_tgt.name(),
                true,
            ))
        }
        (DataType::LargeList(src), orig_to_list, uniq_to_list)
            if let (Some(orig_tgt), Some(uniq_tgt)) = (
                list_element_field(orig_to_list),
                list_element_field(uniq_to_list),
            ) =>
        {
            DataType::LargeList(rebuild_child(
                src,
                orig_tgt,
                uniq_tgt,
                uniq_tgt.name(),
                true,
            ))
        }
        (DataType::FixedSizeList(src, sa), orig_to_list, uniq_to_list)
            if let (Some(orig_tgt), Some(uniq_tgt)) = (
                list_element_field(orig_to_list),
                list_element_field(uniq_to_list),
            ) =>
        {
            DataType::FixedSizeList(
                rebuild_child(src, orig_tgt, uniq_tgt, uniq_tgt.name(), true),
                *sa,
            )
        }
        (DataType::ListView(src), orig_to_list, uniq_to_list)
            if let (Some(orig_tgt), Some(uniq_tgt)) = (
                list_element_field(orig_to_list),
                list_element_field(uniq_to_list),
            ) =>
        {
            DataType::ListView(rebuild_child(
                src,
                orig_tgt,
                uniq_tgt,
                uniq_tgt.name(),
                true,
            ))
        }
        (DataType::LargeListView(src), orig_to_list, uniq_to_list)
            if let (Some(orig_tgt), Some(uniq_tgt)) = (
                list_element_field(orig_to_list),
                list_element_field(uniq_to_list),
            ) =>
        {
            DataType::LargeListView(rebuild_child(
                src,
                orig_tgt,
                uniq_tgt,
                uniq_tgt.name(),
                true,
            ))
        }
        (DataType::Map(src, sorted), DataType::Map(orig_tgt, _), DataType::Map(uniq_tgt, _)) => {
            if let (DataType::Struct(src_kv), DataType::Struct(orig_kv), DataType::Struct(uniq_kv)) =
                (src.data_type(), orig_tgt.data_type(), uniq_tgt.data_type())
                && let ([sk, sv], [ok, ov], [uk, uv]) =
                    (src_kv.as_ref(), orig_kv.as_ref(), uniq_kv.as_ref())
            {
                if sk.data_type().is_null()
                    && sv.data_type().is_null()
                    && (data_type_contains_struct(ok.data_type())
                        || data_type_contains_struct(ov.data_type()))
                {
                    return DataType::Map(Arc::clone(uniq_tgt), *sorted);
                }
                let new_entries_dt = DataType::Struct(
                    vec![
                        rebuild_child(sk, ok, uk, uk.name(), false),
                        rebuild_child(sv, ov, uv, uv.name(), true),
                    ]
                    .into(),
                );
                let new_entries = Arc::new(
                    Field::new(uniq_tgt.name(), new_entries_dt, src.is_nullable())
                        .with_metadata(src.metadata().clone()),
                );
                DataType::Map(new_entries, *sorted)
            } else {
                DataType::Map(
                    rebuild_child(src, orig_tgt, uniq_tgt, uniq_tgt.name(), true),
                    *sorted,
                )
            }
        }
        _ => from.clone(),
    }
}

fn emit_cast_field(expr: Expr, field: FieldRef, is_try: bool) -> Expr {
    if is_try {
        Expr::TryCast(TryCast::new_from_field(Box::new(expr), field))
    } else {
        Expr::Cast(Cast::new_from_field(Box::new(expr), field))
    }
}

fn cast_struct_with_mode(
    expr: Expr,
    from: &DataType,
    to: &DataType,
    target_field: Option<&FieldRef>,
    is_try: bool,
    mode: StructCastMode,
) -> Expr {
    let unique_to = unique_struct_field_names(to);
    let has_duplicate_names = &unique_to != to;
    let renamed_type = match mode {
        StructCastMode::Positional => {
            build_rename_target_type_with_mode(from, &unique_to, &unique_to, mode)
        }
        StructCastMode::Coercion => build_rename_target_type_with_mode(from, to, &unique_to, mode),
    };

    let rename_to_target = |expr: Expr| {
        let mut rename = StructRename::new(to.clone());
        if let Some(tf) = target_field
            && !tf.metadata().is_empty()
        {
            rename = rename.with_target_metadata(tf.metadata());
        }
        ScalarUDF::new_from_impl(rename).call(vec![expr])
    };

    if renamed_type == unique_to {
        if has_duplicate_names {
            return if from != to || target_field.is_some() {
                rename_to_target(expr)
            } else {
                expr
            };
        }
        let renamed = if from != to {
            ScalarUDF::new_from_impl(StructRename::new(to.clone())).call(vec![expr])
        } else {
            expr
        };
        return match target_field {
            Some(tf) if !tf.metadata().is_empty() => {
                emit_cast_field(renamed, Arc::clone(tf), is_try)
            }
            _ => renamed,
        };
    }

    let prepare_for_cast = has_duplicate_names && !from.is_null();
    let renamed = if &renamed_type != from || prepare_for_cast {
        let arguments = if prepare_for_cast {
            vec![expr, lit(true)]
        } else {
            vec![expr]
        };
        ScalarUDF::new_from_impl(StructRename::new(renamed_type)).call(arguments)
    } else {
        expr
    };

    let converted = match (target_field, has_duplicate_names) {
        (Some(tf), false) => emit_cast_field(renamed, Arc::clone(tf), is_try),
        _ if is_try => try_cast(renamed, unique_to),
        _ => cast(renamed, unique_to),
    };

    if has_duplicate_names {
        rename_to_target(converted)
    } else {
        converted
    }
}

/// Casts `expr` from `from` to `to` positionally across nested `Struct` containers, using
/// temporary unique field names during Arrow's name-based `cast` when `to` repeats field names.
pub fn cast_struct_positionally(expr: Expr, from: &DataType, to: &DataType, is_try: bool) -> Expr {
    cast_struct_with_mode(expr, from, to, None, is_try, StructCastMode::Positional)
}

/// Returns whether `from` can be coerced to `to` via [`cast_struct_for_coercion`] (requiring
/// matching field counts and Arrow-castable child types after positional/by-name alignment).
pub fn can_cast_struct_for_coercion(from: &DataType, to: &DataType) -> bool {
    let unique_to = unique_struct_field_names(to);
    let renamed_type =
        build_rename_target_type_with_mode(from, to, &unique_to, StructCastMode::Coercion);
    can_cast_types(&renamed_type, &unique_to)
}

/// Rewrites nested container field metadata and nullability of a [`ScalarValue`] in-place at
/// compile time when `scalar.data_type()` and `target_type` have compatible physical storage.
pub fn retype_scalar_nested_fields(
    scalar: &ScalarValue,
    target_type: &DataType,
) -> Result<ScalarValue> {
    let arr = scalar.to_array_of_size(1)?;
    let renamed = rename_positionally(&arr, target_type, false)?;
    scalar_from_array(&renamed, 0)
}

/// Unpacks any top-level or nested `Dictionary` or `RunEndEncoded` containers in `from` that wrap
/// a `Struct` (or container of `Struct`) where `to` has an unencoded target type, preserving all
/// struct field names and counts from `from` so a subsequent name-based `Expr::Cast` (including
/// `df.to(schema)` schema evolution) never hits DataFusion's `cast_struct_column` encoding
/// limitation or falls back to raw positional Arrow struct casts.
pub fn unpack_nested_encoded_structs_for_target(
    expr: Expr,
    from: &DataType,
    to: &DataType,
) -> (Expr, DataType) {
    let unpacked_type = unpacked_source_struct_type_for_target(from, to).0;
    if &unpacked_type == from {
        (expr, from.clone())
    } else {
        let renamed =
            ScalarUDF::new_from_impl(StructRename::new(unpacked_type.clone())).call(vec![expr]);
        (renamed, unpacked_type)
    }
}

fn unpacked_source_struct_type_for_target(from: &DataType, to: &DataType) -> (DataType, bool) {
    let unpack_field = |src: &FieldRef, tgt: &DataType, promote: bool| {
        let (child_dt, unpacked) = unpacked_source_struct_type_for_target(src.data_type(), tgt);
        let nullable = src.is_nullable()
            || (promote
                && unpacked
                && !matches!(
                    child_dt,
                    DataType::Dictionary(..) | DataType::RunEndEncoded(..)
                )
                && sail_common_datafusion::data_type::unpacked_values_nullable(src.data_type()));
        Arc::new(
            src.as_ref()
                .clone()
                .with_data_type(child_dt)
                .with_nullable(nullable),
        )
    };
    if is_encoded_to_unencoded_struct_cast(from, to) {
        let leaf = unwrap_dictionary_and_ree(from);
        let (inner, _) = unpacked_source_struct_type_for_target(leaf, to);
        return (inner, true);
    }
    match (from, to) {
        (DataType::Dictionary(k, sv), DataType::Dictionary(_, tv)) => {
            let (inner, u) = unpacked_source_struct_type_for_target(sv, tv);
            (DataType::Dictionary(k.clone(), Box::new(inner)), u)
        }
        (DataType::RunEndEncoded(re, sv), DataType::RunEndEncoded(_, tv)) => {
            let (inner, u) = unpacked_source_struct_type_for_target(sv.data_type(), tv.data_type());
            (
                DataType::RunEndEncoded(
                    Arc::clone(re),
                    Arc::new(sv.as_ref().clone().with_data_type(inner)),
                ),
                u,
            )
        }
        (DataType::Struct(sf), DataType::Struct(tf)) => {
            let tf_by_name = has_unique_field_names(tf).then(|| {
                tf.iter()
                    .map(|f| (f.name().as_str(), f))
                    .collect::<BTreeMap<&str, &FieldRef>>()
            });
            let fields = sf
                .iter()
                .enumerate()
                .map(|(idx, f)| {
                    let matched_tgt = tf_by_name
                        .as_ref()
                        .and_then(|by_name| by_name.get(f.name().as_str()).copied())
                        .or_else(|| (sf.len() == tf.len()).then(|| tf.get(idx)).flatten());
                    match matched_tgt {
                        Some(tf_field) => unpack_field(f, tf_field.data_type(), true),
                        None => Arc::clone(f),
                    }
                })
                .collect();
            (DataType::Struct(fields), false)
        }
        (DataType::List(sf), to_list) if let Some(tf) = list_element_field(to_list) => (
            DataType::List(unpack_field(sf, tf.data_type(), true)),
            false,
        ),
        (DataType::LargeList(sf), to_list) if let Some(tf) = list_element_field(to_list) => (
            DataType::LargeList(unpack_field(sf, tf.data_type(), true)),
            false,
        ),
        (DataType::FixedSizeList(sf, n), to_list) if let Some(tf) = list_element_field(to_list) => {
            (
                DataType::FixedSizeList(unpack_field(sf, tf.data_type(), true), *n),
                false,
            )
        }
        (DataType::ListView(sf), to_list) if let Some(tf) = list_element_field(to_list) => (
            DataType::ListView(unpack_field(sf, tf.data_type(), true)),
            false,
        ),
        (DataType::LargeListView(sf), to_list) if let Some(tf) = list_element_field(to_list) => (
            DataType::LargeListView(unpack_field(sf, tf.data_type(), true)),
            false,
        ),
        (DataType::Map(se, sorted), DataType::Map(te, _)) => {
            if let (DataType::Struct(skv), DataType::Struct(tkv)) = (se.data_type(), te.data_type())
                && let ([sk, sv], [tk, tv]) = (skv.as_ref(), tkv.as_ref())
            {
                let entries_dt = DataType::Struct(
                    vec![
                        unpack_field(sk, tk.data_type(), false),
                        unpack_field(sv, tv.data_type(), true),
                    ]
                    .into(),
                );
                (
                    DataType::Map(
                        Arc::new(se.as_ref().clone().with_data_type(entries_dt)),
                        *sorted,
                    ),
                    false,
                )
            } else {
                (from.clone(), false)
            }
        }
        _ => (from.clone(), false),
    }
}

/// Casts `expr` from `from` to `to` for implicit type coercion: reorders unique-field structs
/// sharing the same field name set by name, while casting duplicate-field or renamed structs
/// positionally.
pub fn cast_struct_for_coercion(expr: Expr, from: &DataType, to: &DataType, is_try: bool) -> Expr {
    if all_nested_structs_coercible_by_name(from, to) {
        return if is_try {
            try_cast(expr, to.clone())
        } else {
            cast(expr, to.clone())
        };
    }
    cast_struct_with_mode(expr, from, to, None, is_try, StructCastMode::Coercion)
}

/// Casts `expr` from `from` to `target_field` for implicit type coercion, reordering unique-field
/// structs sharing the same field name set by name while handling duplicate-field or renamed
/// structs positionally.
pub fn cast_struct_for_coercion_to_field(
    expr: Expr,
    from: &DataType,
    target_field: FieldRef,
    is_try: bool,
) -> Expr {
    let to = target_field.data_type();
    if all_nested_structs_coercible_by_name(from, to) {
        return emit_cast_field(expr, target_field, is_try);
    }
    cast_struct_with_mode(
        expr,
        from,
        to,
        Some(&target_field),
        is_try,
        StructCastMode::Coercion,
    )
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::Field;

    use super::*;

    #[test]
    fn test_rename_positionally_masks_hidden_nonnullable_children() -> Result<()> {
        use datafusion::arrow::array::StringArray;
        let source: ArrayRef = Arc::new(StructArray::try_new(
            vec![Arc::new(Field::new("a", DataType::Utf8, false))].into(),
            vec![Arc::new(StringArray::from(vec!["bad", "7", "bad"]))],
            Some(vec![false, true, false].into()),
        )?);
        let source = source.slice(1, 2);
        let target = DataType::Struct(vec![Field::new("x", DataType::Utf8, false)].into());
        let unprepared = rename_positionally(&source, &target, false)?;
        assert!(unprepared.as_struct().column(0).is_valid(1));
        let renamed = rename_positionally(&source, &target, true)?;
        assert_eq!(renamed.data_type(), &target);
        assert_eq!(renamed.nulls(), source.nulls());
        let child = renamed.as_struct().column(0);
        assert!(child.is_valid(0));
        assert!(child.is_null(1));
        let converted = datafusion::arrow::compute::cast_with_options(
            child,
            &DataType::Int32,
            &datafusion::arrow::compute::CastOptions {
                safe: false,
                ..Default::default()
            },
        )?;
        assert_eq!(
            converted
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            7
        );
        Ok(())
    }

    #[test]
    fn test_checked_list_cast_validates_only_visible_values() -> Result<()> {
        use datafusion::arrow::array::ListArray;

        let fields: Fields = vec![Field::new("n", DataType::Int32, true)].into();
        let values: ArrayRef = Arc::new(StructArray::try_new(
            fields,
            vec![Arc::new(Int32Array::from(vec![None, Some(42)]))],
            None,
        )?);
        let source: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", values.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1, 1]),
            values,
            None,
        )?);
        let target = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(vec![Field::new("n", DataType::Int32, false)].into()),
            false,
        )));
        assert!(rename_positionally(&source, &target, true).is_err());
        let visible = rename_positionally(&source.slice(1, 1), &target, true)?;
        assert_eq!(visible.data_type(), &target);
        assert_eq!(
            visible
                .as_list::<i32>()
                .values()
                .as_struct()
                .column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .value(0),
            42
        );
        Ok(())
    }

    #[test]
    fn test_cast_preparation_omits_hidden_list_and_map_values() -> Result<()> {
        use datafusion::arrow::array::{ListArray, MapArray, StringArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        let values: ArrayRef = Arc::new(StringArray::from(vec!["bad", "7", "bad"]));
        let leaf = Arc::new(Field::new("item", DataType::Utf8, true));
        let list: ArrayRef = Arc::new(ListArray::try_new(
            leaf,
            OffsetBuffer::from_lengths([1, 1, 1]),
            values.clone(),
            None,
        )?);
        let entries = StructArray::try_new(
            vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ]
            .into(),
            vec![Arc::new(StringArray::from(vec!["k"; 3])), values],
            None,
        )?;
        let map: ArrayRef = Arc::new(MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1, 1, 1]),
            entries,
            None,
            false,
        )?);
        for child in [list, map] {
            let source: ArrayRef = Arc::new(StructArray::try_new(
                vec![Field::new("a", child.data_type().clone(), false)].into(),
                vec![child],
                Some(vec![false, true, false].into()),
            )?);
            let source = source.slice(1, 2);
            for prepare in [false, true] {
                let renamed = rename_positionally(&source, source.data_type(), prepare)?;
                assert_eq!(renamed.nulls(), source.nulls());
                let child = renamed.as_struct().column(0);
                let values = match child.data_type() {
                    DataType::List(_) => child.as_list::<i32>().values(),
                    DataType::Map(_, _) => child.as_map().values(),
                    _ => return exec_err!("expected list or map"),
                };
                let converted = datafusion::arrow::compute::cast_with_options(
                    values,
                    &DataType::Int32,
                    &datafusion::arrow::compute::CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                );
                assert_eq!(converted.is_ok(), prepare);
                if prepare {
                    assert_eq!(
                        converted?
                            .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                            .values()
                            .as_ref(),
                        &[7]
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_rename_positionally_uses_target_field_definition() -> Result<()> {
        let source_field = Arc::new(Field::new("source", DataType::Int32, false));
        let source = Arc::new(StructArray::try_new(
            Fields::from(vec![source_field]),
            vec![Arc::new(Int32Array::from(vec![1]))],
            None,
        )?) as ArrayRef;
        let target_type = DataType::Struct(Fields::from(vec![Arc::new(Field::new(
            "target",
            DataType::Int32,
            true,
        ))]));

        let renamed = rename_positionally(&source, &target_type, false)?;

        assert_eq!(renamed.data_type(), &target_type);
        Ok(())
    }

    #[test]
    fn test_rename_positionally_rejects_leaf_type_changes() {
        let source = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        assert!(rename_positionally(&source, &DataType::Int64, false).is_err());
    }

    #[test]
    fn test_rename_positionally_empty_struct() -> Result<()> {
        use datafusion::arrow::array::ListArray;

        let empty_type = DataType::Struct(Fields::empty());
        let empty_inner = Arc::new(StructArray::try_new_with_length(
            Fields::empty(),
            vec![],
            Some(vec![true, false].into()),
            2,
        )?) as ArrayRef;

        // Direct 0-field struct (including null entries).
        let direct = rename_positionally(&empty_inner, &empty_type, false)?;
        assert_eq!(direct.len(), 2);
        assert_eq!(direct.nulls(), empty_inner.nulls());

        // 0-field struct nested inside a renamed outer struct.
        let source = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("A", empty_type.clone(), true)]),
            vec![Arc::clone(&empty_inner)],
            None,
        )?) as ArrayRef;
        let target_type = DataType::Struct(Fields::from(vec![Field::new(
            "a",
            empty_type.clone(),
            true,
        )]));
        let renamed = rename_positionally(&source, &target_type, false)?;
        assert_eq!(renamed.data_type(), &target_type);
        assert_eq!(renamed.len(), 2);
        assert_eq!(renamed.as_struct().column(0).len(), 2);
        assert_eq!(renamed.as_struct().column(0).nulls(), empty_inner.nulls());

        // 0-field struct inside a renamed list.
        let list_source = Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", empty_type.clone(), true)),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::clone(&empty_inner),
            None,
        )?) as ArrayRef;
        let list_target = DataType::List(Arc::new(Field::new("element", empty_type, true)));
        let list_renamed = rename_positionally(&list_source, &list_target, false)?;
        assert_eq!(list_renamed.data_type(), &list_target);
        assert_eq!(list_renamed.as_list::<i32>().values().len(), 2);
        Ok(())
    }

    #[test]
    fn test_return_field_preserves_input_nullability() -> Result<()> {
        let target = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, false)]));
        let udf = StructRename::new(target.clone());
        for nullable in [false, true] {
            let input_field = Arc::new(Field::new(
                "s",
                DataType::Struct(Fields::from(vec![Field::new("X", DataType::Int32, false)])),
                nullable,
            ));
            let ret = udf.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[input_field],
                scalar_arguments: &[None],
            })?;
            assert_eq!(ret.data_type(), &target);
            assert_eq!(ret.is_nullable(), nullable);
        }
        Ok(())
    }

    #[test]
    fn test_rename_positionally_list_view_and_large_list_view_with_dup_struct() -> Result<()> {
        use datafusion::arrow::array::{
            BinaryViewArray, LargeListViewArray, ListViewArray, StringViewArray,
        };
        use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};

        // ListView wrapping duplicate-field Struct<a: Int32, a: Utf8View> -> Struct<a: Int32, a: Utf8>
        // with out-of-order / overlapping offsets and a null row.
        let dup_src_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("a", DataType::Utf8View, true),
        ]);
        let dup_src = Arc::new(StructArray::try_new(
            dup_src_fields,
            vec![
                Arc::new(Int32Array::from(vec![101, 202])),
                Arc::new(StringViewArray::from(vec![Some("hello"), Some("world")])),
            ],
            None,
        )?) as ArrayRef;
        let lv_src = Arc::new(ListViewArray::try_new(
            Arc::new(Field::new("item", dup_src.data_type().clone(), true)),
            ScalarBuffer::from(vec![1i32, 0, 0]),
            ScalarBuffer::from(vec![1i32, 0, 2]),
            dup_src,
            Some(NullBuffer::from(vec![true, false, true])),
        )?) as ArrayRef;

        let dup_tgt_type = DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("a", DataType::Utf8, true),
        ]));
        let lv_tgt = DataType::ListView(Arc::new(Field::new("element", dup_tgt_type, true)));
        let renamed = rename_positionally(&lv_src, &lv_tgt, false)?;
        assert_eq!(renamed.data_type(), &lv_tgt);
        let lv_out = renamed.as_list_view::<i32>();
        assert_eq!(lv_out.len(), 3);
        assert!(lv_out.is_valid(0));
        assert!(lv_out.is_null(1));
        assert!(lv_out.is_valid(2));
        let vals = lv_out.values().as_struct();
        assert_eq!(
            vals.column(0)
                .as_primitive::<datafusion::arrow::datatypes::Int32Type>()
                .values()
                .as_ref(),
            &[101, 202]
        );
        assert_eq!(vals.column(1).as_string::<i32>().value(0), "hello");
        assert_eq!(vals.column(1).as_string::<i32>().value(1), "world");

        // LargeListView wrapping case-renamed Struct<A: Int32, B: BinaryView> -> Struct<a: Int32, b: Binary>.
        let llv_values = Arc::new(StructArray::try_new(
            Fields::from(vec![
                Field::new("A", DataType::Int32, true),
                Field::new("B", DataType::BinaryView, true),
            ]),
            vec![
                Arc::new(Int32Array::from(vec![Some(7)])),
                Arc::new(BinaryViewArray::from_iter_values([b"xyz".as_slice()])),
            ],
            None,
        )?) as ArrayRef;
        let llv_src = Arc::new(LargeListViewArray::try_new(
            Arc::new(Field::new("item", llv_values.data_type().clone(), true)),
            ScalarBuffer::from(vec![0i64]),
            ScalarBuffer::from(vec![1i64]),
            llv_values,
            None,
        )?) as ArrayRef;
        let llv_tgt = DataType::LargeListView(Arc::new(Field::new(
            "element",
            DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Binary, true),
            ])),
            true,
        )));
        let llv_out = rename_positionally(&llv_src, &llv_tgt, false)?;
        assert_eq!(llv_out.data_type(), &llv_tgt);
        let llv_struct = llv_out.as_list_view::<i64>().values().as_struct();
        assert_eq!(llv_struct.column(1).as_binary::<i32>().value(0), b"xyz");
        Ok(())
    }

    #[test]
    fn test_rename_positionally_dictionary_with_dup_struct_and_storage_cast() -> Result<()> {
        use datafusion::arrow::array::{StringViewArray, UInt16Array};
        use datafusion::arrow::datatypes::{Int32Type, UInt16Type};

        // Signed Int32 dictionary wrapping duplicate-field Struct<a: Int32, a: Utf8View> (sliced + null keys).
        let dict_vals = Arc::new(StructArray::try_new(
            Fields::from(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("a", DataType::Utf8View, true),
            ]),
            vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(StringViewArray::from(vec![Some("alpha"), Some("beta")])),
            ],
            None,
        )?) as ArrayRef;
        let keys = Int32Array::from(vec![Some(0), None, Some(1)]);
        let dict_src =
            Arc::new(DictionaryArray::<Int32Type>::try_new(keys, dict_vals)?) as ArrayRef;
        let dict_sliced = dict_src.slice(1, 2);
        let dict_tgt = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Struct(Fields::from(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("a", DataType::Utf8, true),
            ]))),
        );
        let renamed = rename_positionally(&dict_sliced, &dict_tgt, false)?;
        assert_eq!(renamed.data_type(), &dict_tgt);
        let out = renamed
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "expected DictionaryArray<Int32Type>".to_string(),
                )
            })?;
        assert_eq!(out.len(), 2);
        assert!(out.is_null(0));
        assert_eq!(out.keys().value(1), 1);
        let out_vals = out.values().as_struct();
        assert_eq!(out_vals.column(1).as_string::<i32>().value(0), "alpha");
        assert_eq!(out_vals.column(1).as_string::<i32>().value(1), "beta");

        // Unsigned UInt16 dictionary wrapping case-renamed Struct<A: Utf8View> -> Struct<a: Utf8>.
        let u_vals = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("A", DataType::Utf8View, false)]),
            vec![Arc::new(StringViewArray::from(vec!["k1"]))],
            None,
        )?) as ArrayRef;
        let u_src = Arc::new(DictionaryArray::<UInt16Type>::try_new(
            UInt16Array::from(vec![0u16]),
            u_vals,
        )?) as ArrayRef;
        let u_tgt = DataType::Dictionary(
            Box::new(DataType::UInt16),
            Box::new(DataType::Struct(Fields::from(vec![Field::new(
                "a",
                DataType::Utf8,
                false,
            )]))),
        );
        let u_out = rename_positionally(&u_src, &u_tgt, false)?;
        assert_eq!(u_out.data_type(), &u_tgt);
        Ok(())
    }

    #[test]
    fn test_rename_positionally_map_struct_keys_and_sorted_map() -> Result<()> {
        use datafusion::arrow::array::{
            BinaryViewArray, LargeStringArray, ListArray, MapArray, StringViewArray,
        };

        // Both unsorted and keys_sorted=true Map<Struct<K: Utf8View>, Int32> -> Map<Struct<k: Utf8>, Int32>.
        for keys_sorted in [false, true] {
            let key_struct = Arc::new(StructArray::try_new(
                Fields::from(vec![Field::new("K", DataType::Utf8View, false)]),
                vec![Arc::new(StringViewArray::from(vec!["a", "b"]))],
                None,
            )?) as ArrayRef;
            let entries = StructArray::try_new(
                Fields::from(vec![
                    Field::new("key", key_struct.data_type().clone(), false),
                    Field::new("value", DataType::Int32, true),
                ]),
                vec![key_struct, Arc::new(Int32Array::from(vec![1, 2]))],
                None,
            )?;
            let src = Arc::new(MapArray::try_new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::from_lengths([2]),
                entries,
                None,
                keys_sorted,
            )?) as ArrayRef;
            let tgt = DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new(
                            "key",
                            DataType::Struct(Fields::from(vec![Field::new(
                                "k",
                                DataType::Utf8,
                                false,
                            )])),
                            false,
                        ),
                        Field::new("value", DataType::Int32, true),
                    ])),
                    false,
                )),
                keys_sorted,
            );
            let out = rename_positionally(&src, &tgt, false)?;
            assert_eq!(out.data_type(), &tgt);
            let k_col = out.as_map().keys().as_struct().column(0).as_string::<i32>();
            assert_eq!(k_col.value(0), "a");
            assert_eq!(k_col.value(1), "b");
        }

        // Map<Struct<ks: List<Utf8View>, b: BinaryView, s: LargeUtf8>, Int32> -> Utf8/Binary/Utf8.
        let list_vals = Arc::new(StringViewArray::from(vec!["x", "y"])) as ArrayRef;
        let ks_list = Arc::new(ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8View, true)),
            OffsetBuffer::from_lengths([2]),
            list_vals,
            None,
        )?) as ArrayRef;
        let complex_key = Arc::new(StructArray::try_new(
            Fields::from(vec![
                Field::new("ks", ks_list.data_type().clone(), true),
                Field::new("b", DataType::BinaryView, false),
                Field::new("s", DataType::LargeUtf8, false),
            ]),
            vec![
                ks_list,
                Arc::new(BinaryViewArray::from_iter_values([b"bin".as_slice()])),
                Arc::new(LargeStringArray::from(vec!["large"])),
            ],
            None,
        )?) as ArrayRef;
        let entries = StructArray::try_new(
            Fields::from(vec![
                Field::new("key", complex_key.data_type().clone(), false),
                Field::new("value", DataType::Int32, true),
            ]),
            vec![complex_key, Arc::new(Int32Array::from(vec![9]))],
            None,
        )?;
        let src = Arc::new(MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::from_lengths([1]),
            entries,
            None,
            false,
        )?) as ArrayRef;
        let tgt = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new(
                        "key",
                        DataType::Struct(Fields::from(vec![
                            Field::new(
                                "ks",
                                DataType::List(Arc::new(Field::new(
                                    "element",
                                    DataType::Utf8,
                                    true,
                                ))),
                                true,
                            ),
                            Field::new("b", DataType::Binary, false),
                            Field::new("s", DataType::Utf8, false),
                        ])),
                        false,
                    ),
                    Field::new("value", DataType::Int32, true),
                ])),
                false,
            )),
            false,
        );
        let out = rename_positionally(&src, &tgt, false)?;
        assert_eq!(out.data_type(), &tgt);
        let out_keys = out.as_map().keys().as_struct();
        assert_eq!(
            out_keys
                .column(0)
                .as_list::<i32>()
                .values()
                .as_string::<i32>()
                .value(1),
            "y"
        );
        assert_eq!(out_keys.column(1).as_binary::<i32>().value(0), b"bin");
        assert_eq!(out_keys.column(2).as_string::<i32>().value(0), "large");
        Ok(())
    }

    #[test]
    fn test_invoke_passthrough_for_union_ree_and_scalar_multi_row() -> Result<()> {
        use datafusion::arrow::array::{RunArray, UnionArray};
        use datafusion::arrow::buffer::ScalarBuffer;
        use datafusion::arrow::datatypes::{UnionFields, UnionMode};

        // Union same-type passthrough via invoke_with_args.
        let union_fields = UnionFields::try_new(
            vec![0, 1],
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ],
        )?;
        let union_dt = DataType::Union(union_fields.clone(), UnionMode::Sparse);
        let union_arr = Arc::new(UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![0i8, 1]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None])) as ArrayRef,
                Arc::new(datafusion::arrow::array::StringArray::from(vec![
                    None,
                    Some("hi"),
                ])) as ArrayRef,
            ],
        )?) as ArrayRef;
        let udf = StructRename::new(union_dt.clone());
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(&union_arr))],
            arg_fields: vec![Arc::new(Field::new("u", union_dt.clone(), true))],
            number_rows: 2,
            return_field: Arc::new(Field::new("spark_struct_rename", union_dt, true)),
            config_options: Arc::new(Default::default()),
        })?;
        match out {
            ColumnarValue::Array(arr) => assert_eq!(arr.len(), 2),
            ColumnarValue::Scalar(_) => return exec_err!("expected array"),
        }

        // RunEndEncoded same-type passthrough via invoke_with_args.
        let ree_arr = Arc::new(RunArray::try_new(
            &Int32Array::from(vec![2, 3]),
            &Int32Array::from(vec![10, 20]),
        )?) as ArrayRef;
        let ree_dt = ree_arr.data_type().clone();
        let ree_udf = StructRename::new(ree_dt.clone());
        let ree_out = ree_udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(&ree_arr))],
            arg_fields: vec![Arc::new(Field::new("r", ree_dt.clone(), true))],
            number_rows: 3,
            return_field: Arc::new(Field::new("spark_struct_rename", ree_dt, true)),
            config_options: Arc::new(Default::default()),
        })?;
        match ree_out {
            ColumnarValue::Array(arr) => assert_eq!(arr.len(), 3),
            ColumnarValue::Scalar(_) => return exec_err!("expected array"),
        }

        // Multi-row scalar rename returns array of length number_rows.
        let src_struct = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("A", DataType::Int32, false)]),
            vec![Arc::new(Int32Array::from(vec![5]))],
            None,
        )?);
        let tgt_struct =
            DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int32, false)]));
        let scalar_udf = StructRename::new(tgt_struct.clone());
        let scalar_out = scalar_udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(ScalarValue::Struct(src_struct))],
            arg_fields: vec![Arc::new(Field::new(
                "s",
                DataType::Struct(Fields::from(vec![Field::new("A", DataType::Int32, false)])),
                false,
            ))],
            number_rows: 4,
            return_field: Arc::new(Field::new("spark_struct_rename", tgt_struct, false)),
            config_options: Arc::new(Default::default()),
        })?;
        match scalar_out {
            ColumnarValue::Array(arr) => assert_eq!(arr.len(), 4),
            ColumnarValue::Scalar(_) => return exec_err!("expected expanded array"),
        }
        Ok(())
    }

    #[test]
    fn test_rename_fixed_size_list_zero_preserves_length_and_containers() -> Result<()> {
        use datafusion::arrow::array::{GenericListArray, MapArray, StringArray};
        use datafusion::arrow::buffer::{NullBuffer, ScalarBuffer};
        use datafusion::arrow::datatypes::Int32Type;

        let empty_utf8 = Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef;
        let fsl_src_field = Arc::new(Field::new("element", DataType::Utf8, true));
        let fsl_tgt_field = Arc::new(Field::new("item", DataType::Utf8View, true));
        let fsl_tgt_type = DataType::FixedSizeList(Arc::clone(&fsl_tgt_field), 0);

        // Top-level non-null FixedSizeList(Utf8, 0) with 3 rows.
        let non_null_fsl = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(&fsl_src_field),
            0,
            Arc::clone(&empty_utf8),
            None,
            3,
        )?) as ArrayRef;
        let out = rename_positionally(&non_null_fsl, &fsl_tgt_type, false)?;
        assert_eq!(out.len(), 3);
        assert_eq!(out.null_count(), 0);
        assert_eq!(out.data_type(), &fsl_tgt_type);

        // Sliced non-null FixedSizeList(Utf8, 0).
        let sliced_fsl = non_null_fsl.slice(1, 2);
        let out_sliced = rename_positionally(&sliced_fsl, &fsl_tgt_type, false)?;
        assert_eq!(out_sliced.len(), 2);
        assert_eq!(out_sliced.null_count(), 0);

        // 0-row FixedSizeList(Utf8, 0).
        let empty_fsl = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(&fsl_src_field),
            0,
            Arc::clone(&empty_utf8),
            None,
            0,
        )?) as ArrayRef;
        let out_empty = rename_positionally(&empty_fsl, &fsl_tgt_type, false)?;
        assert_eq!(out_empty.len(), 0);
        assert_eq!(out_empty.data_type(), &fsl_tgt_type);

        // Null-containing FixedSizeList(Utf8, 0).
        let nullable_fsl = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(&fsl_src_field),
            0,
            Arc::clone(&empty_utf8),
            Some(NullBuffer::from(vec![true, false, true])),
            3,
        )?) as ArrayRef;
        let out_nullable = rename_positionally(&nullable_fsl, &fsl_tgt_type, false)?;
        assert_eq!(out_nullable.len(), 3);
        assert_eq!(out_nullable.null_count(), 1);
        assert!(out_nullable.is_null(1));

        // Non-null FixedSizeList(Struct<a: Int32>, 0) -> FixedSizeList(Struct<A: Int32>, 0).
        let empty_src_struct = Arc::new(StructArray::try_new_with_length(
            Fields::from(vec![Field::new("a", DataType::Int32, true)]),
            vec![Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef],
            None,
            0,
        )?) as ArrayRef;
        let fsl_struct_src = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::new(Field::new(
                "item",
                empty_src_struct.data_type().clone(),
                true,
            )),
            0,
            empty_src_struct,
            None,
            2,
        )?) as ArrayRef;
        let fsl_struct_tgt = DataType::FixedSizeList(
            Arc::new(Field::new(
                "item",
                DataType::Struct(Fields::from(vec![Field::new("A", DataType::Int32, true)])),
                true,
            )),
            0,
        );
        let out_fsl_struct = rename_positionally(&fsl_struct_src, &fsl_struct_tgt, false)?;
        assert_eq!(out_fsl_struct.len(), 2);
        assert_eq!(out_fsl_struct.data_type(), &fsl_struct_tgt);

        // Nested inside Struct, List, ListView, Dictionary, and Map (2 non-null rows each).
        let fsl_two = Arc::new(FixedSizeListArray::try_new_with_length(
            Arc::clone(&fsl_src_field),
            0,
            Arc::clone(&empty_utf8),
            None,
            2,
        )?) as ArrayRef;
        let fsl_src_type = fsl_two.data_type().clone();

        // Struct
        let outer_struct = Arc::new(StructArray::try_new(
            Fields::from(vec![Field::new("f", fsl_src_type.clone(), true)]),
            vec![Arc::clone(&fsl_two)],
            None,
        )?) as ArrayRef;
        let outer_struct_tgt = DataType::Struct(Fields::from(vec![Field::new(
            "F",
            fsl_tgt_type.clone(),
            true,
        )]));
        let out_struct = rename_positionally(&outer_struct, &outer_struct_tgt, false)?;
        assert_eq!(out_struct.len(), 2);
        assert_eq!(out_struct.as_struct().column(0).len(), 2);

        // List
        let outer_list = Arc::new(GenericListArray::<i32>::try_new(
            Arc::new(Field::new("item", fsl_src_type.clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            Arc::clone(&fsl_two),
            None,
        )?) as ArrayRef;
        let outer_list_tgt =
            DataType::List(Arc::new(Field::new("item", fsl_tgt_type.clone(), true)));
        let out_list = rename_positionally(&outer_list, &outer_list_tgt, false)?;
        assert_eq!(out_list.len(), 2);
        assert_eq!(out_list.as_list::<i32>().values().len(), 2);

        // ListView
        let outer_lv = Arc::new(GenericListViewArray::<i32>::try_new(
            Arc::new(Field::new("item", fsl_src_type.clone(), true)),
            ScalarBuffer::from(vec![0i32, 1]),
            ScalarBuffer::from(vec![1i32, 1]),
            Arc::clone(&fsl_two),
            None,
        )?) as ArrayRef;
        let outer_lv_tgt =
            DataType::ListView(Arc::new(Field::new("item", fsl_tgt_type.clone(), true)));
        let out_lv = rename_positionally(&outer_lv, &outer_lv_tgt, false)?;
        assert_eq!(out_lv.len(), 2);
        assert_eq!(out_lv.as_list_view::<i32>().values().len(), 2);

        // Dictionary
        let outer_dict = Arc::new(DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1]),
            Arc::clone(&fsl_two),
        )?) as ArrayRef;
        let outer_dict_tgt =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(fsl_tgt_type.clone()));
        let out_dict = rename_positionally(&outer_dict, &outer_dict_tgt, false)?;
        assert_eq!(out_dict.len(), 2);

        // Map
        let entries = StructArray::try_new(
            Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", fsl_src_type, true),
            ]),
            vec![
                Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
                fsl_two,
            ],
            None,
        )?;
        let outer_map = Arc::new(MapArray::try_new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0i32, 1, 2])),
            entries,
            None,
            false,
        )?) as ArrayRef;
        let outer_map_tgt = DataType::Map(
            Arc::new(Field::new(
                "entries",
                DataType::Struct(Fields::from(vec![
                    Field::new("key", DataType::Utf8View, false),
                    Field::new("value", fsl_tgt_type, true),
                ])),
                false,
            )),
            false,
        );
        let out_map = rename_positionally(&outer_map, &outer_map_tgt, false)?;
        assert_eq!(out_map.len(), 2);
        assert_eq!(out_map.as_map().values().len(), 2);
        Ok(())
    }
}
