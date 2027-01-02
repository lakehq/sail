// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::compute::{CastOptions, can_cast_types, cast_with_options};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, UnionFields, UnionMode};
use datafusion::arrow::util::display::FormatOptions;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::expr::{Cast, TryCast};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility, cast, lit, try_cast,
};
use sail_common_datafusion::array::container_walk::{
    StructMatchMode, WalkConfig, mask_inactive_slots, walk_arrow_array,
};
use sail_common_datafusion::array::encoding::try_new_null_array;
use sail_common_datafusion::data_type::{
    has_aligned_field_names, has_unique_field_names, list_element_field,
    struct_names_aligned_and_unique, struct_names_same_unique_set, unwrap_dictionary_and_ree,
};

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

fn is_walkable_rename_pair(source: &DataType, target: &DataType) -> bool {
    match (source, target) {
        (DataType::Struct(_), DataType::Struct(_))
        | (DataType::List(_), DataType::List(_))
        | (DataType::LargeList(_), DataType::LargeList(_))
        | (DataType::ListView(_), DataType::ListView(_))
        | (DataType::LargeListView(_), DataType::LargeListView(_)) => true,
        (DataType::FixedSizeList(_, s1), DataType::FixedSizeList(_, s2)) => s1 == s2,
        (DataType::Map(_, s1), DataType::Map(_, s2)) => s1 == s2,
        (DataType::Union(sf, sm), DataType::Union(tf, tm)) => {
            sm == tm
                && sf.len() == tf.len()
                && sf.iter().zip(tf.iter()).all(|((a, _), (b, _))| a == b)
        }
        (DataType::Dictionary(sk, _), DataType::Dictionary(dk, _)) => sk == dk,
        (DataType::Dictionary(_, _), _) => true,
        (DataType::RunEndEncoded(sr, _), DataType::RunEndEncoded(tr, _)) => {
            sr.data_type() == tr.data_type()
        }
        (DataType::RunEndEncoded(_, _), _) | (_, DataType::RunEndEncoded(_, _)) => true,
        _ => false,
    }
}

/// Recursively rebuild `arr` so that nested container fields match `target_type`
/// positionally, converting compatible string/binary leaf storage when needed.
fn rename_positionally(
    arr: &ArrayRef,
    target_type: &DataType,
    prepare_for_cast: bool,
) -> Result<ArrayRef> {
    if !prepare_for_cast && arr.data_type() == target_type {
        return Ok(Arc::clone(arr));
    }
    const STRICT_CAST_OPTIONS: CastOptions<'static> = CastOptions {
        safe: false,
        format_options: FormatOptions::new(),
    };
    let source_field = Field::new("item", arr.data_type().clone(), true);
    let target_field = Field::new("item", target_type.clone(), true);
    walk_arrow_array(
        arr,
        &source_field,
        &target_field,
        None,
        WalkConfig {
            cast_options: &STRICT_CAST_OPTIONS,
            mask_inactive: prepare_for_cast,
            compact_inactive_buffers: prepare_for_cast,
            try_cast_bubble_up: false,
            struct_matching: StructMatchMode::Positional,
        },
        &mut |child, _, tf, active_mask| {
            let src = child.data_type();
            let dst = tf.data_type();
            if !prepare_for_cast && src == dst {
                return Ok(Some(Arc::clone(child)));
            }
            if src.is_null() && !matches!(dst, DataType::RunEndEncoded(_, v) if !v.is_nullable()) {
                return Ok(Some(try_new_null_array(dst, child.len())?));
            }
            if is_walkable_rename_pair(src, dst) {
                return Ok(None);
            }
            if src == dst {
                if prepare_for_cast && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
                {
                    return Ok(Some(mask_inactive_slots(child, active)?));
                }
                return Ok(Some(Arc::clone(child)));
            }
            if is_compatible_string_or_binary_storage(src, dst) {
                let input = if prepare_for_cast
                    && let Some(active) = active_mask.filter(|n| n.null_count() > 0)
                {
                    mask_inactive_slots(child, active)?
                } else {
                    Arc::clone(child)
                };
                return Ok(Some(cast_with_options(&input, dst, &STRICT_CAST_OPTIONS)?));
            }
            exec_err!("spark_struct_rename: leaf type mismatch: {src} vs {dst}")
        },
    )
}

fn data_type_contains_struct(dt: &DataType) -> bool {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Struct(_) | DataType::Map(..) => true,
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_struct(f.data_type())),
        other => {
            list_element_field(other).is_some_and(|f| data_type_contains_struct(f.data_type()))
        }
    }
}

fn has_null_to_ree_pair(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Dictionary(_, a), DataType::Dictionary(_, b)) => has_null_to_ree_pair(a, b),
        (DataType::RunEndEncoded(_, a), DataType::RunEndEncoded(_, b)) => {
            has_null_to_ree_pair(a.data_type(), b.data_type())
        }
        (DataType::Dictionary(_, a), b) => has_null_to_ree_pair(a, b),
        (DataType::RunEndEncoded(_, a), b) => has_null_to_ree_pair(a.data_type(), b),
        (DataType::Null, dst) => null_array_contains_run_end_encoded(dst),
        (a, DataType::Dictionary(_, b)) => has_null_to_ree_pair(a, b),
        (a, DataType::RunEndEncoded(_, b)) => has_null_to_ree_pair(a, b.data_type()),
        (DataType::Union(a, am), DataType::Union(b, bm)) if am == bm && a.len() == b.len() => {
            a.iter().zip(b.iter()).any(|((ta, fa), (tb, fb))| {
                ta == tb && has_null_to_ree_pair(fa.data_type(), fb.data_type())
            })
        }
        (a, b) => match (list_element_field(a), list_element_field(b)) {
            (Some(fa), Some(fb)) => has_null_to_ree_pair(fa.data_type(), fb.data_type()),
            _ => false,
        },
    }
}

fn all_nested_structs_native_castable(
    from: &DataType,
    to: &DataType,
    allow_reorder_by_name: bool,
) -> bool {
    if let (DataType::Dictionary(_, a), DataType::Dictionary(_, b)) = (from, to) {
        return all_nested_structs_native_castable(a, b, allow_reorder_by_name);
    }
    if let (DataType::RunEndEncoded(_, a), DataType::RunEndEncoded(_, b)) = (from, to) {
        return all_nested_structs_native_castable(
            a.data_type(),
            b.data_type(),
            allow_reorder_by_name,
        );
    }
    if matches!(from, DataType::Dictionary(..) | DataType::RunEndEncoded(..))
        || matches!(to, DataType::Dictionary(..) | DataType::RunEndEncoded(..))
    {
        return false;
    }
    match (from, to) {
        (DataType::Null, to) if null_array_contains_run_end_encoded(to) => false,
        (DataType::Struct(a), DataType::Struct(b)) => {
            if !allow_reorder_by_name || struct_names_aligned_and_unique(a, b) {
                struct_names_aligned_and_unique(a, b)
                    && a.iter().zip(b.iter()).all(|(fa, fb)| {
                        all_nested_structs_native_castable(
                            fa.data_type(),
                            fb.data_type(),
                            allow_reorder_by_name,
                        )
                    })
            } else if struct_names_same_unique_set(a, b) {
                let b_by_name: BTreeMap<&str, &FieldRef> =
                    b.iter().map(|f| (f.name().as_str(), f)).collect();
                a.iter().all(|fa| {
                    b_by_name.get(fa.name().as_str()).is_some_and(|fb| {
                        all_nested_structs_native_castable(
                            fa.data_type(),
                            fb.data_type(),
                            allow_reorder_by_name,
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
            all_nested_structs_native_castable(a.data_type(), b.data_type(), allow_reorder_by_name)
        }
        (DataType::Map(a, a_sorted), DataType::Map(b, b_sorted)) => {
            if let (DataType::Struct(akv), DataType::Struct(bkv)) = (a.data_type(), b.data_type())
                && let ([ak, av], [bk, bv]) = (akv.as_ref(), bkv.as_ref())
            {
                a_sorted == b_sorted
                    && all_nested_structs_native_castable(
                        ak.data_type(),
                        bk.data_type(),
                        allow_reorder_by_name,
                    )
                    && all_nested_structs_native_castable(
                        av.data_type(),
                        bv.data_type(),
                        allow_reorder_by_name,
                    )
            } else {
                a_sorted == b_sorted
                    && all_nested_structs_native_castable(
                        a.data_type(),
                        b.data_type(),
                        allow_reorder_by_name,
                    )
            }
        }
        (DataType::Union(a, am), DataType::Union(b, bm)) => {
            am == bm
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((tid_a, fa), (tid_b, fb))| {
                    tid_a == tid_b
                        && all_nested_structs_native_castable(
                            fa.data_type(),
                            fb.data_type(),
                            allow_reorder_by_name,
                        )
                })
        }
        _ => true,
    }
}

/// Returns `true` when every `Struct` pair at matching nesting positions has identical,
/// unique field names (and neither side introduces a `Struct` where the other does not).
pub fn all_nested_structs_aligned_and_unique(from: &DataType, to: &DataType) -> bool {
    if !data_type_contains_struct(from) && !data_type_contains_struct(to) {
        return !has_null_to_ree_pair(from, to);
    }
    all_nested_structs_native_castable(from, to, false)
}

/// Returns `true` when Arrow's native name-based `cast` can coerce `from` to `to` directly without
/// `StructRename` (i.e. every `Struct` pair shares the exact same unique field name set, whether
/// aligned or reordered).
pub fn all_nested_structs_coercible_by_name(from: &DataType, to: &DataType) -> bool {
    if !data_type_contains_struct(from) && !data_type_contains_struct(to) {
        return !has_null_to_ree_pair(from, to);
    }
    all_nested_structs_native_castable(from, to, true)
}

/// Returns `true` when every `Struct` pair at matching nesting positions either shares the same
/// unique set of field names (aligned or reordered) or has identically aligned field names
/// (covering duplicate-name structs). Mismatched struct field names return `false`.
fn all_nested_structs_have_coercible_names(from: &DataType, to: &DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(from),
        unwrap_dictionary_and_ree(to),
    ) {
        (DataType::Null, _) | (_, DataType::Null) => true,
        (DataType::Struct(a), DataType::Struct(b)) => {
            if struct_names_same_unique_set(a, b) {
                let b_by_name: BTreeMap<&str, &FieldRef> =
                    b.iter().map(|f| (f.name().as_str(), f)).collect();
                a.iter().all(|fa| {
                    b_by_name.get(fa.name().as_str()).is_some_and(|fb| {
                        all_nested_structs_have_coercible_names(fa.data_type(), fb.data_type())
                    })
                })
            } else if has_aligned_field_names(a, b) {
                a.iter().zip(b.iter()).all(|(fa, fb)| {
                    all_nested_structs_have_coercible_names(fa.data_type(), fb.data_type())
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
            all_nested_structs_have_coercible_names(a.data_type(), b.data_type())
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => {
            if let (DataType::Struct(akv), DataType::Struct(bkv)) = (a.data_type(), b.data_type())
                && let ([ak, av], [bk, bv]) = (akv.as_ref(), bkv.as_ref())
            {
                all_nested_structs_have_coercible_names(ak.data_type(), bk.data_type())
                    && all_nested_structs_have_coercible_names(av.data_type(), bv.data_type())
            } else {
                all_nested_structs_have_coercible_names(a.data_type(), b.data_type())
            }
        }
        (DataType::Union(a, am), DataType::Union(b, bm)) => {
            am == bm
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((tid_a, fa), (tid_b, fb))| {
                    tid_a == tid_b
                        && all_nested_structs_have_coercible_names(fa.data_type(), fb.data_type())
                })
        }
        _ => true,
    }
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

fn null_array_contains_run_end_encoded(dt: &DataType) -> bool {
    match dt {
        DataType::RunEndEncoded(..) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| null_array_contains_run_end_encoded(f.data_type())),
        DataType::FixedSizeList(f, _) => null_array_contains_run_end_encoded(f.data_type()),
        DataType::Union(fields, mode) => fields.iter().enumerate().any(|(idx, (_, f))| {
            (idx == 0 || *mode == UnionMode::Sparse)
                && null_array_contains_run_end_encoded(f.data_type())
        }),
        _ => false,
    }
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
        (DataType::Null, orig_tgt, uniq_tgt) => {
            if null_array_contains_run_end_encoded(orig_tgt) {
                uniq_tgt.clone()
            } else {
                DataType::Null
            }
        }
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
        (DataType::Dictionary(_, src_val), orig_tgt, uniq_tgt) => {
            build_rename_target_type_with_mode(src_val, orig_tgt, uniq_tgt, mode)
        }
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
        (DataType::RunEndEncoded(_, src_val), orig_tgt, uniq_tgt) => {
            build_rename_target_type_with_mode(src_val.data_type(), orig_tgt, uniq_tgt, mode)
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
            } else if mode == StructCastMode::Positional
                || has_aligned_field_names(src_fields, orig_tgt_fields)
            {
                DataType::Struct(
                    src_fields
                        .iter()
                        .zip(orig_tgt_fields.iter().zip(uniq_tgt_fields.iter()))
                        .map(|(src_f, (orig_tgt_f, uniq_tgt_f))| {
                            rebuild_child(src_f, orig_tgt_f, uniq_tgt_f, uniq_tgt_f.name(), true)
                        })
                        .collect(),
                )
            } else {
                from.clone()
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
        (
            DataType::Union(src_fields, src_mode),
            DataType::Union(orig_fields, orig_mode),
            DataType::Union(uniq_fields, uniq_mode),
        ) if src_mode == orig_mode
            && src_mode == uniq_mode
            && src_fields.len() == orig_fields.len()
            && src_fields.len() == uniq_fields.len()
            && src_fields
                .iter()
                .zip(orig_fields.iter().zip(uniq_fields.iter()))
                .all(|((sid, _), ((oid, _), (uid, _)))| sid == oid && sid == uid) =>
        {
            let (ids, fields): (Vec<i8>, Vec<FieldRef>) = src_fields
                .iter()
                .zip(orig_fields.iter().zip(uniq_fields.iter()))
                .map(|((id, sf), ((_, of), (_, uf)))| {
                    (id, rebuild_child(sf, of, uf, uf.name(), true))
                })
                .unzip();
            UnionFields::try_new(ids, fields)
                .map(|uf| DataType::Union(uf, *src_mode))
                .unwrap_or_else(|_| from.clone())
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

/// Casts `expr` from `from` to `target_field` positionally across nested `Struct` containers,
/// preserving top-level metadata and nullability from `target_field`.
pub fn cast_struct_positionally_to_field(
    expr: Expr,
    from: &DataType,
    target_field: FieldRef,
    is_try: bool,
) -> Expr {
    let to = target_field.data_type();
    cast_struct_with_mode(
        expr,
        from,
        to,
        Some(&target_field),
        is_try,
        StructCastMode::Positional,
    )
}

fn all_nested_structs_positionally_compatible(from: &DataType, to: &DataType) -> bool {
    match (
        unwrap_dictionary_and_ree(from),
        unwrap_dictionary_and_ree(to),
    ) {
        (DataType::Null, _) => true,
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(fa, fb)| {
                    all_nested_structs_positionally_compatible(fa.data_type(), fb.data_type())
                })
        }
        (DataType::Struct(_), _) | (_, DataType::Struct(_)) => false,
        (from_list, to_list)
            if let (Some(a), Some(b)) =
                (list_element_field(from_list), list_element_field(to_list)) =>
        {
            all_nested_structs_positionally_compatible(a.data_type(), b.data_type())
        }
        (from_list, to_list)
            if list_element_field(from_list).is_some() || list_element_field(to_list).is_some() =>
        {
            false
        }
        (DataType::Map(a, _), DataType::Map(b, _)) => {
            if let (DataType::Struct(akv), DataType::Struct(bkv)) = (a.data_type(), b.data_type())
                && let ([ak, av], [bk, bv]) = (akv.as_ref(), bkv.as_ref())
            {
                all_nested_structs_positionally_compatible(ak.data_type(), bk.data_type())
                    && all_nested_structs_positionally_compatible(av.data_type(), bv.data_type())
            } else {
                all_nested_structs_positionally_compatible(a.data_type(), b.data_type())
            }
        }
        (DataType::Map(..), _) | (_, DataType::Map(..)) => false,
        (DataType::Union(a, am), DataType::Union(b, bm)) => {
            am == bm
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|((tid_a, fa), (tid_b, fb))| {
                    tid_a == tid_b
                        && all_nested_structs_positionally_compatible(
                            fa.data_type(),
                            fb.data_type(),
                        )
                })
        }
        (DataType::Union(..), _) | (_, DataType::Union(..)) => false,
        _ => true,
    }
}

/// Returns whether `from` can be cast to `to` via [`cast_struct_positionally`] (requiring both
/// sides to contain a struct, matching container kinds and equal struct arities at every nesting
/// level, and Arrow-castable types after positional renaming).
pub fn can_cast_struct_positionally(from: &DataType, to: &DataType) -> bool {
    if !data_type_contains_struct(from) || !data_type_contains_struct(to) {
        return false;
    }
    if !all_nested_structs_positionally_compatible(from, to) {
        return false;
    }
    let unique_to = unique_struct_field_names(to);
    let renamed_type = build_rename_target_type_with_mode(
        from,
        &unique_to,
        &unique_to,
        StructCastMode::Positional,
    );
    can_cast_types(&renamed_type, &unique_to)
}

/// Returns whether `from` can be coerced to `to` via [`cast_struct_for_coercion`] (requiring
/// matching struct field names — aligned or same unique set — and Arrow-castable child types).
pub fn can_cast_struct_for_coercion(from: &DataType, to: &DataType) -> bool {
    if !all_nested_structs_have_coercible_names(from, to) {
        return false;
    }
    let unique_to = unique_struct_field_names(to);
    let renamed_type =
        build_rename_target_type_with_mode(from, to, &unique_to, StructCastMode::Coercion);
    can_cast_types(&renamed_type, &unique_to)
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
    match (from, to) {
        (DataType::Dictionary(_, sv), tgt) if !matches!(tgt, DataType::Dictionary(..)) => {
            let (inner, _) = unpacked_source_struct_type_for_target(sv, tgt);
            return (inner, true);
        }
        (DataType::RunEndEncoded(_, sv), tgt) if !matches!(tgt, DataType::RunEndEncoded(..)) => {
            let (inner, _) = unpacked_source_struct_type_for_target(sv.data_type(), tgt);
            return (inner, true);
        }
        _ => {}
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
        (DataType::Union(sf, sm), DataType::Union(tf, tm))
            if sm == tm
                && sf.len() == tf.len()
                && sf
                    .iter()
                    .zip(tf.iter())
                    .all(|((sid, _), (tid, _))| sid == tid) =>
        {
            let (ids, fields): (Vec<i8>, Vec<FieldRef>) = sf
                .iter()
                .zip(tf.iter())
                .map(|((id, s), (_, t))| (id, unpack_field(s, t.data_type(), true)))
                .unzip();
            UnionFields::try_new(ids, fields)
                .map(|uf| (DataType::Union(uf, *sm), false))
                .unwrap_or_else(|_| (from.clone(), false))
        }
        _ => (from.clone(), false),
    }
}

/// Casts `expr` from `from` to `to` for implicit type coercion: reorders unique-field structs
/// sharing the same field name set by name, while handling aligned duplicate-field structs
/// positionally without renaming mismatched struct field names.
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
/// structs sharing the same field name set by name while handling aligned duplicate-field structs
/// positionally without renaming mismatched struct field names.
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
    use datafusion::arrow::array::{
        Array, AsArray, DictionaryArray, FixedSizeListArray, GenericListViewArray, Int32Array,
        StructArray,
    };
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion::arrow::datatypes::{Field, Fields};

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
