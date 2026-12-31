// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericStringArray, OffsetSizeTrait, StringArray, StringViewArray,
    new_null_array,
};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use datafusion_common::cast::{as_generic_string_array, as_string_view_array};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};
use regex::{CaptureLocations, Regex};
use regex_syntax::hir::{Dot, Hir, HirKind, Look};

use crate::error::{
    generic_exec_err, generic_internal_err, invalid_arg_count_exec_err,
    unsupported_data_type_exec_err,
};
use crate::scalar::string::utils::memo::StrMemo;
use crate::utils::nested::offset_span_len;
use crate::utils::string::{GenericStringArrayBuilder, StringViewArrayBuilder};

const MAX_DISTINCT_TRANSLATIONS: usize = 128;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RegexpReplace {
    signature: Signature,
}

impl Default for RegexpReplace {
    fn default() -> Self {
        Self::new()
    }
}

impl RegexpReplace {
    pub const NAME: &'static str = "regexp_replace";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for RegexpReplace {
    fn name(&self) -> &str {
        Self::NAME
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
        if args.arg_fields.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                Self::NAME,
                (3, 3),
                args.arg_fields.len(),
            ));
        }
        let arg_types: Vec<DataType> = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let target = common_string_leaf_type(&arg_types)?;
        let others_scalar = args.scalar_arguments.iter().skip(1).all(Option::is_some);
        let output_type = match args.arg_fields[0].data_type() {
            DataType::Dictionary(key_type, _) if others_scalar => {
                DataType::Dictionary(key_type.clone(), Box::new(target))
            }
            _ => target,
        };
        let nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || f.data_type().is_null());
        Ok(Arc::new(Field::new(self.name(), output_type, nullable)))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 3 {
            return Err(invalid_arg_count_exec_err(
                Self::NAME,
                (3, 3),
                arg_types.len(),
            ));
        }
        let target = common_string_leaf_type(arg_types)?;
        let first = match &arg_types[0] {
            DataType::Dictionary(key_type, _) => {
                DataType::Dictionary(key_type.clone(), Box::new(target.clone()))
            }
            _ => target.clone(),
        };
        Ok(vec![first, target.clone(), target])
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let return_type = args.return_field.data_type().clone();
        let preserve_dictionary = matches!(&return_type, DataType::Dictionary(_, _));
        let leaf_type = match &return_type {
            DataType::Dictionary(_, value_type) => value_type.as_ref().clone(),
            other => other.clone(),
        };

        let [mut source, mut pattern, mut replacement]: [ColumnarValue; 3] =
            args.args.try_into().map_err(|v: Vec<ColumnarValue>| {
                invalid_arg_count_exec_err(Self::NAME, (3, 3), v.len())
            })?;

        let scalar_dict_key =
            if let ColumnarValue::Scalar(ScalarValue::Dictionary(key_type, value)) = &source {
                let key = key_type.clone();
                source = ColumnarValue::Scalar(value.as_ref().clone());
                preserve_dictionary.then_some(key)
            } else {
                None
            };

        if let ColumnarValue::Array(array) = &source
            && let DataType::Dictionary(_, _) = array.data_type()
        {
            if preserve_dictionary {
                let compacted = garbage_collect_any_dictionary(array.as_any_dictionary())?;
                let dict = compacted.as_any_dictionary();
                let dict_values = cast_columnar_to_leaf(
                    ColumnarValue::Array(Arc::clone(dict.values())),
                    &leaf_type,
                )?;
                let pattern = cast_columnar_to_leaf(pattern, &leaf_type)?;
                let replacement = cast_columnar_to_leaf(replacement, &leaf_type)?;
                if is_null_scalar(&pattern) || is_null_scalar(&replacement) {
                    return Ok(ColumnarValue::Array(new_null_array(
                        &return_type,
                        array.len(),
                    )));
                }
                let values_out =
                    execute_regexp_replace(&dict_values, &pattern, &replacement, &leaf_type)?;
                return Ok(ColumnarValue::Array(dict.with_values(values_out)));
            }
            source = ColumnarValue::Array(arrow::compute::cast(array, &leaf_type)?);
        }

        source = cast_columnar_to_leaf(source, &leaf_type)?;
        pattern = cast_columnar_to_leaf(pattern, &leaf_type)?;
        replacement = cast_columnar_to_leaf(replacement, &leaf_type)?;

        let is_scalar = matches!(
            (&source, &pattern, &replacement),
            (
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_),
                ColumnarValue::Scalar(_)
            )
        );

        let result = execute_regexp_replace(&source, &pattern, &replacement, &leaf_type)?;
        let out = if is_scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&result, 0)?)
        } else {
            ColumnarValue::Array(result)
        };

        if let (Some(key_type), ColumnarValue::Scalar(scalar)) = (scalar_dict_key, &out) {
            return Ok(ColumnarValue::Scalar(ScalarValue::Dictionary(
                key_type,
                Box::new(scalar.clone()),
            )));
        }
        Ok(out)
    }
}

fn leaf_type(dt: &DataType) -> &DataType {
    match dt {
        DataType::Dictionary(_, value_type) => value_type.as_ref(),
        other => other,
    }
}

fn string_leaf_type(dt: &DataType) -> Result<DataType> {
    match dt {
        DataType::Utf8 | DataType::Binary => Ok(DataType::Utf8),
        DataType::LargeUtf8 | DataType::LargeBinary => Ok(DataType::LargeUtf8),
        DataType::Utf8View | DataType::BinaryView => Ok(DataType::Utf8View),
        DataType::Null => Ok(DataType::Null),
        other => Err(unsupported_data_type_exec_err(
            RegexpReplace::NAME,
            "STRING",
            other,
        )),
    }
}

fn common_string_leaf_type(arg_types: &[DataType]) -> Result<DataType> {
    let mut target = DataType::Null;
    for dt in arg_types {
        let leaf = string_leaf_type(leaf_type(dt))?;
        target = match (target, leaf) {
            (DataType::Utf8View, _) | (_, DataType::Utf8View) => DataType::Utf8View,
            (DataType::LargeUtf8, _) | (_, DataType::LargeUtf8) => DataType::LargeUtf8,
            (DataType::Utf8, _) | (_, DataType::Utf8) => DataType::Utf8,
            _ => DataType::Null,
        };
    }
    Ok(if matches!(target, DataType::Null) {
        DataType::Utf8
    } else {
        target
    })
}

fn cast_columnar_to_leaf(value: ColumnarValue, leaf_type: &DataType) -> Result<ColumnarValue> {
    if value.data_type() == *leaf_type {
        Ok(value)
    } else {
        value.cast_to(leaf_type, None)
    }
}

fn is_null_scalar(value: &ColumnarValue) -> bool {
    matches!(value, ColumnarValue::Scalar(scalar) if scalar.is_null())
}

fn scalar_str(scalar: &ScalarValue) -> Option<&str> {
    scalar.try_as_str().flatten()
}

fn compile_regex(pattern: &str) -> Result<Regex> {
    Regex::new(pattern).map_err(|e| {
        generic_exec_err(
            RegexpReplace::NAME,
            &format!("Invalid regex pattern '{pattern}': {e}"),
        )
    })
}

/// Translates a Java `Matcher.appendReplacement` replacement string into Rust
/// `regex` replacement syntax for `re`, or returns an error description if the
/// replacement string is invalid or references a missing group.
pub(crate) fn translate_java_replacement<'a>(
    replacement: &'a str,
    re: &Regex,
) -> std::result::Result<Cow<'a, str>, String> {
    if !replacement.contains(['\\', '$']) {
        return Ok(Cow::Borrowed(replacement));
    }

    let max_group_count = re.captures_len().saturating_sub(1);
    let mut out = String::with_capacity(replacement.len());
    let mut rest = replacement;

    while let Some(idx) = rest.find(['\\', '$']) {
        out.push_str(&rest[..idx]);
        let marker = rest.as_bytes()[idx];
        rest = &rest[idx + 1..];

        if marker == b'\\' {
            let mut chars = rest.chars();
            let Some(escaped) = chars.next() else {
                return Err("character to be escaped is missing".to_string());
            };
            rest = chars.as_str();
            if escaped == '$' {
                out.push_str("$$");
            } else {
                out.push(escaped);
            }
        } else {
            let mut chars = rest.chars();
            let Some(next) = chars.next() else {
                return Err("Illegal group reference: group index is missing".to_string());
            };
            if next == '{' {
                rest = chars.as_str();
                let name_len = rest
                    .bytes()
                    .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_')
                    .count();
                let (name, after_name) = rest.split_at(name_len);
                if name.is_empty() {
                    return Err("Named capturing group has 0 length name".to_string());
                }
                if !after_name.starts_with('}') {
                    return Err("Named capturing group is missing trailing '}'".to_string());
                }
                if name.as_bytes()[0].is_ascii_digit() {
                    return Err(format!(
                        "Capturing group name {{{name}}} starts with digit character"
                    ));
                }
                if !re.capture_names().flatten().any(|n| n == name) {
                    return Err(format!("No group with name {{{name}}}"));
                }
                out.push_str("${");
                out.push_str(name);
                out.push('}');
                rest = &after_name[1..];
            } else if next.is_ascii_digit() {
                let mut ref_num = (next as u8 - b'0') as usize;
                rest = chars.as_str();
                if ref_num > max_group_count {
                    return Err(format!("No group {ref_num}"));
                }
                // Java greedily consumes digits only as long as the resulting index
                // remains within `groupCount`.
                while let Some(&digit_byte) = rest.as_bytes().first() {
                    if !digit_byte.is_ascii_digit() {
                        break;
                    }
                    let digit = (digit_byte - b'0') as usize;
                    let Some(next_ref) = ref_num.checked_mul(10).and_then(|n| n.checked_add(digit))
                    else {
                        break;
                    };
                    if next_ref > max_group_count {
                        break;
                    }
                    ref_num = next_ref;
                    rest = &rest[1..];
                }
                let _ = write!(out, "${{{ref_num}}}");
            } else {
                return Err("Illegal group reference".to_string());
            }
        }
    }

    out.push_str(rest);
    Ok(Cow::Owned(out))
}

struct ShortRegex {
    short_re: Regex,
    locs: CaptureLocations,
}

impl ShortRegex {
    /// For start-anchored extraction patterns like `^https?://(?:www\.)?([^/]+)/.*$`
    /// with replacement `$1`, build a shortened regex without trailing `.*$` and
    /// slice the input directly via `CaptureLocations`.
    fn try_new(pattern: &str, translated_replacement: &str) -> Option<Self> {
        if translated_replacement != "${1}"
            || !pattern.starts_with('^')
            || !pattern.ends_with(".*$")
        {
            return None;
        }
        let full_hir = regex_syntax::parse(pattern).ok()?;
        let HirKind::Concat(parts) = full_hir.kind() else {
            return None;
        };
        if parts.len() < 3 {
            return None;
        }
        if !matches!(parts.last().map(Hir::kind), Some(HirKind::Look(Look::End))) {
            return None;
        }
        if !matches!(
            parts[parts.len() - 2].kind(),
            HirKind::Repetition(rep)
                if rep.min == 0
                    && rep.max.is_none()
                    && rep.greedy
                    && *rep.sub == Hir::dot(Dot::AnyCharExceptLF)
        ) {
            return None;
        }
        let short = &pattern[..pattern.len() - 3];
        let short_hir = regex_syntax::parse(short).ok()?;
        let properties = short_hir.properties();
        if !properties.look_set_prefix().contains(Look::Start)
            || properties.explicit_captures_len() != 1
        {
            return None;
        }
        let short_re = Regex::new(short).ok()?;
        if short_re.captures_len() != 2 {
            return None;
        }
        let locs = short_re.capture_locations();
        Some(Self { short_re, locs })
    }

    fn replace<'a>(
        &mut self,
        full_re: &Regex,
        val: &'a str,
        translated_replacement: &str,
    ) -> Cow<'a, str> {
        if self.short_re.captures_read(&mut self.locs, val).is_none() {
            return Cow::Borrowed(val);
        }
        if memchr::memchr(b'\n', val.as_bytes()).is_some() {
            return full_re.replace_all(val, translated_replacement);
        }
        if let Some((start, end)) = self.locs.get(1) {
            Cow::Borrowed(&val[start..end])
        } else {
            Cow::Borrowed("")
        }
    }
}

enum StringInput<'a> {
    Utf8(&'a StringArray),
    LargeUtf8(&'a GenericStringArray<i64>),
    Utf8View(&'a StringViewArray),
}

impl<'a> StringInput<'a> {
    fn from_array(array: &'a ArrayRef) -> Result<Self> {
        match array.data_type() {
            DataType::Utf8 => Ok(Self::Utf8(as_generic_string_array::<i32>(array)?)),
            DataType::LargeUtf8 => Ok(Self::LargeUtf8(as_generic_string_array::<i64>(array)?)),
            DataType::Utf8View => Ok(Self::Utf8View(as_string_view_array(array)?)),
            other => Err(generic_internal_err(
                RegexpReplace::NAME,
                &format!("Unsupported string array type: {other:?}"),
            )),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Utf8(a) => a.len(),
            Self::LargeUtf8(a) => a.len(),
            Self::Utf8View(a) => a.len(),
        }
    }

    fn null_count(&self) -> usize {
        match self {
            Self::Utf8(a) => a.null_count(),
            Self::LargeUtf8(a) => a.null_count(),
            Self::Utf8View(a) => a.null_count(),
        }
    }

    fn nulls(&self) -> Option<&NullBuffer> {
        match self {
            Self::Utf8(a) => a.nulls(),
            Self::LargeUtf8(a) => a.nulls(),
            Self::Utf8View(a) => a.nulls(),
        }
    }

    fn value(&self, i: usize) -> &'a str {
        match self {
            Self::Utf8(a) => a.value(i),
            Self::LargeUtf8(a) => a.value(i),
            Self::Utf8View(a) => a.value(i),
        }
    }

    fn data_capacity(&self) -> usize {
        match self {
            Self::Utf8(a) => offset_span_len(a.offsets()),
            Self::LargeUtf8(a) => offset_span_len(a.offsets()),
            Self::Utf8View(_) => 0,
        }
    }
}

enum TextArg<'a> {
    Scalar(Option<&'a str>),
    Array(StringInput<'a>),
}

impl<'a> TextArg<'a> {
    fn from_columnar(col: &'a ColumnarValue) -> Result<Self> {
        match col {
            ColumnarValue::Scalar(scalar) => Ok(Self::Scalar(scalar_str(scalar))),
            ColumnarValue::Array(array) => Ok(Self::Array(StringInput::from_array(array)?)),
        }
    }

    fn is_always_null(&self) -> bool {
        match self {
            Self::Scalar(s) => s.is_none(),
            Self::Array(a) => a.null_count() == a.len(),
        }
    }

    fn nulls(&self) -> Option<&NullBuffer> {
        match self {
            Self::Scalar(_) => None,
            Self::Array(a) => a.nulls(),
        }
    }

    fn value(&self, i: usize) -> &'a str {
        match self {
            Self::Scalar(Some(s)) => s,
            Self::Scalar(None) => "",
            Self::Array(a) => a.value(i),
        }
    }

    fn array_len(&self) -> Option<usize> {
        match self {
            Self::Scalar(_) => None,
            Self::Array(a) => Some(a.len()),
        }
    }

    fn data_capacity(&self) -> usize {
        match self {
            Self::Scalar(Some(s)) => s.len(),
            Self::Scalar(None) => 0,
            Self::Array(a) => a.data_capacity(),
        }
    }
}

trait StringOutputBuilder: Sized {
    fn create(item_capacity: usize, data_capacity: usize) -> Self;
    fn append_null_placeholder(&mut self) -> Result<()>;
    fn append_str(&mut self, value: &str) -> Result<()>;
    fn finish_array(self, nulls: Option<NullBuffer>) -> Result<ArrayRef>;
}

impl<O: OffsetSizeTrait> StringOutputBuilder for GenericStringArrayBuilder<O> {
    fn create(item_capacity: usize, data_capacity: usize) -> Self {
        Self::with_capacity(item_capacity, data_capacity)
    }

    fn append_null_placeholder(&mut self) -> Result<()> {
        self.try_append_placeholder()
    }

    fn append_str(&mut self, value: &str) -> Result<()> {
        self.try_append_value(value)
    }

    fn finish_array(self, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        Ok(Arc::new(self.finish(nulls)?))
    }
}

impl StringOutputBuilder for StringViewArrayBuilder {
    fn create(item_capacity: usize, _data_capacity: usize) -> Self {
        Self::with_capacity(item_capacity)
    }

    fn append_null_placeholder(&mut self) -> Result<()> {
        self.try_append_placeholder()
    }

    fn append_str(&mut self, value: &str) -> Result<()> {
        self.try_append_value(value)
    }

    fn finish_array(self, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        Ok(Arc::new(self.finish(nulls)?))
    }
}

struct TranslationMemo<'a> {
    cache: HashMap<(&'a str, &'a str), std::result::Result<String, String>>,
    overflow: Option<std::result::Result<String, String>>,
}

impl<'a> TranslationMemo<'a> {
    fn new() -> Self {
        Self {
            cache: HashMap::new(),
            overflow: None,
        }
    }

    fn resolve<'m>(
        &'m mut self,
        pattern: &'a str,
        replacement: &'a str,
        re: &Regex,
    ) -> std::result::Result<Cow<'m, str>, &'m str>
    where
        'a: 'm,
    {
        if !replacement.contains(['\\', '$']) {
            return Ok(Cow::Borrowed(replacement));
        }
        let key = (pattern, replacement);
        let entry_ref =
            if self.cache.len() >= MAX_DISTINCT_TRANSLATIONS && !self.cache.contains_key(&key) {
                self.overflow
                    .insert(translate_java_replacement(replacement, re).map(Cow::into_owned))
            } else {
                match self.cache.entry(key) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry
                        .insert(translate_java_replacement(replacement, re).map(Cow::into_owned)),
                }
            };
        match entry_ref {
            Ok(s) => Ok(Cow::Borrowed(s.as_str())),
            Err(err) => Err(err.as_str()),
        }
    }
}

fn execute_regexp_replace(
    source: &ColumnarValue,
    pattern: &ColumnarValue,
    replacement: &ColumnarValue,
    leaf_type: &DataType,
) -> Result<ArrayRef> {
    let source_arg = TextArg::from_columnar(source)?;
    let pattern_arg = TextArg::from_columnar(pattern)?;
    let replacement_arg = TextArg::from_columnar(replacement)?;

    let len = source_arg
        .array_len()
        .or_else(|| pattern_arg.array_len())
        .or_else(|| replacement_arg.array_len())
        .unwrap_or(1);

    if len == 0
        || source_arg.is_always_null()
        || pattern_arg.is_always_null()
        || replacement_arg.is_always_null()
    {
        return Ok(new_null_array(leaf_type, len));
    }

    if let (TextArg::Scalar(Some(pat)), TextArg::Scalar(Some(rep))) =
        (&pattern_arg, &replacement_arg)
    {
        let source_array = match source {
            ColumnarValue::Array(arr) => Arc::clone(arr),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(1)?,
        };
        let source_input = StringInput::from_array(&source_array)?;
        let re = compile_regex(pat)?;
        match translate_java_replacement(rep, &re) {
            Ok(translated) => {
                let short_re = ShortRegex::try_new(pat, &translated);
                return match leaf_type {
                    DataType::Utf8 => run_static_replace_typed::<GenericStringArrayBuilder<i32>>(
                        &source_input,
                        &re,
                        short_re,
                        &translated,
                    ),
                    DataType::LargeUtf8 => {
                        run_static_replace_typed::<GenericStringArrayBuilder<i64>>(
                            &source_input,
                            &re,
                            short_re,
                            &translated,
                        )
                    }
                    DataType::Utf8View => run_static_replace_typed::<StringViewArrayBuilder>(
                        &source_input,
                        &re,
                        short_re,
                        &translated,
                    ),
                    other => Err(generic_internal_err(
                        RegexpReplace::NAME,
                        &format!("Unsupported leaf data type: {other:?}"),
                    )),
                };
            }
            Err(err_msg) => {
                for i in 0..source_input.len() {
                    if !source_input.nulls().is_some_and(|n| n.is_null(i))
                        && re.is_match(source_input.value(i))
                    {
                        return Err(generic_exec_err(RegexpReplace::NAME, &err_msg));
                    }
                }
                return Ok(source_array);
            }
        }
    }

    match leaf_type {
        DataType::Utf8 => run_general_replace_typed::<GenericStringArrayBuilder<i32>>(
            len,
            &source_arg,
            &pattern_arg,
            &replacement_arg,
        ),
        DataType::LargeUtf8 => run_general_replace_typed::<GenericStringArrayBuilder<i64>>(
            len,
            &source_arg,
            &pattern_arg,
            &replacement_arg,
        ),
        DataType::Utf8View => run_general_replace_typed::<StringViewArrayBuilder>(
            len,
            &source_arg,
            &pattern_arg,
            &replacement_arg,
        ),
        other => Err(generic_internal_err(
            RegexpReplace::NAME,
            &format!("Unsupported leaf data type: {other:?}"),
        )),
    }
}

fn run_static_replace_typed<B: StringOutputBuilder>(
    source: &StringInput<'_>,
    re: &Regex,
    mut short_re: Option<ShortRegex>,
    translated_replacement: &str,
) -> Result<ArrayRef> {
    let len = source.len();
    let nulls = source.nulls().cloned();
    let mut builder = B::create(len, source.data_capacity());

    match &nulls {
        None => {
            for i in 0..len {
                let replaced = match short_re.as_mut() {
                    Some(short) => short.replace(re, source.value(i), translated_replacement),
                    None => re.replace_all(source.value(i), translated_replacement),
                };
                builder.append_str(replaced.as_ref())?;
            }
        }
        Some(validity) => {
            for i in 0..len {
                if validity.is_valid(i) {
                    let replaced = match short_re.as_mut() {
                        Some(short) => short.replace(re, source.value(i), translated_replacement),
                        None => re.replace_all(source.value(i), translated_replacement),
                    };
                    builder.append_str(replaced.as_ref())?;
                } else {
                    builder.append_null_placeholder()?;
                }
            }
        }
    }

    builder.finish_array(nulls)
}

fn run_general_replace_typed<'a, B: StringOutputBuilder>(
    len: usize,
    source: &TextArg<'a>,
    pattern: &TextArg<'a>,
    replacement: &TextArg<'a>,
) -> Result<ArrayRef> {
    let nulls = NullBuffer::union_many([source.nulls(), pattern.nulls(), replacement.nulls()]);
    let data_capacity = match source {
        TextArg::Array(_) => source.data_capacity(),
        TextArg::Scalar(_) => source.data_capacity().saturating_mul(len),
    };
    let mut builder = B::create(len, data_capacity);
    let mut regex_memo = StrMemo::new();
    let mut translation_memo = TranslationMemo::new();

    for i in 0..len {
        if nulls.as_ref().is_some_and(|n| n.is_null(i)) {
            builder.append_null_placeholder()?;
            continue;
        }
        let val = source.value(i);
        let pat = pattern.value(i);
        let rep = replacement.value(i);
        let re = regex_memo.get_or_try_insert_ref(pat, compile_regex)?;
        match translation_memo.resolve(pat, rep, re) {
            Ok(translated) => {
                let replaced = re.replace_all(val, translated.as_ref());
                builder.append_str(replaced.as_ref())?;
            }
            Err(err_msg) => {
                if re.is_match(val) {
                    return Err(generic_exec_err(RegexpReplace::NAME, err_msg));
                }
                builder.append_str(val)?;
            }
        }
    }

    builder.finish_array(nulls)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use arrow::array::{DictionaryArray, Int32Array, LargeStringArray, StringViewArray};
    use arrow::datatypes::Int32Type;
    use datafusion_common::config::ConfigOptions;

    use super::*;
    use crate::scalar::string::utils::tests::test_function;

    fn translate(pattern: &str, replacement: &str) -> std::result::Result<String, String> {
        let re = Regex::new(pattern).expect("valid test regex");
        translate_java_replacement(replacement, &re).map(Cow::into_owned)
    }

    fn apply(subject: &str, pattern: &str, replacement: &str) -> Result<String> {
        let udf = RegexpReplace::new();
        let args = vec![
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(subject.to_string()))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(pattern.to_string()))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(replacement.to_string()))),
        ];
        let arg_fields: Vec<FieldRef> = (0..3)
            .map(|i| Arc::new(Field::new(format!("f_{i}"), DataType::Utf8, false)))
            .collect();
        let scalar_refs = [
            Some(ScalarValue::Utf8(Some(subject.to_string()))),
            Some(ScalarValue::Utf8(Some(pattern.to_string()))),
            Some(ScalarValue::Utf8(Some(replacement.to_string()))),
        ];
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[
                scalar_refs[0].as_ref(),
                scalar_refs[1].as_ref(),
                scalar_refs[2].as_ref(),
            ],
        })?;
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        match out {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s))) => Ok(s),
            other => internal_err!("unexpected output: {other:?}"),
        }
    }

    #[test]
    fn test_translate_java_replacement_groups_and_escapes() {
        assert_eq!(
            translate("(^|_)rank(_|$)", "$1rank_plus$2"),
            Ok("${1}rank_plus${2}".to_string())
        );
        assert_eq!(
            translate("(^|_)rank(_|$)", "$1-x-$2"),
            Ok("${1}-x-${2}".to_string())
        );
        assert!(translate("(^|_)rank(_|$)", "${1}rank_plus${2}").is_err());

        // Group 0
        assert_eq!(translate("b", "[$0]"), Ok("[${0}]".to_string()));
        assert_eq!(translate("(b)", "[$0]"), Ok("[${0}]".to_string()));
        assert_eq!(translate("a", "$00"), Ok("${0}".to_string()));
        assert_eq!(translate("a", "$01"), Ok("${0}1".to_string()));

        // Multi-digit group rules
        assert_eq!(translate("(a)", "$10"), Ok("${1}0".to_string()));
        assert_eq!(translate("(a)", "$123"), Ok("${1}23".to_string()));
        assert_eq!(translate("x(a)", "$01"), Ok("${1}".to_string()));
        assert_eq!(translate("x(a)", "$02"), Ok("${0}2".to_string()));
        assert_eq!(translate("x(a)", "$001"), Ok("${1}".to_string()));

        let twelve_groups = "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)";
        assert_eq!(translate(twelve_groups, "$10"), Ok("${10}".to_string()));
        assert_eq!(translate(twelve_groups, "$12"), Ok("${12}".to_string()));
        assert_eq!(translate(twelve_groups, "$13"), Ok("${1}3".to_string()));
        assert_eq!(translate(twelve_groups, "$123"), Ok("${12}3".to_string()));
        assert_eq!(translate(twelve_groups, "$012"), Ok("${12}".to_string()));
        assert_eq!(translate(twelve_groups, "$013"), Ok("${1}3".to_string()));
        assert!(translate("(a)", "$99999999999999999999").is_err());
        assert_eq!(
            translate("(a)", "$199999999999999999999"),
            Ok("${1}99999999999999999999".to_string())
        );

        // Named groups
        assert_eq!(
            translate(r"(?<num>\d+)", "${num}"),
            Ok("${num}".to_string())
        );
        assert_eq!(
            translate(r"(?<num>\d+)", "${num}abc"),
            Ok("${num}abc".to_string())
        );
        assert_eq!(
            translate(r"(?<n1>\d+)", "${n1}abc"),
            Ok("${n1}abc".to_string())
        );
        assert_eq!(
            translate(r"(?<num_1>\d+)", "${num_1}"),
            Ok("${num_1}".to_string())
        );
        assert!(translate(r"(?<num>\d+)", "${missing}").is_err());
        assert!(translate(r"(?<num>\d+)", "${num_1}").is_err());
        assert!(translate(r"(?<num>\d+)", "${}").is_err());
        assert!(translate(r"(?<num>\d+)", "${num").is_err());
        assert!(translate(r"(?<num>\d+)", "${1}").is_err());
        assert!(translate(r"(?<num>\d+)", "$num").is_err());

        // Escapes and dollar errors
        assert_eq!(translate("(a)", r"\$1"), Ok("$$1".to_string()));
        assert_eq!(translate("(a)", r"\$1foo"), Ok("$$1foo".to_string()));
        assert_eq!(translate("(a)", r"\\$1"), Ok(r"\${1}".to_string()));
        assert_eq!(translate("(a)", r"\\\$1"), Ok(r"\$$1".to_string()));
        assert_eq!(translate("(a)", r"\\1"), Ok(r"\1".to_string()));
        assert_eq!(translate("(a)", r"\1"), Ok("1".to_string()));
        assert_eq!(translate("(a)", r"\\"), Ok(r"\".to_string()));
        assert_eq!(translate("(a)", r"\a"), Ok("a".to_string()));
        assert_eq!(translate("(a)", r"\$"), Ok("$$".to_string()));
        assert_eq!(translate("(a)", r"\😀"), Ok("😀".to_string()));
        assert!(translate("(a)", r"\").is_err());
        assert!(translate("(a)", "$").is_err());
        assert!(translate("(a)", "$$").is_err());
        assert!(translate("(a)", "$ ").is_err());
        assert!(translate("(a)", "$-").is_err());
        assert!(translate("(a)", "$a").is_err());
        assert!(translate("(a)", "$1$").is_err());
        assert!(translate("(a)", "$\u{0661}").is_err());
        assert_eq!(
            translate("(a)", "$1\u{0662}"),
            Ok("${1}\u{0662}".to_string())
        );
        assert_eq!(translate("(a)", "$1é"), Ok("${1}é".to_string()));
    }

    #[test]
    fn test_regexp_replace_java_semantics() -> Result<()> {
        assert_eq!(
            apply("rank", "(^|_)rank(_|$)", "$1rank_plus$2")?,
            "rank_plus"
        );
        assert_eq!(
            apply("rank_region", "(^|_)rank(_|$)", "$1rank_plus$2")?,
            "rank_plus_region"
        );
        assert_eq!(
            apply("region_rank", "(^|_)rank(_|$)", "$1rank_plus$2")?,
            "region_rank_plus"
        );
        assert_eq!(apply("rank", "(^|_)rank(_|$)", "$1_foo$2")?, "_foo");
        assert_eq!(apply("rank", "(^|_)rank(_|$)", "$1-x-$2")?, "-x-");
        assert!(apply("rank", "(^|_)rank(_|$)", "${1}rank_plus${2}").is_err());

        assert_eq!(apply("abc", "b", "[$0]")?, "a[b]c");
        assert_eq!(apply("xa", "x(a)", "$0-$01-$02-$10")?, "xa-a-xa2-a0");
        assert_eq!(
            apply(
                "abcdefghijkl",
                "(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)",
                "$10-$12-$13-$123-$012"
            )?,
            "j-l-a3-l3-l"
        );
        assert_eq!(apply("123", r"(?<num>\d+)", "${num}abc")?, "123abc");
        assert_eq!(apply("ac", "(a)(b)?(c)", "$1-$2-$3")?, "a--c");
        assert_eq!(apply("a", "(a)", r"\$1")?, "$1");
        assert_eq!(apply("a", "(a)", r"\$1foo")?, "$1foo");
        assert_eq!(apply("a", "(a)", r"\\$1")?, r"\a");
        assert_eq!(apply("a", "(a)", r"\\1")?, r"\1");
        assert_eq!(apply("a", "(a)", r"\1")?, "1");

        // Error only triggers when pattern matches
        assert_eq!(apply("zzz", "(a)", "$2")?, "zzz");
        assert_eq!(apply("zzz", "(a)", "$")?, "zzz");
        assert_eq!(apply("zzz", "(a)", r"\")?, "zzz");
        assert_eq!(apply("zzz", "(a)", "$$")?, "zzz");
        assert_eq!(apply("zzz", "(a)", "${missing}")?, "zzz");

        assert!(apply("a", "(a)", "$2").is_err());
        assert!(apply("a", "(a)", "$").is_err());
        assert!(apply("a", "(a)", r"\").is_err());
        assert!(apply("a", "(a)", "$$").is_err());
        assert!(apply("a", "(a)", "${missing}").is_err());

        // Short-regex fast path & edge cases
        assert_eq!(
            apply(
                "https://www.example.com/path/to/page",
                r"^https?://(?:www\.)?([^/]+)/.*$",
                "$1"
            )?,
            "example.com"
        );
        assert_eq!(
            apply(
                "https://www.example.com/path\nmore",
                r"^https?://(?:www\.)?([^/]+)/.*$",
                "$1"
            )?,
            "https://www.example.com/path\nmore"
        );
        assert_eq!(apply("a123", "^(a)|^b.*$", "$1")?, "a123");
        assert_eq!(apply("-abc", r"^(\d+)?-.*$", "$1")?, "");
        assert_eq!(apply("a\rb", r"^(?R)(a).*$", "$1")?, "a\rb");
        assert_eq!(apply("a\nb", r"^(?s)(a).*$", "$1")?, "a");
        assert_eq!(apply("a..", r"^(a)\.*$", "$1")?, "a");
        assert_eq!(apply("a..", r"^(a)\..*$", "$1")?, "a");
        assert_eq!(apply("\nb", r"^(?m)([\s\S]).*$", "$1")?, "\n");
        Ok(())
    }

    #[test]
    fn test_regexp_replace_string_types_and_nulls() -> Result<()> {
        test_function!(
            RegexpReplace::new(),
            vec![
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("rank_region".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("(^|_)rank(_|$)".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("$1rank_plus$2".to_string()))),
            ],
            Ok(Some("rank_plus_region")),
            &str,
            DataType::Utf8,
            StringArray
        );
        test_function!(
            RegexpReplace::new(),
            vec![
                ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("rank_region".to_string()))),
                ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("(^|_)rank(_|$)".to_string()))),
                ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some("$1rank_plus$2".to_string()))),
            ],
            Ok(Some("rank_plus_region")),
            &str,
            DataType::LargeUtf8,
            LargeStringArray
        );
        test_function!(
            RegexpReplace::new(),
            vec![
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("rank_region".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("(^|_)rank(_|$)".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8View(Some("$1rank_plus$2".to_string()))),
            ],
            Ok(Some("rank_plus_region")),
            &str,
            DataType::Utf8View,
            StringViewArray
        );
        // Null short-circuit prevents invalid pattern or replacement errors
        test_function!(
            RegexpReplace::new(),
            vec![
                ColumnarValue::Scalar(ScalarValue::Utf8(None)),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("[".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("$2".to_string()))),
            ],
            Ok(None),
            &str,
            DataType::Utf8,
            StringArray
        );
        test_function!(
            RegexpReplace::new(),
            vec![
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("abc".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("[".to_string()))),
                ColumnarValue::Scalar(ScalarValue::Utf8(None)),
            ],
            Ok(None),
            &str,
            DataType::Utf8,
            StringArray
        );
        Ok(())
    }

    #[test]
    fn test_regexp_replace_column_pattern_and_replacement() -> Result<()> {
        let udf = RegexpReplace::new();
        let source = Arc::new(StringArray::from(vec![
            Some("rank_region"),
            Some("zzz"),
            None,
            Some("a1"),
            Some("rank"),
        ])) as ArrayRef;
        let pattern = Arc::new(StringArray::from(vec![
            Some("(^|_)rank(_|$)"),
            Some("(a)"),
            Some("["),
            Some(r"([a-z])(\d)"),
            Some("(^|_)rank(_|$)"),
        ])) as ArrayRef;
        let replacement = Arc::new(StringArray::from(vec![
            Some("$1rank_plus$2"),
            Some("$2"),
            Some("$9"),
            Some(r"\$1=$1,$2"),
            Some("$1-x-$2"),
        ])) as ArrayRef;
        let arg_fields: Vec<FieldRef> = (0..3)
            .map(|i| Arc::new(Field::new(format!("f_{i}"), DataType::Utf8, true)))
            .collect();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None, None],
        })?;
        assert!(return_field.is_nullable());
        let result = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(source),
                    ColumnarValue::Array(pattern),
                    ColumnarValue::Array(replacement),
                ],
                arg_fields,
                number_rows: 5,
                return_field,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .to_array(5)?;
        let actual = result
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(actual.value(0), "rank_plus_region");
        assert_eq!(actual.value(1), "zzz");
        assert!(actual.is_null(2));
        assert_eq!(actual.value(3), "$1=a,1");
        assert_eq!(actual.value(4), "-x-");
        Ok(())
    }

    #[test]
    fn test_regexp_replace_dictionary_preservation() -> Result<()> {
        let udf = RegexpReplace::new();
        let values = Arc::new(StringArray::from(vec!["rank", "unused_b"]));
        let keys = Int32Array::from(vec![Some(0), None, Some(0)]);
        let dict = Arc::new(DictionaryArray::<Int32Type>::new(keys, values)) as ArrayRef;
        let arg_fields = vec![
            Arc::new(Field::new(
                "f_0",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            )),
            Arc::new(Field::new("f_1", DataType::Utf8, false)),
            Arc::new(Field::new("f_2", DataType::Utf8, false)),
        ];
        let pat_scalar = ScalarValue::Utf8(Some("(unused_b)|(?:(^|_)rank(_|$))".to_string()));
        let rep_scalar = ScalarValue::Utf8(Some("$2rank_plus$3".to_string()));
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&pat_scalar), Some(&rep_scalar)],
        })?;
        assert_eq!(
            return_field.data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        // "unused_b" triggers group 1 -> if unpruned, wait: "$2rank_plus$3" is valid,
        // so also test with a pattern that only errors on "unused_b".
        let pat_err = ScalarValue::Utf8(Some("(unused_b)".to_string()));
        let rep_err = ScalarValue::Utf8(Some("$2".to_string()));
        let return_field_err = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, Some(&pat_err), Some(&rep_err)],
        })?;
        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::clone(&dict)),
                    ColumnarValue::Scalar(pat_err),
                    ColumnarValue::Scalar(rep_err),
                ],
                arg_fields: arg_fields.clone(),
                number_rows: 3,
                return_field: return_field_err,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .to_array(3)?;
        let out_cast = arrow::compute::cast(&out, &DataType::Utf8)?;
        let actual = out_cast
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(actual.value(0), "rank");
        assert!(actual.is_null(1));
        assert_eq!(actual.value(2), "rank");

        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(dict),
                    ColumnarValue::Scalar(pat_scalar),
                    ColumnarValue::Scalar(rep_scalar),
                ],
                arg_fields,
                number_rows: 3,
                return_field,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .to_array(3)?;
        assert!(matches!(out.data_type(), DataType::Dictionary(_, _)));
        let out_cast = arrow::compute::cast(&out, &DataType::Utf8)?;
        let actual = out_cast
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        assert_eq!(actual.value(0), "rank_plus");
        assert!(actual.is_null(1));
        assert_eq!(actual.value(2), "rank_plus");
        Ok(())
    }

    #[test]
    fn test_regexp_replace_nullability_and_type_rejection() -> Result<()> {
        let udf = RegexpReplace::new();
        let non_null_fields: Vec<FieldRef> = (0..3)
            .map(|i| Arc::new(Field::new(format!("f_{i}"), DataType::Utf8, false)))
            .collect();
        let field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &non_null_fields,
            scalar_arguments: &[None, None, None],
        })?;
        assert!(!field.is_nullable());

        let with_null_type = vec![
            Arc::new(Field::new("f_0", DataType::Null, true)),
            Arc::new(Field::new("f_1", DataType::Utf8, false)),
            Arc::new(Field::new("f_2", DataType::Utf8, false)),
        ];
        let field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &with_null_type,
            scalar_arguments: &[None, None, None],
        })?;
        assert!(field.is_nullable());
        assert_eq!(field.data_type(), &DataType::Utf8);

        let list_type = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
        assert!(
            udf.coerce_types(&[list_type, DataType::Utf8, DataType::Utf8])
                .is_err()
        );
        assert!(udf.coerce_types(&[DataType::Utf8, DataType::Utf8]).is_err());
        Ok(())
    }

    #[test]
    fn test_regexp_replace_memo_overflow() -> Result<()> {
        let udf = RegexpReplace::new();
        let total = MAX_DISTINCT_TRANSLATIONS + 10;
        let sources: Vec<String> = (0..total).map(|i| format!("x{i}")).collect();
        let patterns: Vec<String> = (0..total).map(|i| format!(r"(x)({i})")).collect();
        let replacements: Vec<String> = (0..total).map(|i| format!("$1_{i}_$2")).collect();

        let src_arr = Arc::new(StringArray::from(sources)) as ArrayRef;
        let pat_arr = Arc::new(StringArray::from(patterns)) as ArrayRef;
        let rep_arr = Arc::new(StringArray::from(replacements)) as ArrayRef;
        let arg_fields: Vec<FieldRef> = (0..3)
            .map(|i| Arc::new(Field::new(format!("f_{i}"), DataType::Utf8, false)))
            .collect();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None, None],
        })?;
        let out = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(src_arr),
                    ColumnarValue::Array(pat_arr),
                    ColumnarValue::Array(rep_arr),
                ],
                arg_fields,
                number_rows: total,
                return_field,
                config_options: Arc::new(ConfigOptions::default()),
            })?
            .to_array(total)?;
        let actual = out
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        for i in 0..total {
            assert_eq!(actual.value(i), format!("x_{i}_{i}"));
        }
        Ok(())
    }
}
