// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericStringArray, GenericStringBuilder, OffsetSizeTrait,
    StringViewArray, StringViewBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use memchr::memchr;
use regex_syntax::hir::{Class, Hir, HirKind, Look};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PrefixPattern {
    Literal(Vec<u8>),
    /// Sequence of literal bytes and `.` (any single UTF-8 scalar value except `\n`).
    Mixed(Vec<PrefixAtom>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PrefixAtom {
    Bytes(Vec<u8>),
    AnyCharNoNewline,
}

impl PrefixPattern {
    #[inline]
    fn match_prefix(&self, s: &str, pos: usize) -> Option<usize> {
        let rest = s.get(pos..)?;
        match self {
            Self::Literal(lit) => rest.as_bytes().starts_with(lit).then_some(pos + lit.len()),
            Self::Mixed(atoms) => {
                let mut cur = pos;
                for atom in atoms {
                    let r = s.get(cur..)?;
                    match atom {
                        PrefixAtom::Bytes(lit) => {
                            if !r.as_bytes().starts_with(lit) {
                                return None;
                            }
                            cur += lit.len();
                        }
                        PrefixAtom::AnyCharNoNewline => {
                            let ch = r.chars().next()?;
                            if ch == '\n' {
                                return None;
                            }
                            cur += ch.len_utf8();
                        }
                    }
                }
                Some(cur)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PrefixStep {
    Required(PrefixPattern),
    Optional(PrefixPattern),
}

/// Maximum number of optional prefix steps allowed in `AnchoredExtractMatcher`.
/// Bounding this prevents exponential backtracking (`O(2^k)`) on adversarial
/// regexes with many consecutive optional groups; patterns exceeding this limit
/// fall back to linear-time `regex::Regex`.
const MAX_OPTIONAL_PREFIX_STEPS: usize = 4;

/// Precompiled matcher for anchored single-capture extraction patterns of the form:
/// `^<prefix>([^<delim>]+)<delim>.*$` with replacement `${1}` / `$1`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AnchoredExtractMatcher {
    prefix: Vec<PrefixStep>,
    delim: u8,
}

impl AnchoredExtractMatcher {
    pub fn try_compile(pattern: &str) -> Option<Self> {
        let hir = regex_syntax::Parser::new().parse(pattern).ok()?;
        let mut items = Vec::new();
        flatten_concat(&hir, &mut items);
        if items.len() < 4 {
            return None;
        }
        // Must start with `^` (Start) and end with `.*$` (dot not matching `\n`).
        if !matches!(items.first()?.kind(), HirKind::Look(Look::Start)) {
            return None;
        }
        if !matches!(items.last()?.kind(), HirKind::Look(Look::End)) {
            return None;
        }
        if !is_dot_star_no_newline(items.get(items.len() - 2)?) {
            return None;
        }
        let delim_bytes = extract_literal_bytes(items.get(items.len() - 3)?)?;
        if delim_bytes.len() != 1 || !delim_bytes[0].is_ascii() {
            return None;
        }
        let delim = delim_bytes[0];

        let capture_hir = items.get(items.len() - 4)?;
        if !is_single_negated_ascii_plus_capture(capture_hir, delim) {
            return None;
        }

        let mut prefix = Vec::new();
        let mut optional_count = 0usize;
        for item in &items[1..items.len() - 4] {
            if let Some(pat) = extract_prefix_pattern(item) {
                if let (
                    Some(PrefixStep::Required(PrefixPattern::Literal(prev))),
                    PrefixPattern::Literal(next),
                ) = (prefix.last_mut(), &pat)
                {
                    prev.extend_from_slice(next);
                } else {
                    prefix.push(PrefixStep::Required(pat));
                }
            } else {
                let pat = extract_optional_prefix_pattern(item)?;
                optional_count += 1;
                if optional_count > MAX_OPTIONAL_PREFIX_STEPS {
                    return None;
                }
                prefix.push(PrefixStep::Optional(pat));
            }
        }
        Some(Self { prefix, delim })
    }

    #[inline]
    pub fn apply<'a>(&self, s: &'a str) -> &'a str {
        let (start_step, start_pos) = match self.prefix.first() {
            Some(PrefixStep::Required(pat)) => {
                let Some(next) = pat.match_prefix(s, 0) else {
                    return s;
                };
                (1, next)
            }
            _ => (0, 0),
        };
        if memchr(self.delim, &s.as_bytes()[start_pos..]).is_none() {
            return s;
        }
        match self.match_from(s, start_step, start_pos) {
            Some((start, end)) => &s[start..end],
            None => s,
        }
    }

    fn match_from(&self, s: &str, step_idx: usize, pos: usize) -> Option<(usize, usize)> {
        if step_idx == self.prefix.len() {
            let rest = s.as_bytes().get(pos..)?;
            let rel = memchr(self.delim, rest)?;
            if rel == 0 {
                return None;
            }
            let after_delim = rest.get(rel + 1..)?;
            if memchr(b'\n', after_delim).is_some() {
                return None;
            }
            return Some((pos, pos + rel));
        }

        match &self.prefix[step_idx] {
            PrefixStep::Required(pat) => {
                let next_pos = pat.match_prefix(s, pos)?;
                self.match_from(s, step_idx + 1, next_pos)
            }
            PrefixStep::Optional(pat) => {
                // Greedy: try consuming the optional prefix first, backtrack if needed.
                if let Some(next_pos) = pat.match_prefix(s, pos)
                    && let Some(found) = self.match_from(s, step_idx + 1, next_pos)
                {
                    return Some(found);
                }
                self.match_from(s, step_idx + 1, pos)
            }
        }
    }
}

fn flatten_concat<'a>(hir: &'a Hir, out: &mut Vec<&'a Hir>) {
    match hir.kind() {
        HirKind::Concat(subs) => {
            for sub in subs {
                flatten_concat(sub, out);
            }
        }
        _ => out.push(hir),
    }
}

fn extract_literal_bytes(hir: &Hir) -> Option<Vec<u8>> {
    match hir.kind() {
        HirKind::Literal(lit) => Some(lit.0.to_vec()),
        HirKind::Concat(subs) => {
            let mut out = Vec::new();
            for sub in subs {
                out.extend_from_slice(&extract_literal_bytes(sub)?);
            }
            Some(out)
        }
        _ => None,
    }
}

fn is_dot_no_newline(hir: &Hir) -> bool {
    match hir.kind() {
        HirKind::Class(Class::Unicode(cls)) => {
            let ranges = cls.ranges();
            ranges.len() == 2
                && ranges[0].start() == '\0'
                && ranges[0].end() == '\t'
                && ranges[1].start() == '\x0b'
                && ranges[1].end() == '\u{10FFFF}'
        }
        _ => false,
    }
}

fn extract_prefix_pattern(hir: &Hir) -> Option<PrefixPattern> {
    if let Some(lit) = extract_literal_bytes(hir) {
        return Some(PrefixPattern::Literal(lit));
    }
    let mut flat = Vec::new();
    flatten_concat(hir, &mut flat);
    let mut atoms = Vec::new();
    for item in flat {
        if let Some(lit) = extract_literal_bytes(item) {
            if let Some(PrefixAtom::Bytes(prev)) = atoms.last_mut() {
                prev.extend_from_slice(&lit);
            } else {
                atoms.push(PrefixAtom::Bytes(lit));
            }
        } else if is_dot_no_newline(item) {
            atoms.push(PrefixAtom::AnyCharNoNewline);
        } else {
            return None;
        }
    }
    if atoms.is_empty() {
        None
    } else {
        Some(PrefixPattern::Mixed(atoms))
    }
}

fn extract_optional_prefix_pattern(hir: &Hir) -> Option<PrefixPattern> {
    match hir.kind() {
        HirKind::Repetition(rep) if rep.min == 0 && rep.max == Some(1) && rep.greedy => {
            extract_prefix_pattern(&rep.sub)
        }
        _ => None,
    }
}

fn is_dot_star_no_newline(hir: &Hir) -> bool {
    let HirKind::Repetition(rep) = hir.kind() else {
        return false;
    };
    rep.min == 0 && rep.max.is_none() && rep.greedy && is_dot_no_newline(&rep.sub)
}

fn is_single_negated_ascii_plus_capture(hir: &Hir, delim: u8) -> bool {
    let HirKind::Capture(cap) = hir.kind() else {
        return false;
    };
    if cap.index != 1 {
        return false;
    }
    let HirKind::Repetition(rep) = cap.sub.kind() else {
        return false;
    };
    if rep.min != 1 || rep.max.is_some() || !rep.greedy {
        return false;
    }
    let HirKind::Class(Class::Unicode(cls)) = rep.sub.kind() else {
        return false;
    };
    let ranges = cls.ranges();
    if delim == 0 {
        ranges.len() == 1 && ranges[0].start() == '\x01' && ranges[0].end() == '\u{10FFFF}'
    } else {
        let before = char::from(delim - 1);
        let after = char::from(delim + 1);
        ranges.len() == 2
            && ranges[0].start() == '\0'
            && ranges[0].end() == before
            && ranges[1].start() == after
            && ranges[1].end() == '\u{10FFFF}'
    }
}

/// Fast `regexp_replace` implementation for pre-verified anchored single-capture
/// extraction patterns (e.g. `^https?://(?:www\.)?([^/]+)/.*$` -> `${1}`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FastAnchoredRegexpReplace {
    pattern: String,
    matcher: AnchoredExtractMatcher,
    signature: Signature,
}

impl FastAnchoredRegexpReplace {
    pub fn try_new(pattern: &str) -> Option<Self> {
        let matcher = AnchoredExtractMatcher::try_compile(pattern)?;
        let string_types = [DataType::Utf8View, DataType::Utf8, DataType::LargeUtf8];
        let mut sigs = Vec::with_capacity(string_types.len());
        for dt in string_types {
            sigs.push(TypeSignature::Exact(vec![
                dt,
                DataType::Utf8,
                DataType::Utf8,
            ]));
        }
        Some(Self {
            pattern: pattern.to_string(),
            matcher,
            signature: Signature::one_of(sigs, Volatility::Immutable),
        })
    }

    pub fn pattern(&self) -> &str {
        &self.pattern
    }
}

impl ScalarUDFImpl for FastAnchoredRegexpReplace {
    fn name(&self) -> &str {
        "regexp_replace"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types.first().cloned().unwrap_or(DataType::Utf8))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let dt = args
            .arg_fields
            .first()
            .map(|f| f.data_type().clone())
            .unwrap_or(DataType::Utf8);
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(input) = args.args.first() else {
            return internal_err!("regexp_replace expects at least 1 argument");
        };
        match input {
            ColumnarValue::Scalar(scalar) => match scalar {
                ScalarValue::Utf8(opt) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8(
                    opt.as_deref().map(|s| self.matcher.apply(s).to_string()),
                ))),
                ScalarValue::LargeUtf8(opt) => Ok(ColumnarValue::Scalar(ScalarValue::LargeUtf8(
                    opt.as_deref().map(|s| self.matcher.apply(s).to_string()),
                ))),
                ScalarValue::Utf8View(opt) => Ok(ColumnarValue::Scalar(ScalarValue::Utf8View(
                    opt.as_deref().map(|s| self.matcher.apply(s).to_string()),
                ))),
                other => exec_err!("Unsupported scalar type for regexp_replace: {other:?}"),
            },
            ColumnarValue::Array(array) => {
                let out: ArrayRef = match array.data_type() {
                    DataType::Utf8View => eval_string_view(array.as_string_view(), &self.matcher),
                    DataType::Utf8 => {
                        eval_generic_string::<i32>(array.as_string::<i32>(), &self.matcher)
                    }
                    DataType::LargeUtf8 => {
                        eval_generic_string::<i64>(array.as_string::<i64>(), &self.matcher)
                    }
                    other => {
                        return exec_err!("Unsupported array type for regexp_replace: {other:?}");
                    }
                };
                Ok(ColumnarValue::Array(out))
            }
        }
    }
}

fn eval_string_view(array: &StringViewArray, matcher: &AnchoredExtractMatcher) -> ArrayRef {
    let mut builder = StringViewBuilder::with_capacity(array.len());
    if array.null_count() == 0 {
        for i in 0..array.len() {
            // SAFETY: `i < array.len()`.
            let s = unsafe { array.value_unchecked(i) };
            builder.append_value(matcher.apply(s));
        }
    } else {
        for opt in array.iter() {
            match opt {
                Some(s) => builder.append_value(matcher.apply(s)),
                None => builder.append_null(),
            }
        }
    }
    Arc::new(builder.finish())
}

fn eval_generic_string<O: OffsetSizeTrait>(
    array: &GenericStringArray<O>,
    matcher: &AnchoredExtractMatcher,
) -> ArrayRef {
    let mut builder = GenericStringBuilder::<O>::with_capacity(array.len(), array.len() * 16);
    if array.null_count() == 0 {
        for i in 0..array.len() {
            // SAFETY: `i < array.len()`.
            let s = unsafe { array.value_unchecked(i) };
            builder.append_value(matcher.apply(s));
        }
    } else {
        for opt in array.iter() {
            match opt {
                Some(s) => builder.append_value(matcher.apply(s)),
                None => builder.append_null(),
            }
        }
    }
    Arc::new(builder.finish())
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::*;

    #[test]
    fn test_clickbench_q28_pattern_parity() -> Result<()> {
        for pattern in [
            r"^https?://(?:www\.)?([^/]+)/.*$",
            r"^https?://(?:www.)?([^/]+)/.*$",
        ] {
            let Some(matcher) = AnchoredExtractMatcher::try_compile(pattern) else {
                return internal_err!("expected matcher to compile for {pattern}");
            };
            let re = Regex::new(pattern)
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;

            let cases = [
                "http://www.google.com/search?q=test",
                "https://www.yandex.ru/yandsearch?text=hello",
                "http://wwwXgoogle.com/foo",
                "http://www/foo",
                "http://example.org/a/b/c",
                "https://sub.domain.co.uk/",
                "http://www./foo",
                "https://www./",
                "http:///foo",
                "http://no-slash",
                "ftp://example.com/file",
                "",
                "http://www.example.com/line1\nline2",
                "https://xn--80a.ru/путь",
                "http://wwwжexample.com/path",
            ];

            for input in cases {
                let expected = re.replacen(input, 1, "${1}");
                let actual = matcher.apply(input);
                assert_eq!(
                    actual,
                    expected.as_ref(),
                    "mismatch for pattern {pattern} on input: {input:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_rejects_excessive_optional_prefix_steps() {
        assert!(AnchoredExtractMatcher::try_compile(r"^a?b?c?d?([^/]+)/.*$").is_some());
        assert!(AnchoredExtractMatcher::try_compile(r"^a?b?c?d?e?([^/]+)/.*$").is_none());
        let adversarial = format!("^{}([^/]+)/.*$", "a?(?:aa)?".repeat(15));
        assert!(AnchoredExtractMatcher::try_compile(&adversarial).is_none());
        assert!(FastAnchoredRegexpReplace::try_new(&adversarial).is_none());
    }
}
