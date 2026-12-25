// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashMap;
use std::mem;
use std::path::PathBuf;

use chumsky::prelude::{any, choice, end, just, none_of, recursive};
use chumsky::{IterParser, Parser};
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::cache::TableScopedPath;
use datafusion_common::{DataFusionError, Result, not_impl_err, plan_datafusion_err, plan_err};
use futures::{StreamExt, TryStreamExt, stream};
use glob::Pattern;
use log::debug;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, ObjectStoreScheme};
use percent_encoding::{percent_decode, percent_encode_byte};
use sail_cache::scope::try_listing_table_ref_for_prefix;
use sail_common_datafusion::error::ReadPathError;
use sail_common_datafusion::utils::items::ItemTaker;
use url::Url;

/// A parsed pattern segment in a glob pattern.
#[derive(Clone, Debug, PartialEq)]
enum PatternSegment {
    Asterisk,
    QuestionMark,
    Quoted(char),
    Character(char),
    CharacterClass {
        negated: bool,
        choices: Vec<CharacterClass>,
    },
    Alternation {
        patterns: Vec<Vec<PatternSegment>>,
    },
}

/// A character class in a parsed pattern segment.
#[derive(Clone, Debug, PartialEq)]
enum CharacterClass {
    Single(char),
    Range(char, char),
}

impl PatternSegment {
    /// Create a parser for glob patterns that follow the glob syntax of Hadoop file systems.
    /// Note that the syntax is different from the `glob` crate.
    /// 1. Character classes accept `^` for negation. Hadoop globs also accept `!`.
    /// 2. We support alternation (e.g. `{a,b}`).
    fn sequence_parser<'a>(syntax: ReadPathSyntax) -> impl Parser<'a, &'a str, Vec<Self>> {
        let quoted = just('\\')
            .filter(move |_| syntax == ReadPathSyntax::HadoopGlob)
            .ignore_then(any());
        let class_char = quoted.or(any());
        let class_body = quoted.or(none_of("]"));
        let character_class = choice((
            class_char
                .then_ignore(just('-'))
                .then(class_char)
                .map(|(first, last)| CharacterClass::Range(first, last)),
            class_char.map(CharacterClass::Single),
        ))
        .repeated()
        .collect()
        .nested_in(
            // An unquoted `]` is literal only at the beginning of the class.
            choice((
                just(']').then(class_body.repeated()).to_slice(),
                class_body.repeated().at_least(1).to_slice(),
            )),
        );
        let pattern = recursive(move |pattern| {
            let padding = any()
                .filter(move |c: &char| syntax == ReadPathSyntax::UrlGlob && c.is_whitespace());
            let alternation = pattern
                .and_is(just(',').not())
                .and_is(just('}').not())
                .and_is(padding.not());
            choice((
                quoted.map(PatternSegment::Quoted),
                just('*').map(|_| PatternSegment::Asterisk),
                just('?').map(|_| PatternSegment::QuestionMark),
                any()
                    .filter(move |c: &char| {
                        *c == '^' || (syntax == ReadPathSyntax::HadoopGlob && *c == '!')
                    })
                    .or_not()
                    .then(character_class)
                    .delimited_by(just('['), just(']'))
                    .map(|(caret, choices)| PatternSegment::CharacterClass {
                        negated: caret.is_some(),
                        choices,
                    }),
                alternation
                    .repeated()
                    .at_least(usize::from(syntax == ReadPathSyntax::UrlGlob))
                    .collect()
                    .delimited_by(padding.repeated(), padding.repeated())
                    .separated_by(just(','))
                    .at_least(1)
                    .collect()
                    .delimited_by(just('{'), just('}'))
                    .map(|patterns| PatternSegment::Alternation { patterns }),
                none_of("[{").map(PatternSegment::Character),
            ))
        });
        pattern
            .repeated()
            .at_least(1)
            .collect::<Vec<_>>()
            .then_ignore(end())
    }

    /// Expand a sequence of pattern segments into a list of glob patterns written in the syntax
    /// supported by the `glob` crate.
    /// The number of possible expansions is the product of
    /// the number of expansions of each pattern.
    fn expand_sequence(patterns: Vec<PatternSegment>, syntax: ReadPathSyntax) -> Vec<String> {
        patterns
            .into_iter()
            .map(|x| x.expand(syntax))
            .fold(vec!["".to_string()], |acc, x| {
                acc.into_iter()
                    .flat_map(|y| {
                        x.iter().map(move |z| {
                            // Hadoop treats adjacent unquoted stars as one wildcard,
                            // including stars brought together by brace expansion.
                            let suffix = if syntax == ReadPathSyntax::HadoopGlob && y.ends_with('*')
                            {
                                z.trim_start_matches('*')
                            } else {
                                z
                            };
                            format!("{y}{suffix}")
                        })
                    })
                    .collect()
            })
    }

    fn contains_separator(&self) -> bool {
        match self {
            Self::Character('/') => true,
            Self::Alternation { patterns } => {
                patterns.iter().flatten().any(Self::contains_separator)
            }
            _ => false,
        }
    }

    fn expand_hadoop_path(patterns: Vec<Self>) -> Vec<String> {
        // Hadoop GlobExpander expands braces containing separators before matching
        // individual path components. Such an alternative may omit a directory.
        if let Some((index, alternatives)) =
            patterns
                .iter()
                .enumerate()
                .find_map(|(i, part)| match part {
                    Self::Alternation { patterns } if part.contains_separator() => {
                        Some((i, patterns))
                    }
                    _ => None,
                })
        {
            return alternatives
                .iter()
                .flat_map(|alternative| {
                    let path = patterns[..index]
                        .iter()
                        .chain(alternative)
                        .chain(&patterns[index + 1..])
                        .cloned()
                        .collect();
                    Self::expand_hadoop_path(path)
                })
                .collect();
        }

        let mut paths = vec![String::new()];
        for (i, component) in patterns
            .split(|p| matches!(p, Self::Character('/')))
            .enumerate()
        {
            let mut names = Self::expand_sequence(component.to_vec(), ReadPathSyntax::HadoopGlob);
            if component
                .iter()
                .any(|p| matches!(p, Self::Alternation { .. }))
            {
                // These names must match a directory entry, even when a brace arm is empty.
                names.retain(|name| !matches!(name.as_str(), "" | "." | ".."));
            }
            paths = paths
                .into_iter()
                .flat_map(|path| {
                    let separator = if i == 0 || path.ends_with('/') {
                        ""
                    } else {
                        "/"
                    };
                    names
                        .iter()
                        .map(move |name| format!("{path}{separator}{name}"))
                })
                .collect();
        }
        paths
    }

    /// Convert character class choices to a glob pattern written in the syntax
    /// supported by the `glob` crate.
    ///
    /// The following rules must be followed:
    /// 1. `!` should not appear as the first character inside `[...]`.
    /// 2. `-` must be the last character inside `[...]` if present.
    /// 3. `]` must be the first character inside `[...]` if present.
    fn expand_character_class(negated: bool, choices: Vec<CharacterClass>) -> String {
        let mut normal = vec![];
        let mut has_exclamation_mark = false;
        let mut has_hyphen = false;
        let mut has_right_bracket = false;

        for choice in choices {
            // We do not need special handling for the following cases:
            // 1. `-` being the first or last character of a character range.
            // 2. `!` being the last character of a character range.
            match choice {
                CharacterClass::Single('!') => has_exclamation_mark = true,
                CharacterClass::Single('-') => has_hyphen = true,
                CharacterClass::Single(']') => has_right_bracket = true,
                CharacterClass::Single(_) => normal.push(choice),
                // Although we handle the case when `]` is the last character of
                // a character range, this would not appear in parsed patterns.
                // For example, `[a-]]` would be parsed as `[a-]` followed by `]`.
                CharacterClass::Range('!', ']') => {
                    has_exclamation_mark = true;
                    has_right_bracket = true;
                    normal.push(CharacterClass::Range('"', '\\'))
                }
                CharacterClass::Range('!', last) => {
                    if last >= '!' {
                        has_exclamation_mark = true;
                    }
                    if last > '!' {
                        normal.push(CharacterClass::Range('"', last));
                    }
                }
                CharacterClass::Range(']', last) => {
                    if last >= ']' {
                        has_right_bracket = true;
                    }
                    if last > ']' {
                        normal.push(CharacterClass::Range('^', last));
                    }
                }
                CharacterClass::Range(first, ']') => {
                    if first <= ']' {
                        has_right_bracket = true;
                    }
                    if first < ']' {
                        normal.push(CharacterClass::Range(first, '\\'));
                    }
                }
                CharacterClass::Range(_, _) => normal.push(choice),
            }
        }

        if normal.is_empty() && !has_right_bracket && !negated {
            return match (has_exclamation_mark, has_hyphen) {
                (true, true) => "[-!]",
                (true, false) => "!",
                (false, true) => "-",
                (false, false) => "",
            }
            .to_string();
        }

        let mut pattern = String::from("[");
        if negated {
            pattern.push('!');
        }
        if has_right_bracket {
            pattern.push(']');
        }
        for choice in normal {
            match choice {
                CharacterClass::Single(c) => pattern.push(c),
                CharacterClass::Range(first, last) => {
                    pattern.push(first);
                    pattern.push('-');
                    pattern.push(last);
                }
            }
        }
        // If we reach here, we are sure that `!` is not the first character class inside `[...]`,
        // since we have already written something inside `[...]`.
        if has_exclamation_mark {
            pattern.push('!');
        }
        if has_hyphen {
            pattern.push('-');
        }
        pattern.push(']');
        pattern
    }

    fn expand(self, syntax: ReadPathSyntax) -> Vec<String> {
        match self {
            // Special characters such as `*` and `?` do not appear as a character in the segment.
            // They must be part of a character class if they need to be matched literally.
            PatternSegment::Quoted(value) => vec![Pattern::escape(&value.to_string())],
            PatternSegment::Character(value) => vec![value.to_string()],
            PatternSegment::Asterisk => vec!["*".to_string()],
            PatternSegment::QuestionMark => vec!["?".to_string()],
            PatternSegment::CharacterClass { negated, choices } => {
                vec![Self::expand_character_class(negated, choices)]
            }
            PatternSegment::Alternation { patterns } => patterns
                .into_iter()
                .flat_map(|p| PatternSegment::expand_sequence(p, syntax))
                .collect(),
        }
    }
}

fn parse_glob_pattern(pattern: &str, syntax: ReadPathSyntax) -> Result<Vec<PatternSegment>> {
    PatternSegment::sequence_parser(syntax)
        .parse(pattern)
        .into_result()
        .map_err(|_| plan_datafusion_err!("glob pattern: {pattern}"))
}

/// A parsed URL that may contain glob patterns.
/// The parsing is coarse-grained and permissive since we only need to
/// identify the path that may contain glob patterns.
/// We do not use [`Url::parse`] for this since we need to handle glob patterns
/// differently for different schemes.
#[derive(Debug)]
enum RawGlobUrl<'a> {
    #[expect(dead_code)]
    NonHierarchical {
        scheme: &'a str,
        path: &'a str,
        query: Option<&'a str>,
        fragment: Option<&'a str>,
    },
    Hierarchical {
        scheme: &'a str,
        authority: &'a str,
        path: &'a str,
        query: Option<&'a str>,
        fragment: Option<&'a str>,
    },
    RelativePath(&'a str),
}

impl<'a> RawGlobUrl<'a> {
    fn scheme_parser(value: &'static str) -> impl Parser<'a, &'a str, &'a str> {
        any()
            .repeated()
            .exactly(value.len())
            .to_slice()
            .filter(|s: &&str| s.eq_ignore_ascii_case(value))
    }

    fn parser() -> impl Parser<'a, &'a str, Self> {
        let scheme = none_of("\\/:")
            .repeated()
            .at_least(1)
            .to_slice()
            .then_ignore(just(':'));
        let scheme_allowing_query_or_segment = choice((
            // We explicitly define the schemes that allows query and fragment.
            // For all other schemes, `?` is considered a glob pattern in the path.
            // Please be careful about the order of the scheme parsers.
            // More specific parsers should be placed before more general parsers.
            Self::scheme_parser("https"),
            Self::scheme_parser("http"),
        ))
        .then_ignore(just(':'));
        let non_hierarchical_path = none_of("/?#").then(none_of("?#").repeated()).to_slice();
        let hierarchical_path = none_of("?#").repeated().to_slice();
        let authority = just("//").ignore_then(none_of("/").repeated().to_slice());
        let http_authority = just("//").ignore_then(none_of("/?#").repeated().to_slice());
        let query = just('?').ignore_then(none_of("#").repeated().to_slice());
        let fragment = just('#').ignore_then(any().repeated().to_slice());
        choice((
            scheme
                .then(non_hierarchical_path)
                .then(query.or_not())
                .then(fragment.or_not())
                .map(
                    |(((scheme, path), query), fragment)| RawGlobUrl::NonHierarchical {
                        scheme,
                        path,
                        query,
                        fragment,
                    },
                ),
            scheme_allowing_query_or_segment
                .then(http_authority)
                .then(hierarchical_path)
                .then(query.or_not())
                .then(fragment.or_not())
                .map(
                    |((((scheme, authority), path), query), fragment)| RawGlobUrl::Hierarchical {
                        scheme,
                        authority,
                        path,
                        query,
                        fragment,
                    },
                ),
            scheme
                .then(authority)
                // The path can be an arbitrary string since we consider the URL
                // to have no query or fragment.
                .then(any().repeated().to_slice())
                .map(|((scheme, authority), path)| RawGlobUrl::Hierarchical {
                    scheme,
                    authority,
                    path,
                    query: None,
                    fragment: None,
                }),
            any().repeated().to_slice().map(RawGlobUrl::RelativePath),
        ))
        .then_ignore(end())
    }
}

#[derive(Debug, PartialEq)]
pub struct GlobUrl {
    pub base: Url,
    pub glob: Option<Pattern>,
}

const HADOOP_GLOB_CHARS: [char; 7] = ['{', '}', '[', ']', '*', '?', '\\'];

struct ParsedInputPath {
    urls: Vec<GlobUrl>,
    is_glob: bool,
}

impl ParsedInputPath {
    fn new(path: &str, urls: Vec<GlobUrl>, syntax: ReadPathSyntax) -> Self {
        // Spark classifies the qualified path before globStatus expands it. A brace
        // expression can expand entirely into literals, including just one literal.
        Self {
            urls,
            is_glob: !matches!(
                syntax,
                ReadPathSyntax::UrlLiteral | ReadPathSyntax::HadoopLiteral
            ) && path.contains(HADOOP_GLOB_CHARS),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadPathSyntax {
    UrlGlob,
    UrlLiteral,
    HadoopGlob,
    HadoopLiteral,
}

/// The path in a Hadoop file URI with one slash after the scheme.
fn hadoop_local_uri_path(uri: &str) -> Option<&str> {
    let (scheme, path) = uri.split_once(':')?;
    (scheme.eq_ignore_ascii_case("file") && path.starts_with('/') && !path.starts_with("//"))
        .then_some(path)
}

impl GlobUrl {
    pub fn new(base: Url, glob: Option<Pattern>) -> Self {
        Self { base, glob }
    }

    pub fn parse(s: &str) -> Result<Vec<GlobUrl>> {
        Ok(Self::parse_with_syntax(s, ReadPathSyntax::UrlGlob)?.urls)
    }

    fn parse_with_syntax(s: &str, syntax: ReadPathSyntax) -> Result<ParsedInputPath> {
        if std::path::Path::new(s).is_absolute() {
            return Self::parse_file_path(s, syntax);
        }
        // Hadoop also accepts file:/absolute/path without an authority.
        let rewritten;
        let s = match syntax {
            ReadPathSyntax::HadoopGlob | ReadPathSyntax::HadoopLiteral => {
                if let Some(path) = hadoop_local_uri_path(s) {
                    return Self::parse_file_path(path, syntax);
                }
                s
            }
            ReadPathSyntax::UrlLiteral => match hadoop_local_uri_path(s) {
                Some(path) => {
                    rewritten = format!("file://{path}");
                    rewritten.as_str()
                }
                None => s,
            },
            ReadPathSyntax::UrlGlob => s,
        };
        let url = RawGlobUrl::parser()
            .parse(s)
            .into_result()
            .map_err(|_| plan_datafusion_err!("URL: {s}"))?;
        match url {
            RawGlobUrl::NonHierarchical { .. } => not_impl_err!("URL without authority: {s}"),
            RawGlobUrl::Hierarchical {
                scheme,
                authority,
                path,
                query,
                fragment,
            } => {
                // `"/path"` is a placeholder that will be replaced after parsing the URL.
                // The actual path may contain special characters such as `#` that will be
                // percent-encoded after replacing the path placeholder.
                let mut base = format!("{scheme}://{authority}/path");
                if let Some(query) = query {
                    base.push('?');
                    base.push_str(query);
                }
                if let Some(fragment) = fragment {
                    base.push('#');
                    base.push_str(fragment);
                }
                let Ok(url) = Url::parse(&base) else {
                    return plan_err!("base URL: {s}");
                };
                // Hadoop Path(String) treats percent signs as literal path characters.
                // HTTP URLs and normalized catalog URLs continue to use URL escapes.
                let uri_escapes =
                    matches!(syntax, ReadPathSyntax::UrlGlob | ReadPathSyntax::UrlLiteral)
                        || matches!(url.scheme(), "http" | "https");
                // Hadoop Path collapses consecutive separators in the path component.
                let mut collapsed;
                let path = if matches!(
                    syntax,
                    ReadPathSyntax::HadoopGlob | ReadPathSyntax::HadoopLiteral
                ) && path.contains("//")
                {
                    collapsed = String::with_capacity(path.len());
                    for c in path.chars() {
                        if c != '/' || !collapsed.ends_with('/') {
                            collapsed.push(c);
                        }
                    }
                    collapsed.as_str()
                } else {
                    path
                };
                let normalized;
                let path = if syntax == ReadPathSyntax::HadoopGlob {
                    normalized = Self::normalize_hadoop_glob_path(path);
                    normalized.trim_end_matches('/')
                } else {
                    path
                };
                let path = if path.is_empty() { "/" } else { path };
                let urls = Self::parse_glob_path(path, syntax, uri_escapes)?
                    .into_iter()
                    .map(|(prefix, suffix)| {
                        let mut url = url.clone();
                        if uri_escapes {
                            url.set_path(&prefix);
                        } else {
                            url.set_path(&prefix.replace('%', "%25"));
                        }
                        Self::new(url, suffix)
                    })
                    .collect();
                Ok(ParsedInputPath::new(path, urls, syntax))
            }
            RawGlobUrl::RelativePath(x) => Self::parse_file_path(x, syntax),
        }
    }

    fn parse_file_path(path: &str, syntax: ReadPathSyntax) -> Result<ParsedInputPath> {
        #[cfg(windows)]
        let normalized;
        #[cfg(windows)]
        let path = if syntax == ReadPathSyntax::HadoopGlob {
            normalized = path.replace('\\', "/");
            normalized.as_str()
        } else {
            path
        };
        // Hadoop normalizes trailing separators before checking the file type.
        let glob_path;
        let path = if syntax == ReadPathSyntax::HadoopGlob {
            glob_path = Self::normalize_hadoop_glob_path(path);
            std::path::Path::new(glob_path.as_ref())
                .components()
                .as_path()
                .to_str()
                .unwrap_or(&glob_path)
        } else {
            path
        };
        let urls = Self::parse_glob_path(path, syntax, false)?
            .into_iter()
            .map(|(prefix, suffix)| {
                let url = Self::url_from_file_path(&prefix)?;
                Ok(Self::new(url, suffix))
            })
            .collect::<Result<_>>()?;
        Ok(ParsedInputPath::new(path, urls, syntax))
    }

    fn parse_glob_path(
        path: &str,
        syntax: ReadPathSyntax,
        uri: bool,
    ) -> Result<Vec<(String, Option<Pattern>)>> {
        if matches!(
            syntax,
            ReadPathSyntax::HadoopLiteral | ReadPathSyntax::UrlLiteral
        ) {
            return Ok(vec![(path.to_owned(), None)]);
        }
        let patterns = parse_glob_pattern(path, syntax)?;
        let paths = if syntax == ReadPathSyntax::HadoopGlob
            && patterns
                .iter()
                .any(|p| matches!(p, PatternSegment::Alternation { .. }))
        {
            PatternSegment::expand_hadoop_path(patterns)
        } else {
            PatternSegment::expand_sequence(patterns, syntax)
        };
        paths
            .into_iter()
            .map(|x| {
                let (prefix, suffix) = Self::split_glob_path(&x, syntax)?;
                let pattern = Self::parse_glob_suffix(&suffix, uri)?;
                Ok((prefix, pattern))
            })
            .collect()
    }

    fn normalize_hadoop_glob_path(path: &str) -> Cow<'_, str> {
        // The URL parser already resolves dots in the literal prefix, including at
        // drive and filesystem roots. Hadoop also resolves them in the pattern
        // before interpreting wildcards and brace alternatives.
        let Some(glob) = path.find(HADOOP_GLOB_CHARS) else {
            return Cow::Borrowed(path);
        };
        let start = path[..glob].rfind('/').map_or(0, |i| i + 1);
        let (prefix, pattern) = path.split_at(start);
        if !pattern.split('/').any(|part| matches!(part, "." | "..")) {
            return Cow::Borrowed(path);
        }

        let mut parts = Vec::new();
        for part in pattern.split('/') {
            match part {
                "" | "." => {}
                ".." if parts.last().is_some_and(|&part| part != "..") => {
                    parts.pop();
                }
                _ => parts.push(part),
            }
        }
        if prefix.is_empty() && parts.is_empty() {
            return Cow::Borrowed(".");
        }
        Cow::Owned(format!("{prefix}{}", parts.join("/")))
    }

    fn parse_glob_suffix(s: &str, uri: bool) -> Result<Option<Pattern>> {
        if s.is_empty() {
            return Ok(None);
        }
        let decoded = if uri {
            percent_decode(s.as_bytes())
                .decode_utf8()
                .map_err(|e| plan_datafusion_err!("{e}: {s}"))?
        } else {
            Cow::Borrowed(s)
        };
        let pattern =
            Pattern::new(decoded.as_ref()).map_err(|e| plan_datafusion_err!("{e}: {s}"))?;
        Ok(Some(pattern))
    }

    /// Create a URL from a file path.
    /// The logic is similar to [`ListingTableUrl::parse_path`].
    fn url_from_file_path(s: &str) -> Result<Url> {
        let path = std::path::Path::new(s);
        let is_dir = path.is_dir() || s.chars().last().is_some_and(std::path::is_separator);

        let path = if path.is_absolute() {
            PathBuf::from(path)
        } else {
            std::env::current_dir()
                .map_err(|e| plan_datafusion_err!("{}", e.to_string()))?
                .join(path)
        };

        let url = if is_dir {
            Url::from_directory_path(path)
                .map_err(|()| plan_datafusion_err!("invalid directory path: {s}"))?
        } else {
            Url::from_file_path(path)
                .map_err(|()| plan_datafusion_err!("invalid file path: {s}"))?
        };
        // parse the URL again to resolve relative path segments
        Url::parse(url.as_str())
            .map_err(|_| plan_datafusion_err!("cannot create URL from file path: {s}"))
    }

    /// Split a glob path into the base path and the remaining pattern segments.
    /// The glob path should be expanded already, so no alternation should be present.
    /// The base path is the longest path that does not contain any glob patterns.
    /// For example, `"a/b/c*"` would be split into `"a/b/"` and `"c*"`.
    fn split_glob_path(s: &str, syntax: ReadPathSyntax) -> Result<(String, String)> {
        let mut prefix = String::new();
        let mut suffix = String::new();
        let mut chars = s.chars();
        let mut part = String::new();
        while let Some(c) = chars.next() {
            match c {
                '/' | '\\' if c == '/' || cfg!(windows) || syntax == ReadPathSyntax::UrlGlob => {
                    prefix.push_str(&part);
                    prefix.push(c);
                    part.clear();
                }
                '*' | '?' | '[' => {
                    suffix = mem::take(&mut part);
                    suffix.push(c);
                    suffix.push_str(chars.as_str());
                    break;
                }
                _ => part.push(c),
            }
        }
        prefix.push_str(&part);
        if prefix.is_empty() && syntax == ReadPathSyntax::HadoopGlob && !suffix.is_empty() {
            prefix.push('.');
        }
        if prefix.is_empty() {
            return plan_err!("empty path in URL: {s}");
        }
        Ok((prefix, suffix))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PathGlobFilter {
    raw: String,
    patterns: Vec<Pattern>,
}

impl PathGlobFilter {
    pub fn parse(pattern: &str) -> Result<Self> {
        let parse = || -> Result<Self> {
            let syntax = ReadPathSyntax::HadoopGlob;
            let patterns =
                PatternSegment::expand_sequence(parse_glob_pattern(pattern, syntax)?, syntax)
                    .into_iter()
                    .map(|pattern| {
                        Pattern::new(&pattern).map_err(|e| plan_datafusion_err!("{e}: {pattern}"))
                    })
                    .collect::<Result<Vec<_>>>()?;
            Ok(Self {
                raw: pattern.to_string(),
                patterns,
            })
        };
        parse().map_err(|e| DataFusionError::Plan(format!("invalid path glob filter: {e}")))
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn matches(&self, value: &str) -> bool {
        self.patterns.iter().any(|pattern| pattern.matches(value))
    }
}

impl AsRef<Url> for GlobUrl {
    fn as_ref(&self) -> &Url {
        &self.base
    }
}

impl TryFrom<GlobUrl> for ListingTableUrl {
    type Error = DataFusionError;

    fn try_from(value: GlobUrl) -> Result<Self> {
        let GlobUrl { base, glob } = value;
        Self::try_new(base, glob)
    }
}

/// Check the storage prefix directly, including hidden files such as a Delta log.
pub async fn table_location_has_objects(ctx: &dyn Session, location: &str) -> Result<bool> {
    let url = ListingTableUrl::try_new(resolve_table_url(location.to_owned())?, None)?;
    let store = ctx.runtime_env().object_store(&url)?;
    Ok(store.list(Some(url.prefix())).try_next().await?.is_some())
}

/// Check an input location after a read found no data. A local directory can
/// exist without children, while object stores can represent it by a prefix.
pub async fn ensure_read_path_exists(ctx: &dyn Session, url: &ListingTableUrl) -> Result<()> {
    let location: &Url = url.as_ref();
    let exists = if location.scheme() == "file"
        && let Ok(path) = location.to_file_path()
    {
        tokio::fs::try_exists(path.components().collect::<PathBuf>()).await?
    } else {
        let store = ctx.runtime_env().object_store(url)?;
        if store.list(Some(url.prefix())).try_next().await?.is_some() || url.prefix().is_root() {
            true
        } else {
            match store.head(url.prefix()).await {
                Ok(_) => true,
                Err(object_store::Error::NotFound { .. }) => false,
                Err(err) => return Err(err.into()),
            }
        }
    };
    if !exists {
        return Err(ReadPathError::PathNotFound(location.to_string()).into());
    }
    Ok(())
}

/// One listing prefix and the URL glob alternatives selecting files below it.
#[derive(Clone, Debug)]
pub struct ListingReadPath {
    pub url: ListingTableUrl,
    alternatives: Vec<ListingTableUrl>,
}

impl From<ListingTableUrl> for ListingReadPath {
    fn from(url: ListingTableUrl) -> Self {
        Self {
            url,
            alternatives: vec![],
        }
    }
}

impl ListingReadPath {
    pub(crate) fn has_alternatives(&self) -> bool {
        !self.alternatives.is_empty()
    }

    pub(crate) fn alternative_count(&self) -> usize {
        self.alternatives.len()
    }

    pub(crate) fn alternative_matches(
        &self,
        index: usize,
        path: &ObjectPath,
        ignore_subdirectory: bool,
    ) -> bool {
        self.alternatives
            .get(index)
            .is_some_and(|url| matches_url_input(url, path, ignore_subdirectory))
    }

    pub(crate) fn selects(&self, path: &ObjectPath, ignore_subdirectory: bool) -> bool {
        if self.alternatives.is_empty() {
            self.url.contains(path, ignore_subdirectory)
        } else {
            self.alternatives
                .iter()
                .any(|url| matches_url_input(url, path, ignore_subdirectory))
        }
    }
}

pub async fn resolve_listing_urls(
    ctx: &dyn Session,
    paths: Vec<String>,
) -> Result<Vec<ListingTableUrl>> {
    Ok(resolve_read_urls(ctx, paths, false, false)
        .await?
        .into_iter()
        .flatten()
        .map(|path| path.url)
        .collect())
}

/// Single-file `ObjectMeta` entries already fetched during URL resolution, keyed by
/// `(object_store_url, object_path)`, reused within the same `create_source` call
/// so default sessions (`file_listing_cache.type = none`) do not repeat `HEAD` calls
/// during schema sampling.
pub(crate) type ResolvedFileMetas =
    HashMap<(String, object_store::path::Path), object_store::ObjectMeta>;

pub(crate) async fn resolve_read_urls(
    ctx: &dyn Session,
    paths: Vec<String>,
    hadoop_paths: bool,
    validate_inputs: bool,
) -> Result<Vec<Vec<ListingReadPath>>> {
    let (urls, _) = resolve_read_urls_with_metas(ctx, paths, hadoop_paths, validate_inputs).await?;
    Ok(urls)
}

pub(crate) async fn resolve_read_urls_with_metas(
    ctx: &dyn Session,
    paths: Vec<String>,
    hadoop_paths: bool,
    validate_inputs: bool,
) -> Result<(Vec<Vec<ListingReadPath>>, ResolvedFileMetas)> {
    let syntax = if hadoop_paths {
        ReadPathSyntax::HadoopGlob
    } else {
        ReadPathSyntax::UrlGlob
    };
    resolve_read_urls_with_syntax(ctx, paths, hadoop_paths, validate_inputs, syntax).await
}

pub(crate) async fn resolve_catalog_read_urls_with_metas(
    ctx: &dyn Session,
    paths: Vec<String>,
    hadoop_paths: bool,
) -> Result<(Vec<Vec<ListingReadPath>>, ResolvedFileMetas)> {
    resolve_read_urls_with_syntax(ctx, paths, hadoop_paths, false, ReadPathSyntax::UrlLiteral).await
}

async fn resolve_read_urls_with_syntax(
    ctx: &dyn Session,
    paths: Vec<String>,
    hadoop_paths: bool,
    validate_inputs: bool,
    syntax: ReadPathSyntax,
) -> Result<(Vec<Vec<ListingReadPath>>, ResolvedFileMetas)> {
    let meta_fetch_concurrency: usize =
        ctx.config_options().execution.meta_fetch_concurrency.into();
    enum ResolvedPathEntry {
        UrlGlob(Vec<ListingReadPath>),
        Standard {
            is_glob: bool,
            matches: Vec<ListingTableUrl>,
            metas: Vec<((String, object_store::path::Path), object_store::ObjectMeta)>,
        },
    }
    let resolved: Vec<ResolvedPathEntry> = stream::iter(paths)
        .map(|path| async move {
            let input = GlobUrl::parse_with_syntax(&path, syntax)?;
            if validate_inputs && !hadoop_paths && input.is_glob {
                let roots = resolve_url_glob(ctx, input.urls, &path).await?;
                return Ok::<_, DataFusionError>(ResolvedPathEntry::UrlGlob(roots));
            }
            let mut matches = vec![];
            let mut metas = vec![];
            for url in input.urls {
                let (url, meta) = rewrite_directory_url_with_meta(url, ctx).await?;
                if hadoop_paths && let Some(pattern) = url.glob {
                    matches.extend(expand_listing_roots(ctx, url.base, &pattern).await?);
                } else {
                    let url: ListingTableUrl = if hadoop_paths {
                        url
                    } else {
                        attach_default_glob(url)?
                    }
                    .try_into()?;
                    // Missing brace alternatives can be skipped as long as the input has a match.
                    if (hadoop_paths || validate_inputs)
                        && url.is_collection()
                        && !directory_exists(ctx, &url).await?
                    {
                        continue;
                    }
                    if let Some(meta) = meta
                        && !url.is_collection()
                    {
                        metas.push((
                            (
                                url.object_store().as_str().to_string(),
                                url.prefix().clone(),
                            ),
                            meta,
                        ));
                    }
                    matches.push(url);
                }
            }
            if matches.is_empty() && (hadoop_paths || validate_inputs) {
                return Err(ReadPathError::PathNotFound(path).into());
            }
            if hadoop_paths {
                matches.retain(|url| {
                    !url.prefix()
                        .parts()
                        .any(|part| part.as_ref() == "_spark_metadata")
                });
                // Hadoop sorts globStatus results across all brace alternatives of one input.
                matches.sort_by_cached_key(|url| {
                    (
                        hadoop_path_sort_key(url.prefix().as_ref()),
                        url.is_collection(),
                    )
                });
                matches.dedup_by(|a, b| a.as_str() == b.as_str());
            }
            Ok(ResolvedPathEntry::Standard {
                is_glob: input.is_glob,
                matches,
                metas,
            })
        })
        .buffered(meta_fetch_concurrency)
        .try_collect()
        .await?;

    let mut urls = vec![];
    let mut literal_inputs = vec![];
    let mut resolved_metas = ResolvedFileMetas::new();
    for entry in resolved {
        match entry {
            ResolvedPathEntry::UrlGlob(roots) => {
                // Preserve a separate schema sample for each disjoint listing root.
                urls.extend(roots.into_iter().map(|root| vec![root]));
            }
            ResolvedPathEntry::Standard {
                is_glob,
                matches,
                metas,
            } => {
                resolved_metas.extend(metas);
                if hadoop_paths {
                    // Spark visits glob inputs first, keeping caller order within each group.
                    let matches = matches.into_iter().map(ListingReadPath::from).collect();
                    if is_glob {
                        urls.push(matches);
                    } else {
                        literal_inputs.push(matches);
                    }
                } else {
                    // Preserve the existing sample per listing URL for ordinary reads.
                    urls.extend(matches.into_iter().map(|url| vec![url.into()]));
                }
            }
        }
    }
    urls.extend(literal_inputs);
    Ok((urls, resolved_metas))
}

/// Hadoop Path.compareTo compares the raw URI paths as Java UTF-16 strings.
fn hadoop_path_sort_key(path: &str) -> Vec<u16> {
    let mut key = Vec::with_capacity(path.len());
    for c in path.chars() {
        let escape = if c.is_ascii() {
            !c.is_ascii_alphanumeric() && !"-_.!~*'():@&=+$,;/".contains(c)
        } else {
            c.is_whitespace() || c.is_control()
        };
        if escape {
            for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                key.extend(percent_encode_byte(byte).bytes().map(u16::from));
            }
        } else {
            key.extend_from_slice(c.encode_utf16(&mut [0; 2]));
        }
    }
    key
}

fn is_aliyun_oss_url(url: &Url) -> bool {
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    let labels = host.split('.').collect::<Vec<_>>();
    matches!(
        labels.as_slice(),
        [_, "s3", region, "aliyuncs", "com"] | ["s3", region, "aliyuncs", "com"]
            if region.starts_with("oss-")
    )
}

/// Whether the store can expose empty directories independently of flat object keys.
fn exposes_empty_directories(url: &Url) -> bool {
    match url.scheme() {
        "file" | "hdfs" | "az" | "adl" | "azure" | "abfs" | "abfss" => true,
        "memory" | "s3" | "s3a" | "s3n" | "gs" | "gcs" | "oss" | "hf" => false,
        "http" | "https" if is_aliyun_oss_url(url) => false,
        "http" | "https"
            if url.host_str().is_some_and(|host| {
                host == "storage.googleapis.com" || host.ends_with(".storage.googleapis.com")
            }) =>
        {
            false
        }
        _ => matches!(
            ObjectStoreScheme::parse(url),
            Ok((
                ObjectStoreScheme::Local
                    | ObjectStoreScheme::MicrosoftAzure
                    | ObjectStoreScheme::Http,
                _
            ))
        ),
    }
}

/// Flat listings omit empty directories. Some stores expose only the flat listing.
async fn additional_directories(
    store: &dyn ObjectStore,
    parent: Option<&ObjectPath>,
) -> Result<Vec<ObjectPath>> {
    match store.list_with_delimiter(parent).await {
        Ok(entries) => Ok(entries.common_prefixes),
        Err(
            object_store::Error::NotImplemented { .. } | object_store::Error::NotSupported { .. },
        ) => Ok(vec![]),
        Err(error) => Err(error.into()),
    }
}

async fn directory_exists(ctx: &dyn Session, url: &ListingTableUrl) -> Result<bool> {
    if url.scheme() == "file" {
        return Ok(url.get_url().to_file_path().is_ok_and(|path| path.is_dir()));
    }
    let prefix = url.prefix();
    if prefix.is_root() {
        return Ok(true);
    }
    if let Some(cache) = ctx.runtime_env().cache_manager.get_list_files_cache()
        && let Some(table_ref) = try_listing_table_ref_for_prefix(&url.object_store(), prefix, ctx)
        && let Some(cached) = cache.get(&TableScopedPath {
            table: Some(table_ref),
            path: prefix.clone(),
        })
        && !cached.files_matching_prefix(&None).is_empty()
    {
        return Ok(true);
    }
    let store = ctx.runtime_env().object_store(url)?;
    if store.list(Some(prefix)).try_next().await?.is_some() {
        return Ok(true);
    }
    if !exposes_empty_directories(url.get_url()) {
        return Ok(false);
    }
    // Stores with directory entries can expose an empty directory in its parent listing.
    Ok(
        additional_directories(store.as_ref(), prefix.parent().as_ref())
            .await?
            .contains(prefix),
    )
}

/// Keep the original prefix for hidden-file filtering and Hive partition discovery.
async fn resolve_url_glob(
    ctx: &dyn Session,
    alternatives: Vec<GlobUrl>,
    input: &str,
) -> Result<Vec<ListingReadPath>> {
    let mut matches = Vec::new();
    for url in alternatives {
        let (url, _) = rewrite_directory_url_with_meta(url, ctx).await?;
        let url: ListingTableUrl = url.try_into()?;
        let exists = if let Some(pattern) = url.get_glob() {
            url_glob_exists(ctx, &url, pattern).await?
        } else {
            !url.is_collection() || directory_exists(ctx, &url).await?
        };
        if exists {
            matches.push(url);
        }
    }
    if matches.is_empty() {
        return Err(ReadPathError::PathNotFound(input.to_owned()).into());
    }

    // Scan overlapping alternatives once per caller-supplied input. Disjoint
    // prefixes stay separate so a brace expression need not list their common parent.
    matches.sort_by(|a, b| a.prefix().cmp(b.prefix()));
    let mut roots: Vec<ListingReadPath> = Vec::new();
    for url in matches {
        if url
            .prefix()
            .parts()
            .any(|part| part.as_ref() == "_spark_metadata")
        {
            continue;
        }
        if let Some(root) = roots.iter_mut().find(|r| same_partition_root(&r.url, &url)) {
            root.alternatives.push(url);
        } else {
            roots.push(ListingReadPath {
                url: ListingTableUrl::try_new(url.get_url().clone(), None)?,
                alternatives: vec![url],
            });
        }
    }
    Ok(roots)
}

/// Only merge a descendant alternative under a parent listing root when doing so
/// does not introduce Hive partition directory segments between the two roots.
fn same_partition_root(parent: &ListingTableUrl, child: &ListingTableUrl) -> bool {
    if parent.prefix() == child.prefix() {
        return parent.is_collection() == child.is_collection();
    }
    if !parent.is_collection() {
        return false;
    }
    let Some(parts) = child.prefix().prefix_match(parent.prefix()) else {
        return false;
    };
    let mut dirs = parts.collect::<Vec<_>>();
    if !child.is_collection() {
        dirs.pop();
    }
    !dirs.into_iter().any(|part| part.as_ref().contains('='))
}

fn matches_url_input(url: &ListingTableUrl, path: &ObjectPath, ignore_subdirectory: bool) -> bool {
    if !url.is_collection() {
        return url.prefix() == path;
    }
    if !path.prefix_matches(url.prefix()) {
        return false;
    }
    if url.contains(path, ignore_subdirectory) {
        return true;
    }
    url.get_glob().as_ref().is_some_and(|pattern| {
        std::iter::successors(path.parent(), |dir| dir.parent())
            .take_while(|dir| dir != url.prefix())
            .any(|dir| matches_directory(pattern, url.prefix(), &dir))
    })
}

async fn url_glob_exists(
    ctx: &dyn Session,
    root: &ListingTableUrl,
    pattern: &Pattern,
) -> Result<bool> {
    let store = ctx.runtime_env().object_store(root)?;
    let ignore_subdirectory = ctx
        .config_options()
        .execution
        .listing_table_ignore_subdirectory;
    let mut objects = store.list(Some(root.prefix()));
    while let Some(object) = objects.try_next().await? {
        if matches_url_input(root, &object.location, ignore_subdirectory) {
            return Ok(true);
        }
    }
    if !exposes_empty_directories(root.get_url()) {
        return Ok(false);
    }
    // Flat object listings omit empty directories on stores with directory entries.
    let mut parents = vec![root.prefix().clone()];
    while let Some(parent) = parents.pop() {
        for dir in additional_directories(store.as_ref(), Some(&parent)).await? {
            if matches_directory(pattern, root.prefix(), &dir) {
                return Ok(true);
            }
            parents.push(dir);
        }
    }
    Ok(false)
}

fn matches_directory(pattern: &Pattern, prefix: &ObjectPath, dir: &ObjectPath) -> bool {
    dir.as_ref()
        .strip_prefix(prefix.as_ref())
        .is_some_and(|relative| pattern.matches(relative.trim_start_matches('/')))
}

/// Expand one path component at a time so directories (including empty ones) can be roots.
async fn expand_listing_roots(
    ctx: &dyn Session,
    base: Url,
    pattern: &Pattern,
) -> Result<Vec<ListingTableUrl>> {
    let root = ListingTableUrl::try_new(base, None)?;
    let store = ctx.runtime_env().object_store(&root)?;
    let mut parents = vec![root.prefix().clone()];
    let mut matches = vec![];
    let components = pattern
        .as_str()
        .split('/')
        .filter(|s| !s.is_empty())
        .map(Pattern::new)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| plan_datafusion_err!("{e}"))?;
    for (index, component) in components.iter().enumerate() {
        let last = index + 1 == components.len();
        let mut children = vec![];
        for parent in parents {
            let entries = store.list_with_delimiter(Some(&parent)).await?;
            let selected = |path: &object_store::path::Path| {
                path.filename().is_some_and(|name| component.matches(name))
            };
            children.extend(entries.common_prefixes.into_iter().filter(&selected));
            if last {
                matches.extend(
                    entries
                        .objects
                        .into_iter()
                        .map(|o| o.location)
                        .filter(&selected)
                        .map(|path| (path, false)),
                );
            }
        }
        parents = children;
    }
    matches.extend(parents.into_iter().map(|path| (path, true)));
    listing_roots_from_paths(&root, matches)
}

fn listing_roots_from_paths(
    root: &ListingTableUrl,
    matches: Vec<(ObjectPath, bool)>,
) -> Result<Vec<ListingTableUrl>> {
    let base = root.get_url();
    matches
        .into_iter()
        .map(|(path, directory)| {
            let mut url = base.clone();
            let parts = root.strip_prefix(&path).ok_or_else(|| {
                plan_datafusion_err!("matched path {path} is outside glob root {root}")
            })?;
            {
                let mut segments = url
                    .path_segments_mut()
                    .map_err(|_| plan_datafusion_err!("invalid listing root: {base}"))?;
                segments.pop_if_empty().extend(parts);
                if directory {
                    segments.push("");
                }
            }
            ListingTableUrl::try_new(url, None)
        })
        .collect()
}

fn fill_directory_root_path(mut path: String) -> Result<String> {
    // GlobUrl requires a nonempty path. Supply only a missing root path here,
    // keeping raw glob expressions intact until GlobUrl validates them.
    if path.is_empty() {
        path.push('/');
    } else if !std::path::Path::new(&path).is_absolute() {
        let raw_url = RawGlobUrl::parser()
            .parse(&path)
            .into_result()
            .map_err(|_| plan_datafusion_err!("URL: {path}"))?;
        if let RawGlobUrl::Hierarchical {
            scheme,
            authority,
            path: raw_path,
            ..
        } = raw_url
            && raw_path.is_empty()
        {
            path.insert(scheme.len() + 3 + authority.len(), '/');
        }
    }
    Ok(path)
}

pub fn resolve_listing_writer_url(path: String) -> Result<Url> {
    resolve_listing_writer_url_with_syntax(path, ReadPathSyntax::UrlGlob)
}

pub fn resolve_catalog_writer_url(path: String) -> Result<Url> {
    resolve_listing_writer_url_with_syntax(path, ReadPathSyntax::UrlLiteral)
}

fn resolve_listing_writer_url_with_syntax(path: String, syntax: ReadPathSyntax) -> Result<Url> {
    let path = match hadoop_local_uri_path(&path) {
        Some(local) => format!("file://{local}"),
        None => path,
    };
    let path = fill_directory_root_path(path)?;
    let Ok(GlobUrl { mut base, glob }) = GlobUrl::parse_with_syntax(&path, syntax)?.urls.one()
    else {
        return plan_err!("exactly one URL should be provided for writing: {path}");
    };
    if glob.is_some() {
        return plan_err!("glob pattern is not allowed in the output URL: {path}");
    }
    // Listing writes always target a directory of output files. Change only
    // the URL path, not a trailing query or fragment.
    if !base.path().ends_with(object_store::path::DELIMITER) {
        base.set_path(&format!("{}{}", base.path(), object_store::path::DELIMITER));
    }
    Ok(base)
}

/// Resolve a literal discovery boundary, including relative local directories.
pub(crate) fn resolve_base_directory_url(path: &str) -> Result<Url> {
    if path.is_empty() {
        return plan_err!("Option 'basePath' cannot be empty");
    }
    let mut url = GlobUrl::parse_with_syntax(path, ReadPathSyntax::HadoopLiteral)?
        .urls
        .one()?
        .base;
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

/// Parse an absolute directory location without glob expansion or filesystem probes.
/// Only the path gets a trailing separator; URL authority, escapes, query and fragment stay intact.
pub fn parse_absolute_directory_url(path: &str) -> Option<Url> {
    let mut url = parse_absolute_url(path).or_else(|| file_url_from_absolute_path(path))?;
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Some(url)
}

pub fn parse_absolute_url(raw: &str) -> Option<Url> {
    Url::parse(raw).ok().filter(|url| url.scheme().len() > 1)
}

pub fn file_url_from_absolute_path(path: &str) -> Option<Url> {
    if std::path::Path::new(path).is_absolute() {
        return Url::from_file_path(path).ok();
    }
    windows_drive_path_to_file_url(path)
}

fn windows_drive_path_to_file_url(path: &str) -> Option<Url> {
    let bytes = path.as_bytes();
    if bytes.len() < 3
        || !bytes[0].is_ascii_alphabetic()
        || bytes[1] != b':'
        || !matches!(bytes[2], b'/' | b'\\')
    {
        return None;
    }

    let path = path.replace('\\', "/");
    Url::parse(&format!("file:///{path}")).ok()
}

/// Resolve aliases even when the last components do not exist yet.
pub fn canonical_local_path(url: &Url) -> Result<PathBuf> {
    let path = url
        .to_file_path()
        .map_err(|_| DataFusionError::Plan(format!("Invalid local path: {url}")))?;
    for ancestor in path.ancestors() {
        match ancestor.canonicalize() {
            Ok(canonical) => {
                let suffix = path
                    .strip_prefix(ancestor)
                    .map_err(|e| DataFusionError::Internal(e.to_string()))?;
                return Ok(if suffix.as_os_str().is_empty() {
                    canonical
                } else {
                    canonical.join(suffix)
                });
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                // A dangling link has no physical location to validate.
                if ancestor.symlink_metadata().is_ok() {
                    return Err(DataFusionError::External(Box::new(error)));
                }
            }
            Err(error) => return Err(DataFusionError::External(Box::new(error))),
        }
    }
    plan_err!("Invalid local path: {url}")
}

/// Resolve a single table directory without caller-supplied glob patterns.
pub fn resolve_table_url(path: String) -> Result<Url> {
    if path.is_empty() {
        return plan_err!("table path cannot be empty");
    }
    // Use the URL parser's file:/// spelling for Hadoop's file:/ locations.
    // This keeps URI escaping and glob validation identical for both spellings.
    let path = match hadoop_local_uri_path(&path) {
        Some(local) => format!("file://{local}"),
        None => path,
    };
    let path = fill_directory_root_path(path)?;
    let raw_path = if std::path::Path::new(&path).is_absolute() {
        path.as_str()
    } else {
        match RawGlobUrl::parser()
            .parse(&path)
            .into_result()
            .map_err(|_| plan_datafusion_err!("invalid table URL: {path}"))?
        {
            RawGlobUrl::Hierarchical { path, .. }
            | RawGlobUrl::NonHierarchical { path, .. }
            | RawGlobUrl::RelativePath(path) => path,
        }
    };
    // Expansion can simplify a character class or brace expression into a literal.
    // Validate before expansion, without decoding escapes or inspecting the authority.
    if raw_path.contains(['*', '?', '[', ']', '{', '}']) {
        return plan_err!("glob pattern is not allowed in the table URL: {path}");
    }
    resolve_listing_writer_url(path)
}

/// If `url` points to a directory and the user did not supply an explicit
/// glob, attach a default pattern that excludes file names starting with
/// `.` or `_` (commit/_SUCCESS markers, `.crc` checksum files, etc.).
/// Matches Spark's `HiddenFileFilter` semantics so users migrating from
/// Spark see the same set of files included in directory reads.
fn attach_default_glob(mut url: GlobUrl) -> Result<GlobUrl> {
    if url.glob.is_none() && url.base.path().ends_with(object_store::path::DELIMITER) {
        let pattern = Pattern::new("[!._]*")
            .map_err(|e| plan_datafusion_err!("default hidden-file glob: {e}"))?;
        url.glob = Some(pattern);
    }
    Ok(url)
}

async fn rewrite_directory_url_with_meta(
    mut url: GlobUrl,
    session: &dyn Session,
) -> Result<(GlobUrl, Option<object_store::ObjectMeta>)> {
    if url.glob.is_some() || url.base.path().ends_with(object_store::path::DELIMITER) {
        return Ok((url, None));
    }
    // Opening a local directory for HEAD can fail with AccessDenied on Windows.
    // Detect existing directories before probing the object store.
    if url.base.scheme() == "file" && url.base.to_file_path().is_ok_and(|path| path.is_dir()) {
        url.base.set_path(&format!("{}/", url.base.path()));
        return Ok((url, None));
    }
    debug!("rewrite_directory_url: Checking if URL is a directory: {url:?}");
    let store = session.runtime_env().object_store(&url)?;
    let path =
        object_store::path::Path::from_url_path(url.base.path()).map_err(DataFusionError::from)?;
    let head_result = match ListingTableUrl::try_new(url.base.clone(), None)
        .ok()
        .filter(|listing_url| !listing_url.is_collection())
    {
        Some(listing_url) => {
            crate::listing::pruned_partition_list::head_with_cache(
                session,
                store.as_ref(),
                &listing_url.object_store(),
                &path,
            )
            .await
        }
        None => store.head(&path).await,
    };
    match head_result {
        Ok(meta) => Ok((url, Some(meta))),
        Err(object_store::Error::NotFound { .. }) => {
            let mut url = url;
            // The object at the path does not exist, so we treat it as a directory.
            let path = format!("{}{}", url.base.path(), object_store::path::DELIMITER);
            url.base.set_path(&path);
            Ok((url, None))
        }
        Err(e) => Err(DataFusionError::External(Box::new(e)))?,
    }
}

#[expect(clippy::unwrap_used, clippy::expect_used)]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pattern_segment_parser() {
        let parser = PatternSegment::sequence_parser(ReadPathSyntax::UrlGlob);
        let test = |input: &'static str, expected: Vec<PatternSegment>| {
            let result = parser.parse(input).into_result().unwrap();
            assert_eq!(result, expected);
        };

        test("*", vec![PatternSegment::Asterisk]);
        test("?", vec![PatternSegment::QuestionMark]);
        test("a", vec![PatternSegment::Character('a')]);
        test(
            "[a]",
            vec![PatternSegment::CharacterClass {
                negated: false,
                choices: vec![CharacterClass::Single('a')],
            }],
        );
        test(
            "[^ab]",
            vec![PatternSegment::CharacterClass {
                negated: true,
                choices: vec![CharacterClass::Single('a'), CharacterClass::Single('b')],
            }],
        );
        test(
            "[a-z]",
            vec![PatternSegment::CharacterClass {
                negated: false,
                choices: vec![CharacterClass::Range('a', 'z')],
            }],
        );
        test(
            "[ab-xy]",
            vec![PatternSegment::CharacterClass {
                negated: false,
                choices: vec![
                    CharacterClass::Single('a'),
                    CharacterClass::Range('b', 'x'),
                    CharacterClass::Single('y'),
                ],
            }],
        );
        test(
            "[^a-z]",
            vec![PatternSegment::CharacterClass {
                negated: true,
                choices: vec![CharacterClass::Range('a', 'z')],
            }],
        );
        test(
            "[a-]]",
            vec![
                PatternSegment::CharacterClass {
                    negated: false,
                    choices: vec![CharacterClass::Single('a'), CharacterClass::Single('-')],
                },
                PatternSegment::Character(']'),
            ],
        );
        test(
            "{a}",
            vec![PatternSegment::Alternation {
                patterns: vec![vec![PatternSegment::Character('a')]],
            }],
        );
        test(
            "{a,bc}",
            vec![PatternSegment::Alternation {
                patterns: vec![
                    vec![PatternSegment::Character('a')],
                    vec![
                        PatternSegment::Character('b'),
                        PatternSegment::Character('c'),
                    ],
                ],
            }],
        );
        test(
            "{a,b,c?}",
            vec![PatternSegment::Alternation {
                patterns: vec![
                    vec![PatternSegment::Character('a')],
                    vec![PatternSegment::Character('b')],
                    vec![PatternSegment::Character('c'), PatternSegment::QuestionMark],
                ],
            }],
        );
        test(
            "{a,b{c**,d}}",
            vec![PatternSegment::Alternation {
                patterns: vec![
                    vec![PatternSegment::Character('a')],
                    vec![
                        PatternSegment::Character('b'),
                        PatternSegment::Alternation {
                            patterns: vec![
                                vec![
                                    PatternSegment::Character('c'),
                                    PatternSegment::Asterisk,
                                    PatternSegment::Asterisk,
                                ],
                                vec![PatternSegment::Character('d')],
                            ],
                        },
                    ],
                ],
            }],
        );
        test(
            "{a,b{c,d},?e{f}}",
            vec![PatternSegment::Alternation {
                patterns: vec![
                    vec![PatternSegment::Character('a')],
                    vec![
                        PatternSegment::Character('b'),
                        PatternSegment::Alternation {
                            patterns: vec![
                                vec![PatternSegment::Character('c')],
                                vec![PatternSegment::Character('d')],
                            ],
                        },
                    ],
                    vec![
                        PatternSegment::QuestionMark,
                        PatternSegment::Character('e'),
                        PatternSegment::Alternation {
                            patterns: vec![vec![PatternSegment::Character('f')]],
                        },
                    ],
                ],
            }],
        );
    }

    #[test]
    fn test_pattern_segment_expansion() {
        let parser = PatternSegment::sequence_parser(ReadPathSyntax::UrlGlob);
        let test = |input: &'static str, expected: &[&str]| {
            let patterns = parser.parse(input).into_result().unwrap();
            let result = PatternSegment::expand_sequence(patterns, ReadPathSyntax::UrlGlob);
            for x in result.iter() {
                Pattern::new(x).expect("valid pattern");
            }
            assert_eq!(result, expected);
        };

        test("*", &["*"]);
        test("?", &["?"]);
        test("ab!", &["ab!"]);
        test("[a]", &["[a]"]);
        test("[ab]", &["[ab]"]);
        test("[a-z]", &["[a-z]"]);
        test("[a-]", &["[a-]"]);
        test("[ab-cd]", &["[ab-cd]"]);
        test("[a--]", &["[a--]"]);
        test("[a--b]", &["[a--b]"]);
        test("[*]", &["[*]"]);
        test("[?]", &["[?]"]);
        test("[[]", &["[[]"]);
        test("[]]", &["[]]"]);
        test("[a]]", &["[a]]"]);
        test("[!]a", &["!a"]);
        test("[!-]a", &["[-!]a"]);
        test("[a!]", &["[a!]"]);
        test("[!a]", &["[a!]"]);
        test("[^a]", &["[!a]"]);
        test("[!--]", &["[\"--!]"]);
        test("[!-a]", &["[\"-a!]"]);
        test("[---]", &["[---]"]);
        test("[^a-z]", &["[!a-z]"]);
        test("[^a-]", &["[!a-]"]);
        test("[^a!^]", &["[!a^!]"]);
        test("[^a!-]", &["[!a!-]"]);
        test("[^]]", &["[!]]"]);
        test("{a}", &["a"]);
        test("{ a}", &["a"]);
        test("{ a, bc ,d }", &["a", "bc", "d"]);
        test("{a,bc}", &["a", "bc"]);
        test("{a,b,c?}", &["a", "b", "c?"]);
        test("{a,b{c/**,d}}/x", &["a/x", "bc/**/x", "bd/x"]);
        test("{a,b{c,d},?e{f}}", &["a", "bc", "bd", "?ef"]);
        test("{a,b{c,d}{e,f}}", &["a", "bce", "bcf", "bde", "bdf"]);
    }

    #[test]
    fn test_path_glob_filter() {
        let filter = PathGlobFilter::parse("*.{json,csv}").unwrap();
        assert!(filter.matches("data.json"));
        assert!(filter.matches("data.csv"));
        assert!(!filter.matches("data.parquet"));
        assert_eq!(filter.as_str(), "*.{json,csv}");

        let error = PathGlobFilter::parse("[").unwrap_err();
        assert!(error.to_string().contains("invalid path glob filter"));
    }

    #[test]
    fn absolute_directory_urls_preserve_location_identity() -> Result<(), Box<dyn std::error::Error>>
    {
        let path = std::env::temp_dir().join("table %20#literal");
        let raw = path.to_str().ok_or("UTF-8 test path")?;
        let uri = Url::from_file_path(&path).map_err(|()| "absolute test path")?;
        assert_eq!(
            parse_absolute_directory_url(raw),
            parse_absolute_directory_url(uri.as_str())
        );
        for (left, right, equal) in [
            ("s3://bucket/table", "s3://bucket/table/", true),
            (r"C:\warehouse\table", "file:///C:/warehouse/table/", true),
            (
                "https://[::1]:8443/t?x=a%2Fb#part",
                "https://[::1]:8443/t/?x=a%2Fb#part",
                true,
            ),
            ("s3://bucket/table", "s3a://bucket/table", false),
            ("s3://bucket/table", "s3://other/table", false),
            ("s3://BUCKET/table", "s3://bucket/table", false),
            ("s3://bucket/a%2Fb", "s3://bucket/a/b", false),
            ("s3://bucket/a%2Fb", "s3://bucket/a%252Fb", false),
            ("s3://bucket/a%2Fb", "s3://bucket/a%2fb", false),
            ("s3://bucket/table", "s3://bucket/table//", false),
            ("https://host/t?x=1", "https://host/t?x=2", false),
            ("https://host/t#one", "https://host/t#two", false),
        ] {
            let left_url = parse_absolute_directory_url(left).ok_or("absolute left URL")?;
            let right_url = parse_absolute_directory_url(right).ok_or("absolute right URL")?;
            assert_eq!(left_url == right_url, equal, "{left}, {right}");
        }
        for invalid in ["", "relative/path", "C:relative"] {
            assert!(parse_absolute_directory_url(invalid).is_none(), "{invalid}");
        }
        for input in ["s3://bucket/literal{a}*", "https://host/t?token=abc/#part/"] {
            let original = Url::parse(input)?;
            let directory = parse_absolute_directory_url(input).ok_or("absolute URL")?;
            assert_eq!(directory.path(), format!("{}/", original.path()));
            assert_eq!(directory.query(), original.query());
            assert_eq!(directory.fragment(), original.fragment());
        }
        Ok(())
    }

    #[test]
    fn test_resolve_directory_url_preserves_components() {
        for resolve in [resolve_listing_writer_url, resolve_table_url] {
            for scheme in ["http", "https"] {
                for authority in ["host", "[::1]:8443"] {
                    for path in ["/container/table", "/container/table/"] {
                        for (suffix, query, fragment) in [
                            ("?token=abc", Some("token=abc"), None),
                            ("#fragment", None, Some("fragment")),
                            ("?token=abc#fragment", Some("token=abc"), Some("fragment")),
                            ("?token=abc/", Some("token=abc/"), None),
                            ("#fragment/", None, Some("fragment/")),
                            (
                                "?token=a%2Fb+%25&x={a,b}#part%2Fone",
                                Some("token=a%2Fb+%25&x={a,b}"),
                                Some("part%2Fone"),
                            ),
                        ] {
                            let input = format!("{scheme}://{authority}{path}{suffix}");
                            let result = resolve(input.clone()).unwrap();
                            assert_eq!(result.path(), "/container/table/", "{input}");
                            assert_eq!(result.query(), query, "{input}");
                            assert_eq!(result.fragment(), fragment, "{input}");
                            assert_eq!(
                                result.join("./active.parquet").unwrap().as_str(),
                                format!("{scheme}://{authority}/container/table/active.parquet"),
                                "{input}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_resolve_directory_url_roots() {
        for resolve in [resolve_listing_writer_url, resolve_table_url] {
            for root in [
                "https://host",
                "https://[::1]",
                "http://host",
                "s3://bucket",
            ] {
                for suffix in ["", "/"] {
                    let input = format!("{root}{suffix}");
                    let result = resolve(input.clone()).unwrap();
                    assert_eq!(result.as_str(), format!("{root}/"), "{input}");
                    assert_eq!(
                        result.join("./active.parquet").unwrap().as_str(),
                        format!("{root}/active.parquet"),
                        "{input}"
                    );
                }
            }
            for input in [
                "https://host?token=abc#fragment",
                "https://[::1]?token=abc#fragment",
                "https://host?token=abc/",
                "https://host?token=abc/{a,b}",
                "http://host?token=abc/*?[]{}#fragment/{a,b}",
                "https://[::1]#fragment/*?[]{a,b}",
            ] {
                let original = Url::parse(input).unwrap();
                let result = resolve(input.to_string()).unwrap();
                assert_eq!(result.path(), "/", "{input}");
                assert_eq!(result.query(), original.query(), "{input}");
                assert_eq!(result.fragment(), original.fragment(), "{input}");
                assert_eq!(
                    result.join("./active.parquet").unwrap().path(),
                    "/active.parquet",
                    "{input}"
                );
            }
            for input in [
                "https://host/{a,b}?token=abc/*?[]{}",
                "https://[::1]/*#fragment/[]{}",
            ] {
                assert!(resolve(input.to_string()).is_err(), "{input}");
            }
        }
    }

    #[test]
    fn test_resolve_listing_writer_url_rejects_globs() {
        let absolute = std::env::temp_dir().join("table");
        for root in [
            "https://host/table",
            "s3://bucket/table",
            "file:///tmp/table",
            "table",
            absolute.to_str().unwrap(),
        ] {
            for pattern in ["*", "[ab]", "{a,b}", "{a,b*}", "{*}"] {
                let input = format!("{root}/{pattern}");
                assert!(
                    resolve_listing_writer_url(input.clone()).is_err(),
                    "{input}"
                );
            }
        }
        for input in ["s3://bucket/table/a?", "table/a?"] {
            assert!(
                resolve_listing_writer_url(input.to_string()).is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn test_resolve_table_url_rejects_empty_path() {
        assert!(matches!(
            resolve_table_url(String::new()),
            Err(DataFusionError::Plan(message)) if message == "table path cannot be empty"
        ));
    }

    #[test]
    fn test_resolve_hadoop_file_table_url() -> Result<()> {
        let url = resolve_table_url("file:/tmp/table%20name".into())?;
        assert_eq!(url, resolve_table_url("file:///tmp/table%20name".into())?);
        assert_eq!(url.as_str(), "file:///tmp/table%20name/");
        Ok(())
    }

    #[test]
    fn test_resolve_listing_writer_url_matches_normalized_catalog_url() -> Result<()> {
        let escaped = "file:/tmp/glue%2520dataset";
        let url = resolve_listing_writer_url(escaped.into())?;
        assert_eq!(url.as_str(), "file:///tmp/glue%2520dataset/");
        assert_eq!(url, resolve_table_url(escaped.into())?);
        assert_eq!(
            GlobUrl::parse_with_syntax(escaped, ReadPathSyntax::UrlLiteral)?
                .urls
                .one()?
                .base
                .as_str(),
            "file:///tmp/glue%2520dataset"
        );

        let hash_escaped = "file:/tmp/glue%23dataset";
        let hash_url = resolve_listing_writer_url(hash_escaped.into())?;
        assert_eq!(hash_url.as_str(), "file:///tmp/glue%23dataset/");
        assert_eq!(hash_url, resolve_table_url(hash_escaped.into())?);
        assert_eq!(
            GlobUrl::parse_with_syntax(hash_escaped, ReadPathSyntax::UrlLiteral)?
                .urls
                .one()?
                .base
                .as_str(),
            "file:///tmp/glue%23dataset"
        );
        Ok(())
    }

    #[test]
    fn test_resolve_catalog_writer_url_preserves_literal_braces() -> Result<()> {
        let path_url = resolve_catalog_writer_url("/tmp/{literal}".into())?;
        assert_eq!(path_url.as_str(), "file:///tmp/%7Bliteral%7D/");

        let file_url = resolve_catalog_writer_url("file:///tmp/{literal}".into())?;
        assert_eq!(file_url.as_str(), "file:///tmp/%7Bliteral%7D/");

        let s3_url = resolve_catalog_writer_url("s3://bucket/{literal}".into())?;
        assert_eq!(s3_url.as_str(), "s3://bucket/%7Bliteral%7D/");
        Ok(())
    }

    #[test]
    fn test_resolve_table_url_rejects_globs() {
        for root in [
            "s3://bucket/table/",
            "file:///tmp/table/",
            "file:/tmp/table/",
            "/tmp/table/",
            "table/",
        ] {
            for pattern in ["*", "?", "[ab]", "[]", "[!]a", "[-]a", "{a,b}", "{a}", "a}"] {
                let path = format!("{root}{pattern}");
                assert!(resolve_table_url(path.clone()).is_err(), "{path}");
            }
        }
    }

    #[test]
    fn test_resolve_directory_url_preserves_literal_paths() {
        let cwd = Url::from_directory_path(std::env::current_dir().unwrap()).unwrap();
        let absolute = std::env::temp_dir().join("table");
        let literal = std::env::temp_dir().join("table%7Ba%7D");
        for (path, expected) in [
            (
                absolute.to_str().unwrap(),
                Url::from_directory_path(&absolute).unwrap().to_string(),
            ),
            ("table", format!("{cwd}table/")),
            ("table%7Ba%7D", format!("{cwd}table%257Ba%257D/")),
            ("./nested/../table/", format!("{cwd}table/")),
            ("file:///tmp/table", "file:///tmp/table/".to_string()),
            ("s3://bucket/table", "s3://bucket/table/".to_string()),
            ("s3://bucket/table/", "s3://bucket/table/".to_string()),
            ("https://[::1]/table", "https://[::1]/table/".to_string()),
            (
                literal.to_str().unwrap(),
                Url::from_directory_path(&literal).unwrap().to_string(),
            ),
        ] {
            for resolve in [resolve_listing_writer_url, resolve_table_url] {
                assert_eq!(
                    resolve(path.to_string()).unwrap().as_str(),
                    expected,
                    "{path}"
                );
            }
        }
        for root in ["file:///tmp/", "s3://bucket/", "https://host/"] {
            let path = format!("{root}literal%2A%3F%5B%5D%7Ba%7D%23%25%2F");
            for resolve in [resolve_listing_writer_url, resolve_table_url] {
                let result = resolve(path.clone()).unwrap();
                assert_eq!(result.as_str(), format!("{path}/"));
                assert_eq!(
                    result.join("./active.parquet").unwrap().as_str(),
                    format!("{path}/active.parquet")
                );
            }
        }
    }

    #[test]
    fn test_parse_glob_url() {
        fn test(input: &str, expected: &[(&str, Option<&str>)]) {
            let actual = GlobUrl::parse(input).unwrap();
            assert_eq!(actual.len(), expected.len());
            for (actual, (base, glob)) in actual.iter().zip(expected.iter()) {
                assert_eq!(actual.base.as_str(), *base);
                assert_eq!(actual.glob.as_ref().map(|x| x.as_str()), *glob);
            }
        }

        let cwd = std::env::current_dir().unwrap();
        let cwd = Url::from_directory_path(cwd).unwrap();

        for (input, expected) in [
            ("https://example.com", "https://example.com/"),
            (
                "https://example.com?token=a/b",
                "https://example.com/?token=a/b",
            ),
            ("https://example.com#part/a", "https://example.com/#part/a"),
            (
                "https://[::1]?token=a/b#part/c",
                "https://[::1]/?token=a/b#part/c",
            ),
            (
                "http://example.com?token=a/b#part/c",
                "http://example.com/?token=a/b#part/c",
            ),
            ("s3://bucket", "s3://bucket/"),
            ("oss://bucket", "oss://bucket/"),
            ("hdfs://namenode", "hdfs://namenode/"),
        ] {
            test(input, &[(expected, None)]);
        }

        test(
            "https://example.com/path/?foo#bar",
            &[("https://example.com/path/?foo#bar", None)],
        );
        test(
            "https://example.com/path/**/*.txt?foo#bar",
            &[("https://example.com/path/?foo#bar", Some("**/*.txt"))],
        );
        test(
            "https://example.com/path/*.txt?token=a/b#part/c",
            &[("https://example.com/path/?token=a/b#part/c", Some("*.txt"))],
        );
        test("s3://bucket/path", &[("s3://bucket/path", None)]);
        test("oss://bucket/path", &[("oss://bucket/path", None)]);
        test(
            "oss://bucket/path/*.txt",
            &[("oss://bucket/path/", Some("*.txt"))],
        );
        test(
            "s3://bucket/path/*.txt",
            &[("s3://bucket/path/", Some("*.txt"))],
        );
        test("s3://bucket/path/?", &[("s3://bucket/path/", Some("?"))]);
        test(
            "s3://bucket/path%20/%23????.txt",
            &[("s3://bucket/path%20/", Some("#????.txt"))],
        );
        test(
            "s3://bucket/path/abc?foo#bar",
            &[("s3://bucket/path/", Some("abc?foo#bar"))],
        );
        test(
            "s3://bucket/path/foo#bar",
            &[("s3://bucket/path/foo%23bar", None)],
        );
        test(
            "s3://bucket/path/abc%3Ffoo%23bar",
            &[("s3://bucket/path/abc%3Ffoo%23bar", None)],
        );
        test(
            "s3://bucket/path/**/{a,b}",
            &[
                ("s3://bucket/path/", Some("**/a")),
                ("s3://bucket/path/", Some("**/b")),
            ],
        );
        test(
            "s3://bucket/path/{a,b}",
            &[("s3://bucket/path/a", None), ("s3://bucket/path/b", None)],
        );
        test(
            "s3://bucket/path/{a,b*/**}",
            &[
                ("s3://bucket/path/a", None),
                ("s3://bucket/path/", Some("b*/**")),
            ],
        );
        test("s3://bucket/foo/../bar", &[("s3://bucket/bar", None)]);
        test("hdfs://data//path*", &[("hdfs://data//", Some("path*"))]);
        test("hdfs://data/path*", &[("hdfs://data/", Some("path*"))]);
        test(
            "hdfs://user:password@host:8000/path/**/*.txt",
            &[("hdfs://user:password@host:8000/path/", Some("**/*.txt"))],
        );
        test("file:///tmp/data.txt", &[("file:///tmp/data.txt", None)]);
        test("file:///tmp/*.txt", &[("file:///tmp/", Some("*.txt"))]);
        test("file:///foo/../bar", &[("file:///bar", None)]);
        test("/tmp/data.txt", &[("file:///tmp/data.txt", None)]);
        test("/tmp/*.txt", &[("file:///tmp/", Some("*.txt"))]);
        test("tmp/data.txt", &[(&format!("{cwd}tmp/data.txt",), None)]);
        test("tmp/*.txt", &[(&format!("{cwd}tmp/",), Some("*.txt"))]);
        test("tmp/", &[(&format!("{cwd}tmp/",), None)]);
        test("./foo/", &[(&format!("{cwd}foo/",), None)]);
        test("./foo/.", &[(&format!("{cwd}foo",), None)]);
        test("foo/../bar", &[(&format!("{cwd}bar",), None)]);
    }

    #[test]
    fn test_exposes_empty_directories_by_store_scheme() {
        for url in [
            "file:///tmp/data",
            "file://localhost/tmp/data",
            "hdfs://namenode:8020/warehouse",
            "abfs://container@account.dfs.core.windows.net/warehouse",
            "abfss://container@account.dfs.core.windows.net/warehouse",
            "az://container/warehouse",
            "https://account.dfs.core.windows.net/container/warehouse",
            "https://account.blob.core.windows.net/container/warehouse",
            "https://onelake.dfs.fabric.microsoft.com/ws/lh",
            "https://webdav.example.com/warehouse",
        ] {
            assert!(
                exposes_empty_directories(&Url::parse(url).unwrap()),
                "{url}"
            );
        }

        for url in [
            "s3://bucket/warehouse",
            "s3a://bucket/warehouse",
            "s3n://bucket/warehouse",
            "https://bucket.s3.us-east-1.amazonaws.com/warehouse",
            "https://s3.us-east-1.amazonaws.com/bucket/warehouse",
            "https://account.r2.cloudflarestorage.com/bucket/warehouse",
            "oss://bucket/warehouse",
            "https://bucket.s3.oss-cn-hangzhou.aliyuncs.com/warehouse",
            "https://s3.oss-cn-hangzhou.aliyuncs.com/bucket/warehouse",
            "gs://bucket/warehouse",
            "gcs://bucket/warehouse",
            "https://storage.googleapis.com/bucket/warehouse",
            "https://bucket.storage.googleapis.com/warehouse",
            "hf://datasets/org/repo/data",
            "memory:///warehouse",
            "memory://named/warehouse",
        ] {
            assert!(
                !exposes_empty_directories(&Url::parse(url).unwrap()),
                "{url}"
            );
        }
    }

    #[tokio::test]
    async fn test_unmatched_url_glob_skips_delimiter_listings_on_flat_object_stores() -> Result<()>
    {
        use std::collections::BTreeSet;
        use std::fmt::{Display, Formatter};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;
        use bytes::Bytes;
        use datafusion::prelude::SessionContext;
        use futures::stream::BoxStream;
        use object_store::memory::InMemory;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            PutMultipartOptions, PutOptions, PutPayload, PutResult,
        };

        #[derive(Debug)]
        struct CountingDirectoryStore {
            inner: InMemory,
            empty_dirs: BTreeSet<ObjectPath>,
            delimiter_calls: AtomicUsize,
        }

        impl Display for CountingDirectoryStore {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                write!(f, "CountingDirectoryStore")
            }
        }

        #[async_trait]
        impl ObjectStore for CountingDirectoryStore {
            async fn put_opts(
                &self,
                location: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(
                &self,
                location: &ObjectPath,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.inner.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                self.delimiter_calls.fetch_add(1, Ordering::SeqCst);
                let mut res = self.inner.list_with_delimiter(prefix).await?;
                let root = ObjectPath::default();
                let parent = prefix.unwrap_or(&root);
                for dir in &self.empty_dirs {
                    if dir.parent().as_ref() == Some(parent) && !res.common_prefixes.contains(dir) {
                        res.common_prefixes.push(dir.clone());
                    }
                }
                Ok(res)
            }

            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                options: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, options).await
            }
        }

        let inner = InMemory::new();
        for key in [
            "warehouse/p=1/sub/part-0.parquet",
            "warehouse/p=2/sub/part-1.parquet",
        ] {
            inner
                .put(&ObjectPath::from(key), Bytes::from_static(b"data").into())
                .await?;
        }
        let s3_store = Arc::new(CountingDirectoryStore {
            inner,
            empty_dirs: BTreeSet::new(),
            delimiter_calls: AtomicUsize::new(0),
        });

        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&Url::parse("s3://bucket").unwrap(), s3_store.clone());

        for input in [
            "s3://bucket/warehouse/missing*.parquet",
            "s3://bucket/warehouse/{missing-dir/,missing*.parquet}",
        ] {
            let err = resolve_read_urls(&ctx.state(), vec![input.to_string()], false, true)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    DataFusionError::External(ref cause)
                        if matches!(cause.downcast_ref::<ReadPathError>(), Some(ReadPathError::PathNotFound(_)))
                ),
                "{err:?}"
            );
        }
        assert_eq!(s3_store.delimiter_calls.load(Ordering::SeqCst), 0);

        // Filesystem-backed stores still discover empty directories via delimiter listings.
        let hdfs_store = Arc::new(CountingDirectoryStore {
            inner: InMemory::new(),
            empty_dirs: BTreeSet::from([
                ObjectPath::from("warehouse/a"),
                ObjectPath::from("warehouse/a/empty-dir"),
            ]),
            delimiter_calls: AtomicUsize::new(0),
        });
        ctx.runtime_env()
            .register_object_store(&Url::parse("hdfs://cluster").unwrap(), hdfs_store.clone());
        let resolved = resolve_read_urls(
            &ctx.state(),
            vec!["hdfs://cluster/warehouse/**/empty-*".to_string()],
            false,
            true,
        )
        .await?;
        assert_eq!(resolved.len(), 1);
        assert!(hdfs_store.delimiter_calls.load(Ordering::SeqCst) > 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_disjoint_url_glob_roots_get_separate_sampling_groups() -> Result<()> {
        use std::sync::Arc;

        use datafusion::prelude::SessionContext;
        use object_store::memory::InMemory;
        use object_store::{ObjectStoreExt, PutPayload};

        let store = Arc::new(InMemory::new());
        for path in [
            "warehouse/a/part-0.parquet",
            "warehouse/b/part-0.parquet",
            "warehouse/shared/part-0.parquet",
            "warehouse/shared/part-1.pq",
        ] {
            store
                .put(&ObjectPath::from(path), PutPayload::from_static(b"1"))
                .await?;
        }
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&Url::parse("memory://bucket").unwrap(), store);

        let disjoint = resolve_read_urls(
            &ctx.state(),
            vec!["memory://bucket/warehouse/{a,b}/".to_string()],
            false,
            true,
        )
        .await?;
        assert_eq!(disjoint.len(), 2);
        assert_eq!(disjoint[0].len(), 1);
        assert_eq!(disjoint[1].len(), 1);

        let overlapping = resolve_read_urls(
            &ctx.state(),
            vec!["memory://bucket/warehouse/shared/{*.parquet,*.pq}".to_string()],
            false,
            true,
        )
        .await?;
        assert_eq!(overlapping.len(), 1);
        assert_eq!(overlapping[0].len(), 1);
        assert_eq!(overlapping[0][0].alternatives.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_url_glob_preserves_partition_roots_across_brace_alternatives() -> Result<()> {
        use std::sync::Arc;

        use datafusion::prelude::SessionContext;
        use object_store::memory::InMemory;
        use object_store::{ObjectStoreExt, PutPayload};

        let store = Arc::new(InMemory::new());
        for path in ["table/a.parquet", "table/p=1/part-0.parquet"] {
            store
                .put(&ObjectPath::from(path), PutPayload::from_static(b"1"))
                .await?;
        }
        let ctx = SessionContext::new();
        ctx.runtime_env()
            .register_object_store(&Url::parse("memory://bucket").unwrap(), store);

        let resolved = resolve_read_urls(
            &ctx.state(),
            vec!["memory://bucket/table/{a*.parquet,p=1}".to_string()],
            false,
            true,
        )
        .await?;
        assert_eq!(resolved.len(), 2);
        assert_eq!(resolved[0][0].url.prefix().as_ref(), "table");
        assert_eq!(resolved[1][0].url.prefix().as_ref(), "table/p=1");
        Ok(())
    }
}
