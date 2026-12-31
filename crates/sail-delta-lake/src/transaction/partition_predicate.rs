// SPDX-License-Identifier: Apache-2.0

//! Partition-predicate extraction and evaluation for Delta optimistic concurrency checks.
//!
//! Extracts deterministic, partition-column-only conjuncts from SQL predicates and evaluates
//! them against Delta `Add`/`Remove` partition values. Any unparseable or non-partition-prunable
//! expression conservatively falls back to whole-table conflict checking (zero false negatives).

use std::collections::HashSet;
use std::sync::LazyLock;

use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::utils::conjunction;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, col, lit};
use datafusion::prelude::SessionContext;

use crate::conversion::parse_optional_partition_value;
use crate::conversion::scalar::parse_scan_partition_value;
use crate::datasource::pruning::{has_local_timestamp_partitions, partition_filter_mask};
use crate::spec::{Add, LogicalFileKey, Remove, logical_file_key};
use crate::table::DeltaSnapshot;

/// Shared lightweight session used solely for compiling and evaluating partition expressions.
static PREDICATE_SESSION: LazyLock<SessionContext> = LazyLock::new(SessionContext::new);

/// Normalize float signed zero and NaN values to match Spark partition-key equality semantics.
pub(crate) fn normalize_partition_scalar(value: ScalarValue) -> ScalarValue {
    crate::datasource::pruning::canonicalize_float_scalar(value)
}

/// Extract a normalized partition key from an `Add` action given `(physical_name, data_type)` pairs.
pub(crate) fn extract_add_partition_key(
    add: &Add,
    partition_fields: &[(String, ArrowDataType)],
    session_zone: Option<&str>,
) -> Result<Vec<ScalarValue>> {
    partition_fields
        .iter()
        .map(|(physical_name, data_type)| {
            parse_scan_partition_value(
                add.partition_values
                    .get(physical_name)
                    .and_then(Option::as_deref),
                data_type,
                session_zone,
            )
            .map(normalize_partition_scalar)
            .map_err(|error| DataFusionError::External(Box::new(error)))
        })
        .collect()
}

/// Conflict checking has no reader session zone. Fall back to whole-table
/// checks when a legacy partition key would depend on it.
fn conflict_partition_fields(
    snapshot: &DeltaSnapshot,
    adds: &[Add],
) -> Option<Vec<(String, ArrowDataType)>> {
    let logical_schema = snapshot.input_schema().ok()?;
    let columns = snapshot.physical_partition_columns();
    if columns.is_empty() {
        return None;
    }
    columns
        .into_iter()
        .map(|column| {
            let field = logical_schema.field_with_name(&column.logical_name).ok()?;
            if has_local_timestamp_partitions(adds, &column.physical_name, field.data_type()) {
                return None;
            }
            Some((column.physical_name, field.data_type().clone()))
        })
        .collect()
}

/// Extract deterministic conjuncts that reference only partition columns.
///
/// Returns `None` when the table is unpartitioned, the predicate cannot be parsed, or no
/// partition-only conjunct exists — callers must conservatively treat `None` as matching all files.
/// Returns `true` if `sql` contains constructs that cannot be safely pruned into a
/// partition-only conflict predicate without full SQL analysis:
/// - backslash escapes (`\`),
/// - double quotes (`"`, ambiguous between string literals and identifiers depending on mode),
/// - SQL comments (`--`, `/*`),
/// - dollar-quoted strings (`$`),
/// - doubled single quotes (`''`, which Sail's default parser concatenates as adjacent strings),
/// - `CASE` expressions (whose internal `AND` is not a top-level conjunction), or
/// - `SELECT` subqueries (which may read other partitions of the target table).
fn has_unprunable_sql_constructs(sql: &str) -> bool {
    if sql.contains('\\')
        || sql.contains('"')
        || sql.contains("--")
        || sql.contains("/*")
        || sql.contains('$')
    {
        return true;
    }
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut in_single = false;
    let mut in_backtick = false;
    while i < len {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if i + 1 < len && bytes[i + 1] == b'\'' {
                    return true;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_backtick {
            if b == b'`' {
                if i + 1 < len && bytes[i + 1] == b'`' {
                    i += 2;
                    continue;
                }
                in_backtick = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => {
                in_single = true;
                i += 1;
            }
            b'`' => {
                in_backtick = true;
                i += 1;
            }
            c if c.is_ascii_alphanumeric() || c == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[start..i];
                if word.eq_ignore_ascii_case("CASE")
                    || word.eq_ignore_ascii_case("SELECT")
                    || word.eq_ignore_ascii_case("TABLE")
                    || word.eq_ignore_ascii_case("VALUES")
                    || word.eq_ignore_ascii_case("WITH")
                    || word.eq_ignore_ascii_case("FROM")
                {
                    return true;
                }
            }
            _ => {
                i += 1;
            }
        }
    }
    false
}

pub(crate) fn extract_partition_predicate(
    snapshot: &DeltaSnapshot,
    predicate_sql: &str,
) -> Option<Expr> {
    if has_unprunable_sql_constructs(predicate_sql) {
        return None;
    }
    let partition_columns = snapshot.metadata().partition_columns();
    if partition_columns.is_empty() {
        return None;
    }
    let logical_schema = snapshot.input_schema().ok()?;

    let partition_conjuncts: Vec<Expr> = split_top_level_and(predicate_sql)
        .into_iter()
        .filter_map(|conjunct_sql| {
            let expr =
                parse_simple_sql_expr(conjunct_sql, partition_columns, logical_schema.as_ref())?;
            is_deterministic_partition_expr(partition_columns, &expr).then_some(expr)
        })
        .collect();

    conjunction(partition_conjuncts)
}

pub(crate) fn any_add_matches_partition_expr(
    snapshot: &DeltaSnapshot,
    adds: &[Add],
    partition_expr: &Expr,
) -> bool {
    if adds.is_empty() {
        return false;
    }
    let Ok(logical_schema) = snapshot.input_schema() else {
        return true;
    };
    if conflict_partition_fields(snapshot, adds).is_none() {
        return true;
    }
    let Ok(mask) = partition_filter_mask(
        &PREDICATE_SESSION.state(),
        snapshot,
        logical_schema.as_ref(),
        adds,
        partition_expr.clone(),
    ) else {
        return true;
    };
    (0..mask.len()).any(|idx| !mask.is_null(idx) && mask.value(idx))
}

pub(crate) fn any_remove_matches_partition_expr(
    snapshot: &DeltaSnapshot,
    removes: &[&Remove],
    partition_expr: &Expr,
) -> bool {
    if removes.is_empty() {
        return false;
    }
    // If any Remove lacks partition_values, conservatively assume conflict.
    let mut synthetic_adds = Vec::with_capacity(removes.len());
    for remove in removes {
        let Some(partition_values) = &remove.partition_values else {
            return true;
        };
        synthetic_adds.push(Add {
            path: remove.path.clone(),
            partition_values: partition_values.clone(),
            size: remove.size.unwrap_or(0),
            modification_time: 0,
            data_change: remove.data_change,
            stats: None,
            tags: None,
            deletion_vector: remove.deletion_vector.clone(),
            base_row_id: None,
            default_row_commit_version: None,
            clustering_provider: None,
            commit_version: None,
            commit_timestamp: None,
        });
    }
    any_add_matches_partition_expr(snapshot, &synthetic_adds, partition_expr)
}

pub(crate) fn read_files_matching_partition_expr(
    snapshot: &DeltaSnapshot,
    partition_expr: &Expr,
) -> HashSet<LogicalFileKey> {
    let adds = snapshot.adds();
    let fallback = || {
        adds.iter()
            .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
            .collect()
    };
    let Ok(logical_schema) = snapshot.input_schema() else {
        return fallback();
    };
    if conflict_partition_fields(snapshot, adds).is_none() {
        return fallback();
    }
    let Ok(mask) = partition_filter_mask(
        &PREDICATE_SESSION.state(),
        snapshot,
        logical_schema.as_ref(),
        adds,
        partition_expr.clone(),
    ) else {
        return fallback();
    };
    adds.iter()
        .enumerate()
        .filter(|(idx, _)| !mask.is_null(*idx) && mask.value(*idx))
        .map(|(_, f)| logical_file_key(&f.path, f.deletion_vector.as_ref()))
        .collect()
}

pub(crate) fn any_add_matches_partition_keys(
    snapshot: &DeltaSnapshot,
    adds: &[Add],
    keys: &HashSet<Vec<ScalarValue>>,
) -> bool {
    if adds.is_empty() || keys.is_empty() {
        return false;
    }
    let Some(partition_fields) = conflict_partition_fields(snapshot, adds) else {
        return true;
    };
    adds.iter().any(
        |add| match extract_add_partition_key(add, &partition_fields, None) {
            Ok(key) => keys.contains(&key),
            // Conservatively treat unparseable partition keys as matching.
            Err(_) => true,
        },
    )
}

pub(crate) fn read_files_matching_partition_keys(
    snapshot: &DeltaSnapshot,
    keys: &HashSet<Vec<ScalarValue>>,
) -> HashSet<LogicalFileKey> {
    let Some(partition_fields) = conflict_partition_fields(snapshot, snapshot.adds()) else {
        return snapshot
            .adds()
            .iter()
            .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
            .collect();
    };
    snapshot
        .adds()
        .iter()
        .filter(
            |add| match extract_add_partition_key(add, &partition_fields, None) {
                Ok(key) => keys.contains(&key),
                Err(_) => true,
            },
        )
        .map(|f| logical_file_key(&f.path, f.deletion_vector.as_ref()))
        .collect()
}

fn is_deterministic_partition_expr(partition_cols: &[String], expr: &Expr) -> bool {
    let mut valid = true;
    let mut has_column = false;
    let _ = expr.apply(|node| match node {
        Expr::Column(Column { name, .. }) => {
            has_column = true;
            valid &= partition_cols.iter().any(|p| p == name);
            if valid {
                Ok(TreeNodeRecursion::Jump)
            } else {
                Ok(TreeNodeRecursion::Stop)
            }
        }
        Expr::BinaryExpr(BinaryExpr { op, .. }) => {
            valid &= matches!(
                op,
                Operator::And
                    | Operator::Or
                    | Operator::NotEq
                    | Operator::Eq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            );
            if valid {
                Ok(TreeNodeRecursion::Continue)
            } else {
                Ok(TreeNodeRecursion::Stop)
            }
        }
        Expr::Literal(..)
        | Expr::Not(_)
        | Expr::IsNotNull(_)
        | Expr::IsNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::Between(_)
        | Expr::InList(_)
        | Expr::Cast(_)
        | Expr::TryCast(_) => Ok(TreeNodeRecursion::Continue),
        _ => {
            valid = false;
            Ok(TreeNodeRecursion::Stop)
        }
    });
    valid && has_column
}

/// Split a SQL predicate on top-level `AND` keywords (respecting parentheses, quotes,
/// and `BETWEEN ... AND ...`).
fn split_top_level_and(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut in_between = false;

    while i < len {
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                let quote = bytes[i];
                i += 1;
                while i < len {
                    if bytes[i] == quote {
                        if i + 1 < len && bytes[i + 1] == quote {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'(' | b'[' | b'{' => {
                depth += 1;
                i += 1;
            }
            b')' | b']' | b'}' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            c if depth == 0 && (c.is_ascii_alphanumeric() || c == b'_') => {
                let word_start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &sql[word_start..i];
                if word.eq_ignore_ascii_case("BETWEEN") {
                    in_between = true;
                } else if word.eq_ignore_ascii_case("OR") {
                    // Preserve SQL operator precedence: if a top-level OR exists, do not split
                    // on AND (e.g. `p = 1 OR p = 2 AND p = 3` is `p = 1 OR (p = 2 AND p = 3)`).
                    let trimmed = sql.trim();
                    return if trimmed.is_empty() {
                        Vec::new()
                    } else {
                        vec![trimmed]
                    };
                } else if word.eq_ignore_ascii_case("AND") {
                    if in_between {
                        in_between = false;
                    } else {
                        let part = sql[start..word_start].trim();
                        if !part.is_empty() {
                            parts.push(part);
                        }
                        start = i;
                    }
                }
            }
            _ => {
                i += 1;
            }
        }
    }

    let tail = sql[start..].trim();
    if !tail.is_empty() {
        parts.push(tail);
    }
    parts
}

#[derive(Debug, Clone, PartialEq)]
enum SqlToken {
    LParen,
    RParen,
    Comma,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    Ident(String),
    QuotedIdent(String),
    QualifiedIdent(Vec<String>),
    StringLit(String),
    NumberLit(String),
}

fn read_quoted(input: &str, bytes: &[u8], i: &mut usize, quote: u8) -> Option<String> {
    let len = bytes.len();
    *i += 1;
    let mut s = String::new();
    while *i < len {
        if bytes[*i] == quote {
            if *i + 1 < len && bytes[*i + 1] == quote {
                if quote == b'\'' {
                    return None;
                }
                s.push(quote as char);
                *i += 2;
            } else {
                *i += 1;
                return Some(s);
            }
        } else {
            let ch = input[*i..].chars().next()?;
            s.push(ch);
            *i += ch.len_utf8();
        }
    }
    None
}

fn tokenize_sql_expr(input: &str) -> Option<Vec<SqlToken>> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut tokens = Vec::new();

    while i < len {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        match b {
            b'(' => {
                tokens.push(SqlToken::LParen);
                i += 1;
            }
            b')' => {
                tokens.push(SqlToken::RParen);
                i += 1;
            }
            b',' => {
                tokens.push(SqlToken::Comma);
                i += 1;
            }
            b'=' => {
                tokens.push(SqlToken::Eq);
                i += 1;
                if i < len && bytes[i] == b'=' {
                    i += 1;
                }
            }
            b'!' if i + 1 < len && bytes[i + 1] == b'=' => {
                tokens.push(SqlToken::NotEq);
                i += 2;
            }
            b'<' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(SqlToken::LtEq);
                    i += 2;
                } else if i + 1 < len && bytes[i + 1] == b'>' {
                    tokens.push(SqlToken::NotEq);
                    i += 2;
                } else {
                    tokens.push(SqlToken::Lt);
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < len && bytes[i + 1] == b'=' {
                    tokens.push(SqlToken::GtEq);
                    i += 2;
                } else {
                    tokens.push(SqlToken::Gt);
                    i += 1;
                }
            }
            b'\'' => {
                tokens.push(SqlToken::StringLit(read_quoted(
                    input, bytes, &mut i, b'\'',
                )?));
            }
            b'`' => {
                let first = read_quoted(input, bytes, &mut i, b)?;
                let mut segments = vec![first];
                loop {
                    let save = i;
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= len || bytes[i] != b'.' {
                        i = save;
                        break;
                    }
                    i += 1;
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= len {
                        return None;
                    }
                    if bytes[i] == b'`' {
                        let quote = bytes[i];
                        segments.push(read_quoted(input, bytes, &mut i, quote)?);
                    } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                        let seg_start = i;
                        while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                            i += 1;
                        }
                        segments.push(input[seg_start..i].to_string());
                    } else {
                        return None;
                    }
                }
                if segments.len() == 1 {
                    tokens.push(SqlToken::QuotedIdent(segments.pop().unwrap_or_default()));
                } else {
                    tokens.push(SqlToken::QualifiedIdent(segments));
                }
            }
            b'-' | b'+' if i + 1 < len && bytes[i + 1].is_ascii_digit() => {
                let start = i;
                i += 1;
                while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                if i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                    return None;
                }
                tokens.push(SqlToken::NumberLit(input[start..i].to_string()));
            }
            b'0'..=b'9' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                if i < len && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                    return None;
                }
                tokens.push(SqlToken::NumberLit(input[start..i].to_string()));
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let mut segments = vec![input[start..i].to_string()];
                loop {
                    let save = i;
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= len || bytes[i] != b'.' {
                        i = save;
                        break;
                    }
                    i += 1;
                    while i < len && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= len {
                        return None;
                    }
                    if bytes[i] == b'`' {
                        let quote = bytes[i];
                        segments.push(read_quoted(input, bytes, &mut i, quote)?);
                    } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
                        let seg_start = i;
                        while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                            i += 1;
                        }
                        segments.push(input[seg_start..i].to_string());
                    } else {
                        return None;
                    }
                }
                if segments.len() == 1 {
                    tokens.push(SqlToken::Ident(segments.pop().unwrap_or_default()));
                } else {
                    tokens.push(SqlToken::QualifiedIdent(segments));
                }
            }
            _ => return None,
        }
    }
    Some(tokens)
}

struct PartitionExprParser<'a> {
    tokens: &'a [SqlToken],
    pos: usize,
    partition_columns: &'a [String],
    logical_schema: &'a ArrowSchema,
}

impl<'a> PartitionExprParser<'a> {
    fn field_type(&self, name: &str) -> Option<&ArrowDataType> {
        self.logical_schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(name))
            .map(|f| f.data_type())
    }

    fn peek(&self) -> Option<&SqlToken> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&SqlToken> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        if let Some(SqlToken::Ident(s)) = self.peek()
            && s.eq_ignore_ascii_case(kw)
        {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_or(&mut self) -> Option<Expr> {
        let mut left = self.parse_and()?;
        while self.eat_keyword("OR") {
            let right = self.parse_and()?;
            left = left.or(right);
        }
        Some(left)
    }

    fn parse_and(&mut self) -> Option<Expr> {
        let mut left = self.parse_not()?;
        while self.eat_keyword("AND") {
            let right = self.parse_not()?;
            left = left.and(right);
        }
        Some(left)
    }

    fn parse_not(&mut self) -> Option<Expr> {
        if self.eat_keyword("NOT") {
            let inner = self.parse_not()?;
            Some(Expr::Not(Box::new(inner)))
        } else {
            self.parse_predicate()
        }
    }

    fn parse_predicate(&mut self) -> Option<Expr> {
        if matches!(self.peek(), Some(SqlToken::LParen)) {
            self.next();
            let inner = self.parse_or()?;
            if !matches!(self.next(), Some(SqlToken::RParen)) {
                return None;
            }
            return Some(inner);
        }

        let lhs = self.parse_atom()?;

        if self.eat_keyword("IS") {
            let negated = self.eat_keyword("NOT");
            if self.eat_keyword("NULL") {
                return Some(if negated {
                    lhs.is_not_null()
                } else {
                    lhs.is_null()
                });
            }
            return None;
        }

        let negated = self.eat_keyword("NOT");
        if self.eat_keyword("IN") {
            if !matches!(lhs, Expr::Column(_)) {
                return None;
            }
            if !matches!(self.next(), Some(SqlToken::LParen)) {
                return None;
            }
            let mut list = Vec::new();
            loop {
                list.push(self.parse_typed_literal_for(&lhs)?);
                match self.next() {
                    Some(SqlToken::Comma) => continue,
                    Some(SqlToken::RParen) => break,
                    _ => return None,
                }
            }
            return Some(lhs.in_list(list, negated));
        }

        if self.eat_keyword("BETWEEN") {
            if !matches!(lhs, Expr::Column(_)) {
                return None;
            }
            let low = self.parse_typed_literal_for(&lhs)?;
            if !self.eat_keyword("AND") {
                return None;
            }
            let high = self.parse_typed_literal_for(&lhs)?;
            return Some(Expr::Between(datafusion::logical_expr::expr::Between::new(
                Box::new(lhs),
                negated,
                Box::new(low),
                Box::new(high),
            )));
        }

        if negated {
            return None;
        }

        let op = match self.peek() {
            Some(SqlToken::Eq) => Operator::Eq,
            Some(SqlToken::NotEq) => Operator::NotEq,
            Some(SqlToken::Lt) => Operator::Lt,
            Some(SqlToken::LtEq) => Operator::LtEq,
            Some(SqlToken::Gt) => Operator::Gt,
            Some(SqlToken::GtEq) => Operator::GtEq,
            _ => return Some(lhs),
        };
        self.next();

        let (lhs, rhs) = if let Expr::Column(_) = &lhs {
            let rhs = self.parse_typed_literal_for(&lhs)?;
            (lhs, rhs)
        } else {
            let rhs = self.parse_atom()?;
            // Only allow exact, coercion-free reversed comparisons (`literal <op> partition_col`).
            let lhs = match (&lhs, &rhs) {
                (Expr::Literal(scalar, _), Expr::Column(Column { name, .. })) => {
                    let dt = self.field_type(name)?;
                    match scalar {
                        ScalarValue::Utf8(Some(s))
                        | ScalarValue::LargeUtf8(Some(s))
                        | ScalarValue::Utf8View(Some(s)) => match dt {
                            ArrowDataType::Utf8 => lit(ScalarValue::Utf8(Some(s.clone()))),
                            ArrowDataType::LargeUtf8 => {
                                lit(ScalarValue::LargeUtf8(Some(s.clone())))
                            }
                            ArrowDataType::Utf8View => lit(ScalarValue::Utf8View(Some(s.clone()))),
                            _ => return None,
                        },
                        ScalarValue::Int64(Some(v)) if dt.is_integer() => {
                            let typed =
                                parse_optional_partition_value(Some(&v.to_string()), dt).ok()?;
                            lit(typed)
                        }
                        ScalarValue::Boolean(Some(b)) if matches!(dt, ArrowDataType::Boolean) => {
                            lit(*b)
                        }
                        ScalarValue::Null => lhs,
                        _ => return None,
                    }
                }
                _ => return None,
            };
            (lhs, rhs)
        };

        Some(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lhs),
            op,
            Box::new(rhs),
        )))
    }

    fn resolve_ident(&self, name: &str) -> Option<Expr> {
        if name.eq_ignore_ascii_case("TRUE") {
            Some(lit(true))
        } else if name.eq_ignore_ascii_case("FALSE") {
            Some(lit(false))
        } else if name.eq_ignore_ascii_case("NULL") {
            Some(lit(ScalarValue::Null))
        } else {
            let canonical = self
                .partition_columns
                .iter()
                .find(|p| p.eq_ignore_ascii_case(name))?;
            Some(col(canonical.as_str()))
        }
    }

    fn resolve_quoted_ident(&self, name: &str) -> Option<Expr> {
        let canonical = self
            .partition_columns
            .iter()
            .find(|p| p.eq_ignore_ascii_case(name))?;
        Some(col(canonical.as_str()))
    }

    fn resolve_qualified_ident(&self, segments: &[String]) -> Option<Expr> {
        let (last, prefix) = segments.split_last()?;
        // If any qualifier prefix segment matches a top-level column in the table schema (e.g.
        // `payload.p` or `t.payload.p` where `payload` is a struct column), this is a nested
        // field access, NOT a table-qualified partition column reference. Conservatively reject it.
        if prefix.iter().any(|seg| {
            self.logical_schema
                .fields()
                .iter()
                .any(|f| f.name().eq_ignore_ascii_case(seg))
        }) {
            return None;
        }
        let canonical = self
            .partition_columns
            .iter()
            .find(|p| p.eq_ignore_ascii_case(last))?;
        Some(col(canonical.as_str()))
    }

    fn parse_atom(&mut self) -> Option<Expr> {
        match self.next()?.clone() {
            SqlToken::Ident(name) => self.resolve_ident(&name),
            SqlToken::QuotedIdent(name) => self.resolve_quoted_ident(&name),
            SqlToken::QualifiedIdent(segments) => self.resolve_qualified_ident(&segments),
            SqlToken::StringLit(s) => Some(lit(s)),
            SqlToken::NumberLit(n) => {
                // Only accept exact i64 integer literals; reject floating/decimal literals
                // whose f64 rounding could exclude matching partitions.
                if n.contains('.') {
                    return None;
                }
                n.parse::<i64>().ok().map(lit)
            }
            _ => None,
        }
    }

    fn parse_typed_literal_for(&mut self, lhs: &Expr) -> Option<Expr> {
        let lhs_dt = match lhs {
            Expr::Column(Column { name, .. }) => self.field_type(name)?.clone(),
            _ => return None,
        };
        let token = self.next()?.clone();
        let validate_operand = |expr: Expr| -> Option<Expr> {
            match &expr {
                // Reject mixed-type column-to-column comparisons (e.g. Float32 vs Int64)
                // where DataFusion coercion may differ from Sail's SQL coercion.
                Expr::Column(Column { name, .. }) => {
                    let rhs_dt = self.field_type(name)?;
                    (rhs_dt == &lhs_dt).then_some(expr)
                }
                Expr::Literal(ScalarValue::Boolean(_), _) => {
                    matches!(lhs_dt, ArrowDataType::Boolean).then_some(expr)
                }
                Expr::Literal(ScalarValue::Null, _) => Some(expr),
                _ => None,
            }
        };
        match token {
            SqlToken::StringLit(s) => match lhs_dt {
                // Only allow string literals against string partition columns; preserve empty
                // strings directly without Delta's empty-string-to-NULL decoding, and reject
                // timestamp/date/decimal/numeric string coercions conservatively.
                ArrowDataType::Utf8 => Some(lit(ScalarValue::Utf8(Some(s)))),
                ArrowDataType::LargeUtf8 => Some(lit(ScalarValue::LargeUtf8(Some(s)))),
                ArrowDataType::Utf8View => Some(lit(ScalarValue::Utf8View(Some(s)))),
                _ => None,
            },
            SqlToken::NumberLit(n) => {
                // Only allow exact integer literals against integer partition columns; reject
                // decimal/float literals and non-integer columns conservatively.
                if n.contains('.') || !lhs_dt.is_integer() {
                    return None;
                }
                parse_optional_partition_value(Some(n.as_str()), &lhs_dt)
                    .ok()
                    .map(lit)
            }
            SqlToken::Ident(name) => validate_operand(self.resolve_ident(&name)?),
            SqlToken::QuotedIdent(name) => validate_operand(self.resolve_quoted_ident(&name)?),
            SqlToken::QualifiedIdent(segments) => {
                validate_operand(self.resolve_qualified_ident(&segments)?)
            }
            _ => None,
        }
    }
}

fn parse_simple_sql_expr(
    sql: &str,
    partition_columns: &[String],
    logical_schema: &ArrowSchema,
) -> Option<Expr> {
    if has_unprunable_sql_constructs(sql) {
        return None;
    }
    let tokens = tokenize_sql_expr(sql)?;
    if tokens.is_empty() {
        return None;
    }
    let mut parser = PartitionExprParser {
        tokens: &tokens,
        pos: 0,
        partition_columns,
        logical_schema,
    };
    let expr = parser.parse_or()?;
    (parser.pos == tokens.len()).then_some(expr)
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;

    use super::*;

    fn test_schema() -> ArrowSchema {
        use datafusion::arrow::datatypes::TimeUnit;
        ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("p", ArrowDataType::Int32, true),
            Field::new("region", ArrowDataType::Utf8, true),
            Field::new("f32_col", ArrowDataType::Float32, true),
            Field::new("dec_col", ArrowDataType::Decimal128(5, 2), true),
            Field::new(
                "ts_utc",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "ts_ntz",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            Field::new("NULL", ArrowDataType::Int32, true),
            Field::new(
                "payload",
                ArrowDataType::Struct(vec![Field::new("p", ArrowDataType::Int32, true)].into()),
                true,
            ),
        ])
    }

    #[test]
    fn split_top_level_and_preserves_between_and_parentheses() {
        assert_eq!(
            split_top_level_and(
                "p BETWEEN 1 AND 5 AND id > 10 AND (region = 'us' OR region = 'eu')"
            ),
            vec![
                "p BETWEEN 1 AND 5",
                "id > 10",
                "(region = 'us' OR region = 'eu')",
            ]
        );
        // Top-level OR must prevent splitting on AND to preserve SQL precedence.
        assert_eq!(
            split_top_level_and("p = 1 OR p = 2 AND p = 3"),
            vec!["p = 1 OR p = 2 AND p = 3"]
        );
        // Digit-prefixed identifier like `1AND` must not be split as an `AND` keyword.
        assert_eq!(split_top_level_and("p = 1AND"), vec!["p = 1AND"]);
        // Bracket/subscript nesting must prevent splitting inner ANDs.
        assert_eq!(
            split_top_level_and("flags[p = 1 AND p = 2 AND p = 3]"),
            vec!["flags[p = 1 AND p = 2 AND p = 3]"]
        );
    }

    #[test]
    fn parse_simple_sql_expr_supports_in_between_null_and_qualified_idents() {
        let schema = test_schema();
        let parts = vec![
            "p".to_string(),
            "region".to_string(),
            "f32_col".to_string(),
            "dec_col".to_string(),
            "ts_utc".to_string(),
            "ts_ntz".to_string(),
            "NULL".to_string(),
        ];

        assert!(parse_simple_sql_expr("t.p = 1", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("t . p = 1", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("`t` . `p` = 2", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("`p` IN (1, 2, 3)", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("p BETWEEN 1 AND 5", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("region IS NULL", &parts, &schema).is_some());
        assert!(parse_simple_sql_expr("region IS NOT NULL", &parts, &schema).is_some());
        // Struct field access with same leaf name as a partition column must be rejected.
        assert!(parse_simple_sql_expr("payload.p = 1", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("payload . p = 1", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("t.payload.p = 1", &parts, &schema).is_none());
        // Empty string literal must be preserved as "" rather than NULL.
        assert_eq!(
            parse_simple_sql_expr("region <> ''", &parts, &schema),
            Some(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("region")),
                Operator::NotEq,
                Box::new(lit(ScalarValue::Utf8(Some(String::new())))),
            )))
        );
        // Numeric literal compared to a string or FLOAT partition column must be rejected conservatively.
        assert!(parse_simple_sql_expr("region = 1", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("1 = region", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("f32_col < 16777217", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("16777217 > f32_col", &parts, &schema).is_none());
        // Decimal literal coercion must be rejected conservatively.
        assert!(parse_simple_sql_expr("dec_col < 1.234", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("dec_col < '1.234'", &parts, &schema).is_none());
        // Double quotes, comments, dollar-quotes, doubled single quotes, CASE, subqueries, and
        // digit-prefixed identifiers must be rejected conservatively.
        assert!(parse_simple_sql_expr(r#"region <> "region""#, &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("region = 'a''b'", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("p = 1AND", &parts, &schema).is_none());
        assert!(has_unprunable_sql_constructs("p = 1 /* AND p = 2 */"));
        assert!(has_unprunable_sql_constructs("p = 1 -- AND p = 2"));
        assert!(has_unprunable_sql_constructs("region = $$a AND b$$"));
        assert!(has_unprunable_sql_constructs(
            "CASE WHEN id = 1 AND p = 1 THEN TRUE ELSE id > 0 END"
        ));
        assert!(has_unprunable_sql_constructs(
            "p = 1 AND id IN (SELECT id FROM t)"
        ));
        assert!(has_unprunable_sql_constructs(
            "p = 1 AND (TABLE t ORDER BY p DESC LIMIT 1) = 2"
        ));
        assert!(has_unprunable_sql_constructs(
            "p = 1 AND id IN (WITH cte AS (TABLE t) SELECT id FROM cte)"
        ));
        // Timestamp/string comparisons (both TZ-aware and NTZ) must be rejected conservatively.
        assert!(parse_simple_sql_expr("ts_utc = '2026-01-01 02:00:00'", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("'2026-01-01 02:00:00' = ts_utc", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("ts_ntz NOT IN ('2026-01-01')", &parts, &schema).is_none());
        // Mixed-type column comparisons and exact decimal literals must be rejected conservatively.
        assert!(parse_simple_sql_expr("f32_col < p", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("p IN (f32_col)", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("1.000000000000000001 > p", &parts, &schema).is_none());
        // Backslash escapes must be rejected conservatively.
        assert!(parse_simple_sql_expr(r"region = '\u0041'", &parts, &schema).is_none());
        // Quoted keyword identifier must resolve as column, NOT as SQL NULL literal.
        assert_eq!(
            parse_simple_sql_expr("p = `NULL`", &parts, &schema),
            Some(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("p")),
                Operator::Eq,
                Box::new(col("NULL")),
            )))
        );
        // Non-partition column returns None so caller conservatively falls back.
        assert!(parse_simple_sql_expr("id = 1", &parts, &schema).is_none());
        assert!(parse_simple_sql_expr("p = 1 OR id = 2", &parts, &schema).is_none());
    }
}
