// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{ExpressionFragment, PlanContext, PlanGraph};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::CatalogLookupState;

/// Optional host-supplied SQL frontend used when resolving persisted SQL strings stored in
/// catalog metadata or table properties (such as catalog views, column defaults, generated
/// columns, Delta CHECK constraints, and SQL predicate strings in options or procedures).
///
/// Direct callers operating on portable `PlanGraph` inputs without persisted SQL strings
/// require no SQL frontend or Sail spec dependency.
pub trait SqlFrontend: Send + Sync {
    /// Parses and translates a SQL query string into a portable `PlanGraph`.
    fn translate_sql_query(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<(PlanGraph, OriginMap)>;

    /// Parses and translates a standalone SQL expression string into a portable
    /// `ExpressionFragment`.
    fn translate_sql_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment>;

    /// Parses and translates a `REPLACE ON` SQL expression string into a portable
    /// `ExpressionFragment`. Defaults to `translate_sql_expr`.
    fn translate_replace_on_expr(
        &self,
        sql: &str,
        plan_context: PlanContext,
        catalog_state: &mut CatalogLookupState,
    ) -> PlanServiceResult<ExpressionFragment> {
        self.translate_sql_expr(sql, plan_context, catalog_state)
    }
}

/// Parses a Spark SQL multipart identifier (such as `cat.db.tbl` or `` `a.b`.`c` ``) without
/// depending on Sail spec or SQL analyzer crates.
pub(crate) fn parse_multipart_identifier(input: &str) -> PlanServiceResult<Vec<String>> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(PlanServiceError::InvalidInput(
            "identifier must not be empty".to_string(),
        ));
    }
    let mut parts = Vec::new();
    let mut chars = trimmed.chars().peekable();
    loop {
        while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
            chars.next();
        }
        let Some(&ch) = chars.peek() else {
            return Err(PlanServiceError::InvalidInput(format!(
                "invalid multipart identifier: {input}"
            )));
        };
        if ch == '`' {
            chars.next();
            let mut ident = String::new();
            let mut closed = false;
            while let Some(c) = chars.next() {
                if c == '`' {
                    if chars.peek() == Some(&'`') {
                        chars.next();
                        ident.push('`');
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    ident.push(c);
                }
            }
            if !closed {
                return Err(PlanServiceError::InvalidInput(format!(
                    "unterminated backtick identifier: {input}"
                )));
            }
            parts.push(ident);
        } else {
            let mut ident = String::new();
            while let Some(&c) = chars.peek() {
                if c == '.' || c.is_whitespace() {
                    break;
                }
                ident.push(c);
                chars.next();
            }
            if ident.is_empty() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "expected identifier in: {input}"
                )));
            }
            parts.push(ident);
        }
        while matches!(chars.peek(), Some(c) if c.is_whitespace()) {
            chars.next();
        }
        match chars.peek() {
            Some('.') => {
                chars.next();
            }
            None => break,
            Some(_) => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "unexpected trailing tokens in identifier: {input}"
                )));
            }
        }
    }
    Ok(parts)
}
