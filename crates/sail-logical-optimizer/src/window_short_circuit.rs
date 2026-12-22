// SPDX-License-Identifier: Apache-2.0

//! Plans pre-`Projection` materialization for short-circuit-dependent `WindowUDF` arguments when
//! upstream DataFusion's physical `WindowUDFExpr` hides private `ignore_nulls` / `is_reversed`
//! state (e.g., `nth_value`, `lead`, `lag`), so physical short-circuit rewriting can lower the
//! expression inside `ProjectionExec` without rebuilding `WindowUDFExpr`.

use datafusion_common::DFSchema;
use datafusion_expr::expr::WindowFunction;
use datafusion_expr::{Expr, WindowFunctionDefinition};
use sail_function::window::udwf_rebuilds_losslessly;

use crate::push_down_helpers::expr_needs_short_circuit;

const WINDOW_ARG_COLUMN_PREFIX: &str = "__sail_win_sc_arg_";

/// Extracts the inner [`WindowFunction`] from a bare or aliased window expression.
pub(crate) fn peel_window_expr(expr: &Expr) -> Option<&WindowFunction> {
    match expr {
        Expr::WindowFunction(wf) => Some(wf),
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::WindowFunction(wf) => Some(wf),
            _ => None,
        },
        _ => None,
    }
}

/// Generates a unique temporary column name with `prefix` that collides with neither
/// `input_schema`, `window_schema`, nor any already-planned pre-projection alias.
pub(crate) fn next_unique_window_col(
    prefix: &str,
    idx: &mut usize,
    input_schema: &DFSchema,
    window_schema: &DFSchema,
    existing: &[(Expr, String)],
) -> String {
    loop {
        let candidate = format!("{prefix}{}", *idx);
        *idx += 1;
        if input_schema
            .index_of_column_by_name(None, &candidate)
            .is_none()
            && window_schema
                .index_of_column_by_name(None, &candidate)
                .is_none()
            && !existing.iter().any(|(_, name)| name == &candidate)
        {
            return candidate;
        }
    }
}

/// Plans pre-`Projection` aliases for opaque `WindowUDF` `args[0]` expressions that require
/// physical short-circuit rewriting, appending newly materialized `(expr, alias)` pairs to
/// `pre_projections` and returning one `Option<String>` alias per `window_expr` entry.
///
/// Expressions at indices where `skip_window[idx]` is `true` (e.g. windows rewritten into
/// `SparkTemporalRangeUdwf`, which rebuilds losslessly) are skipped. Volatile `args[0]`
/// expressions are never deduplicated across co-located window functions.
pub(crate) fn plan_short_circuit_args(
    window_exprs: &[Expr],
    skip_window: &[bool],
    input_schema: &DFSchema,
    window_schema: &DFSchema,
    ansi_mode: bool,
    pre_projections: &mut Vec<(Expr, String)>,
) -> Vec<Option<String>> {
    let mut per_window_alias = vec![None; window_exprs.len()];
    let mut reusable_non_volatile: Vec<(Expr, String)> = Vec::new();
    let mut next_idx = 0usize;

    for (idx, expr) in window_exprs.iter().enumerate() {
        if skip_window.get(idx).copied().unwrap_or(false) {
            continue;
        }
        let Some(wf) = peel_window_expr(expr) else {
            continue;
        };
        let WindowFunctionDefinition::WindowUDF(udwf) = &wf.fun else {
            continue;
        };
        if udwf_rebuilds_losslessly(udwf) {
            continue;
        }
        let Some(arg0) = wf.params.args.first() else {
            continue;
        };
        if matches!(arg0, Expr::Column(_) | Expr::Literal(_, _))
            || !expr_needs_short_circuit(arg0, Some(input_schema), ansi_mode)
        {
            continue;
        }
        let alias = if !arg0.is_volatile()
            && let Some((_, existing)) = reusable_non_volatile.iter().find(|(e, _)| e == arg0)
        {
            existing.clone()
        } else {
            let alias = next_unique_window_col(
                WINDOW_ARG_COLUMN_PREFIX,
                &mut next_idx,
                input_schema,
                window_schema,
                pre_projections,
            );
            pre_projections.push((arg0.clone(), alias.clone()));
            if !arg0.is_volatile() {
                reusable_non_volatile.push((arg0.clone(), alias.clone()));
            }
            alias
        };
        if let Some(slot) = per_window_alias.get_mut(idx) {
            *slot = Some(alias);
        }
    }

    per_window_alias
}
