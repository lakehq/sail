// SPDX-License-Identifier: Apache-2.0

//! Materializes short-circuit-dependent `WindowUDF` arguments into a pre-`Projection` when
//! upstream DataFusion's physical `WindowUDFExpr` hides private `ignore_nulls` / `is_reversed`
//! state (e.g., `nth_value`, `lead`, `lag`), so physical short-circuit rewriting can lower the
//! expression inside `ProjectionExec` without rebuilding `WindowUDFExpr`.

use std::sync::Arc;

use datafusion::functions_window::cume_dist::CumeDist;
use datafusion::functions_window::ntile::Ntile as DfNtile;
use datafusion::functions_window::rank::Rank;
use datafusion::functions_window::row_number::RowNumber;
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchema, Result};
use datafusion_expr::expr::Alias;
use datafusion_expr::logical_plan::{Projection, Window};
use datafusion_expr::{Expr, LogicalPlan, WindowFunctionDefinition, WindowUDF};
use sail_function::window::{FirstLastValue, Ntile as SailNtile, SparkTemporalRangeUdwf};

use crate::push_down_helpers::expr_needs_short_circuit;

const WINDOW_ARG_COLUMN_PREFIX: &str = "__sail_win_sc_arg_";

/// Returns `true` when `udwf` does not store `ignore_nulls` or `is_reversed` in DataFusion's
/// private `WindowUDFExpr` fields, so physical `short_circuit` can rebuild its args directly.
fn udwf_rebuilds_losslessly(udwf: &WindowUDF) -> bool {
    let inner = udwf.inner();
    inner.is::<SparkTemporalRangeUdwf>()
        || inner.is::<FirstLastValue>()
        || inner.is::<RowNumber>()
        || inner.is::<Rank>()
        || inner.is::<CumeDist>()
        || inner.is::<DfNtile>()
        || inner.is::<SailNtile>()
}

fn next_unique_arg_name(
    idx: &mut usize,
    input_schema: &DFSchema,
    window_schema: &DFSchema,
) -> String {
    loop {
        let candidate = format!("{WINDOW_ARG_COLUMN_PREFIX}{}", *idx);
        *idx += 1;
        if input_schema
            .index_of_column_by_name(None, &candidate)
            .is_none()
            && window_schema
                .index_of_column_by_name(None, &candidate)
                .is_none()
        {
            return candidate;
        }
    }
}

pub(crate) fn rewrite_window(window: Window, ansi_mode: bool) -> Result<Transformed<LogicalPlan>> {
    let input_schema = window.input.schema();
    let mut materialized: Vec<(Expr, String)> = Vec::new();
    let mut next_idx = 0usize;

    for expr in &window.window_expr {
        let wf = match expr {
            Expr::WindowFunction(wf) => wf.as_ref(),
            Expr::Alias(alias) => match alias.expr.as_ref() {
                Expr::WindowFunction(wf) => wf.as_ref(),
                _ => continue,
            },
            _ => continue,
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
        if !matches!(arg0, Expr::Column(_) | Expr::Literal(_, _))
            && expr_needs_short_circuit(arg0, Some(input_schema.as_ref()), ansi_mode)
            && !materialized.iter().any(|(e, _)| e == arg0)
        {
            let alias = next_unique_arg_name(&mut next_idx, input_schema, &window.schema);
            materialized.push((arg0.clone(), alias));
        }
    }

    if materialized.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Window(window)));
    }

    let orig_window_schema = Arc::clone(&window.schema);
    let orig_input_len = input_schema.fields().len();
    let mut pre_exprs: Vec<Expr> = input_schema
        .iter()
        .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
        .collect();
    for (arg_expr, alias_name) in &materialized {
        pre_exprs.push(arg_expr.clone().alias(alias_name));
    }
    let new_input = Arc::new(LogicalPlan::Projection(Projection::try_new(
        pre_exprs,
        window.input,
    )?));

    let mut new_window_exprs = Vec::with_capacity(window.window_expr.len());
    for expr in window.window_expr {
        let orig_bare_name =
            (!matches!(&expr, Expr::Alias(_))).then(|| expr.schema_name().to_string());
        let (alias, wf) = match expr {
            Expr::Alias(alias) => match *alias.expr {
                Expr::WindowFunction(wf) => {
                    (Some((alias.relation, alias.name, alias.metadata)), wf)
                }
                inner => {
                    new_window_exprs.push(Expr::Alias(Alias {
                        expr: Box::new(inner),
                        relation: alias.relation,
                        name: alias.name,
                        metadata: alias.metadata,
                    }));
                    continue;
                }
            },
            Expr::WindowFunction(wf) => (None, wf),
            other => {
                new_window_exprs.push(other);
                continue;
            }
        };

        let mut wf = *wf;
        let mut modified = false;
        if let WindowFunctionDefinition::WindowUDF(udwf) = &wf.fun
            && !udwf_rebuilds_losslessly(udwf)
            && let Some(arg0) = wf.params.args.first_mut()
            && let Some((_, alias_name)) = materialized.iter().find(|(e, _)| e == arg0)
        {
            *arg0 = Expr::Column(Column::from_name(alias_name));
            modified = true;
        }

        let wf_expr = Expr::WindowFunction(Box::new(wf));
        let wrapped = match alias {
            Some((relation, name, metadata)) => Expr::Alias(Alias {
                expr: Box::new(wf_expr),
                relation,
                name,
                metadata,
            }),
            None if modified => match orig_bare_name {
                Some(name) => wf_expr.alias(name),
                None => wf_expr,
            },
            None => wf_expr,
        };
        new_window_exprs.push(wrapped);
    }

    let new_input_len = new_input.schema().fields().len();
    let new_window = LogicalPlan::Window(Window::try_new(new_window_exprs, new_input)?);
    let post_exprs: Vec<Expr> = (0..orig_input_len)
        .chain(new_input_len..new_window.schema().fields().len())
        .map(|i| Expr::Column(Column::from(new_window.schema().qualified_field(i))))
        .collect();
    Ok(Transformed::yes(LogicalPlan::Projection(
        Projection::try_new_with_schema(post_exprs, Arc::new(new_window), orig_window_schema)?,
    )))
}
