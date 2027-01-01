// SPDX-License-Identifier: Apache-2.0

//! Central lowering of `STRING -> TIME(0..9)` casts (scalar and nested) into `StringToTimeCast`.

use datafusion::common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::expr::{Cast, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{Expr, LogicalPlan, WriteOp};
use sail_common_datafusion::metadata::data_type_contains_time;
use sail_common_datafusion::string_to_time::rewrite_string_to_time_casts_in_expr;

/// Lowers every `Expr::Cast` / `Expr::TryCast` whose source-to-target conversion contains any
/// `STRING -> TIME(0..9)` leaf into `StringToTimeCast` before session-timezone lowering and
/// expression simplification.
pub(crate) fn convert_string_to_time_casts(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    let ansi_mode = config.execution.enable_ansi_mode;
    plan.transform_up_with_subqueries(|plan| {
        if !has_time_cast(&plan)? {
            return Ok(Transformed::no(plan));
        }
        let schema = match &plan {
            LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::MergeInto(_)) => {
                dml.merge_schema()?
            }
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            _ => merge_schema(&plan.inputs()),
        };
        let name_preserver = NamePreserver::new(&plan);
        let rewrite = |expr: Expr| {
            let name = name_preserver.save(&expr);
            rewrite_string_to_time_casts_in_expr(expr, &schema, ansi_mode)
                .map(|expr| expr.update_data(|expr| name.restore(expr)))
        };
        plan.map_expressions(|expr| {
            if let Expr::GroupingSet(_) = &expr {
                expr.map_children(rewrite)
            } else {
                rewrite(expr)
            }
        })
    })
    .map(|transformed| transformed.data)
}

fn has_time_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            found = matches!(
                expr,
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if data_type_contains_time(field.data_type())
            );
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}
