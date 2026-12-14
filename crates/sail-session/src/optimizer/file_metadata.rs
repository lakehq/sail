// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::{Expr, LogicalPlan, TableScanBuilder};
use sail_delta_lake::logical::table_source::DeltaTableSource;

/// Use bound expressions, including attributes recovered for ORDER BY, to
/// track uses of a projected file metadata struct back to its scan. A direct
/// use of the whole struct supersedes any individual field accesses.
#[derive(Clone)]
enum Usage {
    Whole,
    Children(HashSet<String>),
}

#[derive(Clone, Default)]
struct RequiredFields(HashMap<String, Usage>);

impl RequiredFields {
    fn add(&mut self, name: &str, usage: &Usage) {
        let current = self
            .0
            .entry(name.to_owned())
            .or_insert_with(|| Usage::Children(HashSet::new()));
        match (current, usage) {
            (current, Usage::Whole) => *current = Usage::Whole,
            (Usage::Children(current), Usage::Children(children)) => {
                current.extend(children.iter().cloned())
            }
            (Usage::Whole, _) => {}
        }
    }

    fn visit(&mut self, expr: &Expr) -> Result<()> {
        expr.apply(|expr| {
            if let Expr::ScalarFunction(function) = expr
                && function.func.name() == "get_field"
                && let [
                    Expr::Column(column),
                    Expr::Literal(ScalarValue::Utf8(Some(child)), _),
                ] = function.args.as_slice()
            {
                self.add(
                    &column.name,
                    &Usage::Children(HashSet::from([child.clone()])),
                );
                return Ok(TreeNodeRecursion::Jump);
            }
            // Subquery expressions are leaves of DataFusion's expression
            // traversal. The embedded outer references carry the bound
            // struct type, which must stay valid after decorrelation.
            let subquery = match expr {
                Expr::ScalarSubquery(query) => Some(query),
                Expr::Exists(exists) => Some(&exists.subquery),
                Expr::InSubquery(predicate) => Some(&predicate.subquery),
                Expr::SetComparison(comparison) => Some(&comparison.subquery),
                _ => None,
            };
            if let Some(query) = subquery {
                for reference in &query.outer_ref_columns {
                    self.visit(reference)?;
                }
            }
            if let Expr::Column(column) | Expr::OuterReferenceColumn(_, column) = expr {
                self.add(&column.name, &Usage::Whole);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(())
    }
}

pub(super) fn prune(plan: LogicalPlan) -> Result<LogicalPlan> {
    let mut output = RequiredFields::default();
    for field in plan.schema().fields() {
        output.add(field.name(), &Usage::Whole);
    }
    Ok(prune_inputs(plan, &output)?.data)
}

fn prune_inputs(plan: LogicalPlan, output: &RequiredFields) -> Result<Transformed<LogicalPlan>> {
    let mut required = RequiredFields::default();
    match &plan {
        LogicalPlan::Projection(projection) => {
            for (expr, field) in projection.expr.iter().zip(projection.schema.fields()) {
                let mut expr = expr;
                while let Expr::Alias(alias) = expr {
                    expr = &alias.expr;
                }
                if let Expr::Column(source) = expr {
                    if let Some(usage) = output.0.get(field.name()) {
                        required.add(&source.name, usage);
                    }
                } else {
                    required.visit(expr)?;
                }
            }
        }
        LogicalPlan::TableScan(scan) => {
            if let Some(Usage::Children(children)) = output.0.get("_metadata")
                && let Some(source) = scan.source.downcast_ref::<DeltaTableSource>()
                && let Some(source) = source.project_file_metadata(children)
            {
                let mut scan = scan.clone();
                scan.source = Arc::new(source);
                let scan = TableScanBuilder::from(scan).build()?;
                return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
            }
            return Ok(Transformed::no(plan));
        }
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Join(_)
        | LogicalPlan::Aggregate(_) => {
            required = output.clone();
            for input in plan.inputs() {
                if let LogicalPlan::Subquery(query) = input {
                    for reference in &query.outer_ref_columns {
                        required.visit(reference)?;
                    }
                }
            }
            for expr in plan.expressions() {
                required.visit(&expr)?;
            }
        }
        // Preserve the complete type across set operations, DISTINCT and
        // operators with their own schema or projection rules.
        _ => return Ok(Transformed::no(plan)),
    }
    let result = plan.map_children(|child| prune_inputs(child, &required))?;
    if result.transformed {
        Ok(Transformed::yes(result.data.recompute_schema()?))
    } else {
        Ok(result)
    }
}
