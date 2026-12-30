// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, Result};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use sail_common_datafusion::utils::items::ItemTaker;

/// Evaluates `subplan` once and exposes its output to every [`SharedSubplanScanNode`]
/// with the same `id` inside `input`. The output of this node is the output of `input`.
#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Hash)]
pub struct SharedSubplanNode {
    id: usize,
    name: String,
    input: Arc<LogicalPlan>,
    subplan: Arc<LogicalPlan>,
}

impl SharedSubplanNode {
    pub fn new(
        id: usize,
        name: String,
        input: Arc<LogicalPlan>,
        subplan: Arc<LogicalPlan>,
    ) -> Self {
        Self {
            id,
            name,
            input,
            subplan,
        }
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn subplan_name(&self) -> &str {
        &self.name
    }

    pub fn input(&self) -> &Arc<LogicalPlan> {
        &self.input
    }

    pub fn subplan(&self) -> &Arc<LogicalPlan> {
        &self.subplan
    }
}

impl UserDefinedLogicalNodeCore for SharedSubplanNode {
    fn name(&self) -> &str {
        "SharedSubplan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.input.as_ref(), self.subplan.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SharedSubplan: name={}, id={}", self.name, self.id)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        let (mut input, subplan) = inputs.two()?;
        if subplan.schema() != self.subplan.schema()
            && subplan.schema().fields().len() == self.subplan.schema().fields().len()
        {
            input = refresh_scan_schemas(input, self.id, subplan.schema())?.data;
        }
        Ok(Self {
            id: self.id,
            name: self.name.clone(),
            input: Arc::new(input),
            subplan: Arc::new(subplan),
        })
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        Some(vec![
            output_columns.to_vec(),
            (0..self.subplan.schema().fields().len()).collect(),
        ])
    }
}

/// Leaf node that reads the single evaluation of the enclosing [`SharedSubplanNode`]
/// with the same `id`.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct SharedSubplanScanNode {
    id: usize,
    name: String,
    schema: DFSchemaRef,
}

impl SharedSubplanScanNode {
    pub fn new(id: usize, name: String, schema: DFSchemaRef) -> Self {
        Self { id, name, schema }
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn subplan_name(&self) -> &str {
        &self.name
    }
}

impl PartialOrd for SharedSubplanScanNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self
            .id
            .cmp(&other.id)
            .then_with(|| self.name.cmp(&other.name))
        {
            Ordering::Equal if self != other => None,
            ord => Some(ord),
        }
    }
}

impl UserDefinedLogicalNodeCore for SharedSubplanScanNode {
    fn name(&self) -> &str {
        "SharedSubplanScan"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "SharedSubplanScan: name={}, id={}", self.name, self.id)
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        inputs.zero()?;
        Ok(self.clone())
    }
}

fn refresh_scan_schemas(
    plan: LogicalPlan,
    target_id: usize,
    new_schema: &DFSchemaRef,
) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Extension(ref ext) = plan
        && let Some(scan) = ext.node.as_any().downcast_ref::<SharedSubplanScanNode>()
        && scan.id == target_id
    {
        if &scan.schema == new_schema {
            return Ok(Transformed::no(plan));
        }
        return Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(SharedSubplanScanNode::new(
                scan.id,
                scan.name.clone(),
                Arc::clone(new_schema),
            )),
        })));
    }

    let sub_updated = map_subquery_expressions_preserving_names(plan, |sub_plan| {
        refresh_scan_schemas(sub_plan, target_id, new_schema)
    })?;

    let children_updated = sub_updated
        .data
        .map_children(|child| refresh_scan_schemas(child, target_id, new_schema))?;
    let transformed = sub_updated.transformed || children_updated.transformed;
    if children_updated.transformed {
        Ok(Transformed::yes(children_updated.data.recompute_schema()?))
    } else {
        Ok(Transformed::new_transformed(
            children_updated.data,
            transformed,
        ))
    }
}

pub fn map_subquery_expressions_preserving_names<F>(
    plan: LogicalPlan,
    mut f: F,
) -> Result<Transformed<LogicalPlan>>
where
    F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>>,
{
    if !plan_has_subquery_exprs(&plan) {
        return Ok(Transformed::no(plan));
    }
    let names = NamePreserver::new(&plan);
    plan.map_expressions(|expr| {
        let saved = names.save(&expr);
        expr.transform_down(|sub_expr| match sub_expr {
            Expr::ScalarSubquery(mut sq) => {
                let res = f(Arc::unwrap_or_clone(sq.subquery))?;
                sq.subquery = Arc::new(res.data);
                Ok(Transformed::new_transformed(
                    Expr::ScalarSubquery(sq),
                    res.transformed,
                ))
            }
            Expr::Exists(mut ex) => {
                let res = f(Arc::unwrap_or_clone(ex.subquery.subquery))?;
                ex.subquery.subquery = Arc::new(res.data);
                Ok(Transformed::new_transformed(
                    Expr::Exists(ex),
                    res.transformed,
                ))
            }
            Expr::InSubquery(mut insq) => {
                let res = f(Arc::unwrap_or_clone(insq.subquery.subquery))?;
                insq.subquery.subquery = Arc::new(res.data);
                Ok(Transformed::new_transformed(
                    Expr::InSubquery(insq),
                    res.transformed,
                ))
            }
            Expr::SetComparison(mut sc) => {
                let res = f(Arc::unwrap_or_clone(sc.subquery.subquery))?;
                sc.subquery.subquery = Arc::new(res.data);
                Ok(Transformed::new_transformed(
                    Expr::SetComparison(sc),
                    res.transformed,
                ))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|r| r.update_data(|e| saved.restore(e)))
    })
}

fn plan_has_subquery_exprs(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_expressions(|expr| {
        expr.apply(|sub| {
            if matches!(
                sub,
                Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
            ) {
                found = true;
                Ok(TreeNodeRecursion::Stop)
            } else {
                Ok(TreeNodeRecursion::Continue)
            }
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    });
    found
}
