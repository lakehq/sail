// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::coop::CooperativeExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use sail_plan_core::graph::{Filter, PlanGraph};

use crate::error::PlanBackendResult;
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::random::stage_seeded_random_expressions;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `FilterExec` from a bound `Filter` relation, pushing eligible physical predicates
/// into an underlying `FileScanConfig` data source (e.g. CSV or Parquet physical filter pushdown).
pub fn build_filter_execution_plan(
    graph: &PlanGraph,
    filter: &Filter,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
    config: &ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    let orig_len = input_schema.fields().len();
    let predicate = build_physical_expression(
        graph,
        filter.predicate,
        &input_schema,
        kernels,
        bound_functions,
    )?;
    let (input, rewritten) = extract_async_exprs(input, vec![predicate])?;
    let (input, rewritten) = stage_input_file_metadata(input, rewritten)?;
    let (input, mut rewritten) = stage_seeded_random_expressions(input, rewritten)?;
    let predicate = rewritten.remove(0);

    // Attempt physical filter pushdown into a direct `DataSourceExec(FileScanConfig)` beneath
    // `CooperativeExec` and/or column-mapping `ProjectionExec` wrappers.
    let input = try_pushdown_filter_to_file_scan(input, &predicate, config)?;

    let filter_exec = FilterExec::try_new(predicate, input)?;
    if filter_exec.schema().fields().len() > orig_len {
        let proj_exprs: Vec<_> = (0..orig_len)
            .map(|i| {
                let name = input_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        return Ok(Arc::new(ProjectionExec::try_new(
            proj_exprs,
            Arc::new(filter_exec),
        )?));
    }
    Ok(Arc::new(filter_exec))
}

fn try_pushdown_filter_to_file_scan(
    input: Arc<dyn ExecutionPlan>,
    predicate: &Arc<dyn PhysicalExpr>,
    config: &ConfigOptions,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let conjuncts: Vec<Arc<dyn PhysicalExpr>> =
        split_conjunction(predicate).into_iter().cloned().collect();
    if conjuncts.is_empty() {
        return Ok(input);
    }
    let (updated, _) = push_conjuncts_into_scan(input, conjuncts, config)?;
    Ok(updated)
}

fn push_conjuncts_into_scan(
    plan: Arc<dyn ExecutionPlan>,
    conjuncts: Vec<Arc<dyn PhysicalExpr>>,
    config: &ConfigOptions,
) -> PlanBackendResult<(Arc<dyn ExecutionPlan>, bool)> {
    if let Some(coop) = plan.downcast_ref::<CooperativeExec>() {
        let (new_child, changed) =
            push_conjuncts_into_scan(Arc::clone(coop.input()), conjuncts, config)?;
        if !changed {
            return Ok((plan, false));
        }
        return Ok((replace_children_if_necessary(plan, vec![new_child])?, true));
    }
    if let Some(repart) =
        plan.downcast_ref::<datafusion::physical_plan::repartition::RepartitionExec>()
    {
        let (new_child, changed) =
            push_conjuncts_into_scan(Arc::clone(repart.input()), conjuncts, config)?;
        if !changed {
            return Ok((plan, false));
        }
        return Ok((replace_children_if_necessary(plan, vec![new_child])?, true));
    }
    if let Some(proj) = plan.downcast_ref::<ProjectionExec>() {
        let child_schema = proj.input().schema();
        let proj_exprs = proj.expr();
        let mut mapped_conjuncts = Vec::with_capacity(conjuncts.len());
        for conj in &conjuncts {
            if let Some(remapped) =
                remap_expr_through_column_projection(conj, proj_exprs, &child_schema)
            {
                mapped_conjuncts.push(remapped);
            }
        }
        if mapped_conjuncts.is_empty() {
            return Ok((plan, false));
        }
        let (new_child, changed) =
            push_conjuncts_into_scan(Arc::clone(proj.input()), mapped_conjuncts, config)?;
        if !changed {
            return Ok((plan, false));
        }
        return Ok((replace_children_if_necessary(plan, vec![new_child])?, true));
    }
    if let Some(scan) = plan.downcast_ref::<DataSourceExec>()
        && scan
            .data_source()
            .downcast_ref::<FileScanConfig>()
            .is_some()
    {
        let Ok(prop) = scan.data_source().try_pushdown_filters(conjuncts, config) else {
            return Ok((plan, false));
        };
        if let Some(updated_source) = prop.updated_node {
            let new_scan = scan.clone().with_data_source(updated_source);
            return Ok((Arc::new(new_scan), true));
        }
    }
    Ok((plan, false))
}

fn remap_expr_through_column_projection(
    expr: &Arc<dyn PhysicalExpr>,
    proj_exprs: &[ProjectionExpr],
    child_schema: &arrow_schema::Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut ok = true;
    let transformed = Arc::clone(expr)
        .transform_up(|node| {
            let Some(col) = node.downcast_ref::<Column>() else {
                return Ok(Transformed::no(node));
            };
            let Some(pe) = proj_exprs.get(col.index()) else {
                ok = false;
                return Ok(Transformed::no(node));
            };
            let Some(src_col) = pe.expr.downcast_ref::<Column>() else {
                ok = false;
                return Ok(Transformed::no(node));
            };
            let Some(field) = child_schema.fields().get(src_col.index()) else {
                ok = false;
                return Ok(Transformed::no(node));
            };
            Ok(Transformed::yes(
                Arc::new(Column::new(field.name(), src_col.index())) as Arc<dyn PhysicalExpr>,
            ))
        })
        .ok()?;
    if ok { Some(transformed.data) } else { None }
}
