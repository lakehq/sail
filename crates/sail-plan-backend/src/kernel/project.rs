// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{CastExpr, Column};
use sail_common::metadata::{SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY};
use sail_plan_core::graph::{PlanGraph, Project, SelectItem};

use crate::arrow::is_timestamp_relabel_only;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::{build_physical_expression, extract_async_exprs};
use crate::kernel::random::stage_seeded_random_expressions;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a `ProjectionExec` preserving exact field order, duplicate names, nullability, and metadata.
pub fn build_project_execution_plan(
    graph: &PlanGraph,
    project: &Project,
    expected_schema: &Schema,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
    if project.items.len() != expected_schema.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "projection has {} items but expected schema has {} fields",
            project.items.len(),
            expected_schema.fields().len()
        )));
    }
    let mut raw_exprs = Vec::with_capacity(project.items.len());
    let mut names = Vec::with_capacity(project.items.len());
    for (i, item) in project.items.iter().enumerate() {
        let SelectItem::Expression { expression, .. } = item else {
            return Err(PlanBackendError::Admission(
                "unresolved wildcard in physical projection".to_string(),
            ));
        };
        let physical =
            build_physical_expression(graph, *expression, &input_schema, kernels, bound_functions)?;
        raw_exprs.push(physical);
        names.push(expected_schema.field(i).name().clone());
    }
    let (input, rewritten_exprs) = extract_async_exprs(input, raw_exprs)?;
    let (input, rewritten_exprs) = stage_seeded_random_expressions(input, rewritten_exprs)?;
    let expressions: Vec<ProjectionExpr> = rewritten_exprs
        .into_iter()
        .zip(names)
        .map(|(expr, name)| ProjectionExpr::new(expr, name))
        .collect();
    let final_input_schema = input.schema();
    let merged_fields: Vec<Arc<Field>> = expected_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| {
            let Ok(expr_field) = expressions[i].expr.return_field(&final_input_schema) else {
                return Arc::clone(field);
            };
            let mut metadata = field.metadata().clone();
            let mut updated = false;
            for key in [
                SAIL_SPARK_INTERVAL_METADATA_KEY,
                SAIL_SPARK_UDT_METADATA_KEY,
            ] {
                if !metadata.contains_key(key)
                    && let Some(val) = expr_field.metadata().get(key)
                {
                    metadata.insert(key.to_string(), val.clone());
                    updated = true;
                }
            }
            if updated {
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    let merged_schema =
        Schema::new_with_metadata(merged_fields, expected_schema.metadata().clone());
    let plan = ProjectionExec::try_new_with_schema_metadata(expressions, input, &merged_schema)?;
    if let Some(swapped) = try_swap_projection_into_scan(&plan, &merged_schema)? {
        return Ok(swapped);
    }
    if let Some(pushed) = try_push_struct_field_access_into_scan(&plan)? {
        return Ok(pushed);
    }
    if let Some(pushed) = try_push_input_file_metadata_projection(&plan, &merged_schema)? {
        return Ok(pushed);
    }
    Ok(Arc::new(plan))
}

fn plan_contains_input_file_source(plan: &Arc<dyn ExecutionPlan>) -> bool {
    use datafusion::datasource::physical_plan::FileScanConfig;
    use datafusion::datasource::source::DataSourceExec;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use sail_common_datafusion::input_file::InputFileMetadataSource;

    let mut found = false;
    let _ = plan.apply(|node| {
        if node.name() == "DeltaScanByAddsExec" || node.name() == "IcebergScanByDataFilesExec" {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(scan) = node.downcast_ref::<DataSourceExec>()
            && let Some(cfg) = scan.data_source().downcast_ref::<FileScanConfig>()
            && cfg.file_source.is::<InputFileMetadataSource>()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn try_push_input_file_metadata_projection(
    proj: &ProjectionExec,
    expected_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use sail_common_datafusion::input_file::{
        expression_references_input_file_metadata, is_input_file_metadata_function,
    };

    if !proj
        .expr()
        .iter()
        .any(|item| expression_references_input_file_metadata(&item.expr))
    {
        return Ok(None);
    }

    let input = Arc::clone(proj.input());
    let base_len = input.schema().fields().len();
    let mut meta_exprs: Vec<(String, Arc<dyn PhysicalExpr>)> = Vec::new();
    let mut new_outer_exprs: Vec<ProjectionExpr> = Vec::with_capacity(proj.expr().len());

    for item in proj.expr() {
        let rewritten = Arc::clone(&item.expr)
            .transform_up(|node| {
                if let Some(sf) = node.downcast_ref::<ScalarFunctionExpr>()
                    && is_input_file_metadata_function(sf.fun())
                    && sf.args().is_empty()
                {
                    let func_name = sf.fun().name();
                    let col_idx = if let Some(pos) = meta_exprs.iter().position(|(_, e)| {
                        e.downcast_ref::<ScalarFunctionExpr>()
                            .is_some_and(|prev| prev.fun().name() == func_name)
                    }) {
                        base_len + pos
                    } else {
                        let pos = base_len + meta_exprs.len();
                        let alias = format!("__sail_ifm_{}", meta_exprs.len());
                        meta_exprs.push((alias, node));
                        pos
                    };
                    let col_name = meta_exprs[col_idx - base_len].0.clone();
                    return Ok(Transformed::yes(
                        Arc::new(Column::new(&col_name, col_idx)) as Arc<dyn PhysicalExpr>
                    ));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        new_outer_exprs.push(ProjectionExpr::new(rewritten, item.alias.clone()));
    }

    if meta_exprs.is_empty() {
        return Ok(None);
    }

    let m = meta_exprs.len();
    let shifted_outer_exprs: Vec<ProjectionExpr> = new_outer_exprs
        .into_iter()
        .map(|item| {
            Ok(ProjectionExpr::new(
                shift_lambda_variables_by(item.expr, m)?,
                item.alias,
            ))
        })
        .collect::<PlanBackendResult<_>>()?;

    let Some(attached) = attach_input_file_metadata_columns(input, &meta_exprs)? else {
        return Ok(None);
    };
    let rebuilt = ProjectionExec::try_new_with_schema_metadata(
        shifted_outer_exprs,
        attached,
        expected_schema,
    )?;
    Ok(Some(Arc::new(rebuilt)))
}

fn shift_lambda_variables_by(
    expr: Arc<dyn PhysicalExpr>,
    offset: usize,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    use datafusion_common::tree_node::{Transformed, TreeNode};
    use datafusion_physical_expr::expressions::LambdaVariable;

    if offset == 0 {
        return Ok(expr);
    }
    let transformed = expr.transform_up(|node| {
        if let Some(variable) = node.downcast_ref::<LambdaVariable>() {
            Ok(Transformed::yes(Arc::new(LambdaVariable::new(
                variable.index() + offset,
                Arc::clone(variable.field()),
            )) as Arc<dyn PhysicalExpr>))
        } else {
            Ok(Transformed::no(node))
        }
    })?;
    Ok(transformed.data)
}

fn append_passthrough_columns(schema: &arrow_schema::Schema, out: &mut Vec<ProjectionExpr>) {
    for (i, field) in schema.fields().iter().enumerate() {
        let name = field.name().clone();
        out.push(ProjectionExpr::new(Arc::new(Column::new(&name, i)), name));
    }
}

fn fallback_attach_input_file_metadata(
    node: Arc<dyn ExecutionPlan>,
    meta_exprs: &[(String, Arc<dyn PhysicalExpr>)],
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_expr::projection::ProjectionExprs;
    use sail_common_datafusion::input_file::{
        InputFileMetadata, rewrite_input_file_metadata_projection,
    };

    let schema = node.schema();
    let mut exprs = Vec::with_capacity(schema.fields().len() + meta_exprs.len());
    append_passthrough_columns(&schema, &mut exprs);
    for (alias, expr) in meta_exprs {
        exprs.push(ProjectionExpr::new(Arc::clone(expr), alias.clone()));
    }
    let proj_exprs = rewrite_input_file_metadata_projection(
        ProjectionExprs::new(exprs),
        &InputFileMetadata::fallback(),
    )?;
    let vec_exprs: Vec<ProjectionExpr> = proj_exprs.iter().cloned().collect();
    Ok(Arc::new(ProjectionExec::try_new(vec_exprs, node)?))
}

fn shift_physical_expr_columns_above(
    expr: Arc<dyn PhysicalExpr>,
    threshold: usize,
    offset: usize,
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    use datafusion_common::tree_node::{Transformed, TreeNode};

    Ok(expr
        .transform_up(|node| {
            if let Some(col) = node.downcast_ref::<Column>()
                && col.index() >= threshold
            {
                return Ok(Transformed::yes(
                    Arc::new(Column::new(col.name(), col.index() + offset))
                        as Arc<dyn PhysicalExpr>,
                ));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

fn attach_input_file_metadata_columns(
    node: Arc<dyn ExecutionPlan>,
    meta_exprs: &[(String, Arc<dyn PhysicalExpr>)],
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
    use datafusion::physical_plan::joins::utils::{ColumnIndex, JoinFilter};
    use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
    use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::replace_children_if_necessary;
    use datafusion::physical_plan::sorts::sort::SortExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion_expr::JoinType;

    let m = meta_exprs.len();
    let is_scan_like = node.name() == "DataSourceExec"
        || node.name() == "DeltaScanByAddsExec"
        || node.name() == "IcebergScanByDataFilesExec"
        || node.name() == "IcebergDeleteApplyExec";
    if is_scan_like {
        let schema = node.schema();
        let mut exprs = Vec::with_capacity(schema.fields().len() + m);
        append_passthrough_columns(&schema, &mut exprs);
        for (alias, expr) in meta_exprs {
            exprs.push(ProjectionExpr::new(Arc::clone(expr), alias.clone()));
        }
        let proj = ProjectionExec::try_new(exprs, Arc::clone(&node))?;
        if let Some(swapped) = node.try_swapping_with_projection(&proj)? {
            return Ok(Some(swapped));
        }
        return Ok(Some(fallback_attach_input_file_metadata(node, meta_exprs)?));
    }
    if node.is::<EmptyExec>() || node.children().is_empty() {
        return Ok(Some(fallback_attach_input_file_metadata(node, meta_exprs)?));
    }
    if let Some(coop) = node.downcast_ref::<CooperativeExec>() {
        let Some(child) = attach_input_file_metadata_columns(Arc::clone(coop.input()), meta_exprs)?
        else {
            return Ok(None);
        };
        return Ok(Some(Arc::new(CooperativeExec::new(child))));
    }
    if let Some(inner_proj) = node.downcast_ref::<ProjectionExec>() {
        let orig_child_len = inner_proj.input().schema().fields().len();
        let Some(child) =
            attach_input_file_metadata_columns(Arc::clone(inner_proj.input()), meta_exprs)?
        else {
            return Ok(None);
        };
        let child_schema = child.schema();
        let mut exprs: Vec<ProjectionExpr> = inner_proj
            .expr()
            .iter()
            .map(|item| {
                Ok(ProjectionExpr::new(
                    shift_lambda_variables_by(Arc::clone(&item.expr), m)?,
                    item.alias.clone(),
                ))
            })
            .collect::<PlanBackendResult<_>>()?;
        for i in 0..m {
            let idx = orig_child_len + i;
            let name = child_schema.field(idx).name().clone();
            exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name));
        }
        return Ok(Some(Arc::new(ProjectionExec::try_new(exprs, child)?)));
    }
    if let Some(sr) = node.downcast_ref::<sail_physical_plan::seeded_random::SeededRandomExec>() {
        let orig_child_len = sr.input().schema().fields().len();
        let Some(child) = attach_input_file_metadata_columns(Arc::clone(sr.input()), meta_exprs)?
        else {
            return Ok(None);
        };
        let child_schema = child.schema();
        let shifted_cols: Vec<sail_physical_plan::seeded_random::SeededRandomExprColumn> = sr
            .columns()
            .iter()
            .map(|col| {
                Ok(sail_physical_plan::seeded_random::SeededRandomExprColumn {
                    name: col.name.clone(),
                    expr: shift_lambda_variables_by(Arc::clone(&col.expr), m)?,
                    seed: col.seed,
                })
            })
            .collect::<PlanBackendResult<_>>()?;
        let orig_sr_schema = sr.schema();
        let sr_col_count = shifted_cols.len();
        let mut sr_fields = Vec::with_capacity(child_schema.fields().len() + sr_col_count);
        sr_fields.extend(child_schema.fields().iter().cloned());
        for i in 0..sr_col_count {
            sr_fields.push(Arc::clone(&orig_sr_schema.fields()[orig_child_len + i]));
        }
        let new_sr_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            sr_fields,
            orig_sr_schema.metadata().clone(),
        ));
        let rebuilt_sr: Arc<dyn ExecutionPlan> = Arc::new(
            sail_physical_plan::seeded_random::SeededRandomExec::try_new(
                child,
                shifted_cols,
                new_sr_schema.clone(),
            )?,
        );
        // Reorder so appended metadata columns remain at the end after seeded columns.
        let mut reorder_exprs = Vec::with_capacity(orig_child_len + sr_col_count + m);
        for i in 0..orig_child_len {
            let name = new_sr_schema.field(i).name().clone();
            reorder_exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, i)), name));
        }
        for i in 0..sr_col_count {
            let idx = orig_child_len + m + i;
            let name = new_sr_schema.field(idx).name().clone();
            reorder_exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name));
        }
        for i in 0..m {
            let idx = orig_child_len + i;
            let name = new_sr_schema.field(idx).name().clone();
            reorder_exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name));
        }
        return Ok(Some(Arc::new(ProjectionExec::try_new(
            reorder_exprs,
            rebuilt_sr,
        )?)));
    }
    if let Some(filter) = node.downcast_ref::<FilterExec>() {
        let orig_child_len = filter.input().schema().fields().len();
        let Some(child) =
            attach_input_file_metadata_columns(Arc::clone(filter.input()), meta_exprs)?
        else {
            return Ok(None);
        };
        let shifted_pred = shift_lambda_variables_by(Arc::clone(filter.predicate()), m)?;
        let mut builder = FilterExecBuilder::new(shifted_pred, child)
            .with_default_selectivity(filter.default_selectivity())
            .with_batch_size(filter.batch_size())
            .apply_projection(None)?;
        if let Some(proj) = filter.projection() {
            let mut next_proj = proj.to_vec();
            for i in 0..m {
                next_proj.push(orig_child_len + i);
            }
            builder = builder.apply_projection(Some(next_proj))?;
        }
        return Ok(Some(Arc::new(builder.build()?)));
    }
    if let Some(union) = node.downcast_ref::<UnionExec>() {
        let mut branches = Vec::with_capacity(union.inputs().len());
        for input in union.inputs() {
            let Some(branch) = attach_input_file_metadata_columns(Arc::clone(input), meta_exprs)?
            else {
                return Ok(None);
            };
            branches.push(branch);
        }
        return Ok(Some(UnionExec::try_new(branches)?));
    }
    if node.is::<RepartitionExec>()
        || node.name() == "CoalesceBatchesExec"
        || node.name() == "IcebergStatisticsExec"
        || node.is::<CoalescePartitionsExec>()
        || node.is::<SortExec>()
        || node.is::<LocalLimitExec>()
        || node.is::<GlobalLimitExec>()
    {
        let children = node.children();
        if children.len() == 1 {
            let Some(child) =
                attach_input_file_metadata_columns(Arc::clone(children[0]), meta_exprs)?
            else {
                return Ok(None);
            };
            let rebuilt = replace_children_if_necessary(node, vec![child])?;
            return Ok(Some(rebuilt));
        }
    }
    if let Some(join) = node.downcast_ref::<HashJoinExec>() {
        let left_has = plan_contains_input_file_source(&join.left);
        let right_has = plan_contains_input_file_source(&join.right);
        let orig_left_len = join.left.schema().fields().len();
        let orig_right_len = join.right.schema().fields().len();
        let push_left = match join.join_type {
            JoinType::LeftAnti | JoinType::LeftSemi | JoinType::Left | JoinType::LeftMark => true,
            JoinType::RightAnti | JoinType::RightSemi | JoinType::Right | JoinType::RightMark => {
                false
            }
            JoinType::Inner | JoinType::Full => left_has || !right_has,
        };
        if push_left && left_has {
            let Some(new_left) =
                attach_input_file_metadata_columns(Arc::clone(&join.left), meta_exprs)?
            else {
                return Ok(None);
            };
            let new_projection = match join.projection.as_deref() {
                Some(indices) => {
                    let mut out = Vec::with_capacity(indices.len() + m);
                    for &idx in indices {
                        if idx >= orig_left_len {
                            out.push(idx + m);
                        } else {
                            out.push(idx);
                        }
                    }
                    for i in 0..m {
                        out.push(orig_left_len + i);
                    }
                    Some(out)
                }
                None => match join.join_type {
                    JoinType::LeftAnti | JoinType::LeftSemi => None,
                    _ => {
                        let mut out = Vec::with_capacity(orig_left_len + orig_right_len + m);
                        for i in 0..orig_left_len {
                            out.push(i);
                        }
                        for j in 0..orig_right_len {
                            out.push(orig_left_len + m + j);
                        }
                        for i in 0..m {
                            out.push(orig_left_len + i);
                        }
                        Some(out)
                    }
                },
            };
            let rebuilt = HashJoinExec::try_new(
                new_left,
                Arc::clone(&join.right),
                join.on.clone(),
                join.filter.clone(),
                &join.join_type,
                new_projection,
                join.mode,
                join.null_equality,
                join.null_aware,
            )?;
            let rebuilt = if let Some(fetch) = join.fetch() {
                rebuilt.builder().with_fetch(Some(fetch)).build()?
            } else {
                rebuilt
            };
            return Ok(Some(Arc::new(rebuilt)));
        } else if !push_left && right_has {
            let Some(new_right) =
                attach_input_file_metadata_columns(Arc::clone(&join.right), meta_exprs)?
            else {
                return Ok(None);
            };
            let new_projection = join.projection.as_deref().map(|indices| {
                let mut out = indices.to_vec();
                let base = match join.join_type {
                    JoinType::RightAnti | JoinType::RightSemi => orig_right_len,
                    _ => orig_left_len + orig_right_len,
                };
                for i in 0..m {
                    out.push(base + i);
                }
                out
            });
            let rebuilt = HashJoinExec::try_new(
                Arc::clone(&join.left),
                new_right,
                join.on.clone(),
                join.filter.clone(),
                &join.join_type,
                new_projection,
                join.mode,
                join.null_equality,
                join.null_aware,
            )?;
            let rebuilt = if let Some(fetch) = join.fetch() {
                rebuilt.builder().with_fetch(Some(fetch)).build()?
            } else {
                rebuilt
            };
            return Ok(Some(Arc::new(rebuilt)));
        }
    }
    if let Some(cross) = node.downcast_ref::<CrossJoinExec>() {
        let left_has = plan_contains_input_file_source(&cross.left);
        let right_has = plan_contains_input_file_source(&cross.right);
        let orig_left_len = cross.left.schema().fields().len();
        let orig_right_len = cross.right.schema().fields().len();
        if left_has && !right_has {
            let Some(new_left) =
                attach_input_file_metadata_columns(Arc::clone(&cross.left), meta_exprs)?
            else {
                return Ok(None);
            };
            let joined: Arc<dyn ExecutionPlan> =
                Arc::new(CrossJoinExec::new(new_left, Arc::clone(&cross.right)));
            let j_schema = joined.schema();
            let mut exprs = Vec::with_capacity(orig_left_len + orig_right_len + m);
            for i in 0..orig_left_len {
                let name = j_schema.field(i).name().clone();
                exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, i)), name));
            }
            for j in 0..orig_right_len {
                let idx = orig_left_len + m + j;
                let name = j_schema.field(idx).name().clone();
                exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name));
            }
            for i in 0..m {
                let idx = orig_left_len + i;
                let name = j_schema.field(idx).name().clone();
                exprs.push(ProjectionExpr::new(Arc::new(Column::new(&name, idx)), name));
            }
            return Ok(Some(Arc::new(ProjectionExec::try_new(exprs, joined)?)));
        } else if right_has && !left_has {
            let Some(new_right) =
                attach_input_file_metadata_columns(Arc::clone(&cross.right), meta_exprs)?
            else {
                return Ok(None);
            };
            return Ok(Some(Arc::new(CrossJoinExec::new(
                Arc::clone(&cross.left),
                new_right,
            ))));
        }
    }
    if let Some(nl) = node.downcast_ref::<NestedLoopJoinExec>() {
        let left_has = plan_contains_input_file_source(nl.left());
        let right_has = plan_contains_input_file_source(nl.right());
        let orig_left_len = nl.left().schema().fields().len();
        let orig_right_len = nl.right().schema().fields().len();
        let push_left = match *nl.join_type() {
            JoinType::LeftAnti | JoinType::LeftSemi | JoinType::Left | JoinType::LeftMark => true,
            JoinType::RightAnti | JoinType::RightSemi | JoinType::Right | JoinType::RightMark => {
                false
            }
            JoinType::Inner | JoinType::Full => left_has || !right_has,
        };
        if push_left && left_has {
            let Some(new_left) =
                attach_input_file_metadata_columns(Arc::clone(nl.left()), meta_exprs)?
            else {
                return Ok(None);
            };
            let new_filter = match nl.filter() {
                Some(f) => {
                    let cols: Vec<ColumnIndex> = f.column_indices().to_vec();
                    Some(JoinFilter::new(
                        Arc::clone(f.expression()),
                        cols,
                        Arc::clone(f.schema()),
                    ))
                }
                None => None,
            };
            let new_projection = match nl.projection().as_deref() {
                Some(indices) => {
                    let mut out = Vec::with_capacity(indices.len() + m);
                    for &idx in indices {
                        if idx >= orig_left_len {
                            out.push(idx + m);
                        } else {
                            out.push(idx);
                        }
                    }
                    for i in 0..m {
                        out.push(orig_left_len + i);
                    }
                    Some(out)
                }
                None => match *nl.join_type() {
                    JoinType::LeftAnti | JoinType::LeftSemi => None,
                    _ => {
                        let mut out = Vec::with_capacity(orig_left_len + orig_right_len + m);
                        for i in 0..orig_left_len {
                            out.push(i);
                        }
                        for j in 0..orig_right_len {
                            out.push(orig_left_len + m + j);
                        }
                        for i in 0..m {
                            out.push(orig_left_len + i);
                        }
                        Some(out)
                    }
                },
            };
            let _ = shift_physical_expr_columns_above;
            let rebuilt = NestedLoopJoinExec::try_new(
                new_left,
                Arc::clone(nl.right()),
                new_filter,
                nl.join_type(),
                new_projection,
            )?;
            return Ok(Some(Arc::new(rebuilt)));
        } else if !push_left && right_has {
            let Some(new_right) =
                attach_input_file_metadata_columns(Arc::clone(nl.right()), meta_exprs)?
            else {
                return Ok(None);
            };
            let new_projection = nl.projection().as_deref().map(|indices| {
                let mut out = indices.to_vec();
                let base = match *nl.join_type() {
                    JoinType::RightAnti | JoinType::RightSemi => orig_right_len,
                    _ => orig_left_len + orig_right_len,
                };
                for i in 0..m {
                    out.push(base + i);
                }
                out
            });
            let rebuilt = NestedLoopJoinExec::try_new(
                Arc::clone(nl.left()),
                new_right,
                nl.filter().cloned(),
                nl.join_type(),
                new_projection,
            )?;
            return Ok(Some(Arc::new(rebuilt)));
        }
    }
    Ok(Some(fallback_attach_input_file_metadata(node, meta_exprs)?))
}

fn compose_projection_over_column_renames(
    outer: &ProjectionExec,
    inner: &ProjectionExec,
) -> PlanBackendResult<Option<ProjectionExec>> {
    use datafusion_common::tree_node::{Transformed, TreeNode};

    // Only compose when every inner expression is a simple column reference so no computation
    // is duplicated and expression semantics remain identical.
    if !inner
        .expr()
        .iter()
        .all(|e| e.expr.downcast_ref::<Column>().is_some())
    {
        return Ok(None);
    }
    let mut composed = Vec::with_capacity(outer.expr().len());
    for item in outer.expr() {
        let rewritten = Arc::clone(&item.expr)
            .transform_up(|node| {
                if let Some(col) = node.downcast_ref::<Column>()
                    && let Some(inner_item) = inner.expr().get(col.index())
                {
                    return Ok(Transformed::yes(Arc::clone(&inner_item.expr)));
                }
                Ok(Transformed::no(node))
            })?
            .data;
        composed.push(ProjectionExpr::new(rewritten, item.alias.clone()));
    }
    let merged = ProjectionExec::try_new_with_schema_metadata(
        composed,
        Arc::clone(inner.input()),
        outer.schema().as_ref(),
    )?;
    Ok(Some(merged))
}

fn try_swap_projection_into_scan(
    proj: &ProjectionExec,
    expected_schema: &arrow_schema::Schema,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_physical_expr::HigherOrderFunctionExpr;
    use datafusion_physical_expr::expressions::LambdaVariable;

    // Do not merge projections containing lambda expressions into a scan or inner projection
    // because `LambdaVariable` slot indices depend on the exact input schema column count.
    let mut has_lambda = false;
    for item in proj.expr() {
        let _ = item.expr.apply(|node| {
            if node.downcast_ref::<HigherOrderFunctionExpr>().is_some()
                || node.downcast_ref::<LambdaVariable>().is_some()
            {
                has_lambda = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if has_lambda {
            return Ok(None);
        }
    }

    // Peel `CooperativeExec` and compose any intermediate column-renaming `ProjectionExec`s
    // (such as those inserted by `RenameTableProvider` or `project_to_schema`) until we reach
    // the underlying scan node.
    let mut current_proj: Option<ProjectionExec> = None;
    let mut target: Arc<dyn ExecutionPlan> = Arc::clone(proj.input());
    let mut wrapped_coop = false;

    for _ in 0..8 {
        if let Some(coop) = target.downcast_ref::<CooperativeExec>() {
            wrapped_coop = true;
            target = Arc::clone(coop.input());
            continue;
        }
        if let Some(inner_proj) = target.downcast_ref::<ProjectionExec>() {
            let active_proj = current_proj.as_ref().unwrap_or(proj);
            if let Some(merged) = compose_projection_over_column_renames(active_proj, inner_proj)? {
                target = Arc::clone(merged.input());
                current_proj = Some(merged);
                continue;
            }
        }
        break;
    }

    let is_scan_like = target.children().is_empty()
        || target.name() == "DataSourceExec"
        || target.name() == "DeltaScanByAddsExec"
        || target.name() == "IcebergScanByDataFilesExec";
    if !is_scan_like {
        return Ok(None);
    }
    let active_proj = current_proj.as_ref().unwrap_or(proj);
    let Some(swapped) = target.try_swapping_with_projection(active_proj)? else {
        return Ok(None);
    };
    let swapped: Arc<dyn ExecutionPlan> = if wrapped_coop {
        Arc::new(CooperativeExec::new(swapped))
    } else {
        swapped
    };
    if swapped.schema().fields().len() == expected_schema.fields().len() {
        Ok(Some(project_to_schema(swapped, expected_schema)?))
    } else {
        Ok(Some(swapped))
    }
}

/// Projects `plan` positionally so its top-level field names and schema/field metadata match
/// `target_schema`. Returns `plan` unchanged if field names and metadata already match.
pub(crate) fn project_to_schema(
    plan: Arc<dyn ExecutionPlan>,
    target_schema: &Schema,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let actual = plan.schema();
    if actual.fields().len() != target_schema.fields().len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields, got {}",
            target_schema.fields().len(),
            actual.fields().len()
        )));
    }
    let already_matches = actual.metadata() == target_schema.metadata()
        && actual
            .fields()
            .iter()
            .zip(target_schema.fields().iter())
            .all(|(a, e)| {
                a.name() == e.name()
                    && a.metadata() == e.metadata()
                    && !is_timestamp_relabel_only(a.data_type(), e.data_type())
            });
    if already_matches {
        return Ok(plan);
    }
    let exprs: Vec<ProjectionExpr> = actual
        .fields()
        .iter()
        .zip(target_schema.fields().iter())
        .enumerate()
        .map(|(i, (a, e))| {
            let col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(a.name(), i));
            let expr = if is_timestamp_relabel_only(a.data_type(), e.data_type()) {
                Arc::new(CastExpr::new(col, e.data_type().clone(), None)) as Arc<dyn PhysicalExpr>
            } else {
                col
            };
            ProjectionExpr::new(expr, e.name().clone())
        })
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(exprs, plan, target_schema)?;
    Ok(Arc::new(proj))
}

/// Renames top-level fields of `plan` positionally to `new_names` while preserving the plan
/// data types, nullability, and metadata. Returns `plan` unchanged if names already match.
pub(crate) fn rename_plan_fields(
    plan: Arc<dyn ExecutionPlan>,
    new_names: &[String],
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let actual = plan.schema();
    if actual.fields().len() != new_names.len() {
        return Err(PlanBackendError::SchemaMismatch(format!(
            "expected {} fields for rename, got {}",
            new_names.len(),
            actual.fields().len()
        )));
    }
    let already_matches = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .all(|(a, name)| a.name() == name);
    if already_matches {
        return Ok(plan);
    }
    let renamed_fields: Vec<Arc<Field>> = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .map(|(f, name)| Arc::new(f.as_ref().clone().with_name(name.clone())))
        .collect();
    let target_schema = Schema::new_with_metadata(renamed_fields, actual.metadata().clone());
    let exprs: Vec<ProjectionExpr> = actual
        .fields()
        .iter()
        .zip(new_names.iter())
        .enumerate()
        .map(|(i, (a, name))| ProjectionExpr::new(Arc::new(Column::new(a.name(), i)), name.clone()))
        .collect();
    let proj = ProjectionExec::try_new_with_schema_metadata(exprs, plan, &target_schema)?;
    Ok(Arc::new(proj))
}

fn try_push_struct_field_access_into_scan(
    proj: &ProjectionExec,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    let mut plan: Arc<dyn ExecutionPlan> = Arc::new(proj.clone());
    let mut changed = false;
    while let Some(cur_proj) = plan.downcast_ref::<ProjectionExec>() {
        let Some(rewritten) = push_struct_field_access_step(cur_proj)? else {
            break;
        };
        plan = rewritten;
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    let finalized = swap_all_scan_projections(plan)?;
    Ok(Some(finalized))
}

fn swap_all_scan_projections(
    plan: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};

    let res = plan
        .transform_up(|node| {
            let Some(proj) = node.downcast_ref::<ProjectionExec>() else {
                return Ok(Transformed::no(node));
            };
            let schema = proj.schema();
            if let Some(swapped) = try_swap_projection_into_scan(proj, schema.as_ref())
                .map_err(|e| datafusion_common::DataFusionError::Execution(e.to_string()))?
            {
                return Ok(Transformed::yes(swapped));
            }
            Ok(Transformed::no(node))
        })
        .data()?;
    Ok(res)
}

fn struct_field_access_root(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
) -> datafusion_common::Result<Option<usize>> {
    use datafusion::functions::core::getfield::GetFieldFunc;
    use datafusion_physical_expr::ScalarFunctionExpr;
    use datafusion_physical_expr::expressions::Literal;

    let Some(function) = ScalarFunctionExpr::try_downcast_func::<GetFieldFunc>(expr.as_ref())
    else {
        return Ok(None);
    };
    let Some((base, names)) = function.args().split_first() else {
        return Ok(None);
    };
    if names.is_empty() {
        return Ok(None);
    }
    let mut data_type = base.data_type(schema)?;
    for name in names {
        let Some(Some(name)) = name
            .downcast_ref::<Literal>()
            .and_then(|lit| lit.value().try_as_str())
        else {
            return Ok(None);
        };
        let DataType::Struct(fields) = &data_type else {
            return Ok(None);
        };
        let Some(field) = fields.iter().find(|field| field.name() == name) else {
            return Ok(None);
        };
        data_type = field.data_type().clone();
    }
    match base.downcast_ref::<Column>() {
        Some(column) => Ok(Some(column.index())),
        None => struct_field_access_root(base, schema),
    }
}

fn expr_contains_struct_field_access(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &arrow_schema::Schema,
) -> datafusion_common::Result<bool> {
    use datafusion_common::tree_node::TreeNode;
    expr.exists(|node| Ok(struct_field_access_root(node, schema)?.is_some()))
}

fn expr_contains_lambda_node(expr: &Arc<dyn PhysicalExpr>) -> bool {
    use datafusion_common::tree_node::TreeNode;
    use datafusion_physical_expr::HigherOrderFunctionExpr;
    use datafusion_physical_expr::expressions::{LambdaExpr, LambdaVariable};

    expr.exists(|node| {
        Ok(node.is::<LambdaVariable>()
            || node.is::<LambdaExpr>()
            || node.is::<HigherOrderFunctionExpr>())
    })
    .unwrap_or(true)
}

struct StructFieldExtraction<'a> {
    schema: &'a arrow_schema::Schema,
    exprs: Vec<ProjectionExpr>,
    indices: std::collections::HashMap<Arc<dyn PhysicalExpr>, usize>,
    names: std::collections::HashSet<String>,
}

impl<'a> StructFieldExtraction<'a> {
    fn new(schema: &'a arrow_schema::Schema) -> Self {
        Self {
            schema,
            exprs: Vec::new(),
            indices: std::collections::HashMap::new(),
            names: std::collections::HashSet::new(),
        }
    }

    fn is_extracted(&self, expr: &Arc<dyn PhysicalExpr>) -> datafusion_common::Result<bool> {
        Ok(expr.is::<Column>() || struct_field_access_root(expr, self.schema)?.is_some())
    }

    fn add(&mut self, expr: &Arc<dyn PhysicalExpr>, alias: Option<&str>) -> Arc<dyn PhysicalExpr> {
        let index = match self.indices.get(expr) {
            Some(index) => *index,
            None => {
                let base = match (alias, expr.downcast_ref::<Column>()) {
                    (Some(alias), _) => alias.to_string(),
                    (None, Some(column)) => column.name().to_string(),
                    (None, None) => format!("__sail_field_{}", self.exprs.len()),
                };
                let mut name = base.clone();
                let mut suffix = 0usize;
                while !self.names.insert(name.clone()) {
                    suffix += 1;
                    name = format!("{base}_{suffix}");
                }
                self.exprs.push(ProjectionExpr::new(Arc::clone(expr), name));
                self.indices.insert(Arc::clone(expr), self.exprs.len() - 1);
                self.exprs.len() - 1
            }
        };
        Arc::new(Column::new(&self.exprs[index].alias, index))
    }

    fn extract(
        &mut self,
        expr: &Arc<dyn PhysicalExpr>,
        alias: Option<&str>,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        use datafusion_common::tree_node::{
            Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
        };
        if self.is_extracted(expr)? {
            return Ok(self.add(expr, alias));
        }
        Arc::clone(expr)
            .transform_down(|node| {
                if self.is_extracted(&node)? {
                    Ok(Transformed::new(
                        self.add(&node, None),
                        true,
                        TreeNodeRecursion::Jump,
                    ))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .data()
    }

    fn extract_all(
        &mut self,
        exprs: &[ProjectionExpr],
    ) -> datafusion_common::Result<Vec<ProjectionExpr>> {
        exprs
            .iter()
            .map(|e| {
                let expr = self.extract(&e.expr, Some(&e.alias))?;
                Ok(ProjectionExpr::new(expr, e.alias.clone()))
            })
            .collect()
    }

    fn is_beneficial(&self) -> datafusion_common::Result<bool> {
        let columns: std::collections::HashSet<usize> = self
            .exprs
            .iter()
            .filter_map(|e| e.expr.downcast_ref::<Column>().map(Column::index))
            .collect();
        for e in &self.exprs {
            if struct_field_access_root(&e.expr, self.schema)?
                .is_some_and(|root| !columns.contains(&root))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn replace_projection_columns(
    exprs: &[ProjectionExpr],
    f: impl Fn(&Column) -> Arc<dyn PhysicalExpr>,
) -> datafusion_common::Result<Vec<ProjectionExpr>> {
    use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
    exprs
        .iter()
        .map(|e| {
            let expr = Arc::clone(&e.expr)
                .transform(|node| match node.downcast_ref::<Column>() {
                    Some(col) => Ok(Transformed::yes(f(col))),
                    None => Ok(Transformed::no(node)),
                })
                .data()?;
            Ok(ProjectionExpr::new(expr, e.alias.clone()))
        })
        .collect()
}

fn push_struct_field_access_step(
    projection: &ProjectionExec,
) -> PlanBackendResult<Option<Arc<dyn ExecutionPlan>>> {
    use arrow_schema::SchemaBuilder;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
    use datafusion::physical_plan::repartition::RepartitionExec;
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{Partitioning, replace_children_if_necessary};

    if projection
        .expr()
        .iter()
        .any(|e| expr_contains_lambda_node(&e.expr))
    {
        return Ok(None);
    }
    let input = projection.input();
    let filter = input.downcast_ref::<FilterExec>();
    let inner = input.downcast_ref::<ProjectionExec>();
    let below_children = input.is::<UnionExec>()
        || input.is::<CooperativeExec>()
        || input
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)));
    if filter.is_none() && inner.is_none() && !below_children {
        return Ok(None);
    }

    let proj_input_schema = input.schema();
    let mut accesses = false;
    for e in projection.expr() {
        if expr_contains_struct_field_access(&e.expr, &proj_input_schema)? {
            accesses = true;
            break;
        }
    }
    if !accesses
        && let Some(f) = filter
        && expr_contains_struct_field_access(f.predicate(), &f.input().schema())?
    {
        accesses = true;
    }
    if !accesses {
        return Ok(None);
    }

    let rewritten: Option<(Vec<ProjectionExpr>, Arc<dyn ExecutionPlan>)> = if let Some(filter) =
        filter
    {
        if expr_contains_lambda_node(filter.predicate()) {
            None
        } else {
            let f_input = filter.input();
            let schema = f_input.schema();
            let exprs = match filter.projection() {
                Some(indices) => replace_projection_columns(projection.expr(), |col| {
                    let index = indices[col.index()];
                    Arc::new(Column::new(schema.field(index).name(), index))
                })?,
                None => projection.expr().to_vec(),
            };
            let mut extraction = StructFieldExtraction::new(&schema);
            let exprs = extraction.extract_all(&exprs)?;
            let predicate = extraction.extract(filter.predicate(), None)?;
            if !extraction.is_beneficial()? {
                None
            } else {
                let pushed_proj = ProjectionExec::try_new(extraction.exprs, Arc::clone(f_input))?;
                let pushed_input: Arc<dyn ExecutionPlan> =
                    try_push_struct_field_access_into_scan(&pushed_proj)?
                        .unwrap_or_else(|| Arc::new(pushed_proj));
                let new_filter = FilterExecBuilder::from(filter)
                    .with_input(pushed_input)
                    .with_predicate(predicate)
                    .apply_projection(None)?
                    .build()?;
                Some((exprs, Arc::new(new_filter)))
            }
        }
    } else if let Some(inner) = inner {
        if !inner.expr().iter().all(|e| e.expr.is::<Column>()) {
            None
        } else {
            let inner_schema = inner.schema();
            let mut extraction = StructFieldExtraction::new(&inner_schema);
            let exprs = extraction.extract_all(projection.expr())?;
            if !extraction.is_beneficial()? {
                None
            } else {
                let pushed = replace_projection_columns(&extraction.exprs, |col| {
                    Arc::clone(&inner.expr()[col.index()].expr)
                })?;
                let pushed_proj = ProjectionExec::try_new(pushed, Arc::clone(inner.input()))?;
                let pushed_plan: Arc<dyn ExecutionPlan> =
                    try_push_struct_field_access_into_scan(&pushed_proj)?
                        .unwrap_or_else(|| Arc::new(pushed_proj));
                let mut builder = SchemaBuilder::new();
                let mut identity = Vec::with_capacity(extraction.exprs.len());
                for (index, (e, field)) in extraction
                    .exprs
                    .iter()
                    .zip(pushed_plan.schema().fields())
                    .enumerate()
                {
                    match e.expr.downcast_ref::<Column>() {
                        Some(col) => builder
                            .push(inner_schema.field(col.index()).clone().with_name(&e.alias)),
                        None => builder.push(Arc::clone(field)),
                    }
                    identity.push(ProjectionExpr::new(
                        Arc::new(Column::new(&e.alias, index)),
                        e.alias.clone(),
                    ));
                }
                let schema = builder
                    .finish()
                    .with_metadata(inner_schema.metadata().clone());
                let restored =
                    ProjectionExec::try_new_with_schema_metadata(identity, pushed_plan, &schema)?;
                Some((exprs, Arc::new(restored)))
            }
        }
    } else {
        let schema = input.schema();
        let mut extraction = StructFieldExtraction::new(&schema);
        let exprs = extraction.extract_all(projection.expr())?;
        if !extraction.is_beneficial()? {
            None
        } else {
            let mut children = Vec::with_capacity(input.children().len());
            for child in input.children() {
                let child_schema = child.schema();
                let pushed = replace_projection_columns(&extraction.exprs, |col| {
                    Arc::new(Column::new(
                        child_schema.field(col.index()).name(),
                        col.index(),
                    ))
                })?;
                let child_proj = ProjectionExec::try_new(pushed, Arc::clone(child))?;
                let child_plan: Arc<dyn ExecutionPlan> =
                    try_push_struct_field_access_into_scan(&child_proj)?
                        .unwrap_or_else(|| Arc::new(child_proj));
                children.push(child_plan);
            }
            let rebuilt = replace_children_if_necessary(Arc::clone(input), children)?;
            Some((exprs, rebuilt))
        }
    };

    let Some((exprs, new_input)) = rewritten else {
        return Ok(None);
    };
    Ok(Some(Arc::new(
        ProjectionExec::try_new_with_schema_metadata(
            exprs,
            new_input,
            projection.schema().as_ref(),
        )?,
    )))
}
