// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::Field;
use async_trait::async_trait;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::SessionState;
use datafusion::physical_expr::expressions::Column as PhysicalColumn;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::lit;
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, MergeMatchedClause, MergeNotMatchedBySourceClause,
    MergeNotMatchedByTargetClause, RowLevelTarget, SourceInfo,
};
use sail_common_datafusion::lakesource::{LakeSource, PhysicalMergeRequest};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_logical_plan::row_level::{StructFieldAlignment, align_row_level_value};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;

use crate::config::ServicePlanConfig;
use crate::error::PlanServiceResult;

pub(crate) struct PhysicalMergeBuilder {
    pub config: ServicePlanConfig,
    pub lake_source: Arc<dyn LakeSource>,
    pub target_source_info: SourceInfo,
    pub target: RowLevelTarget,
    pub target_alias: Option<String>,
    pub source_alias: Option<String>,
    pub with_schema_evolution: bool,
    pub write_fields: Option<arrow_schema::Fields>,
    pub source_column_aliases: Vec<(String, String)>,
    pub on_condition: ExprWithSource,
    pub matched_clauses: Vec<MergeMatchedClause>,
    pub not_matched_by_source_clauses: Vec<MergeNotMatchedBySourceClause>,
    pub not_matched_by_target_clauses: Vec<MergeNotMatchedByTargetClause>,
    pub join_key_pairs: Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>,
    pub residual_predicates: Vec<datafusion_expr::Expr>,
    pub target_only_predicates: Vec<datafusion_expr::Expr>,
    pub generated_column_exprs: Vec<(String, datafusion_expr::Expr)>,
    pub default_column_exprs: Vec<(String, datafusion_expr::Expr)>,
    pub check_constraint_exprs: Vec<DeltaCheckConstraintExpr>,
}

#[async_trait]
impl PinnedPlanBuilder for PhysicalMergeBuilder {
    async fn build(
        &self,
        inputs: Vec<Arc<dyn ExecutionPlan>>,
        state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let Some(raw_source) = inputs.into_iter().next() else {
            return Err(PlanBackendError::Admission(
                "MERGE source plan is missing".to_string(),
            ));
        };
        let src_schema = raw_source.schema();
        let alias_exprs: Vec<ProjectionExpr> = src_schema
            .fields()
            .iter()
            .enumerate()
            .zip(self.source_column_aliases.iter())
            .map(|((idx, field), (_, alias))| {
                ProjectionExpr::new(
                    Arc::new(PhysicalColumn::new(field.name(), idx)),
                    alias.clone(),
                )
            })
            .collect();
        let aliased_source: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(alias_exprs, raw_source)?);
        let request = PhysicalMergeRequest {
            target_source_info: self.target_source_info.clone(),
            target: self.target.clone(),
            target_alias: self.target_alias.clone(),
            source_alias: self.source_alias.clone(),
            source_plan: aliased_source,
            with_schema_evolution: self.with_schema_evolution,
            merge_nested_type_coercion: self.config.merge_nested_type_coercion,
            write_fields: self.write_fields.clone(),
            case_sensitive: self.config.case_sensitive,
            session_timezone: Arc::from(
                sail_common_datafusion::utils::datetime::resolve_spark_timezone(
                    &self.config.session_timezone,
                )
                .as_ref(),
            ),
            source_column_aliases: self.source_column_aliases.clone(),
            on_condition: self.on_condition.clone(),
            matched_clauses: self.matched_clauses.clone(),
            not_matched_by_source_clauses: self.not_matched_by_source_clauses.clone(),
            not_matched_by_target_clauses: self.not_matched_by_target_clauses.clone(),
            join_key_pairs: self.join_key_pairs.clone(),
            residual_predicates: self.residual_predicates.clone(),
            target_only_predicates: self.target_only_predicates.clone(),
            generated_column_exprs: self.generated_column_exprs.clone(),
            default_column_exprs: self.default_column_exprs.clone(),
            check_constraint_exprs: self.check_constraint_exprs.clone(),
        };
        let plan = self.lake_source.plan_physical_merge(state, request).await?;
        Ok(crate::execute::optimize_required_physical_plan(
            plan,
            state.config_options().as_ref(),
        )?)
    }
}

pub(crate) fn build_merge_read_target(
    original_schema: &Arc<arrow_schema::Schema>,
    write_fields: &[Field],
    case_sensitive: bool,
    tz_label: &str,
) -> PlanServiceResult<(
    Arc<arrow_schema::Schema>,
    HashMap<String, datafusion_expr::Expr>,
)> {
    let mut columns: Vec<Arc<Field>> = Vec::with_capacity(write_fields.len());
    let mut bindings = HashMap::new();
    for (idx, field) in write_fields.iter().enumerate() {
        if let Some(original) = original_schema.fields().get(idx) {
            if field.data_type() == original.data_type() {
                columns.push(Arc::clone(original));
                continue;
            }
            let aligned = align_row_level_value(
                datafusion_expr::Expr::Column(Column::from_name(original.name())),
                original.data_type(),
                field.data_type(),
                case_sensitive,
                StructFieldAlignment::FillMissingWithNull,
                tz_label,
            )?;
            columns.push(Arc::new(field.clone().with_name(original.name())));
            bindings.insert(original.name().clone(), aligned);
        } else {
            let null_expr = lit(ScalarValue::try_new_null(field.data_type())?);
            columns.push(Arc::new(field.clone()));
            bindings.insert(field.name().clone(), null_expr);
        }
    }
    if bindings.is_empty() {
        return Ok((Arc::clone(original_schema), bindings));
    }
    Ok((
        Arc::new(arrow_schema::Schema::new_with_metadata(
            columns,
            original_schema.metadata().clone(),
        )),
        bindings,
    ))
}

pub(crate) fn bind_merge_expression(
    expr: datafusion_expr::Expr,
    bindings: &HashMap<String, datafusion_expr::Expr>,
) -> PlanServiceResult<datafusion_expr::Expr> {
    if bindings.is_empty() {
        return Ok(expr);
    }
    Ok(expr
        .transform_up(|node| {
            if let datafusion_expr::Expr::Column(col) = &node
                && let Some(replacement) = bindings.get(&col.name)
            {
                return Ok(Transformed::yes(replacement.clone()));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

pub(crate) fn split_merge_on_predicates(
    expr: &datafusion_expr::Expr,
    target_cols: &std::collections::HashSet<String>,
    source_cols: &std::collections::HashSet<String>,
) -> (
    Vec<(datafusion_expr::Expr, datafusion_expr::Expr)>,
    Vec<datafusion_expr::Expr>,
    Vec<datafusion_expr::Expr>,
) {
    let mut conjuncts = Vec::new();
    collect_and_conjuncts(expr, &mut conjuncts);
    let mut join_keys = Vec::new();
    let mut residuals = Vec::new();
    let mut target_only = Vec::new();
    for c in conjuncts {
        if let datafusion_expr::Expr::BinaryExpr(bin) = &c
            && bin.op == datafusion_expr::Operator::Eq
        {
            let l_cols = expr_column_names(&bin.left);
            let r_cols = expr_column_names(&bin.right);
            let l_target = !l_cols.is_empty() && l_cols.iter().all(|n| target_cols.contains(n));
            let r_source = !r_cols.is_empty() && r_cols.iter().all(|n| source_cols.contains(n));
            let l_source = !l_cols.is_empty() && l_cols.iter().all(|n| source_cols.contains(n));
            let r_target = !r_cols.is_empty() && r_cols.iter().all(|n| target_cols.contains(n));
            if l_target && r_source {
                join_keys.push((*bin.left.clone(), *bin.right.clone()));
                continue;
            }
            if l_source && r_target {
                join_keys.push((*bin.right.clone(), *bin.left.clone()));
                continue;
            }
        }
        let cols = expr_column_names(&c);
        if !cols.is_empty() && cols.iter().all(|n| target_cols.contains(n)) {
            target_only.push(c.clone());
        }
        residuals.push(c);
    }
    (join_keys, residuals, target_only)
}

fn collect_and_conjuncts(expr: &datafusion_expr::Expr, out: &mut Vec<datafusion_expr::Expr>) {
    if let datafusion_expr::Expr::BinaryExpr(bin) = expr
        && bin.op == datafusion_expr::Operator::And
    {
        collect_and_conjuncts(&bin.left, out);
        collect_and_conjuncts(&bin.right, out);
    } else {
        out.push(expr.clone());
    }
}

fn expr_column_names(expr: &datafusion_expr::Expr) -> Vec<String> {
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    let mut names = Vec::new();
    let _ = expr.apply(|node| {
        if let datafusion_expr::Expr::Column(col) = node {
            names.push(col.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    names
}
