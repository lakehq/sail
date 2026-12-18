// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::optimizer::optimize_projections::OptimizeProjections as DataFusionOptimizeProjections;
use datafusion::optimizer::optimize_unions::OptimizeUnions as DataFusionOptimizeUnions;
use datafusion::optimizer::propagate_empty_relation::PropagateEmptyRelation as DataFusionPropagateEmptyRelation;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result};
use datafusion_expr::{Distinct, Expr, LogicalPlan, Projection, Union};

/// Reconciles a `Union` node's schema with its current inputs so field metadata
/// and nullability match `UnionExec::union_schema`, without altering column names
/// or qualifiers when the original first branch was pruned.
fn reconcile_union(mut union: Union) -> Result<Transformed<LogicalPlan>> {
    if union.inputs.len() < 2 {
        return Ok(Transformed::no(LogicalPlan::Union(union)));
    }
    let expected_len = union.schema.fields().len();
    let types_match = union.inputs.iter().all(|input| {
        let input_schema = input.schema();
        input_schema.fields().len() == expected_len
            && input_schema.fields().iter().zip(union.schema.fields()).all(
                |(input_field, union_field)| input_field.data_type() == union_field.data_type(),
            )
    });
    if !types_match {
        return Ok(Transformed::no(LogicalPlan::Union(union)));
    }

    // Both `UnionExec` and `Union::try_new` take output column names from `inputs[0]`.
    // When an earlier `inputs[0]` was removed, re-project the surviving `inputs[0]` so
    // upstream column references stay valid while field metadata and nullability reflect
    // only the surviving branches.
    let needs_rename = union.inputs[0]
        .schema()
        .fields()
        .iter()
        .zip(union.schema.fields())
        .any(|(input_field, union_field)| input_field.name() != union_field.name());
    if needs_rename {
        let first = Arc::unwrap_or_clone(union.inputs.remove(0));
        let exprs = first
            .schema()
            .columns()
            .into_iter()
            .zip(union.schema.iter())
            .map(|(col, (qualifier, field))| {
                Expr::Column(col).alias_qualified(qualifier.cloned(), field.name())
            })
            .collect::<Vec<_>>();
        union.inputs.insert(
            0,
            Arc::new(LogicalPlan::Projection(Projection::try_new(
                exprs,
                Arc::new(first),
            )?)),
        );
    }

    let mut recomputed = Union::try_new(union.inputs)?;
    if union
        .schema
        .iter()
        .any(|(qualifier, _)| qualifier.is_some())
    {
        let fields = recomputed
            .schema
            .fields()
            .iter()
            .zip(union.schema.iter())
            .map(|(field, (qualifier, _))| (qualifier.cloned(), Arc::clone(field)))
            .collect::<Vec<_>>();
        recomputed.schema = Arc::new(DFSchema::new_with_metadata(
            fields,
            recomputed.schema.metadata().clone(),
        )?);
    }

    if !needs_rename && recomputed.schema == union.schema {
        return Ok(Transformed::no(LogicalPlan::Union(Union {
            inputs: recomputed.inputs,
            schema: union.schema,
        })));
    }
    Ok(Transformed::yes(LogicalPlan::Union(recomputed)))
}

fn has_union(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::Union(_)) {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    })?;
    Ok(found)
}

fn reconcile_plan_unions(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let plan = plan.map_subqueries(reconcile_plan_unions)?;
    let mut child_schema_changed = false;
    let plan = plan.transform_data(|node| {
        node.map_children(|child| {
            let old_schema = Arc::clone(child.schema());
            let transformed = reconcile_plan_unions(child)?;
            if transformed.transformed && transformed.data.schema().as_ref() != old_schema.as_ref()
            {
                child_schema_changed = true;
            }
            Ok(transformed)
        })
    })?;
    let plan = if child_schema_changed {
        plan.map_data(LogicalPlan::recompute_schema)?
    } else {
        plan
    };
    plan.transform_data(|node| match node {
        LogicalPlan::Union(union) => reconcile_union(union),
        other => Ok(Transformed::no(other)),
    })
}

/// Wraps DataFusion's `PropagateEmptyRelation` so pruned or rewritten union branches
/// never leave stale field metadata or nullability on `LogicalPlan::Union`.
#[derive(Debug, Default)]
pub struct PropagateEmptyRelation(DataFusionPropagateEmptyRelation);

impl OptimizerRule for PropagateEmptyRelation {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let result = self.0.rewrite(plan, config)?;
        let transformed = result.transformed;
        let mut reconciled = match result.data {
            LogicalPlan::Union(union) => reconcile_union(union)?,
            other => Transformed::no(other),
        };
        reconciled.transformed |= transformed;
        Ok(reconciled)
    }
}

/// Wraps DataFusion's `OptimizeUnions` so flattened unions keep their schema synchronized
/// with the rewritten branch plans.
#[derive(Debug, Default)]
pub struct OptimizeUnions(DataFusionOptimizeUnions);

impl OptimizerRule for OptimizeUnions {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let result = self.0.rewrite(plan, config)?;
        let transformed = result.transformed;
        let mut reconciled = match result.data {
            LogicalPlan::Union(union) => reconcile_union(union)?,
            LogicalPlan::Distinct(Distinct::All(inner)) => match Arc::unwrap_or_clone(inner) {
                LogicalPlan::Union(union) => reconcile_union(union)?
                    .update_data(|plan| LogicalPlan::Distinct(Distinct::All(Arc::new(plan)))),
                other => Transformed::no(LogicalPlan::Distinct(Distinct::All(Arc::new(other)))),
            },
            other => Transformed::no(other),
        };
        reconciled.transformed |= transformed;
        Ok(reconciled)
    }
}

/// Wraps DataFusion's `OptimizeProjections` so rewriting union inputs without changing
/// field count still refreshes `LogicalPlan::Union` metadata and nullability.
#[derive(Debug, Default)]
pub struct OptimizeProjections(DataFusionOptimizeProjections);

impl OptimizerRule for OptimizeProjections {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        self.0.apply_order()
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let result = self.0.rewrite(plan, config)?;
        if !has_union(&result.data)? {
            return Ok(result);
        }
        let transformed = result.transformed;
        let mut reconciled = reconcile_plan_unions(result.data)?;
        reconciled.transformed |= transformed;
        Ok(reconciled)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::{Optimizer, OptimizerContext, OptimizerRule};
    use datafusion_common::DFSchema;
    use datafusion_expr::logical_plan::table_scan;
    use datafusion_expr::{EmptyRelation, JoinType, LogicalPlanBuilder, Projection, col, lit};

    use super::*;

    fn metadata_schema(id_meta: HashMap<String, String>, id_nullable: bool) -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Utf8, id_nullable).with_metadata(id_meta),
            Field::new("v", DataType::Int32, true),
        ])
    }

    #[test]
    fn wrappers_preserve_upstream_names_and_apply_order() {
        assert_eq!(
            PropagateEmptyRelation::default().name(),
            DataFusionPropagateEmptyRelation::new().name()
        );
        assert_eq!(
            PropagateEmptyRelation::default().apply_order(),
            DataFusionPropagateEmptyRelation::new().apply_order()
        );
        assert_eq!(
            OptimizeUnions::default().name(),
            DataFusionOptimizeUnions::new().name()
        );
        assert_eq!(
            OptimizeUnions::default().apply_order(),
            DataFusionOptimizeUnions::new().apply_order()
        );
        assert_eq!(
            OptimizeProjections::default().name(),
            DataFusionOptimizeProjections::new().name()
        );
        assert_eq!(
            OptimizeProjections::default().apply_order(),
            DataFusionOptimizeProjections::new().apply_order()
        );
    }

    #[test]
    fn propagate_empty_relation_drops_stale_metadata_when_pruning_union_branch() -> Result<()> {
        let cm_meta = HashMap::from([
            ("delta.columnMapping.id".to_string(), "1".to_string()),
            (
                "delta.columnMapping.physicalName".to_string(),
                "col-1".to_string(),
            ),
        ]);
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(metadata_schema(cm_meta, true))?),
        });
        let left_branch = table_scan(Some("b1"), &metadata_schema(HashMap::new(), false), None)?
            .project(vec![col("b1.id").alias("id"), col("b1.v").alias("v")])?
            .build()?;
        let right_branch = table_scan(Some("b2"), &metadata_schema(HashMap::new(), false), None)?
            .project(vec![col("b2.id").alias("id"), col("b2.v").alias("v")])?
            .build()?;

        let union = LogicalPlan::Union(Union::try_new(vec![
            Arc::new(empty),
            Arc::new(left_branch),
            Arc::new(right_branch),
        ])?);
        let plan = LogicalPlanBuilder::from(union)
            .aggregate(vec![col("id")], Vec::<Expr>::new())?
            .build()?;

        let optimized = Optimizer::with_rules(vec![Arc::new(PropagateEmptyRelation::default())])
            .optimize(plan, &OptimizerContext::new(), |_, _| {})?;

        let LogicalPlan::Aggregate(agg) = optimized else {
            return datafusion_common::internal_err!("expected Aggregate");
        };
        let LogicalPlan::Union(union) = agg.input.as_ref() else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert_eq!(union.inputs.len(), 2);
        assert!(union.schema.field(0).metadata().is_empty());
        assert!(!union.schema.field(0).is_nullable());
        assert!(!agg.schema.field(0).is_nullable());
        Ok(())
    }

    #[test]
    fn propagate_empty_relation_preserves_names_when_first_branch_pruned() -> Result<()> {
        let cm_meta = HashMap::from([("delta.columnMapping.id".to_string(), "1".to_string())]);
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(Schema::new(vec![
                Field::new("target_id", DataType::Utf8, true).with_metadata(cm_meta),
            ]))?),
        });
        let branch1 = table_scan(
            Some("s1"),
            &Schema::new(vec![Field::new("src1", DataType::Utf8, false)]),
            None,
        )?
        .build()?;
        let branch2 = table_scan(
            Some("s2"),
            &Schema::new(vec![Field::new("src2", DataType::Utf8, false)]),
            None,
        )?
        .build()?;

        let union = LogicalPlan::Union(Union::try_new(vec![
            Arc::new(empty),
            Arc::new(branch1),
            Arc::new(branch2),
        ])?);
        let plan = LogicalPlanBuilder::from(union)
            .aggregate(vec![col("target_id")], Vec::<Expr>::new())?
            .build()?;

        let optimized = Optimizer::with_rules(vec![Arc::new(PropagateEmptyRelation::default())])
            .optimize(plan, &OptimizerContext::new(), |_, _| {})?;

        let LogicalPlan::Aggregate(agg) = optimized else {
            return datafusion_common::internal_err!("expected Aggregate");
        };
        let LogicalPlan::Union(union) = agg.input.as_ref() else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert_eq!(union.inputs.len(), 2);
        assert_eq!(union.schema.field(0).name(), "target_id");
        assert_eq!(union.inputs[0].schema().field(0).name(), "target_id");
        assert!(union.schema.field(0).metadata().is_empty());
        Ok(())
    }

    #[test]
    fn propagate_empty_relation_refreshes_union_when_child_union_collapses() -> Result<()> {
        let cm_meta = HashMap::from([("delta.columnMapping.id".to_string(), "1".to_string())]);
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(metadata_schema(cm_meta, true))?),
        });
        let b1 = table_scan(Some("b1"), &metadata_schema(HashMap::new(), false), None)?
            .project(vec![col("b1.id").alias("id"), col("b1.v").alias("v")])?
            .build()?;
        let b2 = table_scan(Some("b2"), &metadata_schema(HashMap::new(), false), None)?
            .project(vec![col("b2.id").alias("id"), col("b2.v").alias("v")])?
            .build()?;
        // An inner 2-branch union turns into a single Projection without changing width,
        // so the outer Union retains stale metadata unless bottom-up propagation updates it.
        let inner = LogicalPlan::Union(Union::try_new(vec![Arc::new(empty), Arc::new(b1)])?);
        let outer = LogicalPlan::Union(Union::try_new(vec![Arc::new(inner), Arc::new(b2)])?);
        assert_eq!(
            outer
                .schema()
                .field(0)
                .metadata()
                .get("delta.columnMapping.id"),
            Some(&"1".to_string())
        );

        let optimized = Optimizer::with_rules(vec![Arc::new(PropagateEmptyRelation::default())])
            .optimize(outer, &OptimizerContext::new(), |_, _| {})?;
        let LogicalPlan::Union(union) = optimized else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert!(union.schema.field(0).metadata().is_empty());
        assert!(!union.schema.field(0).is_nullable());
        Ok(())
    }

    #[test]
    fn optimizer_refreshes_union_above_null_padded_left_join() -> Result<()> {
        let cm_meta = HashMap::from([("delta.columnMapping.id".to_string(), "1".to_string())]);
        let left_scan = table_scan(
            Some("l"),
            &Schema::new(vec![Field::new("k", DataType::Utf8, false)]),
            None,
        )?
        .build()?;
        let empty_right = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from_qualified_schema(
                "r",
                &Schema::new(vec![
                    Field::new("rk", DataType::Utf8, true),
                    Field::new("v", DataType::Int32, true).with_metadata(cm_meta),
                ]),
            )?),
        });
        let join = LogicalPlanBuilder::from(left_scan)
            .join(empty_right, JoinType::Left, (vec!["k"], vec!["rk"]), None)?
            .project(vec![col("k").alias("k"), col("v").alias("v")])?
            .build()?;
        let other = table_scan(
            Some("o"),
            &Schema::new(vec![
                Field::new("k", DataType::Utf8, true),
                Field::new("v", DataType::Int32, true),
            ]),
            None,
        )?
        .project(vec![col("o.k").alias("k"), col("o.v").alias("v")])?
        .build()?;

        let union = LogicalPlan::Union(Union::try_new(vec![Arc::new(join), Arc::new(other)])?);
        assert_eq!(
            union
                .schema()
                .field(1)
                .metadata()
                .get("delta.columnMapping.id"),
            Some(&"1".to_string())
        );

        let optimized = Optimizer::with_rules(vec![
            Arc::new(PropagateEmptyRelation::default()),
            Arc::new(OptimizeProjections::default()),
        ])
        .optimize(union, &OptimizerContext::new(), |_, _| {})?;
        let LogicalPlan::Union(union) = optimized else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert!(union.schema.field(1).metadata().is_empty());
        Ok(())
    }

    #[test]
    fn optimize_projections_reconciles_union_when_child_metadata_changes() -> Result<()> {
        let cm_meta = HashMap::from([("delta.columnMapping.id".to_string(), "1".to_string())]);
        let scan_schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("extra", DataType::Int32, true),
        ]);
        let base_scan = table_scan(Some("t"), &scan_schema, None)?.build()?;
        // Inner projection has clean metadata while outer projection initially carries stale metadata.
        let inner_proj = LogicalPlan::Projection(Projection::try_new(
            vec![col("t.id").alias("id")],
            Arc::new(base_scan),
        )?);
        let stale_schema = Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("id", DataType::Utf8, true).with_metadata(cm_meta),
        ]))?);
        let outer_proj = LogicalPlan::Projection(Projection::try_new_with_schema(
            vec![col("id")],
            Arc::new(inner_proj),
            stale_schema,
        )?);
        let other = table_scan(
            Some("o"),
            &Schema::new(vec![Field::new("id", DataType::Utf8, true)]),
            None,
        )?
        .project(vec![col("o.id").alias("id")])?
        .build()?;

        let union =
            LogicalPlan::Union(Union::try_new(vec![Arc::new(outer_proj), Arc::new(other)])?);
        let plan = LogicalPlanBuilder::from(union)
            .aggregate(vec![col("id")], Vec::<Expr>::new())?
            .build()?;

        let optimized = Optimizer::with_rules(vec![Arc::new(OptimizeProjections::default())])
            .optimize(plan, &OptimizerContext::new().with_max_passes(1), |_, _| {})?;
        let LogicalPlan::Aggregate(agg) = optimized else {
            return datafusion_common::internal_err!("expected Aggregate");
        };
        let LogicalPlan::Union(union) = agg.input.as_ref() else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert!(union.schema.field(0).metadata().is_empty());
        assert!(agg.input.schema().field(0).metadata().is_empty());
        assert!(agg.schema.field(0).metadata().is_empty());
        // Verify idempotency when schemas already match.
        let expected = LogicalPlan::Aggregate(agg);
        let reconciled = reconcile_plan_unions(expected.clone())?;
        assert!(!reconciled.transformed);
        assert_eq!(reconciled.data, expected);
        let reoptimized =
            OptimizeProjections::default().rewrite(expected.clone(), &OptimizerContext::new())?;
        assert_eq!(reoptimized.data, expected);
        let _ = lit(1);
        Ok(())
    }

    #[test]
    fn optimize_unions_reconciles_distinct_union_with_stale_metadata() -> Result<()> {
        let cm_meta = HashMap::from([("delta.columnMapping.id".to_string(), "1".to_string())]);
        let left = table_scan(
            Some("l"),
            &Schema::new(vec![Field::new("id", DataType::Utf8, true)]),
            None,
        )?
        .project(vec![col("l.id").alias("id")])?
        .build()?;
        let right = table_scan(
            Some("r"),
            &Schema::new(vec![Field::new("id", DataType::Utf8, true)]),
            None,
        )?
        .project(vec![col("r.id").alias("id")])?
        .build()?;
        let stale_schema = Arc::new(DFSchema::try_from(Schema::new(vec![
            Field::new("id", DataType::Utf8, true).with_metadata(cm_meta),
        ]))?);
        let union = LogicalPlan::Union(Union {
            inputs: vec![Arc::new(left), Arc::new(right)],
            schema: stale_schema,
        });
        let distinct = LogicalPlan::Distinct(Distinct::All(Arc::new(union)));

        let optimized = Optimizer::with_rules(vec![Arc::new(OptimizeUnions::default())]).optimize(
            distinct,
            &OptimizerContext::new(),
            |_, _| {},
        )?;
        let LogicalPlan::Distinct(Distinct::All(inner)) = optimized else {
            return datafusion_common::internal_err!("expected Distinct::All");
        };
        let LogicalPlan::Union(union) = inner.as_ref() else {
            return datafusion_common::internal_err!("expected Union");
        };
        assert!(union.schema.field(0).metadata().is_empty());
        Ok(())
    }
}
