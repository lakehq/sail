// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Constraint, Constraints, Result, plan_err};
use datafusion::physical_expr::equivalence::{EquivalenceClass, EquivalenceGroup};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{
    AcrossPartitions, ConstExpr, EquivalenceProperties, Partitioning, PhysicalExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties};

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, PlanPayload, decode_expr, encode_expr,
    try_decode_schema, try_encode_schema,
};
use super::plan_properties::{
    try_decode_lex_orderings, try_decode_partitioning, try_encode_lex_ordering,
    try_encode_partitioning,
};
use super::values::{try_decode_scalar_value, try_encode_scalar_value};
use crate::plan::{StageInputExec, r#gen};

fn try_decode_constraint(constraint: &r#gen::Constraint) -> Result<Constraint> {
    let r#gen::Constraint { kind: Some(kind) } = constraint else {
        return plan_err!("missing constraint kind");
    };
    match kind {
        r#gen::constraint::Kind::PrimaryKey(r#gen::PrimaryKeyConstraint { indices }) => {
            let indices = indices.iter().map(|x| *x as usize).collect();
            Ok(Constraint::PrimaryKey(indices))
        }
        r#gen::constraint::Kind::Unique(r#gen::UniqueConstraint { indices }) => {
            let indices = indices.iter().map(|x| *x as usize).collect();
            Ok(Constraint::Unique(indices))
        }
    }
}

fn try_encode_constraint(constraint: &Constraint) -> Result<r#gen::Constraint> {
    let kind = match constraint {
        Constraint::PrimaryKey(indices) => {
            let indices = indices.iter().map(|x| *x as u64).collect();
            r#gen::constraint::Kind::PrimaryKey(r#gen::PrimaryKeyConstraint { indices })
        }
        Constraint::Unique(indices) => {
            let indices = indices.iter().map(|x| *x as u64).collect();
            r#gen::constraint::Kind::Unique(r#gen::UniqueConstraint { indices })
        }
    };
    Ok(r#gen::Constraint { kind: Some(kind) })
}

fn try_decode_equivalence_class(
    class: &r#gen::EquivalenceClass,
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<EquivalenceClass> {
    let r#gen::EquivalenceClass { exprs } = class;
    let exprs = exprs
        .iter()
        .map(|expr| decode_expr(ctx, expr, schema))
        .collect::<Result<Vec<_>>>()?;
    // The constants are set by the equivalence properties, so we do nothing here.
    Ok(EquivalenceClass::new(exprs))
}

fn try_encode_equivalence_class(
    class: &EquivalenceClass,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<r#gen::EquivalenceClass> {
    let exprs = class
        .iter()
        .filter(|expr| !uses_stage_scalar(expr))
        .map(|expr| encode_expr(ctx, expr))
        .collect::<Result<Vec<_>>>()?;
    Ok(r#gen::EquivalenceClass { exprs })
}

fn try_decode_constant_expression(
    const_expr: &r#gen::ConstantExpr,
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<ConstExpr> {
    let r#gen::ConstantExpr {
        expr,
        across_partitions,
    } = const_expr;
    let expr = decode_expr(ctx, expr, schema)?;
    let across_partitions = match across_partitions {
        Some(x) => try_decode_constant_across_partitions(x)?,
        None => return plan_err!("missing constant expression across partitions"),
    };
    Ok(ConstExpr::new(expr, across_partitions))
}

fn try_encode_constant_expression(
    const_expr: &ConstExpr,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<r#gen::ConstantExpr> {
    let expr = encode_expr(ctx, &const_expr.expr)?;
    let across_partitions = try_encode_constant_across_partitions(&const_expr.across_partitions)?;
    Ok(r#gen::ConstantExpr {
        expr,
        across_partitions: Some(across_partitions),
    })
}

fn try_decode_constant_across_partitions(
    constant: &r#gen::ConstantAcrossPartitions,
) -> Result<AcrossPartitions> {
    let r#gen::ConstantAcrossPartitions { kind: Some(kind) } = constant else {
        return plan_err!("missing constant across partitions kind");
    };
    match kind {
        r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value }) => {
            let value = value
                .as_ref()
                .map(|x| try_decode_scalar_value(x))
                .transpose()?;
            Ok(AcrossPartitions::Uniform(value))
        }
        r#gen::constant_across_partitions::Kind::Heterogeneous(r#gen::HeterogeneousConstant {}) => {
            Ok(AcrossPartitions::Heterogeneous)
        }
    }
}

fn try_encode_constant_across_partitions(
    constant: &AcrossPartitions,
) -> Result<r#gen::ConstantAcrossPartitions> {
    let kind = match constant {
        AcrossPartitions::Uniform(value) => {
            let value = value.as_ref().map(try_encode_scalar_value).transpose()?;
            r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value })
        }
        AcrossPartitions::Heterogeneous => {
            r#gen::constant_across_partitions::Kind::Heterogeneous(r#gen::HeterogeneousConstant {})
        }
    };
    Ok(r#gen::ConstantAcrossPartitions { kind: Some(kind) })
}

fn try_decode_equivalence_group(
    eq_group: &r#gen::EquivalenceGroup,
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<EquivalenceGroup> {
    let r#gen::EquivalenceGroup { classes } = eq_group;
    let classes = classes
        .iter()
        .map(|class| try_decode_equivalence_class(class, schema, ctx))
        .collect::<Result<Vec<_>>>()?;
    Ok(EquivalenceGroup::new(classes))
}

fn try_encode_equivalence_group(
    eq_group: &EquivalenceGroup,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<r#gen::EquivalenceGroup> {
    let classes = eq_group
        .iter()
        .map(|class| try_encode_equivalence_class(class, ctx))
        .collect::<Result<Vec<_>>>()?;
    let classes = classes
        .into_iter()
        .filter(|class| !class.exprs.is_empty())
        .collect();
    Ok(r#gen::EquivalenceGroup { classes })
}

fn try_decode_equivalence_properties(
    eq_properties: &r#gen::EquivalenceProperties,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<EquivalenceProperties> {
    let r#gen::EquivalenceProperties {
        eq_group,
        constants,
        orderings,
        constraints,
        schema,
    } = eq_properties;
    let schema = try_decode_schema(schema)?;
    let eq_group = match eq_group {
        Some(x) => try_decode_equivalence_group(x, &schema, ctx)?,
        None => return plan_err!("missing equivalence group"),
    };
    let constants = constants
        .iter()
        .map(|x| try_decode_constant_expression(x, &schema, ctx))
        .collect::<Result<Vec<_>>>()?;
    let orderings = try_decode_lex_orderings(orderings, &schema, ctx)?;
    let constraints = constraints
        .iter()
        .map(try_decode_constraint)
        .collect::<Result<Vec<_>>>()?;
    let mut eq_properties = EquivalenceProperties::new_with_orderings(Arc::new(schema), orderings)
        .with_constraints(Constraints::new_unverified(constraints));
    eq_properties.add_equivalence_group(eq_group)?;
    eq_properties.add_constants(constants)?;
    Ok(eq_properties)
}

fn try_encode_equivalence_properties(
    eq_properties: &EquivalenceProperties,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<r#gen::EquivalenceProperties> {
    let schema = try_encode_schema(eq_properties.schema().as_ref())?;
    let eq_group = try_encode_equivalence_group(eq_properties.eq_group(), ctx)?;
    let constants = eq_properties
        .constants()
        .iter()
        .filter(|constant| !uses_stage_scalar(&constant.expr))
        .map(|x| try_encode_constant_expression(x, ctx))
        .collect::<Result<Vec<_>>>()?;
    let orderings = eq_properties
        .oeq_class()
        .iter()
        .filter(|ordering| !ordering.iter().any(|expr| uses_stage_scalar(&expr.expr)))
        .map(|ordering| try_encode_lex_ordering(ordering, ctx))
        .collect::<Result<_>>()?;
    let constraints = eq_properties
        .constraints()
        .iter()
        .map(try_encode_constraint)
        .collect::<Result<Vec<_>>>()?;
    Ok(r#gen::EquivalenceProperties {
        eq_group: Some(eq_group),
        constants,
        orderings,
        constraints,
        schema,
    })
}

/// A stage consumer cannot resolve scalar predicates evaluated on the producer.
fn uses_stage_scalar(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|part| Ok(part.is::<ScalarSubqueryExpr>()))
        .unwrap_or(true)
}

impl PlanPayload for StageInputExec<usize> {
    super::extension::plan_variant!(StageInputExec, StageInput);
    type Payload = r#gen::StageInputExecNode;
    fn encode_payload(&self, ctx: &ExecutionPlanEncodeCtx<'_>) -> Result<Self::Payload> {
        let eq_properties =
            try_encode_equivalence_properties(self.properties().equivalence_properties(), ctx)?;
        let partitioning = self.properties().output_partitioning();
        let partitioning = match partitioning {
            Partitioning::Hash(exprs, count) if exprs.iter().any(uses_stage_scalar) => {
                try_encode_partitioning(&Partitioning::UnknownPartitioning(*count), ctx)?
            }
            _ => try_encode_partitioning(partitioning, ctx)?,
        };
        let bounded = match self.properties().boundedness {
            Boundedness::Bounded => true,
            Boundedness::Unbounded {
                requires_infinite_memory: _,
            } => false,
        };
        Ok(r#gen::StageInputExecNode {
            input: *self.input() as u64,
            eq_properties: Some(eq_properties),
            partitioning,
            bounded,
        })
    }

    fn decode_payload(
        payload: Self::Payload,
        ctx: &ExecutionPlanDecodeCtx<'_>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let r#gen::StageInputExecNode {
            input,
            eq_properties,
            partitioning,
            bounded,
        } = payload;
        let eq_properties = match eq_properties {
            Some(x) => try_decode_equivalence_properties(&x, ctx)?,
            None => return plan_err!("no equivalence properties found for stage input"),
        };
        let partitioning = try_decode_partitioning(&partitioning, eq_properties.schema(), ctx)?;
        let boundedness = if bounded {
            Boundedness::Bounded
        } else {
            Boundedness::Unbounded {
                requires_infinite_memory: false,
            }
        };
        let properties = Arc::new(PlanProperties::new(
            eq_properties,
            partitioning,
            EmissionType::Both,
            boundedness,
        ));
        let node = StageInputExec::new(input as usize, properties);
        Ok(Arc::new(node))
    }
}
