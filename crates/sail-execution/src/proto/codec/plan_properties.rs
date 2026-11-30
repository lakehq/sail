// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{Constraint, Constraints, Result, plan_datafusion_err, plan_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::equivalence::{EquivalenceClass, EquivalenceGroup};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::scalar_subquery::ScalarSubqueryExpr;
use datafusion::physical_expr::{
    AcrossPartitions, ConstExpr, EquivalenceProperties, LexOrdering, Partitioning, PhysicalExpr,
};
use datafusion_proto::physical_plan::from_proto::{
    parse_physical_sort_exprs, parse_protobuf_partitioning,
};
use datafusion_proto::physical_plan::to_proto::{
    serialize_partitioning, serialize_physical_sort_exprs,
};
use datafusion_proto::physical_plan::{PhysicalPlanDecodeContext, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::PhysicalSortExprNode;
use sail_physical_plan::range_split::RangeSampleOptions;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::proto::decode::{
    try_decode_message, try_decode_physical_expr_with_converter, try_decode_schema,
};
use crate::proto::encode::{
    try_encode_message, try_encode_physical_expr_with_converter, try_encode_schema,
};

impl RemoteExecutionCodec {
    pub(super) fn try_decode_projection(&self, projection: &[u64]) -> Result<Vec<usize>> {
        let projection = projection
            .iter()
            .map(|x| {
                usize::try_from(*x)
                    .map_err(|_| plan_datafusion_err!("failed to decode projection index: {x}"))
            })
            .collect::<Result<_>>()?;
        Ok(projection)
    }

    pub(super) fn try_encode_projection(&self, projection: &[usize]) -> Result<Vec<u64>> {
        let projection = projection
            .iter()
            .map(|x| {
                u64::try_from(*x)
                    .map_err(|_| plan_datafusion_err!("failed to encode projection index: {x}"))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(projection)
    }

    pub(super) fn try_decode_physical_projection_exprs(
        &self,
        projection: &[r#gen::PhysicalProjectionExpr],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Option<ProjectionExprs>> {
        if projection.is_empty() {
            return Ok(None);
        }
        projection
            .iter()
            .map(|projection| {
                Ok(ProjectionExpr::new(
                    try_decode_physical_expr_with_converter(
                        ctx,
                        self,
                        proto_converter,
                        &projection.expression,
                        schema,
                    )?,
                    projection.alias.clone(),
                ))
            })
            .collect::<Result<Vec<_>>>()
            .map(ProjectionExprs::new)
            .map(Some)
    }

    pub(super) fn try_encode_physical_projection_exprs(
        &self,
        projection: Option<&ProjectionExprs>,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<r#gen::PhysicalProjectionExpr>> {
        projection
            .into_iter()
            .flat_map(ProjectionExprs::iter)
            .map(|projection| {
                Ok(r#gen::PhysicalProjectionExpr {
                    expression: try_encode_physical_expr_with_converter(
                        self,
                        proto_converter,
                        &projection.expr,
                    )?,
                    alias: projection.alias.clone(),
                })
            })
            .collect()
    }

    pub(super) fn try_decode_lex_ordering(
        &self,
        lex_ordering: &r#gen::LexOrdering,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<LexOrdering> {
        let lex_ordering: Vec<PhysicalSortExprNode> = lex_ordering
            .values
            .iter()
            .map(|x| try_decode_message(x))
            .collect::<Result<_>>()?;
        let lex_ordering = LexOrdering::new(
            parse_physical_sort_exprs(
                &lex_ordering,
                &PhysicalPlanDecodeContext::new(ctx, self),
                schema,
                proto_converter,
            )
            .map_err(|e| plan_datafusion_err!("failed to decode lex ordering: {e}"))?,
        );
        match lex_ordering {
            Some(lex_ordering) => Ok(lex_ordering),
            None => plan_err!("failed to decode lex ordering: invalid sort expressions"),
        }
    }

    pub(super) fn try_encode_lex_ordering(
        &self,
        lex_ordering: &LexOrdering,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::LexOrdering> {
        let lex_ordering =
            serialize_physical_sort_exprs(lex_ordering.to_vec(), self, proto_converter)?;
        let lex_ordering = lex_ordering
            .into_iter()
            .map(try_encode_message)
            .collect::<Result<_>>()?;
        Ok(r#gen::LexOrdering {
            values: lex_ordering,
        })
    }

    pub(super) fn try_decode_lex_orderings(
        &self,
        lex_orderings: &[r#gen::LexOrdering],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<LexOrdering>> {
        let mut result: Vec<LexOrdering> = vec![];
        for lex_ordering in lex_orderings {
            let lex_ordering =
                self.try_decode_lex_ordering(lex_ordering, schema, ctx, proto_converter)?;
            result.push(lex_ordering);
        }
        Ok(result)
    }

    pub(super) fn try_encode_lex_orderings(
        &self,
        lex_orderings: &[LexOrdering],
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<r#gen::LexOrdering>> {
        let mut result = vec![];
        for lex_ordering in lex_orderings {
            let lex_ordering = self.try_encode_lex_ordering(lex_ordering, proto_converter)?;
            result.push(lex_ordering)
        }
        Ok(result)
    }

    fn try_decode_constraint(&self, constraint: &r#gen::Constraint) -> Result<Constraint> {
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

    fn try_encode_constraint(&self, constraint: &Constraint) -> Result<r#gen::Constraint> {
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
        &self,
        class: &r#gen::EquivalenceClass,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<EquivalenceClass> {
        let r#gen::EquivalenceClass { exprs } = class;
        let exprs = exprs
            .iter()
            .map(|expr| {
                try_decode_physical_expr_with_converter(ctx, self, proto_converter, expr, schema)
            })
            .collect::<Result<Vec<_>>>()?;
        // The constants are set by the equivalence properties, so we do nothing here.
        Ok(EquivalenceClass::new(exprs))
    }

    fn try_encode_equivalence_class(
        &self,
        class: &EquivalenceClass,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceClass> {
        let exprs = class
            .iter()
            .filter(|expr| !uses_stage_scalar(expr))
            .map(|expr| try_encode_physical_expr_with_converter(self, proto_converter, expr))
            .collect::<Result<Vec<_>>>()?;
        Ok(r#gen::EquivalenceClass { exprs })
    }

    fn try_decode_constant_expression(
        &self,
        const_expr: &r#gen::ConstantExpr,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<ConstExpr> {
        let r#gen::ConstantExpr {
            expr,
            across_partitions,
        } = const_expr;
        let expr =
            try_decode_physical_expr_with_converter(ctx, self, proto_converter, expr, schema)?;
        let across_partitions = match across_partitions {
            Some(x) => self.try_decode_constant_across_partitions(x)?,
            None => return plan_err!("missing constant expression across partitions"),
        };
        Ok(ConstExpr::new(expr, across_partitions))
    }

    fn try_encode_constant_expression(
        &self,
        const_expr: &ConstExpr,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::ConstantExpr> {
        let expr =
            try_encode_physical_expr_with_converter(self, proto_converter, &const_expr.expr)?;
        let across_partitions =
            self.try_encode_constant_across_partitions(&const_expr.across_partitions)?;
        Ok(r#gen::ConstantExpr {
            expr,
            across_partitions: Some(across_partitions),
        })
    }

    fn try_decode_constant_across_partitions(
        &self,
        constant: &r#gen::ConstantAcrossPartitions,
    ) -> Result<AcrossPartitions> {
        let r#gen::ConstantAcrossPartitions { kind: Some(kind) } = constant else {
            return plan_err!("missing constant across partitions kind");
        };
        match kind {
            r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value }) => {
                let value = value
                    .as_ref()
                    .map(|x| self.try_decode_scalar_value(x))
                    .transpose()?;
                Ok(AcrossPartitions::Uniform(value))
            }
            r#gen::constant_across_partitions::Kind::Heterogeneous(
                r#gen::HeterogeneousConstant {},
            ) => Ok(AcrossPartitions::Heterogeneous),
        }
    }

    fn try_encode_constant_across_partitions(
        &self,
        constant: &AcrossPartitions,
    ) -> Result<r#gen::ConstantAcrossPartitions> {
        let kind = match constant {
            AcrossPartitions::Uniform(value) => {
                let value = value
                    .as_ref()
                    .map(|x| self.try_encode_scalar_value(x))
                    .transpose()?;
                r#gen::constant_across_partitions::Kind::Uniform(r#gen::UniformConstant { value })
            }
            AcrossPartitions::Heterogeneous => {
                r#gen::constant_across_partitions::Kind::Heterogeneous(
                    r#gen::HeterogeneousConstant {},
                )
            }
        };
        Ok(r#gen::ConstantAcrossPartitions { kind: Some(kind) })
    }

    fn try_decode_equivalence_group(
        &self,
        eq_group: &r#gen::EquivalenceGroup,
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<EquivalenceGroup> {
        let r#gen::EquivalenceGroup { classes } = eq_group;
        let classes = classes
            .iter()
            .map(|class| self.try_decode_equivalence_class(class, schema, ctx, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        Ok(EquivalenceGroup::new(classes))
    }

    fn try_encode_equivalence_group(
        &self,
        eq_group: &EquivalenceGroup,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceGroup> {
        let classes = eq_group
            .iter()
            .map(|class| self.try_encode_equivalence_class(class, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let classes = classes
            .into_iter()
            .filter(|class| !class.exprs.is_empty())
            .collect();
        Ok(r#gen::EquivalenceGroup { classes })
    }

    pub(super) fn try_decode_equivalence_properties(
        &self,
        eq_properties: &r#gen::EquivalenceProperties,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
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
            Some(x) => self.try_decode_equivalence_group(x, &schema, ctx, proto_converter)?,
            None => return plan_err!("missing equivalence group"),
        };
        let constants = constants
            .iter()
            .map(|x| self.try_decode_constant_expression(x, &schema, ctx, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let orderings = self.try_decode_lex_orderings(orderings, &schema, ctx, proto_converter)?;
        let constraints = constraints
            .iter()
            .map(|x| self.try_decode_constraint(x))
            .collect::<Result<Vec<_>>>()?;
        let mut eq_properties =
            EquivalenceProperties::new_with_orderings(Arc::new(schema), orderings)
                .with_constraints(Constraints::new_unverified(constraints));
        eq_properties.add_equivalence_group(eq_group)?;
        eq_properties.add_constants(constants)?;
        Ok(eq_properties)
    }

    pub(super) fn try_encode_equivalence_properties(
        &self,
        eq_properties: &EquivalenceProperties,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<r#gen::EquivalenceProperties> {
        let schema = try_encode_schema(eq_properties.schema().as_ref())?;
        let eq_group =
            self.try_encode_equivalence_group(eq_properties.eq_group(), proto_converter)?;
        let constants = eq_properties
            .constants()
            .iter()
            .filter(|constant| !uses_stage_scalar(&constant.expr))
            .map(|x| self.try_encode_constant_expression(x, proto_converter))
            .collect::<Result<Vec<_>>>()?;
        let orderings = eq_properties
            .oeq_class()
            .iter()
            .filter(|ordering| !ordering.iter().any(|expr| uses_stage_scalar(&expr.expr)))
            .map(|ordering| self.try_encode_lex_ordering(ordering, proto_converter))
            .collect::<Result<_>>()?;
        let constraints = eq_properties
            .constraints()
            .iter()
            .map(|x| self.try_encode_constraint(x))
            .collect::<Result<Vec<_>>>()?;
        Ok(r#gen::EquivalenceProperties {
            eq_group: Some(eq_group),
            constants,
            orderings,
            constraints,
            schema,
        })
    }

    pub(super) fn try_decode_partitioning(
        &self,
        buf: &[u8],
        schema: &Schema,
        ctx: &TaskContext,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Partitioning> {
        let partitioning = try_decode_message(buf)?;
        parse_protobuf_partitioning(
            Some(&partitioning),
            &PhysicalPlanDecodeContext::new(ctx, self),
            schema,
            proto_converter,
        )?
        .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
    }

    pub(super) fn try_encode_partitioning(
        &self,
        partitioning: &Partitioning,
        proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Vec<u8>> {
        let partitioning = serialize_partitioning(partitioning, self, proto_converter)?;
        try_encode_message(partitioning)
    }
}

/// Stage metadata can infer constants from scalar predicates in the producer.
/// The consumer receives the materialized rows and has no access to that scalar scope.
pub(super) fn uses_stage_scalar(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.exists(|part| Ok(part.is::<ScalarSubqueryExpr>()))
        .unwrap_or(true)
}

pub(super) fn encode_range_sample_options(
    options: &RangeSampleOptions,
) -> r#gen::RangeSampleOptions {
    r#gen::RangeSampleOptions {
        sort_options: options
            .sort_options
            .iter()
            .map(|x| r#gen::SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: options.num_partitions as u64,
        sample_size: options.sample_size,
        partition_sample_size: options.partition_sample_size as u64,
    }
}

pub(super) fn decode_range_sample_options(
    options: Option<r#gen::RangeSampleOptions>,
) -> Result<RangeSampleOptions> {
    let Some(options) = options else {
        return plan_err!("range sample options are missing");
    };
    Ok(RangeSampleOptions {
        sort_options: options
            .sort_options
            .into_iter()
            .map(|x| SortOptions {
                descending: x.descending,
                nulls_first: x.nulls_first,
            })
            .collect(),
        num_partitions: usize::try_from(options.num_partitions)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
        sample_size: options.sample_size,
        partition_sample_size: usize::try_from(options.partition_sample_size)
            .map_err(|e| plan_datafusion_err!("{e}"))?,
    })
}
