// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{LambdaExpr, LambdaVariable};
use prost::Message;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionCastMode, SchemaEvolutionDefaultExpr,
    StructFieldMatching,
};
use sail_iceberg::physical_plan::IcebergPartitionTransformExpr;
use sail_iceberg::spec::Transform as IcebergTransform;

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::extended_physical_expr_node::ExprKind;
use crate::plan::r#gen::{
    CastColumnExprNode, ExtendedPhysicalExprNode, IcebergPartitionTransformExprNode,
    LambdaExprNode, LambdaVariableExprNode,
};
use crate::proto::decode::{try_decode_field_ref, try_decode_schema};
use crate::proto::encode::{try_encode_field_ref, try_encode_schema};

impl RemoteExecutionCodec {
    pub(super) fn decode_expr(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let node = ExtendedPhysicalExprNode::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode physical expr: {e}"))?;
        let expr_kind = node
            .expr_kind
            .ok_or_else(|| plan_datafusion_err!("missing physical expr node"))?;
        match expr_kind {
            ExprKind::SchemaEvolutionDefault(node) => {
                if !inputs.is_empty() {
                    return plan_err!("SchemaEvolutionDefaultExpr has no inputs");
                }
                Ok(Arc::new(SchemaEvolutionDefaultExpr::try_new(
                    try_decode_field_ref(&node.field)?,
                )?))
            }
            ExprKind::SchemaEvolutionCast(node) => {
                let (input, input_field, target_field, matching, cast_mode) = self
                    .try_decode_cast_column_expr(&node, inputs, "SchemaEvolutionCastColumnExpr")?;
                let cast = SchemaEvolutionCastColumnExpr::from_parts(
                    input,
                    input_field,
                    target_field,
                    None,
                    matching,
                    cast_mode,
                );
                Ok(Arc::new(cast))
            }
            // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
            ExprKind::Lambda(node) => {
                if inputs.len() != 1 {
                    return plan_err!("LambdaExpr expects exactly one input, got {}", inputs.len());
                }
                Ok(Arc::new(LambdaExpr::try_new(
                    node.params,
                    Arc::clone(&inputs[0]),
                )?))
            }
            ExprKind::LambdaVariable(node) => {
                let field = try_decode_field_ref(&node.field)?;
                let index = usize::try_from(node.index).map_err(|_| {
                    plan_datafusion_err!(
                        "LambdaVariable index {} does not fit in usize",
                        node.index
                    )
                })?;
                Ok(Arc::new(LambdaVariable::new(index, field)))
            }
            ExprKind::IcebergPartitionTransform(node) => {
                if inputs.len() != 1 {
                    return plan_err!(
                        "IcebergPartitionTransformExpr expects exactly one input, got {}",
                        inputs.len()
                    );
                }
                let transform = node
                    .transform
                    .parse::<IcebergTransform>()
                    .map_err(|error| {
                        plan_datafusion_err!(
                            "failed to decode Iceberg partition transform: {error}"
                        )
                    })?;
                if transform == IcebergTransform::Unknown {
                    return plan_err!(
                        "unsupported Iceberg partition transform: {}",
                        node.transform
                    );
                }
                Ok(Arc::new(IcebergPartitionTransformExpr::new(
                    Arc::clone(&inputs[0]),
                    transform,
                )))
            }
            other => plan_err!("Unsupported physical expr node: {other:?}"),
        }
    }

    pub(super) fn encode_expr(
        &self,
        node: &Arc<dyn PhysicalExpr>,
        buf: &mut Vec<u8>,
    ) -> Result<()> {
        // Lambdas are handled in converter.rs, but we leave it here for defensive programming.
        let expr_kind = if let Some(cast) = node.downcast_ref::<SchemaEvolutionCastColumnExpr>() {
            let node = self.try_encode_cast_column_expr(
                cast.input_field().as_ref(),
                cast.target_field().as_ref(),
                cast.matching(),
                cast.cast_mode(),
            )?;
            ExprKind::SchemaEvolutionCast(node)
        } else if let Some(default) = node.downcast_ref::<SchemaEvolutionDefaultExpr>() {
            ExprKind::SchemaEvolutionDefault(r#gen::SchemaEvolutionDefaultExprNode {
                field: try_encode_field_ref(default.field())?,
            })
        } else if let Some(lambda) = node.downcast_ref::<LambdaExpr>() {
            ExprKind::Lambda(LambdaExprNode {
                params: lambda.params().to_vec(),
            })
        } else if let Some(var) = node.downcast_ref::<LambdaVariable>() {
            let index = u32::try_from(var.index()).map_err(|_| {
                plan_datafusion_err!("LambdaVariable index {} does not fit in u32", var.index())
            })?;
            let field = try_encode_field_ref(var.field())?;
            ExprKind::LambdaVariable(LambdaVariableExprNode { index, field })
        } else if let Some(transform) = node.downcast_ref::<IcebergPartitionTransformExpr>() {
            if transform.transform() == IcebergTransform::Unknown {
                return plan_err!("cannot encode unknown Iceberg partition transform");
            }
            ExprKind::IcebergPartitionTransform(IcebergPartitionTransformExprNode {
                transform: transform.transform().to_string(),
            })
        } else {
            return plan_err!("unsupported physical expr extension: {node}");
        };

        let node = ExtendedPhysicalExprNode {
            expr_kind: Some(expr_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode physical expr: {e}"))
    }

    #[expect(clippy::type_complexity)]
    fn try_decode_cast_column_expr(
        &self,
        node: &CastColumnExprNode,
        inputs: &[Arc<dyn PhysicalExpr>],
        expr_name: &str,
    ) -> Result<(
        Arc<dyn PhysicalExpr>,
        Arc<Field>,
        Arc<Field>,
        StructFieldMatching,
        SchemaEvolutionCastMode,
    )> {
        let CastColumnExprNode {
            input_schema,
            target_schema,
            struct_field_matching,
            cast_mode,
        } = node;
        if inputs.len() != 1 {
            return plan_err!(
                "{expr_name} expects exactly one input, got {}",
                inputs.len()
            );
        }

        let input_schema = try_decode_schema(input_schema)?;
        let target_schema = try_decode_schema(target_schema)?;

        let input_field = input_schema
            .fields()
            .first()
            .ok_or_else(|| plan_datafusion_err!("{expr_name} missing input field"))?
            .as_ref()
            .clone();
        let target_field = target_schema
            .fields()
            .first()
            .ok_or_else(|| plan_datafusion_err!("{expr_name} missing target field"))?
            .as_ref()
            .clone();

        Ok((
            inputs[0].clone(),
            Arc::new(input_field),
            Arc::new(target_field),
            Self::try_decode_struct_field_matching(*struct_field_matching)?,
            Self::try_decode_schema_evolution_cast_mode(*cast_mode)?,
        ))
    }

    fn try_encode_cast_column_expr(
        &self,
        input_field: &Field,
        target_field: &Field,
        matching: StructFieldMatching,
        cast_mode: SchemaEvolutionCastMode,
    ) -> Result<CastColumnExprNode> {
        let input_schema = Schema::new(vec![input_field.clone()]);
        let input_schema = try_encode_schema(&input_schema)?;
        let target_schema = Schema::new(vec![target_field.clone()]);
        let target_schema = try_encode_schema(&target_schema)?;
        Ok(CastColumnExprNode {
            input_schema,
            target_schema,
            struct_field_matching: Self::try_encode_struct_field_matching(matching),
            cast_mode: Self::try_encode_schema_evolution_cast_mode(cast_mode),
        })
    }

    pub(super) fn try_decode_struct_field_matching(mode: i32) -> Result<StructFieldMatching> {
        match r#gen::StructFieldMatching::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid struct field matching mode"))?
        {
            r#gen::StructFieldMatching::Name => Ok(StructFieldMatching::Name),
            r#gen::StructFieldMatching::PhysicalName => Ok(StructFieldMatching::PhysicalName),
            r#gen::StructFieldMatching::FieldId => Ok(StructFieldMatching::FieldId),
            r#gen::StructFieldMatching::CaseInsensitiveName => {
                Ok(StructFieldMatching::CaseInsensitiveName)
            }
        }
    }

    pub(super) fn try_encode_struct_field_matching(mode: StructFieldMatching) -> i32 {
        (match mode {
            StructFieldMatching::Name => r#gen::StructFieldMatching::Name,
            StructFieldMatching::PhysicalName => r#gen::StructFieldMatching::PhysicalName,
            StructFieldMatching::FieldId => r#gen::StructFieldMatching::FieldId,
            StructFieldMatching::CaseInsensitiveName => {
                r#gen::StructFieldMatching::CaseInsensitiveName
            }
        }) as i32
    }

    pub(super) fn try_decode_schema_evolution_cast_mode(
        mode: i32,
    ) -> Result<SchemaEvolutionCastMode> {
        match r#gen::SchemaEvolutionCastMode::try_from(mode)
            .map_err(|_| plan_datafusion_err!("invalid schema evolution cast mode"))?
        {
            r#gen::SchemaEvolutionCastMode::Parquet => Ok(SchemaEvolutionCastMode::Parquet),
            r#gen::SchemaEvolutionCastMode::Strict => Ok(SchemaEvolutionCastMode::Strict),
            r#gen::SchemaEvolutionCastMode::RelaxedTimezone => {
                Ok(SchemaEvolutionCastMode::RelaxedTimezone)
            }
        }
    }

    pub(super) fn try_encode_schema_evolution_cast_mode(mode: SchemaEvolutionCastMode) -> i32 {
        (match mode {
            SchemaEvolutionCastMode::Parquet => r#gen::SchemaEvolutionCastMode::Parquet,
            SchemaEvolutionCastMode::Strict => r#gen::SchemaEvolutionCastMode::Strict,
            SchemaEvolutionCastMode::RelaxedTimezone => {
                r#gen::SchemaEvolutionCastMode::RelaxedTimezone
            }
        }) as i32
    }
}
