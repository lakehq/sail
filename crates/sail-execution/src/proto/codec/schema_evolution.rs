// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::physical_expr::PhysicalExpr;
use sail_common_datafusion::schema_evolution::{
    SchemaEvolutionCastColumnExpr, SchemaEvolutionCastMode, SchemaEvolutionDefaultExpr,
    StructFieldMatching,
};
use wire::CastColumnExprNode;

use super::extension::{
    ExprPayload, try_decode_field_ref, try_decode_schema, try_encode_field_ref, try_encode_schema,
    wire,
};

impl ExprPayload for SchemaEvolutionDefaultExpr {
    super::extension::expr_variant!(SchemaEvolutionDefaultExpr, SchemaEvolutionDefault);
    type Payload = wire::SchemaEvolutionDefaultExprNode;
    fn encode_payload(&self) -> Result<Self::Payload> {
        Ok(wire::SchemaEvolutionDefaultExprNode {
            field: try_encode_field_ref(self.field())?,
        })
    }

    fn decode_payload(
        node: Self::Payload,
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if !inputs.is_empty() {
            return plan_err!("SchemaEvolutionDefaultExpr has no inputs");
        }
        Ok(Arc::new(SchemaEvolutionDefaultExpr::try_new(
            try_decode_field_ref(&node.field)?,
        )?))
    }
}

impl ExprPayload for SchemaEvolutionCastColumnExpr {
    super::extension::expr_variant!(SchemaEvolutionCastColumnExpr, SchemaEvolutionCast);
    type Payload = wire::CastColumnExprNode;
    fn encode_payload(&self) -> Result<Self::Payload> {
        try_encode_cast_column_expr(
            self.input_field().as_ref(),
            self.target_field().as_ref(),
            self.matching(),
            self.cast_mode(),
        )
    }

    fn decode_payload(
        node: Self::Payload,
        inputs: &[Arc<dyn PhysicalExpr>],
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let (input, input_field, target_field, matching, cast_mode) =
            try_decode_cast_column_expr(&node, inputs, "SchemaEvolutionCastColumnExpr")?;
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
}

#[expect(clippy::type_complexity)]
fn try_decode_cast_column_expr(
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
        try_decode_struct_field_matching(*struct_field_matching)?,
        try_decode_schema_evolution_cast_mode(*cast_mode)?,
    ))
}

fn try_encode_cast_column_expr(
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
        struct_field_matching: try_encode_struct_field_matching(matching),
        cast_mode: try_encode_schema_evolution_cast_mode(cast_mode),
    })
}

pub(super) fn try_decode_struct_field_matching(mode: i32) -> Result<StructFieldMatching> {
    match wire::StructFieldMatching::try_from(mode)
        .map_err(|_| plan_datafusion_err!("invalid struct field matching mode"))?
    {
        wire::StructFieldMatching::Name => Ok(StructFieldMatching::Name),
        wire::StructFieldMatching::PhysicalName => Ok(StructFieldMatching::PhysicalName),
        wire::StructFieldMatching::FieldId => Ok(StructFieldMatching::FieldId),
        wire::StructFieldMatching::CaseInsensitiveName => {
            Ok(StructFieldMatching::CaseInsensitiveName)
        }
    }
}

pub(super) fn try_encode_struct_field_matching(mode: StructFieldMatching) -> i32 {
    (match mode {
        StructFieldMatching::Name => wire::StructFieldMatching::Name,
        StructFieldMatching::PhysicalName => wire::StructFieldMatching::PhysicalName,
        StructFieldMatching::FieldId => wire::StructFieldMatching::FieldId,
        StructFieldMatching::CaseInsensitiveName => wire::StructFieldMatching::CaseInsensitiveName,
    }) as i32
}

pub(super) fn try_decode_schema_evolution_cast_mode(mode: i32) -> Result<SchemaEvolutionCastMode> {
    match wire::SchemaEvolutionCastMode::try_from(mode)
        .map_err(|_| plan_datafusion_err!("invalid schema evolution cast mode"))?
    {
        wire::SchemaEvolutionCastMode::Parquet => Ok(SchemaEvolutionCastMode::Parquet),
        wire::SchemaEvolutionCastMode::Strict => Ok(SchemaEvolutionCastMode::Strict),
        wire::SchemaEvolutionCastMode::RelaxedTimezone => {
            Ok(SchemaEvolutionCastMode::RelaxedTimezone)
        }
    }
}

pub(super) fn try_encode_schema_evolution_cast_mode(mode: SchemaEvolutionCastMode) -> i32 {
    (match mode {
        SchemaEvolutionCastMode::Parquet => wire::SchemaEvolutionCastMode::Parquet,
        SchemaEvolutionCastMode::Strict => wire::SchemaEvolutionCastMode::Strict,
        SchemaEvolutionCastMode::RelaxedTimezone => wire::SchemaEvolutionCastMode::RelaxedTimezone,
    }) as i32
}
