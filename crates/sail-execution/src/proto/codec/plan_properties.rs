// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::Schema;
use datafusion::common::{Result, plan_datafusion_err};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{LexOrdering, Partitioning, PhysicalSortExpr};
use prost::Message;

use super::extension::{
    ExecutionPlanDecodeCtx, ExecutionPlanEncodeCtx, decode_expr, decode_message, encode_expr, wire,
};

pub(super) fn try_decode_physical_projection_exprs(
    projection: &[wire::PhysicalProjectionExpr],
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<Option<ProjectionExprs>> {
    if projection.is_empty() {
        return Ok(None);
    }
    projection
        .iter()
        .map(|projection| {
            Ok(ProjectionExpr::new(
                decode_expr(ctx, &projection.expression, schema)?,
                projection.alias.clone(),
            ))
        })
        .collect::<Result<Vec<_>>>()
        .map(ProjectionExprs::new)
        .map(Some)
}

pub(super) fn try_encode_physical_projection_exprs(
    projection: Option<&ProjectionExprs>,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<Vec<wire::PhysicalProjectionExpr>> {
    projection
        .into_iter()
        .flat_map(ProjectionExprs::iter)
        .map(|projection| {
            Ok(wire::PhysicalProjectionExpr {
                expression: encode_expr(ctx, &projection.expr)?,
                alias: projection.alias.clone(),
            })
        })
        .collect()
}

pub(super) fn try_encode_lex_ordering(
    ordering: &LexOrdering,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<wire::LexOrdering> {
    let values = ordering
        .iter()
        .map(|expr| Ok(expr.try_to_proto(&ctx.expr_ctx())?.encode_to_vec()))
        .collect::<Result<_>>()?;
    Ok(wire::LexOrdering { values })
}

pub(super) fn try_decode_lex_ordering(
    ordering: &wire::LexOrdering,
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<LexOrdering> {
    let exprs = ordering
        .values
        .iter()
        .map(|buf| PhysicalSortExpr::try_from_proto(&decode_message(buf)?, &ctx.expr_ctx(schema)))
        .collect::<Result<Vec<_>>>()?;
    LexOrdering::new(exprs).ok_or_else(|| plan_datafusion_err!("invalid empty lex ordering"))
}

pub(super) fn try_encode_partitioning(
    partitioning: &Partitioning,
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<Vec<u8>> {
    Ok(partitioning.try_to_proto(&ctx.expr_ctx())?.encode_to_vec())
}

pub(super) fn try_decode_partitioning(
    buf: &[u8],
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<Partitioning> {
    Partitioning::try_from_proto(&decode_message(buf)?, &ctx.expr_ctx(schema))?
        .ok_or_else(|| plan_datafusion_err!("no partitioning found"))
}

pub(super) fn try_decode_lex_orderings(
    values: &[wire::LexOrdering],
    schema: &Schema,
    ctx: &ExecutionPlanDecodeCtx<'_>,
) -> Result<Vec<LexOrdering>> {
    values
        .iter()
        .map(|x| try_decode_lex_ordering(x, schema, ctx))
        .collect()
}

pub(super) fn try_encode_lex_orderings(
    values: &[LexOrdering],
    ctx: &ExecutionPlanEncodeCtx<'_>,
) -> Result<Vec<wire::LexOrdering>> {
    values
        .iter()
        .map(|x| try_encode_lex_ordering(x, ctx))
        .collect()
}
