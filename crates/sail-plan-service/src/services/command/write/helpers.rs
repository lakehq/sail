// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::prelude::SessionContext;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    LakeSource, LakeWriteCapabilities, LakeWriteDistribution, LakeWritePublication,
    LakeWriteRequirements, WriteOutputKind,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    CommandEffects, CommandPhysicalRequirements, ExpressionId, ExpressionKind, PlanGraph,
    SymbolTable, WriteDistribution, WritePublication, WriteSortRequirement,
};

use crate::error::PlanServiceResult;

pub(crate) fn lake_source_for_format(
    context: &SessionContext,
    format: &str,
) -> Option<Arc<dyn LakeSource>> {
    context
        .extension::<DataSourceRegistry>()
        .ok()
        .and_then(|reg| reg.get_lake_source(&format.to_ascii_lowercase()).ok())
}

pub(crate) fn lake_write_capabilities(
    context: &SessionContext,
    format: &str,
) -> LakeWriteCapabilities {
    lake_source_for_format(context, format)
        .map(|src| src.write_capabilities())
        .unwrap_or_default()
}

pub(crate) fn is_lakehouse_format(context: &SessionContext, format: &str) -> bool {
    lake_source_for_format(context, format).is_some()
}

pub(crate) fn lake_output_schema(
    context: &SessionContext,
    format: &str,
    kind: WriteOutputKind,
) -> Arc<Schema> {
    lake_source_for_format(context, format)
        .map(|src| src.write_output_schema(kind))
        .unwrap_or_else(|| Arc::new(Schema::empty()))
}

pub(crate) fn physical_requirements_from_lake(
    requirements: &LakeWriteRequirements,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<CommandPhysicalRequirements> {
    let mut required_ordering = Vec::with_capacity(requirements.required_ordering.len());
    for key in &requirements.required_ordering {
        required_ordering.push(WriteSortRequirement {
            column: symbols
                .intern(&key.column)
                .map_err(PlanBackendError::from)?,
            descending: key.descending,
            nulls_first: key.nulls_first,
        });
    }
    let required_distribution = match &requirements.required_distribution {
        LakeWriteDistribution::Unspecified => WriteDistribution::Unspecified,
        LakeWriteDistribution::SinglePartition => WriteDistribution::SinglePartition,
        LakeWriteDistribution::HashPartitioned(cols) => {
            let mut syms = Vec::with_capacity(cols.len());
            for col in cols {
                syms.push(symbols.intern(col).map_err(PlanBackendError::from)?);
            }
            WriteDistribution::HashPartitioned(syms)
        }
    };
    let publication = match requirements.publication {
        LakeWritePublication::Direct => WritePublication::Direct,
        LakeWritePublication::Atomic => WritePublication::Atomic,
        LakeWritePublication::Staged => WritePublication::Staged,
        LakeWritePublication::InPlaceReplace => WritePublication::InPlaceReplace,
    };
    let extra_effects = CommandEffects {
        session: requirements.extra_effects.session,
        catalog: requirements.extra_effects.catalog,
        data: requirements.extra_effects.data,
        external: requirements.extra_effects.external,
    };
    Ok(CommandPhysicalRequirements {
        required_ordering,
        required_distribution,
        publication,
        extra_effects,
    })
}

pub(crate) fn is_expression_volatile(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .and_then(|expr| expr.properties.as_ready())
        .is_some_and(|props| props.volatile)
}

pub(crate) fn has_expression_subquery(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            match expr.kind {
                ExpressionKind::ScalarSubquery { .. }
                | ExpressionKind::Exists { .. }
                | ExpressionKind::InSubquery { .. } => return true,
                _ => expr.push_children(&mut stack),
            }
        }
    }
    false
}

pub(crate) fn is_default_expression(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    graph
        .expression(expr_id)
        .is_some_and(|e| matches!(e.kind, ExpressionKind::DefaultColumnValue))
}

pub(crate) fn has_default_expression(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visited = vec![false; graph.expressions().len()];
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(expr) = graph.expression(id) {
            if matches!(expr.kind, ExpressionKind::DefaultColumnValue) {
                return true;
            }
            expr.push_children(&mut stack);
        }
    }
    false
}
