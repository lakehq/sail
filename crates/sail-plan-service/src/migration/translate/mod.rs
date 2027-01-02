// SPDX-License-Identifier: Apache-2.0

mod data_type;
mod expression;
mod helpers;
mod literal;
mod plan;

use sail_common::spec;
use sail_common_datafusion::data_type::DataTypeResolver;
use sail_plan_core::graph::{
    DataType, DataTypeId, Expression, ExpressionId, Metadata, MetadataEntry, Origin, PlanContext,
    PlanGraph, Relation, RelationId, SiteId, SourceOption, SymbolId,
};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::data_type::data_type_resolver_for_context;
pub(crate) use crate::migration::translate::data_type::{
    spec_data_type_to_arrow, spec_field_to_arrow,
};
pub(crate) use crate::migration::translate::helpers::{
    convert_host_inline_udf, convert_host_table_udf,
};
use crate::operation::CatalogLookupState;

/// Translates a `sail_common::spec::Plan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn translate_plan(
    plan: &spec::Plan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let mut catalog_state = CatalogLookupState::new();
    translate_plan_for_operation(plan, context, &mut catalog_state)
}

/// Translates a `sail_common::spec::Plan` into a raw `PlanGraph` and `OriginMap`, registering
/// operation-wide opaque payloads (inline UDFs, local relations, commands, extensions, table
/// functions) directly in `catalog_state`.
pub fn translate_plan_for_operation(
    plan: &spec::Plan,
    context: PlanContext,
    catalog_state: &mut CatalogLookupState,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let mut translator = SpecTranslator {
        graph: PlanGraph::from_empty(context, false, Origin::none()),
        origins: OriginMap::new(),
        catalog_state,
        next_lambda_id: 0,
    };
    match plan {
        spec::Plan::Query(query) => {
            let root = translator.translate_query(query)?;
            translator
                .graph
                .set_relation_root(root)
                .map_err(|e| PlanServiceError::from_plan_error(e, &translator.origins))?;
        }
        spec::Plan::Command(command) => {
            translator.translate_command(command)?;
        }
    }
    Ok((translator.graph, translator.origins))
}

/// Translates a `sail_common::spec::QueryPlan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn translate_query(
    query: &spec::QueryPlan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    translate_plan(&spec::Plan::Query(query.clone()), context)
}

/// Translates a standalone `spec::Expr` directly into an existing `PlanGraph`, registering any
/// opaque inline UDFs or nested relations in `catalog_state`.
pub(crate) fn translate_expression_into_graph(
    graph: PlanGraph,
    origins: OriginMap,
    catalog_state: &mut CatalogLookupState,
    expr: &spec::Expr,
    plan_id: Option<i64>,
) -> PlanServiceResult<(PlanGraph, OriginMap, ExpressionId)> {
    let mut translator = SpecTranslator {
        graph,
        origins,
        catalog_state,
        next_lambda_id: 0,
    };
    let expr_id = translator.translate_expression(expr, plan_id)?;
    Ok((translator.graph, translator.origins, expr_id))
}

pub(crate) struct SpecTranslator<'a> {
    pub(crate) graph: PlanGraph,
    pub(crate) origins: OriginMap,
    pub(crate) catalog_state: &'a mut CatalogLookupState,
    pub(crate) next_lambda_id: u32,
}

impl SpecTranslator<'_> {
    pub(crate) fn intern(&mut self, value: &str) -> PlanServiceResult<SymbolId> {
        self.graph
            .intern_symbol(value)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    pub(crate) fn intern_object_name(
        &mut self,
        name: &spec::ObjectName,
    ) -> PlanServiceResult<Vec<SymbolId>> {
        name.parts()
            .iter()
            .map(|part| self.intern(part.as_ref()))
            .collect()
    }

    pub(crate) fn add_data_type(&mut self, data_type: DataType) -> PlanServiceResult<DataTypeId> {
        self.graph
            .add_data_type(data_type)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    pub(crate) fn add_relation(&mut self, relation: Relation) -> PlanServiceResult<RelationId> {
        self.graph
            .add_relation_detached(relation)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    pub(crate) fn add_expression(
        &mut self,
        expression: Expression,
    ) -> PlanServiceResult<ExpressionId> {
        self.graph
            .add_expression(expression)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    pub(crate) fn alloc_site(&mut self) -> PlanServiceResult<SiteId> {
        self.graph
            .allocate_site_id()
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    pub(crate) fn data_type_resolver(&self) -> DataTypeResolver {
        data_type_resolver_for_context(self.graph.context(), false)
    }

    pub(crate) fn translate_source_options(
        &mut self,
        options: &[(String, String)],
    ) -> PlanServiceResult<Vec<SourceOption>> {
        options
            .iter()
            .map(|(key, value)| {
                Ok(SourceOption {
                    key: self.intern(key)?,
                    value: self.intern(value)?,
                })
            })
            .collect()
    }

    pub(crate) fn translate_metadata_pairs(
        &mut self,
        pairs: &[(String, String)],
    ) -> PlanServiceResult<Metadata> {
        let entries = pairs
            .iter()
            .map(|(key, value)| {
                Ok(MetadataEntry {
                    key: self.intern(key)?,
                    value: self.intern(value)?,
                })
            })
            .collect::<PlanServiceResult<Vec<_>>>()?;
        Ok(Metadata { entries })
    }

    fn translate_command(&mut self, command: &spec::CommandPlan) -> PlanServiceResult<()> {
        self.translate_command_exhaustive(command)
    }
}
