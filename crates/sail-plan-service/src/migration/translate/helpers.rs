// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::spec;
use sail_common_datafusion::data_type::DataTypeResolver;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_plan_core::graph::{Origin, PlanContext, PlanGraph};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::data_type::{
    data_type_resolver_for_context, spec_data_type_to_arrow,
};
use crate::migration::translate::{SpecTranslator, translate_expression_into_graph};
use crate::operation::{
    CatalogLookupState, HostExtension, HostInlineUdf, HostLocalRelation, HostTableUdf, HostUdfKind,
};

pub(crate) fn convert_host_inline_udf(
    udf: &spec::CommonInlineUserDefinedFunction,
    plan_context: &PlanContext,
) -> PlanServiceResult<HostInlineUdf> {
    let kind = match &udf.function {
        spec::FunctionDefinition::PythonUdf {
            output_type,
            eval_type,
            command,
            python_version,
            ..
        } => HostUdfKind::Python {
            output_type: spec_data_type_to_arrow(output_type, plan_context)?,
            eval_type: *eval_type,
            command: command.clone(),
            python_version: python_version.clone(),
        },
        other => HostUdfKind::Unsupported {
            description: format!("{other:?}"),
        },
    };
    Ok(HostInlineUdf {
        function_name: udf.function_name.as_ref().to_string(),
        deterministic: udf.deterministic,
        is_distinct: udf.is_distinct,
        kind,
    })
}

pub(crate) fn convert_host_table_udf(
    udtf: &spec::CommonInlineUserDefinedTableFunction,
    plan_context: PlanContext,
    catalog_state: &mut CatalogLookupState,
) -> PlanServiceResult<HostTableUdf> {
    let spec::TableFunctionDefinition::PythonUdtf {
        return_type,
        eval_type,
        command,
        python_version,
    } = &udtf.function;
    let resolver = data_type_resolver_for_context(&plan_context, false);
    let arrow_return_type = return_type
        .as_ref()
        .map(|dt| {
            resolver
                .resolve_data_type(dt)
                .map_err(PlanServiceError::from)
        })
        .transpose()?;
    let mut argument_names = Vec::with_capacity(udtf.arguments.len());
    let mut table_arguments: Vec<Option<Box<PlanGraph>>> = Vec::with_capacity(udtf.arguments.len());
    let mut scalar_graph = PlanGraph::from_empty(plan_context.clone(), true, Origin::none());
    let mut scalar_origins = OriginMap::new();
    let mut scalar_roots = Vec::new();
    for arg in &udtf.arguments {
        let (key, expr) = match arg {
            spec::Expr::NamedArgument { key, value } => (Some(key.clone()), value.as_ref()),
            other => (None, other),
        };
        argument_names.push(key);
        if let spec::Expr::Table { expr: inner } = expr {
            let sub_query = match inner.as_ref() {
                spec::Expr::ScalarSubquery { subquery } => subquery.as_ref().clone(),
                spec::Expr::UnresolvedAttribute { name, .. } => {
                    spec::QueryPlan::new(spec::QueryNode::Read {
                        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                            name: name.clone(),
                            temporal: None,
                            sample: None,
                            options: vec![],
                        })),
                        is_streaming: false,
                    })
                }
                _ => {
                    return Err(PlanServiceError::InvalidInput(
                        "expected a query or a table reference for table input".to_string(),
                    ));
                }
            };
            let mut translator = SpecTranslator {
                graph: PlanGraph::from_empty(plan_context.clone(), true, Origin::none()),
                origins: OriginMap::new(),
                catalog_state,
                next_lambda_id: 0,
            };
            let root = translator.translate_query(&sub_query)?;
            translator
                .graph
                .set_relation_root(root)
                .map_err(|e| PlanServiceError::from_plan_error(e, &translator.origins))?;
            table_arguments.push(Some(Box::new(translator.graph)));
        } else {
            let (next_graph, next_origins, expr_id) = translate_expression_into_graph(
                scalar_graph,
                scalar_origins,
                catalog_state,
                expr,
                None,
            )?;
            scalar_graph = next_graph;
            scalar_origins = next_origins;
            scalar_roots.push(expr_id);
            table_arguments.push(None);
        }
    }
    let arguments = if scalar_roots.is_empty() {
        None
    } else {
        Some(Box::new(
            scalar_graph
                .extract_expression_fragment(&scalar_roots, None, Vec::new())
                .map_err(|e| PlanServiceError::Backend(e.into()))?,
        ))
    };
    Ok(HostTableUdf {
        function_name: udtf.function_name.as_ref().to_string(),
        deterministic: udtf.deterministic,
        return_type: arrow_return_type,
        eval_type: *eval_type,
        command: command.clone(),
        python_version: python_version.clone(),
        arguments,
        argument_names,
        table_arguments,
    })
}

pub(crate) fn convert_host_local_relation(
    data: &Option<Vec<u8>>,
    schema: &Option<spec::Schema>,
    plan_context: &PlanContext,
) -> PlanServiceResult<HostLocalRelation> {
    let arrow_schema = schema
        .as_ref()
        .map(|spec_schema| {
            let tz_label = arrow_timezone_label(&plan_context.semantic.session_timezone);
            let resolver = DataTypeResolver {
                session_timezone: Arc::from(tz_label.as_ref()),
                default_timestamp_ltz: !plan_context.semantic.default_timestamp_type_ntz,
                use_large_var_types: false,
            };
            resolver
                .resolve_schema(spec_schema.clone())
                .map(Arc::new)
                .map_err(PlanServiceError::from)
        })
        .transpose()?;
    Ok(HostLocalRelation {
        data: data.clone(),
        schema: arrow_schema,
    })
}

pub(crate) fn convert_inline_python_udf(
    function: &spec::CommonInlineUserDefinedFunction,
    plan_context: &PlanContext,
) -> PlanServiceResult<HostInlineUdf> {
    match &function.function {
        spec::FunctionDefinition::PythonUdf {
            output_type,
            eval_type,
            command,
            python_version,
            ..
        } => {
            let resolver = data_type_resolver_for_context(plan_context, true);
            Ok(HostInlineUdf {
                function_name: function.function_name.as_ref().to_string(),
                deterministic: function.deterministic,
                is_distinct: function.is_distinct,
                kind: HostUdfKind::Python {
                    output_type: resolver.resolve_data_type(output_type)?,
                    eval_type: *eval_type,
                    command: command.clone(),
                    python_version: python_version.clone(),
                },
            })
        }
        other => Ok(HostInlineUdf {
            function_name: function.function_name.as_ref().to_string(),
            deterministic: function.deterministic,
            is_distinct: function.is_distinct,
            kind: HostUdfKind::Unsupported {
                description: format!("{other:?}"),
            },
        }),
    }
}

pub(crate) fn convert_host_extension(
    node: &spec::QueryNode,
    kind_label: &str,
    plan_context: PlanContext,
    catalog_state: &mut CatalogLookupState,
) -> PlanServiceResult<HostExtension> {
    match node {
        spec::QueryNode::CachedRemoteRelation { relation_id } => {
            Ok(HostExtension::CachedRemoteRelation {
                relation_id: relation_id.clone(),
            })
        }
        spec::QueryNode::CommonInlineUserDefinedTableFunction(udtf) => Ok(
            HostExtension::InlineUdtf(convert_host_table_udf(udtf, plan_context, catalog_state)?),
        ),
        spec::QueryNode::MapPartitions { function, .. } => Ok(HostExtension::MapPartitions {
            udf: convert_inline_python_udf(function, &plan_context)?,
        }),
        _ => Ok(HostExtension::Unsupported {
            kind: kind_label.to_string(),
        }),
    }
}
