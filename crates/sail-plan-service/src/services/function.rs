// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use datafusion_expr::ScalarUDF;
use sail_catalog::manager::CatalogManager;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalFunctionBinding;
use sail_plan_backend::arrow::{
    data_type_from_arrow, field_from_arrow, field_to_arrow, require_symbol, typed_value_to_scalar,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{FunctionBindInput, FunctionKernels};
use sail_plan_core::graph::{
    Deferred, ExpressionId, ExpressionKind, PlanGraph, RelationKind, SymbolTable,
};
use sail_plan_engine::runtime::FunctionBindLookupRequest;
use sail_python_udf::cereal::pyspark_udf::PySparkUdfPayload;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_udf::{PySparkUDF, PySparkUdfKind};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::{TranslationAttachments, spec_data_type_to_arrow};

/// Binds one pending function call against `kernels` and returns a self-contained portable
/// `ExternalFunctionBinding` for import into the `PlanGraph`.
pub fn bind_function_request(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: &dyn FunctionKernels,
    attachments: &TranslationAttachments,
    request: &FunctionBindLookupRequest,
) -> PlanServiceResult<ExternalFunctionBinding> {
    let graph = &request.graph_snapshot;
    let expr = graph.expression(request.expression).ok_or_else(|| {
        PlanServiceError::InvalidInput(format!(
            "missing expression {} in bind function snapshot",
            request.expression.0
        ))
    })?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return Err(PlanServiceError::InvalidInput(format!(
            "expression {} is not a FunctionCall",
            request.expression.0
        )));
    };

    let mut argument_fields = Vec::with_capacity(call.arguments.len());
    let mut argument_constants = Vec::with_capacity(call.arguments.len());
    let mut argument_names = Vec::with_capacity(call.arguments.len());
    let mut argument_aliases = Vec::with_capacity(call.arguments.len());

    for arg in &call.arguments {
        let arg_node = graph.expression(arg.expression).ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "missing argument expression {}",
                arg.expression.0
            ))
        })?;
        let Deferred::Ready(field) = &arg_node.field else {
            return Err(PlanServiceError::InvalidInput(format!(
                "argument expression {} field is not ready",
                arg.expression.0
            )));
        };
        let arrow_field = field_to_arrow(graph.symbols(), graph.data_types(), field)?;
        let alias = arg
            .name
            .map(|sym| require_symbol(graph.symbols(), sym))
            .transpose()?;
        argument_names.push(alias.clone().unwrap_or_else(|| arrow_field.name().clone()));
        argument_aliases.push(alias);
        argument_fields.push(Arc::new(arrow_field));
        let constant = match &arg_node.kind {
            ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
            _ => None,
        };
        argument_constants.push(constant);
    }

    // Materialize inline or catalog-registered Python UDFs on demand and register them in the
    // session context so `kernels.bind_function` binds and caches them seamlessly.
    if let Some(raw_name) = request.name.last() {
        let input_types: Vec<arrow_schema::DataType> = argument_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        if let Some(inline_udf) = attachments.inline_udfs.get(raw_name) {
            let udf =
                build_inline_python_udf(raw_name, inline_udf, &input_types, &argument_aliases)?;
            context.register_udf(udf);
        } else if let Ok(catalog_manager) = context.extension::<CatalogManager>()
            && let Ok(Some(catalog_udf)) = catalog_manager.get_function(raw_name)
            && let Some(unresolved) = catalog_udf.inner().downcast_ref::<PySparkUnresolvedUDF>()
        {
            let udf =
                build_catalog_python_udf(raw_name, unresolved, &input_types, &argument_aliases)?;
            context.register_udf(udf);
        }
    }

    let is_window = is_expression_used_as_window(graph, request.expression);
    let is_generator = is_expression_used_as_generator(graph, request.expression);

    let bind_input = FunctionBindInput {
        session: context,
        name: request.name.as_slice(),
        argument_fields,
        argument_constants,
        argument_names,
        argument_aliases,
        is_distinct: request.is_distinct,
        is_user_defined: request.is_user_defined,
        is_internal: request.is_internal,
        ignore_nulls: request.ignore_nulls,
        has_filter: request.has_filter,
        has_order_by: request.has_order_by,
        is_window,
        is_generator,
        ansi_mode: config.ansi_mode,
        session_timezone: config.session_timezone.clone(),
    };

    let output = kernels.bind_function(&bind_input)?;

    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let key_name = symbols
        .intern(&output.key_name)
        .map_err(PlanBackendError::from)?;
    let primitive_name = symbols
        .intern(&output.primitive_name)
        .map_err(PlanBackendError::from)?;
    let coercions = output
        .coercions
        .iter()
        .map(|opt| {
            opt.as_ref()
                .map(|dt| data_type_from_arrow(&mut symbols, &mut data_types, dt))
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let return_field = field_from_arrow(&mut symbols, &mut data_types, &output.return_field)?;

    Ok(ExternalFunctionBinding {
        symbols,
        data_types,
        key_name,
        key_version: output.key_version,
        primitive_name,
        primitive_version: output.primitive_version,
        kind: output.kind,
        options: output.options,
        coercions,
        return_field,
        properties: output.properties,
    })
}

fn build_inline_python_udf(
    registered_name: &str,
    inline_udf: &spec::CommonInlineUserDefinedFunction,
    input_types: &[arrow_schema::DataType],
    kwarg_names: &[Option<String>],
) -> PlanServiceResult<ScalarUDF> {
    let spec::FunctionDefinition::PythonUdf {
        output_type,
        eval_type,
        command,
        python_version,
        ..
    } = &inline_udf.function
    else {
        return Err(PlanServiceError::Unsupported(format!(
            "unsupported inline UDF definition for {}",
            inline_udf.function_name.as_ref()
        )));
    };
    let arrow_output_type = spec_data_type_to_arrow(output_type)?;
    let kind = match eval_type {
        spec::PySparkUdfType::Batched => PySparkUdfKind::Batch,
        spec::PySparkUdfType::ArrowBatched => PySparkUdfKind::ArrowBatch,
        spec::PySparkUdfType::ScalarPandas => PySparkUdfKind::ScalarPandas,
        spec::PySparkUdfType::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
        other => {
            return Err(PlanServiceError::Unsupported(format!(
                "unsupported Python UDF eval type: {other:?}"
            )));
        }
    };
    let udf_config = Arc::new(PySparkUdfConfig::default());
    let arg_offsets: Vec<usize> = (0..input_types.len()).collect();
    let payload = PySparkUdfPayload::build(
        python_version,
        command,
        *eval_type,
        &arg_offsets,
        input_types,
        kwarg_names,
        &udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let udf = PySparkUDF::new(
        kind,
        registered_name.to_string(),
        payload,
        inline_udf.deterministic,
        input_types.to_vec(),
        arrow_output_type,
        udf_config,
    );
    Ok(ScalarUDF::from(udf))
}

fn build_catalog_python_udf(
    registered_name: &str,
    unresolved: &PySparkUnresolvedUDF,
    input_types: &[arrow_schema::DataType],
    kwarg_names: &[Option<String>],
) -> PlanServiceResult<ScalarUDF> {
    let arrow_output_type = unresolved
        .output_type()
        .cloned()
        .unwrap_or(arrow_schema::DataType::Utf8);
    let eval_type = unresolved.eval_type();
    let kind = match eval_type {
        spec::PySparkUdfType::Batched => PySparkUdfKind::Batch,
        spec::PySparkUdfType::ArrowBatched => PySparkUdfKind::ArrowBatch,
        spec::PySparkUdfType::ScalarPandas => PySparkUdfKind::ScalarPandas,
        spec::PySparkUdfType::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
        other => {
            return Err(PlanServiceError::Unsupported(format!(
                "unsupported Python UDF eval type: {other:?}"
            )));
        }
    };
    let udf_config = Arc::new(PySparkUdfConfig::default());
    let arg_offsets: Vec<usize> = (0..input_types.len()).collect();
    let payload = PySparkUdfPayload::build(
        unresolved.python_version(),
        unresolved.command(),
        eval_type,
        &arg_offsets,
        input_types,
        kwarg_names,
        &udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
    let udf = PySparkUDF::new(
        kind,
        registered_name.to_string(),
        payload,
        unresolved.deterministic(),
        input_types.to_vec(),
        arrow_output_type,
        udf_config,
    );
    Ok(ScalarUDF::from(udf))
}

fn is_expression_used_as_window(graph: &PlanGraph, target: ExpressionId) -> bool {
    for expr in graph.expressions() {
        if let ExpressionKind::Window(win) = &expr.kind
            && win.function == target
        {
            return true;
        }
    }
    false
}

fn is_expression_used_as_generator(graph: &PlanGraph, target: ExpressionId) -> bool {
    for rel in graph.relations() {
        if let RelationKind::Generate(gen_node) = &rel.kind
            && gen_node.generator == target
        {
            return true;
        }
    }
    false
}
