// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use datafusion_expr::{AggregateUDF, ScalarUDF};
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
use sail_python_udf::udf::pyspark_udaf::{
    PySparkAggregateMode, PySparkGroupAggKind, PySparkGroupAggregateUDF,
};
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
    let mut argument_lambdas = Vec::with_capacity(call.arguments.len());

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
        let lambda_params = match &arg_node.kind {
            ExpressionKind::Lambda(lambda) => Some(
                lambda
                    .parameters
                    .iter()
                    .map(|p| {
                        p.name
                            .last()
                            .map(|sym| require_symbol(graph.symbols(), *sym))
                            .transpose()
                            .map(|opt| opt.unwrap_or_else(|| "_".to_string()))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            _ => None,
        };
        argument_lambdas.push(lambda_params);
        let constant = match &arg_node.kind {
            ExpressionKind::Literal(tv) => Some(typed_value_to_scalar(graph, *tv)?),
            _ => try_evaluate_constant_expression(graph, arg.expression, kernels),
        };
        argument_constants.push(constant);
    }

    let is_window = is_expression_used_as_window(graph, request.expression);
    let is_generator = is_expression_used_as_generator(graph, request.expression);

    // Materialize inline or catalog-registered Python UDFs/UDAFs on demand and register them in the
    // session context so `kernels.bind_function` binds and caches them seamlessly.
    let mut resolved_user_defined = false;
    if let Some(raw_name) = request.name.last() {
        let input_types: Vec<arrow_schema::DataType> = argument_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        if let Some(inline_udf) = attachments.inline_udfs.get(raw_name) {
            resolved_user_defined = true;
            match build_inline_python_udf(
                raw_name,
                inline_udf,
                &input_types,
                &argument_names,
                &argument_aliases,
                is_window,
                Arc::clone(&config.pyspark_udf_config),
            )? {
                BuiltPythonUdf::Scalar(udf) => {
                    context.register_udf(udf);
                }
                BuiltPythonUdf::Aggregate(udaf) => {
                    context.register_udaf(udaf);
                }
            }
        } else if let Ok(catalog_manager) = context.extension::<CatalogManager>() {
            let catalog_udf = match catalog_manager.get_function(raw_name) {
                Ok(Some(f)) => Some(f),
                _ => catalog_manager
                    .get_function(raw_name.to_ascii_lowercase())
                    .ok()
                    .flatten(),
            };
            if let Some(catalog_udf) = catalog_udf {
                resolved_user_defined = true;
                if let Some(unresolved) = catalog_udf.inner().downcast_ref::<PySparkUnresolvedUDF>()
                {
                    match build_catalog_python_udf(
                        raw_name,
                        unresolved,
                        &input_types,
                        &argument_names,
                        &argument_aliases,
                        is_window,
                        Arc::clone(&config.pyspark_udf_config),
                    )? {
                        BuiltPythonUdf::Scalar(udf) => {
                            context.register_udf(udf);
                        }
                        BuiltPythonUdf::Aggregate(udaf) => {
                            context.register_udaf(udaf);
                        }
                    }
                } else {
                    context.register_udf(catalog_udf);
                }
            }
        }
    }
    let mut order_by_fields = Vec::new();
    if let Some(expr_node) = graph.expression(request.expression)
        && let ExpressionKind::FunctionCall(call) = &expr_node.kind
    {
        for sort_order in &call.order_by {
            if let Some(sort_node) = graph.expression(sort_order.expression)
                && let Deferred::Ready(f) = &sort_node.field
                && let Ok(arrow_field) = field_to_arrow(graph.symbols(), graph.data_types(), f)
            {
                order_by_fields.push(Arc::new(arrow_field));
            }
        }
    }

    let bind_input = FunctionBindInput {
        session: context,
        name: request.name.as_slice(),
        argument_fields,
        argument_constants,
        argument_names,
        argument_aliases,
        argument_lambdas,
        order_by_fields,
        is_distinct: request.is_distinct,
        is_user_defined: request.is_user_defined || resolved_user_defined,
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

enum BuiltPythonUdf {
    Scalar(ScalarUDF),
    Aggregate(AggregateUDF),
}

fn build_inline_python_udf(
    registered_name: &str,
    inline_udf: &spec::CommonInlineUserDefinedFunction,
    input_types: &[arrow_schema::DataType],
    argument_names: &[String],
    kwarg_names: &[Option<String>],
    is_window: bool,
    udf_config: Arc<PySparkUdfConfig>,
) -> PlanServiceResult<BuiltPythonUdf> {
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
    build_python_udf_common(
        registered_name,
        python_version,
        command,
        *eval_type,
        inline_udf.deterministic,
        input_types,
        argument_names,
        kwarg_names,
        arrow_output_type,
        is_window,
        udf_config,
    )
}

fn build_catalog_python_udf(
    registered_name: &str,
    unresolved: &PySparkUnresolvedUDF,
    input_types: &[arrow_schema::DataType],
    argument_names: &[String],
    kwarg_names: &[Option<String>],
    is_window: bool,
    udf_config: Arc<PySparkUdfConfig>,
) -> PlanServiceResult<BuiltPythonUdf> {
    let arrow_output_type = unresolved
        .output_type()
        .cloned()
        .unwrap_or(arrow_schema::DataType::Utf8);
    build_python_udf_common(
        registered_name,
        unresolved.python_version(),
        unresolved.command(),
        unresolved.eval_type(),
        unresolved.deterministic(),
        input_types,
        argument_names,
        kwarg_names,
        arrow_output_type,
        is_window,
        udf_config,
    )
}

#[expect(clippy::too_many_arguments)]
fn build_python_udf_common(
    registered_name: &str,
    python_version: &str,
    command: &[u8],
    eval_type: spec::PySparkUdfType,
    deterministic: bool,
    input_types: &[arrow_schema::DataType],
    argument_names: &[String],
    kwarg_names: &[Option<String>],
    arrow_output_type: arrow_schema::DataType,
    is_window: bool,
    udf_config: Arc<PySparkUdfConfig>,
) -> PlanServiceResult<BuiltPythonUdf> {
    let arg_offsets: Vec<usize> = (0..input_types.len()).collect();
    let payload = PySparkUdfPayload::build(
        python_version,
        command,
        eval_type,
        &arg_offsets,
        input_types,
        kwarg_names,
        &udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;

    let group_agg_kind = match eval_type {
        spec::PySparkUdfType::GroupedAggPandas | spec::PySparkUdfType::GroupedAggPandasIter => {
            Some(PySparkGroupAggKind::Pandas)
        }
        spec::PySparkUdfType::GroupedAggArrow | spec::PySparkUdfType::GroupedAggArrowIter => {
            Some(PySparkGroupAggKind::Arrow)
        }
        _ => None,
    };
    if let Some(agg_kind) = group_agg_kind {
        let actual_arg_count = input_types.len();
        let effective_input_types = if input_types.is_empty() {
            vec![arrow_schema::DataType::Int64]
        } else {
            input_types.to_vec()
        };
        let mode = if is_window {
            PySparkAggregateMode::Window
        } else {
            PySparkAggregateMode::Grouped
        };
        let udaf = PySparkGroupAggregateUDF::new(
            agg_kind,
            mode,
            registered_name.to_string(),
            payload,
            deterministic,
            argument_names.to_vec(),
            effective_input_types,
            arrow_output_type,
            udf_config,
            actual_arg_count,
        );
        return Ok(BuiltPythonUdf::Aggregate(AggregateUDF::from(udaf)));
    }

    let kind = match eval_type {
        spec::PySparkUdfType::Batched => PySparkUdfKind::Batch,
        spec::PySparkUdfType::ArrowBatched => PySparkUdfKind::ArrowBatch,
        spec::PySparkUdfType::ScalarPandas => PySparkUdfKind::ScalarPandas,
        spec::PySparkUdfType::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
        spec::PySparkUdfType::ScalarArrow => PySparkUdfKind::ScalarArrow,
        spec::PySparkUdfType::ScalarArrowIter => PySparkUdfKind::ScalarArrowIter,
        other => {
            return Err(PlanServiceError::Unsupported(format!(
                "unsupported Python UDF eval type: {other:?}"
            )));
        }
    };
    let udf = PySparkUDF::new(
        kind,
        registered_name.to_string(),
        payload,
        deterministic,
        input_types.to_vec(),
        arrow_output_type,
        udf_config,
    );
    Ok(BuiltPythonUdf::Scalar(ScalarUDF::from(udf)))
}

fn expression_is_foldable_constant(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps += 1;
        if steps > 1024 {
            return false;
        }
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        match &expr.kind {
            ExpressionKind::Column(_)
            | ExpressionKind::OuterReference { .. }
            | ExpressionKind::Lambda(_)
            | ExpressionKind::LambdaVariable { .. }
            | ExpressionKind::Window(_)
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::Wildcard { .. }
            | ExpressionKind::UnresolvedRegex { .. }
            | ExpressionKind::TableArgument { .. } => return false,
            ExpressionKind::FunctionCall(call) => {
                if !matches!(call.function, Deferred::Ready(_)) {
                    return false;
                }
                expr.push_children(&mut stack);
            }
            _ => expr.push_children(&mut stack),
        }
    }
    true
}

fn try_evaluate_constant_expression(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    kernels: &dyn FunctionKernels,
) -> Option<datafusion_common::ScalarValue> {
    if !expression_is_foldable_constant(graph, expr_id) {
        return None;
    }
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let phys = sail_plan_backend::kernel::build_physical_expression(
        graph,
        expr_id,
        &empty_schema,
        kernels,
    )
    .ok()?;
    let batch = arrow::record_batch::RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .ok()?;
    match phys.evaluate(&batch).ok()? {
        datafusion_expr::ColumnarValue::Scalar(s) => Some(s),
        datafusion_expr::ColumnarValue::Array(arr) if !arr.is_empty() => {
            datafusion_common::ScalarValue::try_from_array(&arr, 0).ok()
        }
        _ => None,
    }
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
