// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion_expr::{AggregateUDF, ScalarUDF};
use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::ExternalFunctionBinding;
use sail_plan_backend::arrow::{
    data_type_from_arrow, field_from_arrow, field_to_arrow, scalar_to_typed_value,
    typed_value_to_scalar_from_tables,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::registry::{
    BoundFunctionImplementation, BoundFunctionLookup, FunctionBindInput, FunctionKernels,
    FunctionLookupStep, FunctionNamespace, ResourceRegistry, leased_udaf_primitive_name,
    leased_udf_primitive_name, parse_leased_function_id,
};
use sail_plan_core::builtin::BUILTIN_PRIMITIVE_VERSION;
use sail_plan_core::graph::{
    Deferred, ExpressionFragment, ExpressionId, ExpressionKind, ExpressionProperties,
    FunctionInvocationCapabilities, FunctionKind, FunctionOptions, GeneratorOutputShape,
    HigherOrderSignature, PlanGraph, SymbolTable, ValueStore,
};
use sail_plan_engine::runtime::{FunctionBindLookupRequest, FunctionDiscoverLookupRequest};
use sail_python_udf::cereal::pyspark_udf::PySparkUdfPayload;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_udaf::{
    PySparkAggregateMode, PySparkGroupAggKind, PySparkGroupAggregateUDF,
};
use sail_python_udf::udf::pyspark_udf::{PySparkUDF, PySparkUdfKind};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::{
    CatalogLookupState, DiscoveredFunctionHandle, DiscoveredFunctionTarget, EvaluationContext,
    HostInlineUdf, HostUdfKind, InlineUdfHandle,
};

/// Discovers invocation capabilities for one pending function call before analyzer desugaring
/// without mutating session state, pinning the selected definition into `catalog_state` so later
/// binding binds against the exact same definition even if session registrations change during
/// suspension.
pub fn discover_function_request(
    context: &SessionContext,
    kernels: &dyn FunctionKernels,
    catalog_state: &mut CatalogLookupState,
    request: &FunctionDiscoverLookupRequest,
) -> PlanServiceResult<FunctionInvocationCapabilities> {
    let lookup_plan = kernels.plan_function_lookup(
        request.name.as_slice(),
        request.inline_id,
        request.is_user_defined,
        request.is_internal,
    );
    for step in lookup_plan {
        match step {
            FunctionLookupStep::InlineUdf(inline_id) => {
                let inline_handle = InlineUdfHandle(inline_id);
                let deterministic = catalog_state
                    .inline_udf(inline_handle)
                    .map(|u| u.deterministic)
                    .unwrap_or(false);
                let handle = catalog_state.register_discovered_function(
                    DiscoveredFunctionTarget::Inline(inline_handle),
                )?;
                return Ok(FunctionInvocationCapabilities {
                    is_scalar: !request.inline_is_aggregate,
                    is_aggregate: request.inline_is_aggregate,
                    is_window: request.inline_is_aggregate,
                    aggregate_as_window: request.inline_is_aggregate,
                    is_generator: false,
                    is_outer_generator: false,
                    generator_shape: GeneratorOutputShape::None,
                    higher_order_signature: HigherOrderSignature::None,
                    is_volatile: !deterministic,
                    foldable_at_plan_time: false,
                    produces_map: false,
                    preserves_child_map_shape: false,
                    target_handle: Some(handle.0),
                });
            }
            FunctionLookupStep::CatalogFunction {
                raw_name,
                canonical_name,
            } => {
                if let Ok(catalog_manager) = context.extension::<CatalogManager>() {
                    let catalog_udf = match catalog_manager.get_function(&raw_name) {
                        Ok(Some(f)) => Some(f),
                        _ => catalog_manager.get_function(&canonical_name).ok().flatten(),
                    };
                    if let Some(catalog_udf) = catalog_udf {
                        let is_agg = catalog_udf
                            .inner()
                            .downcast_ref::<PySparkUnresolvedUDF>()
                            .is_some_and(|u| {
                                matches!(
                                    u.eval_type(),
                                    PySparkUdfType::GroupedAggPandas
                                        | PySparkUdfType::GroupedAggPandasIter
                                        | PySparkUdfType::GroupedAggArrow
                                        | PySparkUdfType::GroupedAggArrowIter
                                )
                            });
                        let volatile = catalog_udf
                            .inner()
                            .downcast_ref::<PySparkUnresolvedUDF>()
                            .map(|u| !u.deterministic())
                            .unwrap_or_else(|| {
                                catalog_udf.signature().volatility
                                    != datafusion_expr::Volatility::Immutable
                            });
                        let handle = catalog_state.register_discovered_function(
                            DiscoveredFunctionTarget::CatalogUdf {
                                raw_name,
                                udf: Arc::new(catalog_udf),
                            },
                        )?;
                        return Ok(FunctionInvocationCapabilities {
                            is_scalar: !is_agg,
                            is_aggregate: is_agg,
                            is_window: is_agg,
                            aggregate_as_window: is_agg,
                            is_generator: false,
                            is_outer_generator: false,
                            generator_shape: GeneratorOutputShape::None,
                            higher_order_signature: HigherOrderSignature::None,
                            is_volatile: volatile,
                            foldable_at_plan_time: false,
                            produces_map: false,
                            preserves_child_map_shape: false,
                            target_handle: Some(handle.0),
                        });
                    }
                }
            }
            FunctionLookupStep::SessionFunction {
                raw_name,
                canonical_name,
            } => {
                if let Ok(udaf) = context
                    .udaf(&raw_name)
                    .or_else(|_| context.udaf(&canonical_name))
                {
                    let volatile =
                        udaf.signature().volatility != datafusion_expr::Volatility::Immutable;
                    let handle = catalog_state.register_discovered_function(
                        DiscoveredFunctionTarget::SessionUdaf { raw_name, udaf },
                    )?;
                    return Ok(FunctionInvocationCapabilities {
                        is_scalar: false,
                        is_aggregate: true,
                        is_window: true,
                        aggregate_as_window: true,
                        is_generator: false,
                        is_outer_generator: false,
                        generator_shape: GeneratorOutputShape::None,
                        higher_order_signature: HigherOrderSignature::None,
                        is_volatile: volatile,
                        foldable_at_plan_time: false,
                        produces_map: false,
                        preserves_child_map_shape: false,
                        target_handle: Some(handle.0),
                    });
                }
                if let Ok(udf) = context
                    .udf(&raw_name)
                    .or_else(|_| context.udf(&canonical_name))
                {
                    let volatile =
                        udf.signature().volatility != datafusion_expr::Volatility::Immutable;
                    let handle = catalog_state.register_discovered_function(
                        DiscoveredFunctionTarget::SessionUdf { raw_name, udf },
                    )?;
                    return Ok(FunctionInvocationCapabilities {
                        is_scalar: true,
                        is_aggregate: false,
                        is_window: false,
                        aggregate_as_window: false,
                        is_generator: false,
                        is_outer_generator: false,
                        generator_shape: GeneratorOutputShape::None,
                        higher_order_signature: HigherOrderSignature::None,
                        is_volatile: volatile,
                        foldable_at_plan_time: false,
                        produces_map: false,
                        preserves_child_map_shape: false,
                        target_handle: Some(handle.0),
                    });
                }
            }
            FunctionLookupStep::Builtin(discovered) => {
                let handle = catalog_state.register_discovered_function(
                    DiscoveredFunctionTarget::Builtin {
                        canonical_name: discovered.canonical_name,
                        is_system: discovered.namespace == FunctionNamespace::SystemBuiltin,
                    },
                )?;
                let mut caps = discovered.capabilities;
                caps.target_handle = Some(handle.0);
                return Ok(caps);
            }
        }
    }

    Ok(FunctionInvocationCapabilities::unknown())
}

/// Binds one pending function call against `kernels` or session/inline user-defined functions,
/// pinning dynamic implementations into `registry` under `scope_id`, and returns a self-contained
/// portable `ExternalFunctionBinding` for import into the `PlanGraph`.
pub fn bind_function_request(
    context: &SessionContext,
    config: &ServicePlanConfig,
    eval_context: &EvaluationContext,
    kernels: &dyn FunctionKernels,
    catalog_state: &CatalogLookupState,
    registry: &mut ResourceRegistry,
    scope_id: u32,
    request: &FunctionBindLookupRequest,
) -> PlanServiceResult<ExternalFunctionBinding> {
    let mut argument_fields = Vec::with_capacity(request.arguments.len());
    let mut argument_constants = Vec::with_capacity(request.arguments.len());
    let mut evaluated_argument_constants = Vec::with_capacity(request.arguments.len());
    let mut constant_errors: Vec<Option<PlanServiceError>> =
        Vec::with_capacity(request.arguments.len());
    let mut argument_names = Vec::with_capacity(request.arguments.len());
    let mut argument_aliases = Vec::with_capacity(request.arguments.len());
    let mut argument_lambdas = Vec::with_capacity(request.arguments.len());

    for arg in &request.arguments {
        let arrow_field = field_to_arrow(&request.symbols, &request.data_types, &arg.field)?;
        argument_names.push(
            arg.alias
                .clone()
                .unwrap_or_else(|| arrow_field.name().clone()),
        );
        argument_aliases.push(arg.alias.clone());
        argument_fields.push(Arc::new(arrow_field));
        argument_lambdas.push(arg.lambda_params.clone());
        if let Some(tv) = arg.literal_value {
            let scalar = typed_value_to_scalar_from_tables(
                &request.symbols,
                &request.data_types,
                &request.values,
                tv,
            )?;
            argument_constants.push(Some(scalar));
            evaluated_argument_constants.push(None);
            constant_errors.push(None);
        } else if let Some(fragment) = &arg.constant_fragment {
            match evaluate_constant_fragment_outcome(fragment, kernels, registry) {
                ConstantEvalOutcome::Value(scalar) => {
                    argument_constants.push(Some(scalar.clone()));
                    evaluated_argument_constants.push(Some(scalar));
                    constant_errors.push(None);
                }
                ConstantEvalOutcome::Error(err) => {
                    argument_constants.push(None);
                    evaluated_argument_constants.push(None);
                    constant_errors.push(Some(err));
                }
                ConstantEvalOutcome::NotFoldable => {
                    argument_constants.push(None);
                    evaluated_argument_constants.push(None);
                    constant_errors.push(None);
                }
            }
        } else {
            argument_constants.push(None);
            evaluated_argument_constants.push(None);
            constant_errors.push(None);
        }
    }

    let is_window = request.is_window;
    let is_generator = request.is_generator;

    let mut order_by_fields = Vec::with_capacity(request.order_by_fields.len());
    for field in &request.order_by_fields {
        if let Ok(arrow_field) = field_to_arrow(&request.symbols, &request.data_types, field) {
            order_by_fields.push(Arc::new(arrow_field));
        }
    }

    let input_types: Vec<arrow_schema::DataType> = argument_fields
        .iter()
        .map(|f| f.data_type().clone())
        .collect();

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
        is_user_defined: request.is_user_defined,
        is_internal: request.is_internal,
        ignore_nulls: request.ignore_nulls,
        has_filter: request.has_filter,
        has_order_by: request.has_order_by,
        is_window,
        is_generator,
        ansi_mode: config.ansi_mode,
        session_timezone: eval_context.session_timezone.clone(),
        operation_timestamp_microseconds: eval_context.operation_timestamp_microseconds,
        default_catalog: eval_context.default_catalog.clone(),
        default_database: eval_context.default_database.clone(),
        session_user_id: eval_context.session_user_id.clone(),
        policy_options: config.function_policy_options(),
    };

    // 0. If discovery pinned a concrete target handle for this call site, bind directly against
    //    that selection without re-querying mutable session state or falling back on missing
    //    handles or signature errors.
    if let Some(handle) = request.discovered_target_handle {
        let target = catalog_state
            .discovered_function(DiscoveredFunctionHandle(handle))
            .ok_or_else(|| {
                PlanServiceError::Backend(PlanBackendError::MissingBinding(format!(
                    "missing discovered function target for handle {handle}"
                )))
            })?;
        return match target {
            DiscoveredFunctionTarget::Inline(inline_handle) if !is_generator => {
                let inline_udf = catalog_state.inline_udf(*inline_handle).ok_or_else(|| {
                    PlanServiceError::Backend(PlanBackendError::MissingBinding(format!(
                        "missing inline UDF registration for handle {}",
                        inline_handle.0
                    )))
                })?;
                let display_name = request
                    .name
                    .last()
                    .map(String::as_str)
                    .unwrap_or(inline_udf.function_name.as_str());
                let built = build_inline_python_udf(
                    display_name,
                    inline_udf,
                    &input_types,
                    &bind_input.argument_names,
                    &bind_input.argument_aliases,
                    is_window,
                    Arc::clone(&config.pyspark_udf_config),
                )?;
                pin_and_encode_dynamic_udf(
                    display_name,
                    built,
                    inline_udf.deterministic,
                    is_window,
                    kernels,
                    &bind_input,
                    registry,
                    scope_id,
                )
            }
            DiscoveredFunctionTarget::CatalogUdf { raw_name, udf } if !is_generator => {
                if let Some(unresolved) = udf.inner().downcast_ref::<PySparkUnresolvedUDF>() {
                    let built = build_catalog_python_udf(
                        raw_name,
                        unresolved,
                        &input_types,
                        &bind_input.argument_names,
                        &bind_input.argument_aliases,
                        is_window,
                        Arc::clone(&config.pyspark_udf_config),
                    )?;
                    pin_and_encode_dynamic_udf(
                        raw_name,
                        built,
                        unresolved.deterministic(),
                        is_window,
                        kernels,
                        &bind_input,
                        registry,
                        scope_id,
                    )
                } else {
                    let deterministic =
                        udf.signature().volatility == datafusion_expr::Volatility::Immutable;
                    pin_and_encode_dynamic_udf(
                        raw_name,
                        BuiltPythonUdf::Scalar((**udf).clone()),
                        deterministic,
                        is_window,
                        kernels,
                        &bind_input,
                        registry,
                        scope_id,
                    )
                }
            }
            DiscoveredFunctionTarget::SessionUdaf { raw_name, udaf } if !is_generator => {
                let deterministic =
                    udaf.signature().volatility == datafusion_expr::Volatility::Immutable;
                pin_and_encode_dynamic_udf(
                    raw_name,
                    BuiltPythonUdf::Aggregate((**udaf).clone()),
                    deterministic,
                    is_window,
                    kernels,
                    &bind_input,
                    registry,
                    scope_id,
                )
            }
            DiscoveredFunctionTarget::SessionUdf { raw_name, udf } if !is_generator => {
                let deterministic =
                    udf.signature().volatility == datafusion_expr::Volatility::Immutable;
                pin_and_encode_dynamic_udf(
                    raw_name,
                    BuiltPythonUdf::Scalar((**udf).clone()),
                    deterministic,
                    is_window,
                    kernels,
                    &bind_input,
                    registry,
                    scope_id,
                )
            }
            DiscoveredFunctionTarget::Builtin {
                canonical_name,
                is_system,
            } => {
                let pinned_names = [canonical_name.clone()];
                let mut pinned_input = bind_input;
                pinned_input.name = pinned_names.as_slice();
                if *is_system {
                    pinned_input.is_internal = Some(true);
                }
                bind_builtin_with_constant_errors(
                    kernels,
                    &pinned_input,
                    &evaluated_argument_constants,
                    constant_errors,
                )
            }
            DiscoveredFunctionTarget::Inline(_)
            | DiscoveredFunctionTarget::CatalogUdf { .. }
            | DiscoveredFunctionTarget::SessionUdaf { .. }
            | DiscoveredFunctionTarget::SessionUdf { .. } => Err(PlanServiceError::Backend(
                PlanBackendError::Unsupported(format!(
                    "pinned non-generator function handle {handle} cannot bind as generator"
                )),
            )),
        };
    }

    // 1. Unpinned request: follow the centralized candidate order from `FunctionResolver`
    //    without duplicating precedence policy in the service.
    let lookup_plan = kernels.plan_function_lookup(
        request.name.as_slice(),
        request.inline_id,
        request.is_user_defined,
        request.is_internal,
    );
    for step in lookup_plan {
        match step {
            FunctionLookupStep::InlineUdf(inline_id) => {
                if is_generator {
                    return Err(PlanServiceError::Backend(PlanBackendError::Unsupported(
                        format!("inline UDF handle {inline_id} cannot bind as generator"),
                    )));
                }
                let inline_udf = catalog_state
                    .inline_udf(InlineUdfHandle(inline_id))
                    .ok_or_else(|| {
                        PlanServiceError::Backend(PlanBackendError::MissingBinding(format!(
                            "missing inline UDF registration for handle {inline_id}"
                        )))
                    })?;
                let display_name = request
                    .name
                    .last()
                    .map(String::as_str)
                    .unwrap_or(inline_udf.function_name.as_str());
                let built = build_inline_python_udf(
                    display_name,
                    inline_udf,
                    &input_types,
                    &bind_input.argument_names,
                    &bind_input.argument_aliases,
                    is_window,
                    Arc::clone(&config.pyspark_udf_config),
                )?;
                return pin_and_encode_dynamic_udf(
                    display_name,
                    built,
                    inline_udf.deterministic,
                    is_window,
                    kernels,
                    &bind_input,
                    registry,
                    scope_id,
                );
            }
            FunctionLookupStep::CatalogFunction {
                raw_name,
                canonical_name,
            } => {
                if !is_generator && let Ok(catalog_manager) = context.extension::<CatalogManager>()
                {
                    let catalog_udf = match catalog_manager.get_function(&raw_name) {
                        Ok(Some(f)) => Some(f),
                        _ => catalog_manager.get_function(&canonical_name).ok().flatten(),
                    };
                    if let Some(catalog_udf) = catalog_udf {
                        if let Some(unresolved) =
                            catalog_udf.inner().downcast_ref::<PySparkUnresolvedUDF>()
                        {
                            let built = build_catalog_python_udf(
                                &raw_name,
                                unresolved,
                                &input_types,
                                &bind_input.argument_names,
                                &bind_input.argument_aliases,
                                is_window,
                                Arc::clone(&config.pyspark_udf_config),
                            )?;
                            return pin_and_encode_dynamic_udf(
                                &raw_name,
                                built,
                                unresolved.deterministic(),
                                is_window,
                                kernels,
                                &bind_input,
                                registry,
                                scope_id,
                            );
                        }
                        let deterministic = catalog_udf.signature().volatility
                            == datafusion_expr::Volatility::Immutable;
                        return pin_and_encode_dynamic_udf(
                            &raw_name,
                            BuiltPythonUdf::Scalar(catalog_udf),
                            deterministic,
                            is_window,
                            kernels,
                            &bind_input,
                            registry,
                            scope_id,
                        );
                    }
                }
            }
            FunctionLookupStep::SessionFunction {
                raw_name,
                canonical_name,
            } => {
                if !is_generator
                    && let Some(binding) = try_bind_session_dynamic_udf(
                        context,
                        &raw_name,
                        &canonical_name,
                        is_window,
                        kernels,
                        &bind_input,
                        registry,
                        scope_id,
                    )?
                {
                    return Ok(binding);
                }
            }
            FunctionLookupStep::Builtin(_) => {
                return bind_builtin_with_constant_errors(
                    kernels,
                    &bind_input,
                    &evaluated_argument_constants,
                    constant_errors,
                );
            }
        }
    }

    bind_builtin_with_constant_errors(
        kernels,
        &bind_input,
        &evaluated_argument_constants,
        constant_errors,
    )
}

fn bind_builtin_with_constant_errors(
    kernels: &dyn FunctionKernels,
    bind_input: &FunctionBindInput<'_>,
    evaluated_argument_constants: &[Option<datafusion_common::ScalarValue>],
    constant_errors: Vec<Option<PlanServiceError>>,
) -> PlanServiceResult<ExternalFunctionBinding> {
    match kernels.bind_function(bind_input) {
        Ok(output) => encode_builtin_bind_output(output, evaluated_argument_constants),
        Err(bind_err) => {
            if let Some(eval_err) = constant_errors.into_iter().flatten().next() {
                return Err(eval_err);
            }
            Err(bind_err.into())
        }
    }
}

fn encode_builtin_bind_output(
    output: sail_plan_backend::registry::FunctionBindOutput,
    evaluated_argument_constants: &[Option<datafusion_common::ScalarValue>],
) -> PlanServiceResult<ExternalFunctionBinding> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let mut values = ValueStore::new();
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
    let argument_constants = if evaluated_argument_constants.iter().any(Option::is_some) {
        let encoded: Vec<Option<sail_plan_core::graph::TypedValue>> = evaluated_argument_constants
            .iter()
            .map(|opt| {
                opt.as_ref().and_then(|scalar| {
                    scalar_to_typed_value(&mut symbols, &mut data_types, &mut values, scalar).ok()
                })
            })
            .collect();
        if encoded.iter().any(Option::is_some) {
            encoded
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };
    let return_field = field_from_arrow(&mut symbols, &mut data_types, &output.return_field)?;
    let folded_literal = output
        .folded_literal
        .as_ref()
        .map(|scalar| scalar_to_typed_value(&mut symbols, &mut data_types, &mut values, scalar))
        .transpose()?;

    Ok(ExternalFunctionBinding {
        symbols,
        data_types,
        values,
        key_name,
        key_version: output.key_version,
        primitive_name,
        primitive_version: output.primitive_version,
        kind: output.kind,
        options: output.options,
        coercions,
        argument_constants,
        return_field,
        properties: output.properties,
        folded_literal,
        expansion: output.expansion,
    })
}

fn try_bind_session_dynamic_udf(
    context: &SessionContext,
    raw_name: &str,
    canonical: &str,
    is_window: bool,
    kernels: &dyn FunctionKernels,
    bind_input: &FunctionBindInput<'_>,
    registry: &mut ResourceRegistry,
    scope_id: u32,
) -> PlanServiceResult<Option<ExternalFunctionBinding>> {
    if let Ok(udaf) = context.udaf(raw_name).or_else(|_| context.udaf(canonical)) {
        let deterministic = udaf.signature().volatility == datafusion_expr::Volatility::Immutable;
        return pin_and_encode_dynamic_udf(
            raw_name,
            BuiltPythonUdf::Aggregate(udaf.as_ref().clone()),
            deterministic,
            is_window,
            kernels,
            bind_input,
            registry,
            scope_id,
        )
        .map(Some);
    }
    if !is_window && let Ok(udf) = context.udf(raw_name).or_else(|_| context.udf(canonical)) {
        let deterministic = udf.signature().volatility == datafusion_expr::Volatility::Immutable;
        return pin_and_encode_dynamic_udf(
            raw_name,
            BuiltPythonUdf::Scalar(udf.as_ref().clone()),
            deterministic,
            is_window,
            kernels,
            bind_input,
            registry,
            scope_id,
        )
        .map(Some);
    }
    Ok(None)
}

fn pin_and_encode_dynamic_udf(
    raw_name: &str,
    built: BuiltPythonUdf,
    deterministic: bool,
    is_window: bool,
    kernels: &dyn FunctionKernels,
    bind_input: &FunctionBindInput<'_>,
    registry: &mut ResourceRegistry,
    scope_id: u32,
) -> PlanServiceResult<ExternalFunctionBinding> {
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let (coercions, coerced_fields) = match &built {
        BuiltPythonUdf::Scalar(udf) => {
            if udf.inner().downcast_ref::<PySparkUDF>().is_some() {
                (
                    vec![None; bind_input.argument_fields.len()],
                    bind_input.argument_fields.clone(),
                )
            } else {
                let coerced = datafusion_expr::type_coercion::functions::fields_with_udf(
                    bind_input.argument_fields.as_slice(),
                    udf,
                )
                .map_err(PlanServiceError::DataFusion)?;
                if coerced.len() == bind_input.argument_fields.len() {
                    let targets = coerced
                        .iter()
                        .zip(bind_input.argument_fields.iter())
                        .map(|(target, raw)| {
                            if target.data_type() != raw.data_type() {
                                data_type_from_arrow(
                                    &mut symbols,
                                    &mut data_types,
                                    target.data_type(),
                                )
                                .map(Some)
                            } else {
                                Ok(None)
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    (targets, coerced)
                } else {
                    (
                        vec![None; bind_input.argument_fields.len()],
                        bind_input.argument_fields.clone(),
                    )
                }
            }
        }
        BuiltPythonUdf::Aggregate(udaf) => {
            if bind_input.argument_fields.is_empty()
                || udaf
                    .inner()
                    .downcast_ref::<PySparkGroupAggregateUDF>()
                    .is_some()
            {
                (
                    vec![None; bind_input.argument_fields.len()],
                    bind_input.argument_fields.clone(),
                )
            } else {
                let coerced = datafusion_expr::type_coercion::functions::fields_with_udf(
                    bind_input.argument_fields.as_slice(),
                    udaf,
                )
                .map_err(PlanServiceError::DataFusion)?;
                if coerced.len() == bind_input.argument_fields.len() {
                    let targets = coerced
                        .iter()
                        .zip(bind_input.argument_fields.iter())
                        .map(|(target, raw)| {
                            if target.data_type() != raw.data_type() {
                                data_type_from_arrow(
                                    &mut symbols,
                                    &mut data_types,
                                    target.data_type(),
                                )
                                .map(Some)
                            } else {
                                Ok(None)
                            }
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    (targets, coerced)
                } else {
                    (
                        vec![None; bind_input.argument_fields.len()],
                        bind_input.argument_fields.clone(),
                    )
                }
            }
        }
    };
    let (bound_id, primitive_name, kind, key_version, arrow_return_field) = match built {
        BuiltPythonUdf::Scalar(udf) => {
            if is_window {
                return Err(PlanServiceError::Unsupported(format!(
                    "unknown window function: {raw_name}"
                )));
            }
            let udf = Arc::new(udf);
            let coerced_input = FunctionBindInput {
                session: bind_input.session,
                name: bind_input.name,
                argument_fields: coerced_fields,
                argument_constants: bind_input.argument_constants.clone(),
                argument_names: bind_input.argument_names.clone(),
                argument_aliases: bind_input.argument_aliases.clone(),
                argument_lambdas: bind_input.argument_lambdas.clone(),
                order_by_fields: bind_input.order_by_fields.clone(),
                is_distinct: bind_input.is_distinct,
                is_user_defined: bind_input.is_user_defined,
                is_internal: bind_input.is_internal,
                ignore_nulls: bind_input.ignore_nulls,
                has_filter: bind_input.has_filter,
                has_order_by: bind_input.has_order_by,
                is_window: bind_input.is_window,
                is_generator: bind_input.is_generator,
                ansi_mode: bind_input.ansi_mode,
                session_timezone: bind_input.session_timezone.clone(),
                operation_timestamp_microseconds: bind_input.operation_timestamp_microseconds,
                default_catalog: bind_input.default_catalog.clone(),
                default_database: bind_input.default_database.clone(),
                session_user_id: bind_input.session_user_id.clone(),
                policy_options: bind_input.policy_options,
            };
            let field = kernels.infer_scalar_udf_field(Arc::clone(&udf), &coerced_input)?;
            let id = registry
                .register_bound_function(scope_id, BoundFunctionImplementation::Scalar(udf))?;
            (
                id,
                leased_udf_primitive_name(id),
                FunctionKind::Scalar,
                BUILTIN_PRIMITIVE_VERSION,
                field,
            )
        }
        BuiltPythonUdf::Aggregate(udaf) => {
            let udaf = Arc::new(udaf);
            let field_args: Vec<arrow_schema::FieldRef> = if coerced_fields.is_empty() {
                vec![Arc::new(arrow_schema::Field::new(
                    "arg0",
                    arrow_schema::DataType::Int64,
                    false,
                ))]
            } else {
                coerced_fields
            };
            let field = udaf
                .return_field(&field_args)
                .map_err(PlanBackendError::from)?
                .as_ref()
                .clone();
            let id = registry
                .register_bound_function(scope_id, BoundFunctionImplementation::Aggregate(udaf))?;
            let (kind, key_version) = if is_window {
                (FunctionKind::Window, 3)
            } else {
                (FunctionKind::Aggregate, BUILTIN_PRIMITIVE_VERSION)
            };
            (id, leased_udaf_primitive_name(id), kind, key_version, field)
        }
    };

    let key_name = symbols
        .intern(&format!("{raw_name}#leased_{}", bound_id.0))
        .map_err(PlanBackendError::from)?;
    let primitive_symbol = symbols
        .intern(&primitive_name)
        .map_err(PlanBackendError::from)?;
    let return_field = field_from_arrow(&mut symbols, &mut data_types, &arrow_return_field)?;
    let options = FunctionOptions::opaque(deterministic);
    let properties = ExpressionProperties {
        volatile: !deterministic,
        fallible: true,
        constant: false,
    };

    Ok(ExternalFunctionBinding {
        symbols,
        data_types,
        values: ValueStore::new(),
        key_name,
        key_version,
        primitive_name: primitive_symbol,
        primitive_version: BUILTIN_PRIMITIVE_VERSION,
        kind,
        options,
        coercions,
        argument_constants: Vec::new(),
        return_field,
        properties,
        folded_literal: None,
        expansion: None,
    })
}

enum BuiltPythonUdf {
    Scalar(ScalarUDF),
    Aggregate(AggregateUDF),
}

fn build_inline_python_udf(
    registered_name: &str,
    inline_udf: &HostInlineUdf,
    input_types: &[arrow_schema::DataType],
    argument_names: &[String],
    kwarg_names: &[Option<String>],
    is_window: bool,
    udf_config: Arc<PySparkUdfConfig>,
) -> PlanServiceResult<BuiltPythonUdf> {
    let HostUdfKind::Python {
        output_type,
        eval_type,
        command,
        python_version,
    } = &inline_udf.kind
    else {
        return Err(PlanServiceError::Unsupported(format!(
            "unsupported inline UDF definition for {}",
            inline_udf.function_name
        )));
    };
    build_python_udf_common(
        registered_name,
        python_version,
        command,
        *eval_type,
        inline_udf.deterministic,
        input_types,
        argument_names,
        kwarg_names,
        output_type.clone(),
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
    eval_type: PySparkUdfType,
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
        PySparkUdfType::GroupedAggPandas | PySparkUdfType::GroupedAggPandasIter => {
            Some(PySparkGroupAggKind::Pandas)
        }
        PySparkUdfType::GroupedAggArrow | PySparkUdfType::GroupedAggArrowIter => {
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
        PySparkUdfType::Batched => PySparkUdfKind::Batch,
        PySparkUdfType::ArrowBatched => PySparkUdfKind::ArrowBatch,
        PySparkUdfType::ScalarPandas => PySparkUdfKind::ScalarPandas,
        PySparkUdfType::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
        PySparkUdfType::ScalarArrow => PySparkUdfKind::ScalarArrow,
        PySparkUdfType::ScalarArrowIter => PySparkUdfKind::ScalarArrowIter,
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

fn literal_bool_state(graph: &PlanGraph, id: ExpressionId) -> Option<Option<bool>> {
    let expr = graph.expression(id)?;
    let tv = expr.kind.as_literal()?;
    match tv.value {
        None => Some(None),
        Some(value_id) => match graph.value(value_id) {
            Some(sail_plan_core::graph::Value::Boolean(b)) => Some(Some(*b)),
            _ => None,
        },
    }
}

fn statically_chosen_branch(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Option<ExpressionId>> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Case(case) if case.operand.is_none() => {
            for &(when_id, then_id) in &case.when_then {
                match literal_bool_state(graph, when_id) {
                    Some(Some(true)) => return Some(Some(then_id)),
                    Some(Some(false)) | Some(None) => {}
                    None => return None,
                }
            }
            Some(case.else_expr)
        }
        ExpressionKind::Binary {
            operator: sail_plan_core::graph::BinaryOperator::And,
            left,
            right: _,
        } if matches!(literal_bool_state(graph, *left), Some(Some(false))) => Some(Some(*left)),
        ExpressionKind::Binary {
            operator: sail_plan_core::graph::BinaryOperator::Or,
            left,
            right: _,
        } if matches!(literal_bool_state(graph, *left), Some(Some(true))) => Some(Some(*left)),
        ExpressionKind::FunctionCall(call) => {
            let Deferred::Ready(function_id) = call.function else {
                return None;
            };
            let definition = graph.resources().function(function_id)?;
            let primitive_name = graph.symbols().get(definition.primitive.name)?;
            match primitive_name {
                "spark.scalar.if" | "spark.scalar.iff" if call.arguments.len() == 3 => {
                    match literal_bool_state(graph, call.arguments[0].expression) {
                        Some(Some(true)) => Some(Some(call.arguments[1].expression)),
                        Some(Some(false)) | Some(None) => Some(Some(call.arguments[2].expression)),
                        None => None,
                    }
                }
                "spark.scalar.coalesce" | "spark.scalar.ifnull" | "spark.scalar.nvl" => {
                    for arg in &call.arguments {
                        let arg_expr = graph.expression(arg.expression)?;
                        let tv = arg_expr.kind.as_literal()?;
                        if tv.value.is_some() {
                            return Some(Some(arg.expression));
                        }
                    }
                    None
                }
                _ => None,
            }
        }
        _ => None,
    }
}

pub(crate) fn expression_is_foldable_constant(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut stack = vec![root];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= visited.len() {
            return false;
        }
        if visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(id) else {
            return false;
        };
        if let Some(chosen) = statically_chosen_branch(graph, id) {
            if let Some(branch) = chosen {
                stack.push(branch);
            }
            continue;
        }
        if matches!(expr.properties, Deferred::Ready(props) if props.volatile) {
            return false;
        }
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
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::ArgumentSlot(_) => return false,
            ExpressionKind::Case(case) if case.operand.is_none() => {
                let mut always_matched = false;
                for &(when_id, then_id) in &case.when_then {
                    stack.push(when_id);
                    match literal_bool_state(graph, when_id) {
                        Some(Some(true)) => {
                            stack.push(then_id);
                            always_matched = true;
                            break;
                        }
                        Some(Some(false)) | Some(None) => {}
                        None => stack.push(then_id),
                    }
                }
                if !always_matched && let Some(else_id) = case.else_expr {
                    stack.push(else_id);
                }
            }
            ExpressionKind::Binary {
                operator: sail_plan_core::graph::BinaryOperator::And,
                left,
                right,
            } => {
                stack.push(*left);
                if !matches!(literal_bool_state(graph, *left), Some(Some(false))) {
                    stack.push(*right);
                }
            }
            ExpressionKind::Binary {
                operator: sail_plan_core::graph::BinaryOperator::Or,
                left,
                right,
            } => {
                stack.push(*left);
                if !matches!(literal_bool_state(graph, *left), Some(Some(true))) {
                    stack.push(*right);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                let Deferred::Ready(function_id) = call.function else {
                    return false;
                };
                if !matches!(expr.properties, Deferred::Ready(props) if props.constant && !props.volatile)
                {
                    return false;
                }
                let Some(definition) = graph.resources().function(function_id) else {
                    return false;
                };
                if !definition.options.foldable || !definition.options.deterministic {
                    return false;
                }
                let Some(primitive_name) = graph.symbols().get(definition.primitive.name) else {
                    return false;
                };
                if parse_leased_function_id(primitive_name).is_some() {
                    return false;
                }
                expr.push_children(&mut stack);
            }
            _ => expr.push_children(&mut stack),
        }
    }
    true
}

/// Outcome of evaluating a constant expression at planning time, keeping non-foldable
/// expressions distinct from genuine semantic/evaluation errors.
pub(crate) enum ConstantEvalOutcome {
    Value(datafusion_common::ScalarValue),
    NotFoldable,
    Error(PlanServiceError),
}

fn evaluate_constant_fragment_outcome(
    fragment: &ExpressionFragment,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    if fragment.roots.len() != 1
        || fragment.input_schema.is_some()
        || !fragment.parameters.is_empty()
    {
        return ConstantEvalOutcome::NotFoldable;
    }
    let eval_graph = match fragment.to_eval_graph() {
        Ok(g) => g,
        Err(_) => return ConstantEvalOutcome::NotFoldable,
    };
    let root = fragment.roots[0];
    evaluate_constant_expression(&eval_graph, root, kernels, bound_functions)
}

fn simplify_dead_constant_branches(graph: &mut PlanGraph, root: ExpressionId) -> ExpressionId {
    if let Some(chosen) = statically_chosen_branch(graph, root) {
        let root_field = graph
            .expression(root)
            .and_then(|e| e.field.as_ready().cloned());
        return match chosen {
            Some(branch) => {
                let simplified = simplify_dead_constant_branches(graph, branch);
                let branch_ty = graph
                    .expression(simplified)
                    .and_then(|e| e.field.as_ready().map(|f| f.data_type));
                if let (Some(rf), Some(bt)) = (root_field, branch_ty)
                    && rf.data_type != bt
                    && let Some(node) = graph.expression_mut(root)
                {
                    node.kind = ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                        expression: simplified,
                        target_type: rf.data_type,
                        naming: sail_plan_core::graph::CastNaming::Cast,
                        is_try: false,
                    });
                    return root;
                }
                simplified
            }
            None => {
                if let Some(field) = root_field {
                    let data_type = field.data_type;
                    if let Some(node) = graph.expression_mut(root) {
                        node.kind = ExpressionKind::Literal(sail_plan_core::graph::TypedValue {
                            data_type,
                            value: None,
                        });
                    }
                }
                root
            }
        };
    }
    // For searched `CASE` where an earlier `WHEN` is non-literal, strip statically false/null
    // arms and truncate after the first statically true arm so dead branches are never built or
    // evaluated (matching `expression_is_foldable_constant`).
    if let Some(ExpressionKind::Case(case)) = graph.expression(root).map(|e| &e.kind)
        && case.operand.is_none()
    {
        let when_then = case.when_then.clone();
        let orig_else = case.else_expr;
        let mut live_arms = Vec::with_capacity(when_then.len());
        let mut always_matched = false;
        let mut pruned = false;
        for &(when_id, then_id) in &when_then {
            match literal_bool_state(graph, when_id) {
                Some(Some(false)) | Some(None) => {
                    pruned = true;
                }
                Some(Some(true)) => {
                    live_arms.push((when_id, then_id));
                    always_matched = true;
                    if live_arms.len() < when_then.len() || orig_else.is_some() {
                        pruned = true;
                    }
                    break;
                }
                None => {
                    live_arms.push((when_id, then_id));
                }
            }
        }
        if pruned {
            let new_else = if always_matched { None } else { orig_else };
            if live_arms.is_empty() {
                let root_field = graph
                    .expression(root)
                    .and_then(|e| e.field.as_ready().cloned());
                return match new_else {
                    Some(else_id) => {
                        let simplified = simplify_dead_constant_branches(graph, else_id);
                        let branch_ty = graph
                            .expression(simplified)
                            .and_then(|e| e.field.as_ready().map(|f| f.data_type));
                        if let (Some(rf), Some(bt)) = (root_field, branch_ty)
                            && rf.data_type != bt
                            && let Some(node) = graph.expression_mut(root)
                        {
                            node.kind =
                                ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                                    expression: simplified,
                                    target_type: rf.data_type,
                                    naming: sail_plan_core::graph::CastNaming::Cast,
                                    is_try: false,
                                });
                            return root;
                        }
                        simplified
                    }
                    None => {
                        if let Some(field) = root_field {
                            let data_type = field.data_type;
                            if let Some(node) = graph.expression_mut(root) {
                                node.kind =
                                    ExpressionKind::Literal(sail_plan_core::graph::TypedValue {
                                        data_type,
                                        value: None,
                                    });
                            }
                        }
                        root
                    }
                };
            }
            if let Some(node) = graph.expression_mut(root)
                && let ExpressionKind::Case(ref mut c) = node.kind
            {
                c.when_then = live_arms;
                c.else_expr = new_else;
            }
        }
    }
    let children: Vec<ExpressionId> = graph
        .expression(root)
        .map(|expr| {
            let mut out = Vec::new();
            expr.push_children(&mut out);
            out
        })
        .unwrap_or_default();
    let mut remapped = Vec::with_capacity(children.len());
    let mut changed = false;
    for child in children {
        let next = simplify_dead_constant_branches(graph, child);
        if next != child {
            changed = true;
        }
        remapped.push((child, next));
    }
    if changed && let Some(node) = graph.expression_mut(root) {
        node.remap_children_from_pairs(&remapped);
    }
    root
}

pub(crate) fn evaluate_constant_expression(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    evaluate_constant_expression_inner(graph, expr_id, None, kernels, bound_functions)
}

pub(crate) struct ConstantCastOptions<'a> {
    pub target_field: &'a arrow_schema::Field,
    pub is_try: bool,
    pub ansi_mode: bool,
    pub session_timezone: &'a str,
}

/// Evaluates `expr_id` only after verifying constant-folding eligibility, optionally applying a
/// physical cast to `cast_options.target_field` strictly after eligibility succeeds.
pub(crate) fn evaluate_constant_expression_with_cast(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    cast_options: ConstantCastOptions<'_>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    evaluate_constant_expression_inner(graph, expr_id, Some(cast_options), kernels, bound_functions)
}

fn evaluate_constant_expression_inner(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    cast_options: Option<ConstantCastOptions<'_>>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> ConstantEvalOutcome {
    if !expression_is_foldable_constant(graph, expr_id) {
        return ConstantEvalOutcome::NotFoldable;
    }
    // Resolve statically short-circuited lazy expressions (including nested ones) before building
    // physical expressions so dead branches are never built or evaluated.
    let mut simplified_graph = graph.clone();
    let simplified_root = simplify_dead_constant_branches(&mut simplified_graph, expr_id);
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let mut phys = match sail_plan_backend::kernel::build_physical_expression(
        &simplified_graph,
        simplified_root,
        &empty_schema,
        kernels,
        bound_functions,
    ) {
        Ok(p) => p,
        Err(e) => return ConstantEvalOutcome::Error(PlanServiceError::Backend(e)),
    };
    if let Some(opts) = cast_options {
        phys = match sail_plan_backend::kernel::build_physical_cast(
            phys,
            opts.target_field,
            opts.is_try,
            opts.ansi_mode,
            opts.session_timezone,
            empty_schema.as_ref(),
        ) {
            Ok(p) => p,
            Err(e) => return ConstantEvalOutcome::Error(PlanServiceError::Backend(e)),
        };
    }
    let batch = match arrow::record_batch::RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(1)),
    ) {
        Ok(b) => b,
        Err(e) => {
            return ConstantEvalOutcome::Error(PlanServiceError::DataFusion(
                datafusion_common::DataFusionError::ArrowError(Box::new(e), None),
            ));
        }
    };
    match phys.evaluate(&batch) {
        Ok(datafusion_expr::ColumnarValue::Scalar(s)) => ConstantEvalOutcome::Value(s),
        Ok(datafusion_expr::ColumnarValue::Array(arr)) if !arr.is_empty() => {
            match datafusion_common::ScalarValue::try_from_array(&arr, 0) {
                Ok(s) => ConstantEvalOutcome::Value(s),
                Err(e) => ConstantEvalOutcome::Error(PlanServiceError::DataFusion(e)),
            }
        }
        Ok(_) => ConstantEvalOutcome::NotFoldable,
        Err(e) => ConstantEvalOutcome::Error(PlanServiceError::DataFusion(e)),
    }
}
