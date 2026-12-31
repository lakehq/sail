// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef};
use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::{AggregateUDF, ScalarUDF, Volatility};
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
    BoundFunctionImplementation, FunctionBindInput, FunctionBindOutput, FunctionKernels,
    FunctionLookupStep, ResourceRegistry, leased_udaf_primitive_name, leased_udf_primitive_name,
};
use sail_plan_core::graph::{
    ExpressionProperties, FunctionKind, FunctionOptions, FunctionPrimitiveKey,
    GeneratorOutputShape, SymbolTable, TypedValue, ValueStore,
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
use crate::operation::{
    CatalogLookupState, DiscoveredFunctionHandle, DiscoveredFunctionTarget, EvaluationContext,
    HostInlineUdf, HostUdfKind, InlineUdfHandle,
};
use crate::services::function::constant::{
    ConstantEvalOutcome, evaluate_constant_fragment_outcome,
};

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
        argument_names.push(if let Some(alias) = &arg.alias {
            alias.clone()
        } else if arg.is_column {
            arrow_field.name().clone()
        } else {
            String::new()
        });
        argument_aliases.push(arg.alias.clone());
        argument_fields.push(Arc::new(arrow_field));
        argument_lambdas.push(arg.lambda_parameters.clone());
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

    let input_types: Vec<DataType> = argument_fields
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
        if let DiscoveredFunctionTarget::Builtin {
            canonical_name,
            is_system,
        } = target
        {
            let pinned_names = [canonical_name.clone()];
            let mut pinned_input = bind_input;
            pinned_input.name = pinned_names.as_slice();
            if *is_system {
                pinned_input.is_internal = Some(true);
            }
            return bind_builtin_with_constant_errors(
                kernels,
                &pinned_input,
                &evaluated_argument_constants,
                constant_errors,
            );
        }
        let pin_ctx = DynamicUdfPinContext {
            is_window,
            kernels,
            bind_input: &bind_input,
            scope_id,
        };
        let python_ctx = PythonUdfBindContext {
            input_types: &input_types,
            argument_names: &bind_input.argument_names,
            kwarg_names: &bind_input.argument_aliases,
            is_window,
            udf_config: Arc::clone(&config.pyspark_udf_config),
        };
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
                let built = build_inline_python_udf(display_name, inline_udf, &python_ctx)?;
                pin_and_encode_dynamic_udf(
                    display_name,
                    built,
                    inline_udf.deterministic,
                    &pin_ctx,
                    registry,
                )
            }
            DiscoveredFunctionTarget::CatalogUdf { raw_name, udf } if is_generator => {
                bind_catalog_generator_udtf(
                    raw_name,
                    udf,
                    &input_types,
                    &evaluated_argument_constants,
                    &bind_input.argument_aliases,
                    Arc::clone(&config.pyspark_udf_config),
                    registry,
                    scope_id,
                )
            }
            DiscoveredFunctionTarget::CatalogUdf { raw_name, udf } if !is_generator => {
                if let Some(unresolved) = udf.inner().downcast_ref::<PySparkUnresolvedUDF>() {
                    let built = build_catalog_python_udf(raw_name, unresolved, &python_ctx)?;
                    pin_and_encode_dynamic_udf(
                        raw_name,
                        built,
                        unresolved.deterministic(),
                        &pin_ctx,
                        registry,
                    )
                } else {
                    let deterministic = udf.signature().volatility == Volatility::Immutable;
                    pin_and_encode_dynamic_udf(
                        raw_name,
                        BuiltPythonUdf::Scalar((**udf).clone()),
                        deterministic,
                        &pin_ctx,
                        registry,
                    )
                }
            }
            DiscoveredFunctionTarget::SessionUdaf { raw_name, udaf } if !is_generator => {
                let deterministic = udaf.signature().volatility == Volatility::Immutable;
                pin_and_encode_dynamic_udf(
                    raw_name,
                    BuiltPythonUdf::Aggregate((**udaf).clone()),
                    deterministic,
                    &pin_ctx,
                    registry,
                )
            }
            DiscoveredFunctionTarget::SessionUdf { raw_name, udf } if !is_generator => {
                let deterministic = udf.signature().volatility == Volatility::Immutable;
                pin_and_encode_dynamic_udf(
                    raw_name,
                    BuiltPythonUdf::Scalar((**udf).clone()),
                    deterministic,
                    &pin_ctx,
                    registry,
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
            DiscoveredFunctionTarget::Builtin { .. } => unreachable!(),
        };
    }

    // 1. Unpinned request: follow the centralized candidate order from `FunctionResolver`
    //    without duplicating precedence policy in the service.
    let pin_ctx = DynamicUdfPinContext {
        is_window,
        kernels,
        bind_input: &bind_input,
        scope_id,
    };
    let python_ctx = PythonUdfBindContext {
        input_types: &input_types,
        argument_names: &bind_input.argument_names,
        kwarg_names: &bind_input.argument_aliases,
        is_window,
        udf_config: Arc::clone(&config.pyspark_udf_config),
    };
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
                let built = build_inline_python_udf(display_name, inline_udf, &python_ctx)?;
                return pin_and_encode_dynamic_udf(
                    display_name,
                    built,
                    inline_udf.deterministic,
                    &pin_ctx,
                    registry,
                );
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
                        if is_generator {
                            return bind_catalog_generator_udtf(
                                &raw_name,
                                &catalog_udf,
                                &input_types,
                                &evaluated_argument_constants,
                                &bind_input.argument_aliases,
                                Arc::clone(&config.pyspark_udf_config),
                                registry,
                                scope_id,
                            );
                        }
                        if let Some(unresolved) =
                            catalog_udf.inner().downcast_ref::<PySparkUnresolvedUDF>()
                        {
                            let built =
                                build_catalog_python_udf(&raw_name, unresolved, &python_ctx)?;
                            return pin_and_encode_dynamic_udf(
                                &raw_name,
                                built,
                                unresolved.deterministic(),
                                &pin_ctx,
                                registry,
                            );
                        }
                        let deterministic =
                            catalog_udf.signature().volatility == Volatility::Immutable;
                        return pin_and_encode_dynamic_udf(
                            &raw_name,
                            BuiltPythonUdf::Scalar(catalog_udf),
                            deterministic,
                            &pin_ctx,
                            registry,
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
                        &pin_ctx,
                        registry,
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

struct DynamicUdfPinContext<'a, 'b> {
    is_window: bool,
    kernels: &'a dyn FunctionKernels,
    bind_input: &'a FunctionBindInput<'b>,
    scope_id: u32,
}

struct PythonUdfBindContext<'a> {
    input_types: &'a [DataType],
    argument_names: &'a [String],
    kwarg_names: &'a [Option<String>],
    is_window: bool,
    udf_config: Arc<PySparkUdfConfig>,
}

struct PythonUdfSpec<'a> {
    registered_name: &'a str,
    python_version: &'a str,
    command: &'a [u8],
    eval_type: PySparkUdfType,
    deterministic: bool,
    arrow_output_type: DataType,
}

enum BuiltPythonUdf {
    Scalar(ScalarUDF),
    Aggregate(AggregateUDF),
}

fn bind_builtin_with_constant_errors(
    kernels: &dyn FunctionKernels,
    bind_input: &FunctionBindInput<'_>,
    evaluated_argument_constants: &[Option<ScalarValue>],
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
    output: FunctionBindOutput,
    evaluated_argument_constants: &[Option<ScalarValue>],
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
        let encoded: Vec<Option<TypedValue>> = evaluated_argument_constants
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
    pin_ctx: &DynamicUdfPinContext<'_, '_>,
    registry: &mut ResourceRegistry,
) -> PlanServiceResult<Option<ExternalFunctionBinding>> {
    if let Ok(udaf) = context.udaf(raw_name).or_else(|_| context.udaf(canonical)) {
        let deterministic = udaf.signature().volatility == Volatility::Immutable;
        return pin_and_encode_dynamic_udf(
            raw_name,
            BuiltPythonUdf::Aggregate(udaf.as_ref().clone()),
            deterministic,
            pin_ctx,
            registry,
        )
        .map(Some);
    }
    if !pin_ctx.is_window
        && let Ok(udf) = context.udf(raw_name).or_else(|_| context.udf(canonical))
    {
        let deterministic = udf.signature().volatility == Volatility::Immutable;
        return pin_and_encode_dynamic_udf(
            raw_name,
            BuiltPythonUdf::Scalar(udf.as_ref().clone()),
            deterministic,
            pin_ctx,
            registry,
        )
        .map(Some);
    }
    Ok(None)
}

fn bind_catalog_generator_udtf(
    raw_name: &str,
    udf: &ScalarUDF,
    input_types: &[DataType],
    argument_constants: &[Option<ScalarValue>],
    argument_aliases: &[Option<String>],
    udf_config: Arc<PySparkUdfConfig>,
    registry: &mut ResourceRegistry,
    scope_id: u32,
) -> PlanServiceResult<ExternalFunctionBinding> {
    let Some(unresolved) = udf.inner().downcast_ref::<PySparkUnresolvedUDF>() else {
        return Err(PlanServiceError::Backend(PlanBackendError::Unsupported(
            format!("catalog function '{raw_name}' is not a Python UDTF generator"),
        )));
    };
    if !matches!(
        unresolved.eval_type(),
        PySparkUdfType::Table | PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf
    ) {
        return Err(PlanServiceError::Backend(PlanBackendError::Unsupported(
            format!("catalog function '{raw_name}' cannot bind as generator"),
        )));
    }
    let kwargs: Vec<Option<String>> = argument_aliases.to_vec();
    let argument_is_tables = vec![false; input_types.len()];
    let return_type = match unresolved.output_type() {
        Some(rt) => rt.clone(),
        None => sail_python_udf::cereal::pyspark_udtf::PySparkUdtfPayload::analyze(
            unresolved.python_version(),
            unresolved.command(),
            unresolved.eval_type(),
            input_types,
            argument_constants,
            &kwargs,
            &argument_is_tables,
            udf_config.arrow_use_large_var_types,
        )
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?,
    };
    let bound_id = registry.register_bound_function(
        scope_id,
        BoundFunctionImplementation::GeneratorUdtf(Arc::new(
            sail_plan_backend::registry::BoundPythonUdtfGenerator {
                name: raw_name.to_string(),
                python_version: unresolved.python_version().to_string(),
                eval_type: unresolved.eval_type(),
                command: unresolved.command().to_vec(),
                return_type: return_type.clone(),
                deterministic: unresolved.deterministic(),
                kwargs,
                config: udf_config,
            },
        )),
    )?;
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let values = ValueStore::new();
    let key_name = symbols.intern(raw_name).map_err(PlanBackendError::from)?;
    let primitive_name = symbols
        .intern(&leased_udf_primitive_name(bound_id))
        .map_err(PlanBackendError::from)?;
    let return_arrow_field = Field::new(raw_name, return_type, false);
    let return_field = field_from_arrow(&mut symbols, &mut data_types, &return_arrow_field)?;
    let mut options = FunctionOptions::opaque(unresolved.deterministic());
    options.generator_shape = GeneratorOutputShape::Stack;
    let mut properties = ExpressionProperties::pure_total();
    properties.volatile = !unresolved.deterministic();
    Ok(ExternalFunctionBinding {
        symbols,
        data_types,
        values,
        key_name,
        key_version: FunctionPrimitiveKey::DEFAULT_VERSION,
        primitive_name,
        primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
        kind: FunctionKind::Generator,
        options,
        coercions: vec![None; input_types.len()],
        argument_constants: Vec::new(),
        return_field,
        properties,
        folded_literal: None,
        expansion: None,
    })
}

fn pin_and_encode_dynamic_udf(
    raw_name: &str,
    built: BuiltPythonUdf,
    deterministic: bool,
    pin_ctx: &DynamicUdfPinContext<'_, '_>,
    registry: &mut ResourceRegistry,
) -> PlanServiceResult<ExternalFunctionBinding> {
    let bind_input = pin_ctx.bind_input;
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
                let coerced = fields_with_udf(bind_input.argument_fields.as_slice(), udf)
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
                let coerced = fields_with_udf(bind_input.argument_fields.as_slice(), udaf)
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
    let fingerprint =
        dynamic_udf_share_fingerprint(raw_name, &built, deterministic, pin_ctx.is_window);
    let (bound_id, primitive_name, kind, key_version, arrow_return_field) = match built {
        BuiltPythonUdf::Scalar(udf) => {
            if pin_ctx.is_window {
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
            let field = pin_ctx
                .kernels
                .infer_scalar_udf_field(Arc::clone(&udf), &coerced_input)?;
            let id = registry.register_bound_function(
                pin_ctx.scope_id,
                BoundFunctionImplementation::Scalar(udf),
            )?;
            (
                id,
                leased_udf_primitive_name(id),
                FunctionKind::Scalar,
                FunctionPrimitiveKey::DEFAULT_VERSION,
                field,
            )
        }
        BuiltPythonUdf::Aggregate(udaf) => {
            let udaf = Arc::new(udaf);
            let field_args: Vec<FieldRef> = if coerced_fields.is_empty() {
                vec![Arc::new(Field::new("arg0", DataType::Int64, false))]
            } else {
                coerced_fields
            };
            let field = udaf
                .return_field(&field_args)
                .map_err(PlanBackendError::from)?
                .as_ref()
                .clone();
            let id = registry.register_bound_function(
                pin_ctx.scope_id,
                BoundFunctionImplementation::Aggregate(udaf),
            )?;
            let (kind, key_version) = if pin_ctx.is_window {
                (FunctionKind::Window, 3)
            } else {
                (
                    FunctionKind::Aggregate,
                    FunctionPrimitiveKey::DEFAULT_VERSION,
                )
            };
            (id, leased_udaf_primitive_name(id), kind, key_version, field)
        }
    };

    let key_name = symbols
        .intern(&format!(
            "{raw_name}#udf_{fingerprint:016x}#leased_{}",
            bound_id.0
        ))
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
        primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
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

fn dynamic_udf_share_fingerprint(
    raw_name: &str,
    built: &BuiltPythonUdf,
    deterministic: bool,
    is_window: bool,
) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let mut hasher = DefaultHasher::new();
    raw_name.hash(&mut hasher);
    deterministic.hash(&mut hasher);
    is_window.hash(&mut hasher);
    match built {
        BuiltPythonUdf::Scalar(udf) => {
            0u8.hash(&mut hasher);
            let inner = udf.inner();
            if let Some(py) = inner.downcast_ref::<PySparkUDF>() {
                py.to_shared().hash(&mut hasher);
            } else if let Some(py) = inner
                .downcast_ref::<sail_python_udf::udf::pyspark_cogroup_map_udf::PySparkCoGroupMapUDF>(
                )
            {
                py.to_shared().hash(&mut hasher);
            } else {
                udf.hash(&mut hasher);
            }
        }
        BuiltPythonUdf::Aggregate(udaf) => {
            1u8.hash(&mut hasher);
            let inner = udaf.inner();
            if let Some(py) = inner.downcast_ref::<PySparkGroupAggregateUDF>() {
                py.to_shared().hash(&mut hasher);
            } else if let Some(py) = inner
                .downcast_ref::<sail_python_udf::udf::pyspark_group_map_udf::PySparkGroupMapUDF>(
            ) {
                py.to_shared().hash(&mut hasher);
            } else {
                udaf.hash(&mut hasher);
            }
        }
    }
    hasher.finish()
}

fn build_inline_python_udf(
    registered_name: &str,
    inline_udf: &HostInlineUdf,
    ctx: &PythonUdfBindContext<'_>,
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
        PythonUdfSpec {
            registered_name,
            python_version,
            command,
            eval_type: *eval_type,
            deterministic: inline_udf.deterministic,
            arrow_output_type: output_type.clone(),
        },
        ctx,
    )
}

fn build_catalog_python_udf(
    registered_name: &str,
    unresolved: &PySparkUnresolvedUDF,
    ctx: &PythonUdfBindContext<'_>,
) -> PlanServiceResult<BuiltPythonUdf> {
    let arrow_output_type = unresolved.output_type().cloned().unwrap_or(DataType::Utf8);
    build_python_udf_common(
        PythonUdfSpec {
            registered_name,
            python_version: unresolved.python_version(),
            command: unresolved.command(),
            eval_type: unresolved.eval_type(),
            deterministic: unresolved.deterministic(),
            arrow_output_type,
        },
        ctx,
    )
}

fn build_python_udf_common(
    spec: PythonUdfSpec<'_>,
    ctx: &PythonUdfBindContext<'_>,
) -> PlanServiceResult<BuiltPythonUdf> {
    let arg_offsets: Vec<usize> = (0..ctx.input_types.len()).collect();
    let payload = PySparkUdfPayload::build(
        spec.python_version,
        spec.command,
        spec.eval_type,
        &arg_offsets,
        ctx.input_types,
        ctx.kwarg_names,
        &ctx.udf_config,
    )
    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;

    let group_agg_kind = match spec.eval_type {
        PySparkUdfType::GroupedAggPandas | PySparkUdfType::GroupedAggPandasIter => {
            Some(PySparkGroupAggKind::Pandas)
        }
        PySparkUdfType::GroupedAggArrow | PySparkUdfType::GroupedAggArrowIter => {
            Some(PySparkGroupAggKind::Arrow)
        }
        _ => None,
    };
    if let Some(agg_kind) = group_agg_kind {
        let actual_arg_count = ctx.input_types.len();
        let effective_input_types = if ctx.input_types.is_empty() {
            vec![DataType::Int64]
        } else {
            ctx.input_types.to_vec()
        };
        let mode = if ctx.is_window {
            PySparkAggregateMode::Window
        } else {
            PySparkAggregateMode::Grouped
        };
        let udaf = PySparkGroupAggregateUDF::new(
            agg_kind,
            mode,
            spec.registered_name.to_string(),
            payload,
            spec.deterministic,
            ctx.argument_names.to_vec(),
            effective_input_types,
            spec.arrow_output_type,
            Arc::clone(&ctx.udf_config),
            actual_arg_count,
        );
        return Ok(BuiltPythonUdf::Aggregate(AggregateUDF::from(udaf)));
    }

    let kind = match spec.eval_type {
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
        spec.registered_name.to_string(),
        payload,
        spec.deterministic,
        ctx.input_types.to_vec(),
        spec.arrow_output_type,
        Arc::clone(&ctx.udf_config),
    );
    Ok(BuiltPythonUdf::Scalar(ScalarUDF::from(udf)))
}
