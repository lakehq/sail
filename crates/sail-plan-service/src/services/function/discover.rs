// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::execution::FunctionRegistry;
use datafusion::prelude::SessionContext;
use datafusion_expr::Volatility;
use sail_catalog::manager::CatalogManager;
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_backend::registry::{FunctionKernels, FunctionLookupStep, FunctionNamespace};
use sail_plan_core::graph::{
    FunctionInvocationCapabilities, GeneratorOutputShape, HigherOrderSignature,
};
use sail_plan_engine::runtime::{FunctionDiscoverLookupRequest, FunctionDiscoveryResponse};
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;

use crate::error::PlanServiceResult;
use crate::operation::{
    CatalogLookupState, DiscoveredFunctionTarget, HostUdfKind, InlineUdfHandle,
};

fn struct_field_names_from_arrow(data_type: &arrow_schema::DataType) -> Vec<String> {
    match data_type {
        arrow_schema::DataType::Struct(fields) => fields.iter().map(|f| f.name().clone()).collect(),
        _ => Vec::new(),
    }
}

/// Discovers invocation capabilities for one pending function call before analyzer desugaring
/// without mutating session state, pinning the selected definition into `catalog_state` so later
/// binding binds against the exact same definition even if session registrations change during
/// suspension.
pub fn discover_function_request(
    context: &SessionContext,
    kernels: &dyn FunctionKernels,
    catalog_state: &mut CatalogLookupState,
    request: &FunctionDiscoverLookupRequest,
) -> PlanServiceResult<FunctionDiscoveryResponse> {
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
                let (deterministic, output_field_names) = catalog_state
                    .inline_udf(inline_handle)
                    .map(|u| {
                        let fields = match &u.kind {
                            HostUdfKind::Python { output_type, .. } => {
                                struct_field_names_from_arrow(output_type)
                            }
                            _ => Vec::new(),
                        };
                        (u.deterministic, fields)
                    })
                    .unwrap_or((false, Vec::new()));
                let handle = catalog_state.register_discovered_function(
                    DiscoveredFunctionTarget::Inline(inline_handle),
                )?;
                return Ok(FunctionDiscoveryResponse {
                    capabilities: FunctionInvocationCapabilities {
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
                    },
                    output_field_names,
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
                        let is_udtf = catalog_udf
                            .inner()
                            .downcast_ref::<PySparkUnresolvedUDF>()
                            .is_some_and(|u| {
                                matches!(
                                    u.eval_type(),
                                    PySparkUdfType::Table
                                        | PySparkUdfType::ArrowTable
                                        | PySparkUdfType::ArrowUdtf
                                )
                            });
                        let output_field_names = catalog_udf
                            .inner()
                            .downcast_ref::<PySparkUnresolvedUDF>()
                            .and_then(|u| u.output_type())
                            .map(struct_field_names_from_arrow)
                            .unwrap_or_default();
                        let volatile = catalog_udf
                            .inner()
                            .downcast_ref::<PySparkUnresolvedUDF>()
                            .map(|u| !u.deterministic())
                            .unwrap_or_else(|| {
                                catalog_udf.signature().volatility != Volatility::Immutable
                            });
                        let handle = catalog_state.register_discovered_function(
                            DiscoveredFunctionTarget::CatalogUdf {
                                raw_name,
                                udf: Arc::new(catalog_udf),
                            },
                        )?;
                        return Ok(FunctionDiscoveryResponse {
                            capabilities: FunctionInvocationCapabilities {
                                is_scalar: !is_agg && !is_udtf,
                                is_aggregate: is_agg,
                                is_window: is_agg,
                                aggregate_as_window: is_agg,
                                is_generator: is_udtf,
                                is_outer_generator: false,
                                generator_shape: if is_udtf {
                                    GeneratorOutputShape::Stack
                                } else {
                                    GeneratorOutputShape::None
                                },
                                higher_order_signature: HigherOrderSignature::None,
                                is_volatile: volatile,
                                foldable_at_plan_time: false,
                                produces_map: false,
                                preserves_child_map_shape: false,
                                target_handle: Some(handle.0),
                            },
                            output_field_names,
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
                    let volatile = udaf.signature().volatility != Volatility::Immutable;
                    let handle = catalog_state.register_discovered_function(
                        DiscoveredFunctionTarget::SessionUdaf { raw_name, udaf },
                    )?;
                    return Ok(FunctionDiscoveryResponse::from_capabilities(
                        FunctionInvocationCapabilities {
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
                        },
                    ));
                }
                if let Ok(udf) = context
                    .udf(&raw_name)
                    .or_else(|_| context.udf(&canonical_name))
                {
                    let volatile = udf.signature().volatility != Volatility::Immutable;
                    let handle = catalog_state.register_discovered_function(
                        DiscoveredFunctionTarget::SessionUdf { raw_name, udf },
                    )?;
                    return Ok(FunctionDiscoveryResponse::from_capabilities(
                        FunctionInvocationCapabilities {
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
                        },
                    ));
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
                return Ok(FunctionDiscoveryResponse::from_capabilities(caps));
            }
        }
    }

    Ok(FunctionDiscoveryResponse::from_capabilities(
        FunctionInvocationCapabilities::unknown(),
    ))
}
