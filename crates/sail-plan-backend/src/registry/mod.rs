// SPDX-License-Identifier: Apache-2.0

mod function;
mod lease;
mod pin;
mod resource;

pub use crate::registry::function::{
    AggregateFunctionKernel, AggregateFunctionKernelContext, BoundFunctionId,
    BoundFunctionImplementation, BoundFunctionLookup, BoundPythonUdtfGenerator, DiscoveredFunction,
    EmptyBoundFunctions, FunctionBindInput, FunctionBindOutput, FunctionFallibility,
    FunctionKernels, FunctionLookupStep, FunctionNamespace, FunctionPolicyOptions,
    FunctionStability, LEASED_UDAF_PREFIX, LEASED_UDF_PREFIX, ScalarFunctionKernel,
    ScalarFunctionKernelContext, WindowFunctionKernel, WindowFunctionKernelContext,
    leased_udaf_primitive_name, leased_udf_primitive_name, parse_leased_function_id,
    parse_leased_udaf_id, parse_leased_udf_id,
};
pub use crate::registry::lease::ExecutionLease;
pub use crate::registry::pin::{
    LakeSnapshotPins, LogicalPlanScanAdapter, PinnedPlanBuilder, PinnedScanProvider, PinnedSource,
    ResourceBindingKey, SnapshotAcquisitionKey, TableProviderScanAdapter, build_binding_key,
    extract_primary_key_from_constraints,
};
pub use crate::registry::resource::{ReachableResources, ResourceRegistry};
