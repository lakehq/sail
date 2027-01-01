// SPDX-License-Identifier: Apache-2.0

mod bind;
mod discover;
mod helpers;
mod queue;

pub use sail_plan_core::graph::ExternalFunctionBinding;

pub use crate::analysis::resolve_functions::bind::{
    BoundFunctionEntry, ImportBoundFunctions, ResolveFunctions,
};
pub use crate::analysis::resolve_functions::discover::{
    DiscoveredFunctionEntry, ImportDiscoveredFunctions, PendingFunctionDiscoveryItem,
    PendingFunctionItem, classify_function_stall, collect_pending_function_discoveries,
    collect_pending_functions, first_pending_function_origin, has_any_pending_function,
};
pub use crate::analysis::resolve_functions::queue::FunctionBindingQueue;
