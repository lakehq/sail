// SPDX-License-Identifier: Apache-2.0

mod desugar;
mod resolve_columns;
mod resolve_functions;
mod source;
mod type_check;

pub use crate::analysis::desugar::DesugarPlan;
pub use crate::analysis::resolve_columns::ResolveColumns;
pub use crate::analysis::resolve_functions::{
    BuiltinPrimitive, FunctionResolverRegistry, ResolveFunctions,
};
pub use crate::analysis::source::{
    ExternalSourceDescription, ImportResolvedSources, PendingSourceItem, ResolvedSourceEntry,
    collect_pending_sources,
};
pub use crate::analysis::type_check::CheckTypes;
