// SPDX-License-Identifier: Apache-2.0

mod collect;
mod command;
mod fragment;
mod fragment_expr;
mod fragment_relation;
mod helpers;
mod import;
mod types;

pub use crate::analysis::source::collect::{
    collect_pending_sources, collect_reachable_scan_sites, count_fragment_sites,
};
pub use crate::analysis::source::command::ImportCommandAnalysis;
pub(crate) use crate::analysis::source::fragment::import_plan_graph_fragment;
pub(crate) use crate::analysis::source::helpers::{
    remap_data_type_table, remap_field, remap_symbol_table, remap_typed_value, remap_value_store,
    require_mapped_data_type, require_mapped_symbol,
};
pub use crate::analysis::source::import::ImportResolvedSources;
pub use crate::analysis::source::types::{
    CommandAnalysisEntry, CommandResolutionAction, ExternalCommandAnalysis,
    ExternalDynamicExpression, ExternalInsertMode, ExternalSchemaBinding,
    ExternalSchemaDescription, ExternalSourceDescription, ExternalViewDescription,
    PendingSourceItem, ResolvedSourceEntry, ResolvedSourcePayload,
};
