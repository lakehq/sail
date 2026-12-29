// SPDX-License-Identifier: Apache-2.0

mod bind_scopes;
pub mod command;
mod desugar;
mod helpers;
mod pivot;
mod resolve_columns;
mod resolve_functions;
mod source;
mod type_check;

pub use crate::analysis::bind_scopes::BindScopes;
pub use crate::analysis::command::{
    AssignmentDestinationError, ColumnMappingError, CreateTableTargetDisposition,
    CreateTableTargetFacts, EvolvedSchemaPlan, InsertOptionPolicyContext,
    InsertTargetClassificationError, InsertTargetDisposition, InsertTargetFacts, MappedWriteColumn,
    MergeClauseOrderViolation, NormalizedInsertPolicy, ResolvedAssignmentDestination,
    ResolvedColumnMapping, SchemaEvolutionError, StoreAssignmentMode, WriteOptionPolicyError,
    check_merge_clause_order, classify_create_table_target, classify_insert_target,
    combine_relation_schemas, evolve_target_schema, find_command_option_ci,
    has_default_column_value, has_replace_matching_command_options, insert_default_slot_count,
    is_store_assignment_compatible, normalize_insert_option_policy,
    resolve_assignment_destinations, resolve_column_mapping, validate_merge_clause_order,
};
pub use crate::analysis::desugar::DesugarPlan;
pub use crate::analysis::pivot::{
    ExternalPivotResolution, ImportResolvedPivots, PendingPivotItem, ResolvedPivotEntry,
    collect_pending_pivots,
};
pub use crate::analysis::resolve_columns::ResolveColumns;
pub use crate::analysis::resolve_functions::{
    BoundFunctionEntry, DiscoveredFunctionEntry, ExternalFunctionBinding, FunctionBindingQueue,
    ImportBoundFunctions, ImportDiscoveredFunctions, PendingFunctionDiscoveryItem,
    PendingFunctionItem, ResolveFunctions, classify_function_stall,
    collect_pending_function_discoveries, collect_pending_functions, first_pending_function_origin,
    has_any_pending_function,
};
pub use crate::analysis::source::{
    CommandAnalysisEntry, CommandResolutionAction, ExternalCommandAnalysis,
    ExternalDynamicExpression, ExternalInsertMode, ExternalSchemaBinding,
    ExternalSchemaDescription, ExternalSourceDescription, ExternalViewDescription,
    ImportCommandAnalysis, ImportResolvedSources, PendingSourceItem, ResolvedSourceEntry,
    ResolvedSourcePayload, collect_pending_sources, collect_reachable_scan_sites,
    count_fragment_sites,
};
pub use crate::analysis::type_check::{CheckTypes, PropagateTypes};
