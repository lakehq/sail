// SPDX-License-Identifier: Apache-2.0

mod catalog;
mod ops;
mod scope;
mod write;

pub(crate) use sail_plan_core::rewrite::CommandExpressionRewriter;

pub use crate::analysis::command::catalog::view::is_temp_view_schema_stub_allowed;
pub(crate) use crate::analysis::command::ops::{
    has_command_requiring_target_before_scans, mark_resolved_dynamic_expressions,
    push_analyzed_command_expressions, reachable_commands_with_expressions,
    rewrite_command_expressions,
};
pub(crate) use crate::analysis::command::scope::resolve_expression_scope_schema;
pub use crate::analysis::command::scope::{combine_relation_schemas, command_primary_input};
pub(crate) use crate::analysis::command::write::assignment::is_unshadowed_default_keyword;
pub use crate::analysis::command::write::assignment::{
    AssignmentDestinationError, ResolvedAssignmentDestination, StoreAssignmentMode,
    is_store_assignment_compatible, resolve_assignment_destinations,
};
pub use crate::analysis::command::write::evolution::{
    EvolvedSchemaPlan, SchemaEvolutionError, evolve_target_schema,
};
pub(crate) use crate::analysis::command::write::insert::apply_insert_default_fragments;
pub use crate::analysis::command::write::insert::{
    InsertOptionPolicyContext, NormalizedInsertPolicy, WriteOptionPolicyError,
    find_command_option_ci, has_default_column_value, has_replace_matching_command_options,
    insert_default_slot_count, normalize_insert_option_policy,
};
pub use crate::analysis::command::write::mapping::{
    ColumnMappingError, MappedWriteColumn, ResolvedColumnMapping, resolve_column_mapping,
};
pub use crate::analysis::command::write::merge::{
    MergeClauseOrderViolation, check_merge_clause_order, validate_merge_clause_order,
};
pub use crate::analysis::command::write::target::{
    CreateTableTargetDisposition, CreateTableTargetFacts, InsertTargetClassificationError,
    InsertTargetDisposition, InsertTargetFacts, classify_create_table_target,
    classify_insert_target,
};
