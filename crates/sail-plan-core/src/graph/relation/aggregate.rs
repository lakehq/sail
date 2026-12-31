// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{ExpressionId, RelationId, SymbolId};

/// Physical aggregation mode.
#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Debug, Eq))]
pub enum AggregateMode {
    Single,
    SinglePartitioned,
    Partial,
    Final,
    FinalPartitioned,
}

/// Explicit output column slot produced by an `Aggregate` operator.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AggregateOutputSlot {
    /// Output column comes from physical grouping expression at index `group_index`.
    GroupingExpression(u32),
    /// Output column comes from aggregate expression at index `agg_index`.
    AggregateExpression(u32),
}

/// Explicit grouping layout and aggregate slot mappings computed during portable column binding
/// so the backend consumes slot indices directly without semantic expression matching.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AggregateSlotMapping {
    /// Flat ordered list of unique physical grouping expressions.
    pub flat_group_expressions: Vec<ExpressionId>,
    /// Per-grouping-set nullability bitmask (`true` means the grouping column is nulled out).
    pub grouping_set_masks: Vec<Vec<bool>>,
    /// Whether the aggregate uses grouping sets, rollup, or cube semantics.
    pub has_grouping_sets: bool,
    /// Explicit grouping argument slot positions for each aggregate expression that is a
    /// `grouping(...)` or `grouping_id(...)` call (indexed parallel to `Aggregate::aggregates`).
    pub grouping_function_argument_slots: Vec<Option<Vec<u32>>>,
    /// Ordered output column slots emitted by this aggregate operator.
    pub output_slots: Vec<AggregateOutputSlot>,
}

/// Aggregate relation operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Aggregate {
    pub input: RelationId,
    pub grouping: Vec<ExpressionId>,
    pub aggregates: Vec<ExpressionId>,
    pub aggregate_aliases: Vec<Option<SymbolId>>,
    pub having: Option<ExpressionId>,
    pub with_grouping_expressions: bool,
    pub mode: AggregateMode,
    pub limit: Option<u64>,
    pub slot_mapping: Option<AggregateSlotMapping>,
}

/// Distinct / deduplicate operator on all columns or a specified key expression list.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Distinct {
    pub input: RelationId,
    pub on_expressions: Option<Vec<ExpressionId>>,
}
