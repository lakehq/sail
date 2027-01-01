// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::data_type::Schema;
use crate::graph::deferred::Deferred;
use crate::graph::expression::WindowSpec;
use crate::graph::id::{DataTypeId, ExpressionId, RelationId, SiteId, SymbolId};
use crate::graph::value::TypedValue;

/// Common table expression scope (`WITH [RECURSIVE] ...`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WithCtes {
    pub input: RelationId,
    pub recursive: bool,
    pub ctes: Vec<(SymbolId, RelationId)>,
    pub from_view: bool,
}

/// Spark Connect `WithRelations` scope mapping referenced plans by optional `plan_id`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WithRelations {
    pub root: RelationId,
    pub references: Vec<(Option<i64>, RelationId)>,
}

/// Parameterized SQL scope (`WithParameters`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct WithParameters {
    pub input: RelationId,
    pub positional: Vec<ExpressionId>,
    pub named: Vec<(SymbolId, ExpressionId)>,
}

/// Named window definitions (`WINDOW w AS (...)`).
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct NamedWindows {
    pub input: RelationId,
    pub windows: Vec<(SymbolId, WindowSpec)>,
}

/// Preserves a DataFrame `plan_id` scope marker until column and wildcard resolution.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PlanIdScope {
    pub input: RelationId,
    pub plan_id: i64,
}

/// Query hint wrapper eliminated during desugaring.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct Hint {
    pub input: RelationId,
    pub name: SymbolId,
    pub parameters: Vec<ExpressionId>,
}

/// One pivot output value entry.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PivotValueSyntax {
    pub values: Vec<ExpressionId>,
    pub alias: Option<SymbolId>,
}

/// One resolved pivot value tuple with its formatted display alias.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ResolvedPivotValue {
    pub values: Vec<TypedValue>,
    pub alias: SymbolId,
}

/// Dependency-resolved metadata and distinct/constant values for a `PivotSyntax` node.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ResolvedPivotData {
    pub pivot_col_types: Vec<DataTypeId>,
    pub aggregate_names: Vec<SymbolId>,
    pub uses_pivot_first: bool,
    pub values: Vec<ResolvedPivotValue>,
}

/// Surface `PIVOT` syntax lowered during analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct PivotSyntax {
    pub site: SiteId,
    pub input: RelationId,
    pub grouping: Option<Vec<ExpressionId>>,
    pub aggregate: Vec<ExpressionId>,
    pub columns: Vec<ExpressionId>,
    pub values: Vec<PivotValueSyntax>,
    pub resolved: Deferred<ResolvedPivotData>,
}

/// One unpivot value group.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct UnpivotValueSyntax {
    pub columns: Vec<ExpressionId>,
    pub alias: Option<SymbolId>,
}

/// Surface `UNPIVOT` syntax lowered during analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct UnpivotSyntax {
    pub input: RelationId,
    pub ids: Option<Vec<ExpressionId>>,
    pub values: Option<Vec<UnpivotValueSyntax>>,
    pub variable_column_name: SymbolId,
    pub value_column_names: Vec<SymbolId>,
    pub include_nulls: bool,
}

/// Table sampling method syntax.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableSampleMethod {
    Percent(ExpressionId),
    Rows(ExpressionId),
    Bucket { numerator: u32, denominator: u32 },
}

/// Stratum sampling fraction entry.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct SampleFraction {
    pub stratum: TypedValue,
    pub fraction_bits: u64,
}

/// Value replacement pair for `DataFrame.na.replace`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ValueReplacement {
    pub old_value: TypedValue,
    pub new_value: TypedValue,
}

/// Surface DataFrame and SQL sugar operators eliminated during analysis.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum SurfaceRelationOp {
    ToDf {
        input: RelationId,
        column_names: Vec<SymbolId>,
    },
    WithColumnsRenamed {
        input: RelationId,
        renames: Vec<(SymbolId, SymbolId)>,
    },
    Drop {
        input: RelationId,
        columns: Vec<ExpressionId>,
        column_names: Vec<SymbolId>,
    },
    WithColumns {
        input: RelationId,
        aliases: Vec<ExpressionId>,
    },
    ToSchema {
        input: RelationId,
        target_schema: Schema,
    },
    FillNa {
        input: RelationId,
        columns: Vec<SymbolId>,
        values: Vec<ExpressionId>,
    },
    DropNa {
        input: RelationId,
        columns: Vec<SymbolId>,
        min_non_nulls: Option<u32>,
    },
    Replace {
        input: RelationId,
        columns: Vec<SymbolId>,
        replacements: Vec<ValueReplacement>,
    },
    Pivot(PivotSyntax),
    Unpivot(UnpivotSyntax),
    TableSample {
        input: RelationId,
        method: TableSampleMethod,
        seed: Option<i64>,
    },
    StatSummary {
        site: SiteId,
        input: RelationId,
        statistics: Vec<SymbolId>,
        resolved: Deferred<Vec<(SymbolId, DataTypeId)>>,
    },
    StatDescribe {
        site: SiteId,
        input: RelationId,
        columns: Vec<SymbolId>,
        resolved: Deferred<Vec<(SymbolId, DataTypeId)>>,
    },
    StatCrosstab {
        site: SiteId,
        input: RelationId,
        left_column: SymbolId,
        right_column: SymbolId,
        resolved: Deferred<Vec<SymbolId>>,
    },
    StatCov {
        input: RelationId,
        left_column: SymbolId,
        right_column: SymbolId,
    },
    StatCorr {
        input: RelationId,
        left_column: SymbolId,
        right_column: SymbolId,
        method: SymbolId,
    },
    StatSampleBy {
        input: RelationId,
        column: ExpressionId,
        fractions: Vec<SampleFraction>,
        seed: Option<i64>,
    },
    LateralView {
        input: Option<RelationId>,
        generator: ExpressionId,
        table_alias: Vec<SymbolId>,
        column_aliases: Option<Vec<SymbolId>>,
        outer: bool,
    },
    Deduplicate {
        input: RelationId,
        column_names: Vec<SymbolId>,
        all_columns_as_keys: bool,
        within_watermark: bool,
    },
    MissingInputBoundary {
        input: RelationId,
    },
}

impl SurfaceRelationOp {
    pub fn single_input(&self) -> Option<RelationId> {
        match self {
            Self::ToDf { input, .. }
            | Self::WithColumnsRenamed { input, .. }
            | Self::Drop { input, .. }
            | Self::WithColumns { input, .. }
            | Self::ToSchema { input, .. }
            | Self::FillNa { input, .. }
            | Self::DropNa { input, .. }
            | Self::Replace { input, .. }
            | Self::TableSample { input, .. }
            | Self::StatSummary { input, .. }
            | Self::StatDescribe { input, .. }
            | Self::StatCrosstab { input, .. }
            | Self::StatCov { input, .. }
            | Self::StatCorr { input, .. }
            | Self::StatSampleBy { input, .. }
            | Self::Deduplicate { input, .. }
            | Self::MissingInputBoundary { input } => Some(*input),
            Self::Pivot(pivot) => Some(pivot.input),
            Self::Unpivot(unpivot) => Some(unpivot.input),
            Self::LateralView { input, .. } => *input,
        }
    }

    pub fn push_root_expressions(&self, stack: &mut Vec<ExpressionId>) {
        match self {
            Self::Drop { columns, .. } => {
                for &column in columns {
                    stack.push(column);
                }
            }
            Self::WithColumns { aliases, .. } => {
                for &alias in aliases {
                    stack.push(alias);
                }
            }
            Self::FillNa { values, .. } => {
                for &value in values {
                    stack.push(value);
                }
            }
            Self::Pivot(pivot) => {
                if let Some(grouping) = &pivot.grouping {
                    for &expression in grouping {
                        stack.push(expression);
                    }
                }
                for &expression in &pivot.aggregate {
                    stack.push(expression);
                }
                for &expression in &pivot.columns {
                    stack.push(expression);
                }
                for value in &pivot.values {
                    for &expression in &value.values {
                        stack.push(expression);
                    }
                }
            }
            Self::Unpivot(unpivot) => {
                if let Some(ids) = &unpivot.ids {
                    for &expression in ids {
                        stack.push(expression);
                    }
                }
                if let Some(values) = &unpivot.values {
                    for value in values {
                        for &expression in &value.columns {
                            stack.push(expression);
                        }
                    }
                }
            }
            Self::TableSample { method, .. } => match method {
                TableSampleMethod::Percent(expression) | TableSampleMethod::Rows(expression) => {
                    stack.push(*expression);
                }
                TableSampleMethod::Bucket { .. } => {}
            },
            Self::StatSampleBy { column, .. } => stack.push(*column),
            Self::LateralView { generator, .. } => {
                stack.push(*generator);
            }
            Self::ToDf { .. }
            | Self::WithColumnsRenamed { .. }
            | Self::ToSchema { .. }
            | Self::DropNa { .. }
            | Self::Replace { .. }
            | Self::StatSummary { .. }
            | Self::StatDescribe { .. }
            | Self::StatCrosstab { .. }
            | Self::StatCov { .. }
            | Self::StatCorr { .. }
            | Self::Deduplicate { .. }
            | Self::MissingInputBoundary { .. } => {}
        }
    }
}
