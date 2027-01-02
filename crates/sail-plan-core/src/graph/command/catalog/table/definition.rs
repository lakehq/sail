// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::command::{
    ColumnPath, CommandOption, WriteSortColumn, are_column_paths_valid, are_options_valid,
    are_symbols_valid, are_write_sorts_valid, is_column_path_valid, is_data_type_valid,
    is_optional_symbol_valid, is_symbol_valid,
};
use crate::graph::id::{DataTypeId, SymbolId};
use crate::graph::metadata::Metadata;

/// Typed partition transform expression used in DDL, writes, and `ALTER TABLE`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PartitionTransform {
    Identity(ColumnPath),
    Year(ColumnPath),
    Month(ColumnPath),
    Day(ColumnPath),
    Hour(ColumnPath),
    Bucket {
        num_buckets: u32,
        column: ColumnPath,
    },
    Truncate {
        width: u32,
        column: ColumnPath,
    },
    /// Unrecognized partition transform preserved so the host reports a diagnostic.
    Unsupported {
        name: SymbolId,
    },
}

/// Delta identity column configuration.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableColumnIdentity {
    pub start: Option<i64>,
    pub step: Option<i64>,
    pub allow_explicit_insert: bool,
}

/// Typed column definition inside `CreateTable`, `ConvertTable`, or Hive-style `PARTITIONED BY`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableColumnDefinition {
    pub name: SymbolId,
    pub data_type: DataTypeId,
    pub metadata: Metadata,
    pub nullable: bool,
    pub comment: Option<SymbolId>,
    pub default_sql: Option<SymbolId>,
    pub generated_always_as: Option<SymbolId>,
    pub identity: Option<TableColumnIdentity>,
}

/// Partition column entry inside `TableDefinition.partition_by`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum PartitionColumn {
    Transform(PartitionTransform),
    Definition(TableColumnDefinition),
}

/// Declarative table constraint inside `TableDefinition`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableConstraint {
    Unique {
        name: Option<SymbolId>,
        columns: Vec<SymbolId>,
    },
    PrimaryKey {
        name: Option<SymbolId>,
        columns: Vec<SymbolId>,
    },
}

/// Storage file format inside `TableDefinition` or `PathTarget`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableFileFormat {
    General {
        format: SymbolId,
    },
    Table {
        input_format: SymbolId,
        output_format: SymbolId,
    },
}

/// Row format inside `TableDefinition` or `PathTarget`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableRowFormat {
    Serde {
        name: SymbolId,
        properties: Vec<CommandOption>,
    },
    Delimited {
        fields_terminated_by: Option<SymbolId>,
        fields_escaped_by: Option<SymbolId>,
        collection_items_terminated_by: Option<SymbolId>,
        map_keys_terminated_by: Option<SymbolId>,
        lines_terminated_by: Option<SymbolId>,
        null_defined_as: Option<SymbolId>,
    },
}

/// Bucketing specification inside `TableDefinition` or `WriteOptions`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct BucketBy {
    pub bucket_column_names: Vec<SymbolId>,
    pub num_buckets: u32,
}

/// Portable table definition describing object structure and persistent properties,
/// independent of creation mode.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, Default, PartialEq, Eq))]
pub struct TableDefinition {
    pub external: bool,
    pub columns: Vec<TableColumnDefinition>,
    pub comment: Option<SymbolId>,
    pub constraints: Vec<TableConstraint>,
    pub location: Option<SymbolId>,
    pub file_format: Option<TableFileFormat>,
    pub row_format: Option<TableRowFormat>,
    pub partition_by: Vec<PartitionColumn>,
    pub sort_by: Vec<WriteSortColumn>,
    pub bucket_by: Option<BucketBy>,
    pub cluster_by: Option<Vec<ColumnPath>>,
    pub options: Vec<CommandOption>,
    pub properties: Vec<CommandOption>,
}

impl TableDefinition {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        let cluster_ok = match &self.cluster_by {
            Some(cluster_by) => are_column_paths_valid(graph, cluster_by.as_slice()),
            None => true,
        };
        are_table_columns_valid(graph, self.columns.as_slice())
            && is_optional_symbol_valid(graph, self.comment)
            && is_optional_symbol_valid(graph, self.location)
            && are_table_constraints_valid(graph, self.constraints.as_slice())
            && is_file_format_valid(graph, &self.file_format)
            && is_row_format_valid(graph, &self.row_format)
            && are_partition_columns_valid(graph, self.partition_by.as_slice())
            && are_write_sorts_valid(graph, self.sort_by.as_slice())
            && is_bucket_by_valid(graph, &self.bucket_by)
            && cluster_ok
            && are_options_valid(graph, self.options.as_slice())
            && are_options_valid(graph, self.properties.as_slice())
    }
}

pub(crate) fn is_partition_transform_valid(
    graph: &PlanGraph,
    transform: &PartitionTransform,
) -> bool {
    match transform {
        PartitionTransform::Identity(cols)
        | PartitionTransform::Year(cols)
        | PartitionTransform::Month(cols)
        | PartitionTransform::Day(cols)
        | PartitionTransform::Hour(cols)
        | PartitionTransform::Bucket { column: cols, .. }
        | PartitionTransform::Truncate { column: cols, .. } => is_column_path_valid(graph, cols),
        PartitionTransform::Unsupported { name } => is_symbol_valid(graph, *name),
    }
}

pub(crate) fn are_partition_transforms_valid(
    graph: &PlanGraph,
    parts: &[PartitionTransform],
) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = is_partition_transform_valid(graph, &parts[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_table_column_definition_valid(
    graph: &PlanGraph,
    col: &TableColumnDefinition,
) -> bool {
    is_symbol_valid(graph, col.name)
        && is_data_type_valid(graph, col.data_type)
        && graph.is_valid_metadata(&col.metadata)
        && is_optional_symbol_valid(graph, col.comment)
        && is_optional_symbol_valid(graph, col.default_sql)
        && is_optional_symbol_valid(graph, col.generated_always_as)
}

pub(crate) fn are_table_columns_valid(graph: &PlanGraph, cols: &[TableColumnDefinition]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < cols.len() && valid {
        valid = is_table_column_definition_valid(graph, &cols[i]);
        i += 1;
    }
    valid
}

pub(crate) fn is_file_format_valid(graph: &PlanGraph, format: &Option<TableFileFormat>) -> bool {
    match format {
        Some(TableFileFormat::General { format }) => is_symbol_valid(graph, *format),
        Some(TableFileFormat::Table {
            input_format,
            output_format,
        }) => is_symbol_valid(graph, *input_format) && is_symbol_valid(graph, *output_format),
        None => true,
    }
}

pub(crate) fn is_row_format_valid(graph: &PlanGraph, format: &Option<TableRowFormat>) -> bool {
    match format {
        Some(TableRowFormat::Serde { name, properties }) => {
            is_symbol_valid(graph, *name) && are_options_valid(graph, properties.as_slice())
        }
        Some(TableRowFormat::Delimited {
            fields_terminated_by,
            fields_escaped_by,
            collection_items_terminated_by,
            map_keys_terminated_by,
            lines_terminated_by,
            null_defined_as,
        }) => {
            is_optional_symbol_valid(graph, *fields_terminated_by)
                && is_optional_symbol_valid(graph, *fields_escaped_by)
                && is_optional_symbol_valid(graph, *collection_items_terminated_by)
                && is_optional_symbol_valid(graph, *map_keys_terminated_by)
                && is_optional_symbol_valid(graph, *lines_terminated_by)
                && is_optional_symbol_valid(graph, *null_defined_as)
        }
        None => true,
    }
}

pub(crate) fn is_bucket_by_valid(graph: &PlanGraph, bucket_by: &Option<BucketBy>) -> bool {
    match bucket_by {
        Some(b) => are_symbols_valid(graph, b.bucket_column_names.as_slice()),
        None => true,
    }
}

fn are_table_constraints_valid(graph: &PlanGraph, constraints: &[TableConstraint]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < constraints.len() && valid {
        valid = match &constraints[i] {
            TableConstraint::Unique { name, columns }
            | TableConstraint::PrimaryKey { name, columns } => {
                is_optional_symbol_valid(graph, *name)
                    && are_symbols_valid(graph, columns.as_slice())
            }
        };
        i += 1;
    }
    valid
}

fn are_partition_columns_valid(graph: &PlanGraph, parts: &[PartitionColumn]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = match &parts[i] {
            PartitionColumn::Transform(t) => is_partition_transform_valid(graph, t),
            PartitionColumn::Definition(c) => is_table_column_definition_valid(graph, c),
        };
        i += 1;
    }
    valid
}
