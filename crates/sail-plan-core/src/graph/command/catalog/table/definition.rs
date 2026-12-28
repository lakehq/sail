// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::command::{
    ColumnPath, CommandOption, WriteSortColumn, all_column_paths_ok, all_write_sorts_ok,
    column_path_ok, dt_ok, opt_sym_ok, options_ok, sym_ok, syms_ok,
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
pub struct TableColumnDef {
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
    Definition(TableColumnDef),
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
#[derive(Clone, Default)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableDefinition {
    pub external: bool,
    pub columns: Vec<TableColumnDef>,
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
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        let cluster_ok = match &self.cluster_by {
            Some(cluster_by) => all_column_paths_ok(graph, cluster_by.as_slice()),
            None => true,
        };
        all_table_cols_ok(graph, self.columns.as_slice())
            && opt_sym_ok(graph, self.comment)
            && opt_sym_ok(graph, self.location)
            && all_table_constraints_ok(graph, self.constraints.as_slice())
            && file_format_ok(graph, &self.file_format)
            && row_format_ok(graph, &self.row_format)
            && all_partition_cols_ok(graph, self.partition_by.as_slice())
            && all_write_sorts_ok(graph, self.sort_by.as_slice())
            && bucket_by_ok(graph, &self.bucket_by)
            && cluster_ok
            && options_ok(graph, self.options.as_slice())
            && options_ok(graph, self.properties.as_slice())
    }
}

pub(crate) fn partition_transform_ok(graph: &PlanGraph, transform: &PartitionTransform) -> bool {
    match transform {
        PartitionTransform::Identity(cols)
        | PartitionTransform::Year(cols)
        | PartitionTransform::Month(cols)
        | PartitionTransform::Day(cols)
        | PartitionTransform::Hour(cols)
        | PartitionTransform::Bucket { column: cols, .. }
        | PartitionTransform::Truncate { column: cols, .. } => column_path_ok(graph, cols),
        PartitionTransform::Unsupported { name } => sym_ok(graph, *name),
    }
}

pub(crate) fn all_partition_transforms_ok(graph: &PlanGraph, parts: &[PartitionTransform]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = partition_transform_ok(graph, &parts[i]);
        i += 1;
    }
    valid
}

pub(crate) fn table_col_def_ok(graph: &PlanGraph, col: &TableColumnDef) -> bool {
    sym_ok(graph, col.name)
        && dt_ok(graph, col.data_type)
        && graph.is_valid_metadata(&col.metadata)
        && opt_sym_ok(graph, col.comment)
        && opt_sym_ok(graph, col.default_sql)
        && opt_sym_ok(graph, col.generated_always_as)
}

pub(crate) fn all_table_cols_ok(graph: &PlanGraph, cols: &[TableColumnDef]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < cols.len() && valid {
        valid = table_col_def_ok(graph, &cols[i]);
        i += 1;
    }
    valid
}

pub(crate) fn file_format_ok(graph: &PlanGraph, format: &Option<TableFileFormat>) -> bool {
    match format {
        Some(TableFileFormat::General { format }) => sym_ok(graph, *format),
        Some(TableFileFormat::Table {
            input_format,
            output_format,
        }) => sym_ok(graph, *input_format) && sym_ok(graph, *output_format),
        None => true,
    }
}

pub(crate) fn row_format_ok(graph: &PlanGraph, format: &Option<TableRowFormat>) -> bool {
    match format {
        Some(TableRowFormat::Serde { name, properties }) => {
            sym_ok(graph, *name) && options_ok(graph, properties.as_slice())
        }
        Some(TableRowFormat::Delimited {
            fields_terminated_by,
            fields_escaped_by,
            collection_items_terminated_by,
            map_keys_terminated_by,
            lines_terminated_by,
            null_defined_as,
        }) => {
            opt_sym_ok(graph, *fields_terminated_by)
                && opt_sym_ok(graph, *fields_escaped_by)
                && opt_sym_ok(graph, *collection_items_terminated_by)
                && opt_sym_ok(graph, *map_keys_terminated_by)
                && opt_sym_ok(graph, *lines_terminated_by)
                && opt_sym_ok(graph, *null_defined_as)
        }
        None => true,
    }
}

pub(crate) fn bucket_by_ok(graph: &PlanGraph, bucket_by: &Option<BucketBy>) -> bool {
    match bucket_by {
        Some(b) => syms_ok(graph, b.bucket_column_names.as_slice()),
        None => true,
    }
}

fn all_table_constraints_ok(graph: &PlanGraph, constraints: &[TableConstraint]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < constraints.len() && valid {
        valid = match &constraints[i] {
            TableConstraint::Unique { name, columns }
            | TableConstraint::PrimaryKey { name, columns } => {
                opt_sym_ok(graph, *name) && syms_ok(graph, columns.as_slice())
            }
        };
        i += 1;
    }
    valid
}

fn all_partition_cols_ok(graph: &PlanGraph, parts: &[PartitionColumn]) -> bool {
    let mut valid = true;
    let mut i = 0usize;
    while i < parts.len() && valid {
        valid = match &parts[i] {
            PartitionColumn::Transform(t) => partition_transform_ok(graph, t),
            PartitionColumn::Definition(c) => table_col_def_ok(graph, c),
        };
        i += 1;
    }
    valid
}
