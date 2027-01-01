// SPDX-License-Identifier: Apache-2.0

mod analyze;
mod like;
mod prepare;
mod resolve;

use std::collections::BTreeMap;

pub(crate) use analyze::analyze;
pub(crate) use prepare::{
    normalize_table_location_url, prepare, resolve_create_or_replace_location,
    resolve_default_table_location, same_write_location,
};
pub(crate) use resolve::resolve;
use sail_catalog::provider::CreateTableColumnOptions;
use sail_common::table::CreateTableMode;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableSort,
};
use sail_plan_backend::arrow::{data_type_to_arrow, metadata_to_arrow};
use sail_plan_core::graph::{
    CreateTableMode as GraphCreateTableMode, PartitionColumn, PlanGraph, TableColumnDefinition,
    TableDefinition, TableFileFormat,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::services::command::write::partition::convert_partition_transform;
use crate::services::command::{
    column_path_parts, command_options, optional_symbol_string, symbol_string, symbol_strings,
};

pub(super) fn plan_service_err_to_retry_validation_error(
    err: PlanServiceError,
) -> sail_common_datafusion::error::WriteValidationError {
    match err {
        PlanServiceError::InvalidInput(msg) => {
            sail_common_datafusion::error::WriteValidationError::InvalidArgument(msg)
        }
        other => sail_common_datafusion::error::WriteValidationError::Analysis(other.to_string()),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PlannedTableDefinition {
    pub external: bool,
    pub columns: Vec<CreateTableColumnOptions>,
    pub extra_partition_columns: Vec<CreateTableColumnOptions>,
    pub comment: Option<String>,
    pub has_constraints: bool,
    pub location: Option<String>,
    pub file_format: Option<String>,
    pub has_row_format: bool,
    pub partition_by: Vec<CatalogPartitionField>,
    pub has_sort_by: bool,
    pub sort_by: Vec<CatalogTableSort>,
    pub has_bucket_by: bool,
    pub bucket_by: Option<CatalogTableBucketBy>,
    pub cluster_by: Option<Vec<Vec<String>>>,
    pub mode: CreateTableMode,
    pub options: Vec<(String, String)>,
    pub properties: Vec<(String, String)>,
}

pub(crate) fn convert_table_definition(
    graph: &PlanGraph,
    def: &TableDefinition,
    mode: GraphCreateTableMode,
    default_format: &str,
) -> PlanServiceResult<PlannedTableDefinition> {
    let columns = convert_table_columns(graph, &def.columns)?;
    let (partition_by, extra_part_cols) = convert_partition_columns(graph, &def.partition_by)?;
    let cluster_by = match &def.cluster_by {
        Some(cols) => Some(
            cols.iter()
                .map(|c| column_path_parts(graph, c))
                .collect::<PlanServiceResult<Vec<_>>>()?,
        ),
        None => None,
    };
    let explicit_format = def
        .file_format
        .as_ref()
        .map(|f| convert_table_file_format(graph, Some(f), default_format))
        .transpose()?;
    let sort_by = def
        .sort_by
        .iter()
        .map(|s| {
            let parts = column_path_parts(graph, &s.column)?;
            Ok(CatalogTableSort {
                column: parts.join("."),
                ascending: s.ascending,
            })
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;
    let bucket_by = match &def.bucket_by {
        Some(b) => Some(CatalogTableBucketBy {
            columns: symbol_strings(graph, &b.bucket_column_names)?,
            num_buckets: b.num_buckets as usize,
        }),
        None => None,
    };
    Ok(PlannedTableDefinition {
        external: def.external,
        columns,
        extra_partition_columns: extra_part_cols,
        comment: optional_symbol_string(graph, def.comment)?,
        has_constraints: !def.constraints.is_empty(),
        location: optional_symbol_string(graph, def.location)?,
        file_format: explicit_format,
        has_row_format: def.row_format.is_some(),
        partition_by,
        has_sort_by: !sort_by.is_empty(),
        sort_by,
        has_bucket_by: def.bucket_by.is_some(),
        bucket_by,
        cluster_by,
        mode: convert_create_table_mode(mode),
        options: command_options(graph, &def.options)?,
        properties: command_options(graph, &def.properties)?,
    })
}

pub(crate) fn convert_create_table_mode(mode: GraphCreateTableMode) -> CreateTableMode {
    match mode {
        GraphCreateTableMode::Create => CreateTableMode::Create,
        GraphCreateTableMode::CreateIfNotExists => CreateTableMode::CreateIfNotExists,
        GraphCreateTableMode::Replace => CreateTableMode::Replace,
        GraphCreateTableMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
    }
}

pub(crate) fn convert_table_file_format(
    graph: &PlanGraph,
    format: Option<&TableFileFormat>,
    default_format: &str,
) -> PlanServiceResult<String> {
    match format {
        Some(TableFileFormat::General { format }) => {
            Ok(symbol_string(graph, *format)?.to_ascii_lowercase())
        }
        Some(TableFileFormat::Table { output_format, .. }) => {
            Ok(symbol_string(graph, *output_format)?.to_ascii_lowercase())
        }
        None => Ok(default_format.to_ascii_lowercase()),
    }
}

pub(crate) fn convert_table_columns(
    graph: &PlanGraph,
    columns: &[TableColumnDefinition],
) -> PlanServiceResult<Vec<CreateTableColumnOptions>> {
    columns
        .iter()
        .map(|col| convert_table_column(graph, col))
        .collect()
}

pub(crate) fn convert_partition_columns(
    graph: &PlanGraph,
    partition_by: &[PartitionColumn],
) -> PlanServiceResult<(Vec<CatalogPartitionField>, Vec<CreateTableColumnOptions>)> {
    let mut fields = Vec::with_capacity(partition_by.len());
    let mut extra_columns = Vec::new();
    for p in partition_by {
        match p {
            PartitionColumn::Definition(col_def) => {
                let col_opt = convert_table_column(graph, col_def)?;
                fields.push(CatalogPartitionField {
                    column: col_opt.name.clone(),
                    transform: None,
                });
                extra_columns.push(col_opt);
            }
            PartitionColumn::Transform(transform) => {
                fields.push(convert_partition_transform(graph, transform)?);
            }
        }
    }
    Ok((fields, extra_columns))
}

pub(crate) fn convert_table_column(
    graph: &PlanGraph,
    col: &TableColumnDefinition,
) -> PlanServiceResult<CreateTableColumnOptions> {
    let name = symbol_string(graph, col.name)?;
    let data_type = data_type_to_arrow(graph.symbols(), graph.data_types(), col.data_type)?;
    let arrow_meta = metadata_to_arrow(graph.symbols(), &col.metadata)?;
    let metadata: BTreeMap<String, String> = arrow_meta.into_iter().collect();
    let identity = col.identity.map(|id| CatalogTableColumnIdentity {
        start: id.start.unwrap_or(1),
        step: id.step.unwrap_or(1),
        allow_explicit_insert: id.allow_explicit_insert,
        high_water_mark: None,
    });
    Ok(CreateTableColumnOptions {
        metadata,
        name,
        data_type,
        nullable: col.nullable,
        comment: optional_symbol_string(graph, col.comment)?,
        default: optional_symbol_string(graph, col.default_sql)?,
        generated_always_as: optional_symbol_string(graph, col.generated_always_as)?,
        identity,
    })
}
