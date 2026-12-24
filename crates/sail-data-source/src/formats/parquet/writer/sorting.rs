// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::Schema;
use datafusion::parquet::arrow::ArrowSchemaConverter;
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_common::sort_expr::{LexOrdering, PhysicalSortExpr};
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};

enum SortKeyResolution {
    /// A column absent from `writer_schema` (such as a Hive partition column),
    /// which is constant within each file when the sort order clusters rows by
    /// all partition columns.
    PartitionColumn,
    /// A non-nested top-level column in `writer_schema` mapped to its 0-based
    /// Parquet leaf column index.
    LeafColumn(SortingColumn),
    /// A computed expression or nested column that cannot be represented as a
    /// single unambiguous Parquet leaf `SortingColumn`.
    Unrepresentable,
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/56.0.0/datafusion/datasource-parquet/src/metadata.rs#L1126-L1182
/// Resolve a [`PhysicalSortExpr`] against `input_schema`, `writer_schema`, and
/// the 0-based Parquet leaf column indices of `writer_schema`.
fn resolve_sorting_column(
    sort_expr: &PhysicalSortExpr,
    input_schema: &Schema,
    writer_schema: &Schema,
    leaf_indices: &[Option<usize>],
) -> Result<SortKeyResolution> {
    let Some(column) = sort_expr.expr.downcast_ref::<Column>() else {
        return Ok(SortKeyResolution::Unrepresentable);
    };

    let input_field = input_schema.fields().get(column.index()).ok_or_else(|| {
        internal_datafusion_err!(
            "Parquet sorting column '{}' references index {} but the input schema has {} columns",
            column.name(),
            column.index(),
            input_schema.fields().len()
        )
    })?;
    let Some((writer_index, writer_field)) = writer_schema.column_with_name(input_field.name())
    else {
        return Ok(SortKeyResolution::PartitionColumn);
    };
    if writer_field.data_type().is_nested() {
        return Ok(SortKeyResolution::Unrepresentable);
    }
    let Some(leaf_index) = leaf_indices.get(writer_index).copied().flatten() else {
        return Ok(SortKeyResolution::Unrepresentable);
    };

    let column_idx: i32 = leaf_index.try_into().map_err(|_| {
        DataFusionError::Plan(format!(
            "Column index {leaf_index} is too large to be represented as i32"
        ))
    })?;

    Ok(SortKeyResolution::LeafColumn(SortingColumn {
        column_idx,
        descending: sort_expr.options.descending,
        nulls_first: sort_expr.options.nulls_first,
    }))
}

/// Convert a [`LexOrdering`] to `Vec<SortingColumn>` for Parquet.
///
/// Partition columns absent from `writer_schema` are skipped when
/// `skip_partition_columns` is `true` (every partition column is constant
/// within each file); otherwise conversion stops at a partition column.
/// Conversion also stops at the first non-partition sort key that cannot be
/// represented as a single top-level Parquet leaf column, preserving any valid
/// sort prefix before it.
pub(crate) fn lex_ordering_to_sorting_columns(
    ordering: &LexOrdering,
    input_schema: &Schema,
    writer_schema: &Schema,
    skip_partition_columns: bool,
) -> Result<Vec<SortingColumn>> {
    let parquet_schema = ArrowSchemaConverter::new().convert(writer_schema)?;
    let mut leaf_indices = vec![None; writer_schema.fields().len()];
    for leaf in 0..parquet_schema.num_columns() {
        let root = parquet_schema.get_column_root_idx(leaf);
        if let Some(field) = writer_schema.fields().get(root)
            && !field.data_type().is_nested()
        {
            leaf_indices[root] = Some(leaf);
        }
    }

    let mut columns = Vec::with_capacity(ordering.len());
    for sort_expr in ordering {
        match resolve_sorting_column(sort_expr, input_schema, writer_schema, &leaf_indices)? {
            SortKeyResolution::PartitionColumn if skip_partition_columns => continue,
            SortKeyResolution::LeafColumn(column) => columns.push(column),
            SortKeyResolution::PartitionColumn | SortKeyResolution::Unrepresentable => break,
        }
    }
    Ok(columns)
}
// SPDX-SnippetEnd
