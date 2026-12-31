// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion_common::Column;
use datafusion_expr::{Expr, col, lit};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::datasource::SinkMode;
use sail_common_datafusion::logical_expr::ExprWithSource;

use crate::config::ServicePlanConfig;
use crate::services::command::write::PreAnalyzedWriteMetadata;
use crate::services::command::write::partition::ResolvedInsertPartitions;

/// Resolves the effective `SinkMode` for DataFrame writes purely from pre-analyzed planning
/// results, with zero option re-parsing and zero nested expression compilation.
pub(crate) fn resolve_dataframe_sink_mode(
    base_mode: SinkMode,
    pre_analyzed: &PreAnalyzedWriteMetadata,
    raw_input_schema: &Schema,
    by_name: bool,
    case_sensitive: bool,
) -> (SinkMode, Vec<(usize, String)>) {
    if let Some(ro) = &pre_analyzed.replace_on {
        return (
            SinkMode::OverwriteOn {
                condition: Box::new(ExprWithSource::new(
                    ro.expression.clone(),
                    ro.source.clone(),
                )),
                case_sensitive,
                predicate_columns: ro.originals.len(),
            },
            ro.originals.clone(),
        );
    }
    if let Some(cols) = &pre_analyzed.replace_using {
        let source_keys = if by_name {
            capture_replace_using_source_keys(cols, raw_input_schema, case_sensitive)
        } else {
            Vec::new()
        };
        return (
            SinkMode::OverwriteUsing {
                columns: cols.clone(),
                case_sensitive,
                source_keys,
            },
            Vec::new(),
        );
    }
    if let Some((rw_expr, rw_src)) = &pre_analyzed.replace_where {
        return (
            SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(rw_expr.clone(), rw_src.clone())),
            },
            Vec::new(),
        );
    }
    if let Some(mode) = &pre_analyzed.normalized_overwrite_mode {
        return (mode.clone(), Vec::new());
    }
    (base_mode, Vec::new())
}

/// Resolves the effective `SinkMode` for SQL `INSERT` purely from pre-analyzed planning results.
pub(crate) fn resolve_insert_overwrite_mode_from_analyzed(
    config: &ServicePlanConfig,
    overwrite: bool,
    replace_where: Option<&(Expr, Option<String>)>,
    resolved_partitions: &ResolvedInsertPartitions,
) -> SinkMode {
    if let Some((expr, src)) = replace_where {
        return SinkMode::OverwriteIf {
            condition: Box::new(ExprWithSource::new(expr.clone(), src.clone())),
        };
    }
    if !overwrite {
        return SinkMode::Append;
    }
    if config.dynamic_partition_overwrite {
        return SinkMode::OverwritePartitions;
    }
    if !resolved_partitions.static_values.is_empty() {
        let mut pred: Option<Expr> = None;
        for (_, col_name, scalar) in &resolved_partitions.static_values {
            let col_expr = col(Column::from_name(col_name));
            let eq = if scalar.is_null() {
                col_expr.is_null()
            } else {
                col_expr.eq(lit(scalar.clone()))
            };
            pred = Some(match pred {
                None => eq,
                Some(acc) => acc.and(eq),
            });
        }
        if let Some(cond_expr) = pred {
            return SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(cond_expr, None)),
            };
        }
    }
    SinkMode::Overwrite
}

fn capture_replace_using_source_keys(
    columns: &[String],
    raw_input_schema: &Schema,
    case_sensitive: bool,
) -> Vec<Arc<Field>> {
    let mut keys = Vec::new();
    for col in columns {
        if let Some(field) = raw_input_schema.fields().iter().find(|f| {
            if case_sensitive {
                f.name() == col
            } else {
                spark_case_insensitive_name_eq(f.name(), col)
            }
        }) {
            keys.push(Arc::clone(field));
        }
    }
    keys
}
