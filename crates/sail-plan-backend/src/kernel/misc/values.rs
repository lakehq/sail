// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{Field, Schema};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::concat;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::ExecutionPlan;
use sail_common::metadata::{SAIL_SPARK_INTERVAL_METADATA_KEY, SparkIntervalMetadata};
use sail_logical_plan::range;
use sail_physical_plan::range::RangeExec;
use sail_plan_core::graph::{Deferred, LocalRelation, PlanGraph, Range, Values};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::registry::{BoundFunctionLookup, ExecutionLease, FunctionKernels};

/// Builds a `MemorySourceConfig` execution plan from constant `Values` rows.
pub(crate) fn build_values_execution_plan(
    graph: &PlanGraph,
    values: &Values,
    expected_schema: Arc<Schema>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    if values.rows.is_empty() {
        return Ok(MemorySourceConfig::try_new_exec(
            &[vec![]],
            expected_schema,
            None,
        )?);
    }
    let empty_schema = Arc::new(Schema::empty());
    let one_row_batch = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let num_cols = expected_schema.fields().len();
    let mut col_chunks: Vec<Vec<ArrayRef>> = vec![Vec::with_capacity(values.rows.len()); num_cols];
    let mut col_interval_metas: Vec<Option<SparkIntervalMetadata>> = vec![None; num_cols];

    for row in &values.rows {
        for (c, &expr_id) in row.iter().enumerate() {
            let phys =
                build_physical_expression(graph, expr_id, &empty_schema, kernels, bound_functions)?;
            if c < num_cols {
                let meta_json = graph
                    .expression(expr_id)
                    .and_then(|e| match &e.field {
                        Deferred::Ready(f) => f.metadata.entries.iter().find_map(|entry| {
                            let key = graph.symbols().get(entry.key)?;
                            if key == SAIL_SPARK_INTERVAL_METADATA_KEY {
                                graph.symbols().get(entry.value).map(str::to_owned)
                            } else {
                                None
                            }
                        }),
                        Deferred::Pending(_) => None,
                    })
                    .or_else(|| {
                        phys.return_field(&empty_schema).ok().and_then(|f| {
                            f.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY).cloned()
                        })
                    });
                if let Some(meta_json) = meta_json
                    && let Ok(meta) = SparkIntervalMetadata::from_json(&meta_json)
                {
                    col_interval_metas[c] = Some(match col_interval_metas[c] {
                        Some(existing) => existing.wider(meta).unwrap_or(meta),
                        None => meta,
                    });
                }
            }
            let col_val = phys.evaluate(&one_row_batch)?;
            let array = col_val.into_array(1)?;
            col_chunks[c].push(array);
        }
    }

    let output_schema = if col_interval_metas.iter().any(Option::is_some) {
        let fields: Vec<Arc<Field>> = expected_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(c, field)| {
                if !field
                    .metadata()
                    .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY)
                    && let Some(meta) = col_interval_metas[c]
                    && let Ok(json) = meta.to_json()
                {
                    let mut updated = field.as_ref().clone();
                    let mut metadata = updated.metadata().clone();
                    metadata.insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), json);
                    updated = updated.with_metadata(metadata);
                    Arc::new(updated)
                } else {
                    Arc::clone(field)
                }
            })
            .collect();
        Arc::new(Schema::new_with_metadata(
            fields,
            expected_schema.metadata().clone(),
        ))
    } else {
        expected_schema
    };

    let columns: Vec<ArrayRef> = col_chunks
        .into_iter()
        .map(|chunks| {
            let refs: Vec<&dyn Array> = chunks.iter().map(|a| a.as_ref()).collect();
            Ok(concat(&refs)?)
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let batch = RecordBatch::try_new(Arc::clone(&output_schema), columns)?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        output_schema,
        None,
    )?)
}

/// Builds a `RangeExec`.
pub(crate) fn build_range_execution_plan(
    range: &Range,
    expected_schema: Arc<Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let logical_range = range::Range {
        start: range.start,
        end: range.end,
        step: range.step,
    };
    let num_partitions = range.num_partitions.unwrap_or(1).max(1) as usize;
    let exec = RangeExec::try_new(logical_range, num_partitions, expected_schema, vec![0])?;
    Ok(Arc::new(exec))
}

/// Looks up the pinned `LocalRelation` execution plan from the lease.
pub(crate) fn build_local_relation_execution_plan(
    graph: &PlanGraph,
    local: &LocalRelation,
    lease: &ExecutionLease,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let binding_id = require_symbol(graph.symbols(), local.binding_id)?;
    let plan = lease.local_relation(&binding_id).ok_or_else(|| {
        PlanBackendError::MissingBinding(format!(
            "local relation '{binding_id}' missing from lease"
        ))
    })?;
    Ok(Arc::clone(plan))
}
