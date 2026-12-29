// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, RecordBatch, RecordBatchOptions};
use datafusion::arrow::compute::concat;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_expr::Partitioning;
use sail_logical_plan::range::Range as LogicalRange;
use sail_logical_plan::show_string::{ShowStringFormat, ShowStringStyle};
use sail_physical_plan::monotonic_id::MonotonicIdExec;
use sail_physical_plan::range::RangeExec;
use sail_physical_plan::repartition::ExplicitRepartitionExec;
use sail_physical_plan::schema_pivot::SchemaPivotExec;
use sail_physical_plan::show_string::ShowStringExec;
use sail_physical_plan::spark_partition_id::SparkPartitionIdExec;
use sail_plan_core::graph::{
    ExpressionKind, Generate, LocalRelation, MonotonicId, PlanGraph, Range, Repartition,
    RepartitionKind, Sample, SchemaPivot, SeededRandom, SparkPartitionId, Values,
};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::seeded_random::stage_seeded_random_calls;
use crate::kernel::sort::pin_input_sort;
use crate::registry::{BoundFunctionLookup, ExecutionLease, FunctionKernels};

/// Builds a `MemorySourceConfig` execution plan from constant `Values` rows.
pub fn build_values_execution_plan(
    graph: &PlanGraph,
    values: &Values,
    expected_schema: Arc<arrow_schema::Schema>,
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
    let empty_schema = Arc::new(arrow_schema::Schema::empty());
    let one_row_batch = RecordBatch::try_new_with_options(
        Arc::clone(&empty_schema),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let num_cols = expected_schema.fields().len();
    let mut col_chunks: Vec<Vec<ArrayRef>> = vec![Vec::with_capacity(values.rows.len()); num_cols];
    let mut col_interval_metas: Vec<Option<sail_common::metadata::SparkIntervalMetadata>> =
        vec![None; num_cols];

    for row in &values.rows {
        for (c, &expr_id) in row.iter().enumerate() {
            let phys =
                build_physical_expression(graph, expr_id, &empty_schema, kernels, bound_functions)?;
            if c < num_cols {
                let meta_json = graph
                    .expression(expr_id)
                    .and_then(|e| match &e.field {
                        sail_plan_core::graph::Deferred::Ready(f) => {
                            f.metadata.entries.iter().find_map(|entry| {
                                let key = graph.symbols().get(entry.key)?;
                                if key == sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY {
                                    graph.symbols().get(entry.value).map(str::to_owned)
                                } else {
                                    None
                                }
                            })
                        }
                        sail_plan_core::graph::Deferred::Pending(_) => None,
                    })
                    .or_else(|| {
                        phys.return_field(&empty_schema).ok().and_then(|f| {
                            f.metadata()
                                .get(sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY)
                                .cloned()
                        })
                    });
                if let Some(meta_json) = meta_json
                    && let Ok(meta) =
                        sail_common::metadata::SparkIntervalMetadata::from_json(&meta_json)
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
        let fields: Vec<Arc<arrow_schema::Field>> = expected_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(c, field)| {
                if !field
                    .metadata()
                    .contains_key(sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    && let Some(meta) = col_interval_metas[c]
                    && let Ok(json) = meta.to_json()
                {
                    let mut updated = field.as_ref().clone();
                    let mut metadata = updated.metadata().clone();
                    metadata.insert(
                        sail_common::metadata::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                        json,
                    );
                    updated = updated.with_metadata(metadata);
                    Arc::new(updated)
                } else {
                    Arc::clone(field)
                }
            })
            .collect();
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            expected_schema.metadata().clone(),
        ))
    } else {
        expected_schema
    };

    let columns: Vec<ArrayRef> = col_chunks
        .into_iter()
        .map(|chunks| {
            let refs: Vec<&dyn datafusion::arrow::array::Array> =
                chunks.iter().map(|a| a.as_ref()).collect();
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
pub fn build_range_execution_plan(
    range: &Range,
    expected_schema: Arc<arrow_schema::Schema>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let logical_range = LogicalRange {
        start: range.start,
        end: range.end,
        step: range.step,
    };
    let num_partitions = range.num_partitions.unwrap_or(1).max(1) as usize;
    let exec = RangeExec::try_new(logical_range, num_partitions, expected_schema, vec![0])?;
    Ok(Arc::new(exec))
}

/// Looks up the pinned `LocalRelation` execution plan from the lease.
pub fn build_local_relation_execution_plan(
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

/// Builds a standard DataFusion `UnnestExec` pipeline for Spark generator functions (`explode`,
/// `explode_outer`, `posexplode`, `posexplode_outer`, `inline`, `inline_outer`,
/// `variant_explode`, `stack`). Using `UnnestExec` provides native distributed codec support
/// and preserves `input_file_name()` metadata pushdown.
pub fn build_generate_execution_plan(
    graph: &PlanGraph,
    generate: &Generate,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::unnest::{ListUnnest, UnnestExec};
    use datafusion_common::{NullHandling, ScalarValue, UnnestOptions};
    use datafusion_expr::{ReturnFieldArgs, ScalarUDF};
    use datafusion_physical_expr::expressions::{CastExpr, Column, Literal};
    use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
    use sail_function::scalar::array::array_item_with_position::ArrayItemWithPosition;
    use sail_function::scalar::explode::MapExplodeEntry;
    use sail_function::scalar::map::map_entries::MapEntries;
    use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;

    let input_schema = input.schema();
    let input_len = input_schema.fields().len();
    let gen_node = graph.expression(generate.generator).ok_or_else(|| {
        PlanBackendError::Admission(format!("invalid generator expr {}", generate.generator.0))
    })?;
    let ExpressionKind::FunctionCall(call) = &gen_node.kind else {
        return Err(PlanBackendError::Admission(
            "expected FunctionCall in Generate".to_string(),
        ));
    };
    let sail_plan_core::graph::Deferred::Ready(fn_id) = call.function else {
        return Err(PlanBackendError::Admission(
            "unresolved generator function".to_string(),
        ));
    };
    let def = graph
        .resources()
        .function(fn_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid function id {}", fn_id.0)))?;
    if def.kind != sail_plan_core::graph::FunctionKind::Generator {
        return Err(PlanBackendError::Admission(format!(
            "expected generator function kind, got {:?}",
            def.kind
        )));
    }
    let primitive_name = require_symbol(graph.symbols(), def.primitive.name)?;
    if def.primitive.version != sail_plan_core::builtin::BUILTIN_PRIMITIVE_VERSION {
        return Err(PlanBackendError::MissingKernel {
            name: primitive_name,
            version: def.primitive.version,
        });
    }
    let gen_name = require_symbol(graph.symbols(), def.key.name)?.to_ascii_lowercase();
    let is_inline_wrapped = gen_name == "variant_explode"
        || gen_name == "variant_explode_outer"
        || gen_name == "stack"
        || gen_name == "json_tuple";
    let is_wrapped_explode = gen_name == "window";
    let kind = if gen_name == "posexplode" || gen_name == "posexplode_outer" {
        GenerateKind::PosExplode
    } else if gen_name == "inline" || gen_name == "inline_outer" || is_inline_wrapped {
        GenerateKind::Inline
    } else {
        GenerateKind::Explode
    };
    let raw_arg = if is_inline_wrapped || is_wrapped_explode {
        let gen_expr = build_physical_expression(
            graph,
            generate.generator,
            &input_schema,
            kernels,
            bound_functions,
        )?;
        if let Some(sf) = gen_expr.downcast_ref::<ScalarFunctionExpr>()
            && let Some(inner) = sf.args().first()
        {
            Arc::clone(inner)
        } else {
            gen_expr
        }
    } else {
        let Some(first_arg) = call.arguments.first() else {
            return Err(PlanBackendError::Admission(
                "generator function requires at least one argument".to_string(),
            ));
        };
        build_physical_expression(
            graph,
            first_arg.expression,
            &input_schema,
            kernels,
            bound_functions,
        )?
    };
    let (input, staged_gen_args) = stage_input_file_metadata(input, vec![raw_arg])?;
    let (input, mut staged_gen_args) = stage_seeded_random_calls(input, staged_gen_args)?;
    let input_schema = input.schema();
    let mut raw_arg = staged_gen_args.remove(0);

    if matches!(
        raw_arg.data_type(input_schema.as_ref())?,
        arrow_schema::DataType::Null
    ) {
        let list_null = arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            arrow_schema::DataType::Null,
            true,
        )));
        raw_arg = Arc::new(CastExpr::new(raw_arg, list_null, None));
    }

    let wrap_udf = |udf: ScalarUDF,
                    args: Vec<Arc<dyn PhysicalExpr>>,
                    schema: &arrow_schema::Schema|
     -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
        let arg_fields: Vec<arrow_schema::FieldRef> =
            args.iter()
                .map(|a| a.return_field(schema))
                .collect::<datafusion_common::Result<Vec<_>>>()?;
        let scalar_args: Vec<Option<&ScalarValue>> = args
            .iter()
            .map(|a| a.downcast_ref::<Literal>().map(|l| l.value()))
            .collect();
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_args,
        })?;
        let udf_name = udf.name().to_string();
        Ok(Arc::new(ScalarFunctionExpr::new(
            &udf_name,
            Arc::new(udf),
            args,
            ret_field,
            Arc::new(datafusion::config::ConfigOptions::default()),
        )))
    };

    let arg_field = raw_arg.return_field(input_schema.as_ref())?;
    let (is_map, map_key_name, map_val_name) = match arg_field.data_type() {
        arrow_schema::DataType::Map(entries_field, _) => match entries_field.data_type() {
            arrow_schema::DataType::Struct(fields) if fields.len() == 2 => {
                (true, fields[0].name().clone(), fields[1].name().clone())
            }
            other => {
                return Err(PlanBackendError::Admission(format!(
                    "invalid map entries type in generator: {other:?}"
                )));
            }
        },
        _ => (false, "key".to_string(), "value".to_string()),
    };

    let null_handling = if generate.outer {
        NullHandling::PreserveAndExpandEmpty
    } else {
        NullHandling::Drop
    };
    let options = UnnestOptions::new().with_null_handling(null_handling);

    let mut pre_exprs: Vec<ProjectionExpr> = input_schema
        .fields()
        .iter()
        .take(input_len)
        .enumerate()
        .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
        .collect();

    if kind == GenerateKind::Inline {
        let elem_fields = match arg_field.data_type() {
            arrow_schema::DataType::List(f)
            | arrow_schema::DataType::LargeList(f)
            | arrow_schema::DataType::FixedSizeList(f, _) => match f.data_type() {
                arrow_schema::DataType::Struct(fields) => fields.clone(),
                other => {
                    return Err(PlanBackendError::Admission(format!(
                        "inline expects list of structs, got {other:?}"
                    )));
                }
            },
            other => {
                return Err(PlanBackendError::Admission(format!(
                    "inline expects list of structs, got {other:?}"
                )));
            }
        };
        let mut list_unnests = Vec::with_capacity(elem_fields.len());
        let mut unnest_fields: Vec<arrow_schema::FieldRef> =
            input_schema.fields()[..input_len].to_vec();
        for (idx, sf) in elem_fields.iter().enumerate() {
            let col_name = format!("__sail_gen_{idx}");
            let field_lit: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Utf8(Some(sf.name().clone()))));
            let arr_expr = wrap_udf(
                ScalarUDF::from(ArrayStructField::new()),
                vec![Arc::clone(&raw_arg), field_lit],
                input_schema.as_ref(),
            )?;
            pre_exprs.push(ProjectionExpr::new(arr_expr, col_name.clone()));
            list_unnests.push(ListUnnest {
                index_in_input_schema: input_len + idx,
                depth: 1,
            });
            unnest_fields.push(Arc::new(
                sf.as_ref().clone().with_name(col_name).with_nullable(true),
            ));
        }
        let pre_proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(pre_exprs, input)?);
        let unnest_schema = Arc::new(arrow_schema::Schema::new(unnest_fields));
        let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
            pre_proj,
            list_unnests,
            Vec::new(),
            unnest_schema,
            options,
        )?);
        return crate::kernel::project::project_to_schema(unnest, expected_schema.as_ref());
    }

    let mut unnest_arg = if is_map {
        wrap_udf(
            ScalarUDF::from(MapEntries::new()),
            vec![raw_arg],
            input_schema.as_ref(),
        )?
    } else {
        raw_arg
    };
    if kind == GenerateKind::PosExplode {
        unnest_arg = wrap_udf(
            ScalarUDF::from(ArrayItemWithPosition::new()),
            vec![unnest_arg],
            input_schema.as_ref(),
        )?;
    }

    let gen_col_name = "__sail_gen_0".to_string();
    let unnest_arg_field = unnest_arg.return_field(input_schema.as_ref())?;
    let elem_field = match unnest_arg_field.data_type() {
        arrow_schema::DataType::List(f)
        | arrow_schema::DataType::LargeList(f)
        | arrow_schema::DataType::FixedSizeList(f, _) => Arc::new(
            f.as_ref()
                .clone()
                .with_name(gen_col_name.clone())
                .with_nullable(true),
        ),
        other => {
            return Err(PlanBackendError::Admission(format!(
                "generator expects list or map, got {other:?}"
            )));
        }
    };
    pre_exprs.push(ProjectionExpr::new(unnest_arg, gen_col_name.clone()));
    let pre_proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(pre_exprs, input)?);
    let mut unnest_fields: Vec<arrow_schema::FieldRef> =
        input_schema.fields()[..input_len].to_vec();
    unnest_fields.push(elem_field);
    let unnest_schema = Arc::new(arrow_schema::Schema::new(unnest_fields));
    let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
        pre_proj,
        vec![ListUnnest {
            index_in_input_schema: input_len,
            depth: 1,
        }],
        Vec::new(),
        Arc::clone(&unnest_schema),
        options,
    )?);

    if !is_map && kind == GenerateKind::Explode {
        return crate::kernel::project::project_to_schema(unnest, expected_schema.as_ref());
    }

    // Extract struct fields (`pos`/`col` or `key`/`value` or `pos`/`key`/`value`) from the unnested entry.
    let mut entry_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&gen_col_name, input_len));
    if !generate.outer {
        entry_expr = wrap_udf(
            ScalarUDF::from(MapExplodeEntry::default()),
            vec![entry_expr],
            unnest_schema.as_ref(),
        )?;
    }
    let get_field_expr = |parent: Arc<dyn PhysicalExpr>,
                          field_name: &str|
     -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
        let lit: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some(
            field_name.to_string(),
        ))));
        wrap_udf(
            datafusion::functions::core::get_field().as_ref().clone(),
            vec![parent, lit],
            unnest_schema.as_ref(),
        )
    };
    let mut post_exprs: Vec<ProjectionExpr> = (0..input_len)
        .map(|i| {
            let f = unnest_schema.field(i);
            let out_name = expected_schema.field(i).name().clone();
            ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), out_name)
        })
        .collect();
    match (is_map, kind) {
        (false, GenerateKind::PosExplode) => {
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(Arc::clone(&entry_expr), "pos")?,
                expected_schema.field(input_len).name().clone(),
            ));
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(entry_expr, "col")?,
                expected_schema.field(input_len + 1).name().clone(),
            ));
        }
        (true, GenerateKind::Explode) => {
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(Arc::clone(&entry_expr), &map_key_name)?,
                expected_schema.field(input_len).name().clone(),
            ));
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(entry_expr, &map_val_name)?,
                expected_schema.field(input_len + 1).name().clone(),
            ));
        }
        (true, GenerateKind::PosExplode) => {
            let pos = get_field_expr(Arc::clone(&entry_expr), "pos")?;
            let col_struct = get_field_expr(entry_expr, "col")?;
            post_exprs.push(ProjectionExpr::new(
                pos,
                expected_schema.field(input_len).name().clone(),
            ));
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(Arc::clone(&col_struct), &map_key_name)?,
                expected_schema.field(input_len + 1).name().clone(),
            ));
            post_exprs.push(ProjectionExpr::new(
                get_field_expr(col_struct, &map_val_name)?,
                expected_schema.field(input_len + 2).name().clone(),
            ));
        }
        _ => unreachable!(),
    }
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        post_exprs,
        unnest,
        expected_schema.as_ref(),
    )?))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GenerateKind {
    Explode,
    PosExplode,
    Inline,
}

/// Builds an `ExplicitRepartitionExec` that physical optimizers lower to `CoalesceExec`,
/// `CoalescePartitionsExec`, or `RepartitionExec` while preserving `input_file_name()` pushdown.
pub fn build_repartition_execution_plan(
    graph: &PlanGraph,
    rep: &Repartition,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
    default_partitions: usize,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    match &rep.kind {
        RepartitionKind::Coalesce => {
            let num_partitions = rep.num_partitions.unwrap_or(1).max(1) as usize;
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::UnknownPartitioning(num_partitions),
            )))
        }
        RepartitionKind::RoundRobin => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::RoundRobinBatch(num_partitions),
            )))
        }
        RepartitionKind::Hash(exprs) => {
            let num_partitions = rep
                .num_partitions
                .map(|n| n.max(1) as usize)
                .unwrap_or_else(|| default_partitions.max(1));
            let input_schema = input.schema();
            let orig_len = input_schema.fields().len();
            let phys_exprs = exprs
                .iter()
                .map(|&id| {
                    build_physical_expression(graph, id, &input_schema, kernels, bound_functions)
                })
                .collect::<PlanBackendResult<Vec<_>>>()?;
            let (input, phys_exprs) = stage_input_file_metadata(input, phys_exprs)?;
            let (input, phys_exprs) = stage_seeded_random_calls(input, phys_exprs)?;
            let needs_trim = input.schema().fields().len() > orig_len;
            let mut exec: Arc<dyn ExecutionPlan> = Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::Hash(phys_exprs, num_partitions),
            ));
            if needs_trim {
                let proj_exprs: Vec<_> = (0..orig_len)
                    .map(|i| {
                        let name = input_schema.field(i).name().clone();
                        datafusion::physical_plan::projection::ProjectionExpr::new(
                            Arc::new(datafusion_physical_expr::expressions::Column::new(&name, i)),
                            name,
                        )
                    })
                    .collect();
                exec = Arc::new(
                    datafusion::physical_plan::projection::ProjectionExec::try_new(
                        proj_exprs, exec,
                    )?,
                );
            }
            Ok(exec)
        }
    }
}

/// Builds a `Sample` physical plan using Spark rounding tolerance (`1e-6`), returning `EmptyExec`
/// for zero-fraction samples, pass-through for full-range without-replacement samples, and
/// `SeededRandomExec`-backed Bernoulli or Poisson sampling otherwise.
pub fn build_sample_execution_plan(
    sample: &Sample,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
    use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::filter::FilterExec;
    use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
    use datafusion::physical_plan::unnest::{ListUnnest, UnnestExec};
    use datafusion_common::ScalarValue;
    use datafusion_expr::{Operator, ScalarUDF};
    use sail_function::scalar::math::utils::partition_random::PartitionSeed;
    use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};

    const SAMPLE_ROUNDING_EPSILON: f64 = 1e-6;

    let lower = f64::from_bits(sample.lower_bound_bits);
    let upper = f64::from_bits(sample.upper_bound_bits);
    let fraction = upper - lower;
    let orig_schema = input.schema();
    let orig_len = orig_schema.fields().len();
    let seed = sample.seed.unwrap_or(0);

    if sample.with_replacement {
        if fraction < -SAMPLE_ROUNDING_EPSILON {
            return Err(PlanBackendError::Admission(format!(
                "Sampling fraction ({fraction}) must be nonnegative with replacement"
            )));
        }
        if fraction <= 0.0 {
            return Ok(Arc::new(EmptyExec::new(orig_schema)));
        }
        let pinned = pin_input_sort(input)?;
        let poisson_udf = Arc::new(ScalarUDF::from(
            sail_function::scalar::math::rand_poisson::RandPoisson::new(),
        ));
        let rand_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "random_poisson",
            poisson_udf,
            vec![
                Arc::new(Literal::new(ScalarValue::Float64(Some(fraction.max(0.0))))),
                Arc::new(Literal::new(ScalarValue::Int64(Some(seed)))),
            ],
            Arc::new(Field::new("random_poisson", DataType::Int64, false)),
            Arc::new(datafusion::config::ConfigOptions::default()),
        ));
        let rand_col_name = format!("__sail_sample_count_{orig_len}");
        let mut sr_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        sr_fields.push(Arc::new(Field::new(
            rand_col_name.clone(),
            DataType::Int64,
            false,
        )));
        let sr_schema = Arc::new(Schema::new_with_metadata(
            sr_fields,
            orig_schema.metadata().clone(),
        ));
        let sr_exec: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
            pinned,
            vec![SeededRandomExprColumn {
                name: rand_col_name.clone(),
                expr: rand_expr,
                seed: PartitionSeed::JavaRandom,
            }],
            sr_schema,
        )?);
        let repeat_udf = datafusion::functions_nested::repeat::array_repeat_udf();
        let arr_col_name = format!("__sail_sample_rep_{}", orig_len + 1);
        let repeat_item_field = Arc::new(Field::new("item", DataType::Int64, true));
        let repeat_ret_field = Arc::new(Field::new(
            arr_col_name.clone(),
            DataType::List(Arc::clone(&repeat_item_field)),
            true,
        ));
        let repeat_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            "array_repeat",
            repeat_udf,
            vec![
                Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                Arc::new(Column::new(&rand_col_name, orig_len)),
            ],
            Arc::clone(&repeat_ret_field),
            Arc::new(datafusion::config::ConfigOptions::default()),
        ));
        let mut proj_exprs: Vec<ProjectionExpr> = (0..orig_len)
            .map(|i| {
                let name = orig_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        proj_exprs.push(ProjectionExpr::new(repeat_expr, arr_col_name.clone()));
        let with_arr: Arc<dyn ExecutionPlan> =
            Arc::new(ProjectionExec::try_new(proj_exprs, sr_exec)?);
        let mut unnest_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
        unnest_fields.push(Arc::new(Field::new(arr_col_name, DataType::Int64, true)));
        let unnest_schema = Arc::new(Schema::new_with_metadata(
            unnest_fields,
            orig_schema.metadata().clone(),
        ));
        let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
            with_arr,
            vec![ListUnnest {
                index_in_input_schema: orig_len,
                depth: 1,
            }],
            vec![],
            unnest_schema,
            datafusion_common::UnnestOptions::default().with_preserve_nulls(false),
        )?);
        let final_exprs: Vec<ProjectionExpr> = (0..orig_len)
            .map(|i| {
                let name = orig_schema.field(i).name().clone();
                ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
            })
            .collect();
        return Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
            final_exprs,
            unnest,
            orig_schema.as_ref(),
        )?));
    }

    if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
        return Err(PlanBackendError::Admission(format!(
            "Sampling fraction ({fraction}) must be on interval [0, 1] without replacement"
        )));
    }
    if lower > upper + SAMPLE_ROUNDING_EPSILON
        || lower < -SAMPLE_ROUNDING_EPSILON
        || upper > 1.0 + SAMPLE_ROUNDING_EPSILON
    {
        return Err(PlanBackendError::Admission(format!(
            "Invalid sample bounds [{lower}, {upper}]"
        )));
    }
    let clamped_lower = lower.clamp(0.0, 1.0);
    let clamped_upper = upper.clamp(0.0, 1.0);
    if clamped_upper <= clamped_lower {
        return Ok(Arc::new(EmptyExec::new(orig_schema)));
    }
    if clamped_lower <= 0.0 && clamped_upper >= 1.0 {
        return Ok(input);
    }

    let pinned = pin_input_sort(input)?;
    let rand_udf = Arc::new(ScalarUDF::from(
        sail_function::scalar::math::random::Random::new(),
    ));
    let rand_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "rand",
        rand_udf,
        vec![Arc::new(Literal::new(ScalarValue::Int64(Some(seed))))],
        Arc::new(Field::new("rand", DataType::Float64, false)),
        Arc::new(datafusion::config::ConfigOptions::default()),
    ));
    let rand_col_name = format!("__sail_sample_rand_{orig_len}");
    let mut sr_fields: Vec<Arc<Field>> = orig_schema.fields().iter().cloned().collect();
    sr_fields.push(Arc::new(Field::new(
        rand_col_name.clone(),
        DataType::Float64,
        false,
    )));
    let sr_schema = Arc::new(Schema::new_with_metadata(
        sr_fields,
        orig_schema.metadata().clone(),
    ));
    let sr_exec: Arc<dyn ExecutionPlan> = Arc::new(SeededRandomExec::try_new(
        pinned,
        vec![SeededRandomExprColumn {
            name: rand_col_name.clone(),
            expr: rand_expr,
            seed: PartitionSeed::Offset,
        }],
        sr_schema,
    )?);
    let rand_col: Arc<dyn PhysicalExpr> = Arc::new(Column::new(&rand_col_name, orig_len));
    let predicate: Arc<dyn PhysicalExpr> = if clamped_lower <= 0.0 {
        Arc::new(BinaryExpr::new(
            rand_col,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_upper)))),
        ))
    } else {
        let ge: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::clone(&rand_col),
            Operator::GtEq,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_lower)))),
        ));
        let lt: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            rand_col,
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Float64(Some(clamped_upper)))),
        ));
        Arc::new(BinaryExpr::new(ge, Operator::And, lt))
    };
    let filtered: Arc<dyn ExecutionPlan> = Arc::new(FilterExec::try_new(predicate, sr_exec)?);
    let final_exprs: Vec<ProjectionExpr> = (0..orig_len)
        .map(|i| {
            let name = orig_schema.field(i).name().clone();
            ProjectionExpr::new(Arc::new(Column::new(&name, i)), name)
        })
        .collect();
    Ok(Arc::new(ProjectionExec::try_new_with_schema_metadata(
        final_exprs,
        filtered,
        orig_schema.as_ref(),
    )?))
}

/// Builds a `MonotonicIdExec`.
pub fn build_monotonic_id_execution_plan(
    graph: &PlanGraph,
    node: &MonotonicId,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input = pin_input_sort(input)?;
    let col_idx = input.schema().fields().len();
    let col_name = expected_schema
        .fields()
        .get(col_idx)
        .map(|f| f.name().clone())
        .unwrap_or(require_symbol(graph.symbols(), node.column_name)?);
    Ok(Arc::new(MonotonicIdExec::try_new(
        input,
        col_name,
        expected_schema,
    )?))
}

/// Builds a `SparkPartitionIdExec`.
pub fn build_spark_partition_id_execution_plan(
    graph: &PlanGraph,
    node: &SparkPartitionId,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let col_idx = input.schema().fields().len();
    let col_name = expected_schema
        .fields()
        .get(col_idx)
        .map(|f| f.name().clone())
        .unwrap_or(require_symbol(graph.symbols(), node.column_name)?);
    Ok(Arc::new(SparkPartitionIdExec::try_new(
        input,
        col_name,
        expected_schema,
    )?))
}

/// Builds a `SeededRandomExec`.
pub fn build_seeded_random_execution_plan(
    graph: &PlanGraph,
    node: &SeededRandom,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    use arrow_schema::{DataType, Field};
    use datafusion::physical_expr::expressions::Literal;
    use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
    use datafusion_common::ScalarValue;
    use datafusion_expr::ScalarUDF;
    use sail_function::scalar::math::utils::partition_random::PartitionSeed;
    use sail_physical_plan::seeded_random::{SeededRandomExec, SeededRandomExprColumn};

    let col_idx = input.schema().fields().len();
    let col_name = expected_schema
        .fields()
        .get(col_idx)
        .map(|f| f.name().clone())
        .unwrap_or(require_symbol(graph.symbols(), node.column_name)?);
    let pinned = pin_input_sort(input)?;
    let rand_udf = Arc::new(ScalarUDF::from(
        sail_function::scalar::math::random::Random::new(),
    ));
    let rand_expr: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "rand",
        rand_udf,
        vec![Arc::new(Literal::new(ScalarValue::Int64(Some(node.seed))))],
        Arc::new(Field::new("rand", DataType::Float64, false)),
        Arc::new(datafusion::config::ConfigOptions::default()),
    ));
    Ok(Arc::new(SeededRandomExec::try_new(
        pinned,
        vec![SeededRandomExprColumn {
            name: col_name,
            expr: rand_expr,
            seed: PartitionSeed::Offset,
        }],
        expected_schema,
    )?))
}

/// Builds a `SchemaPivotExec`.
pub fn build_schema_pivot_execution_plan(
    graph: &PlanGraph,
    node: &SchemaPivot,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let names = node
        .names
        .iter()
        .map(|&s| require_symbol(graph.symbols(), s))
        .collect::<PlanBackendResult<Vec<_>>>()?;
    Ok(Arc::new(SchemaPivotExec::new(
        input,
        names,
        expected_schema,
    )))
}

/// Builds a `ShowStringExec` for `CommandKind::Display(DisplayCommand::ShowString(_))` or
/// `CommandKind::Display(DisplayCommand::HtmlString(_))`.
pub fn build_show_string_execution_plan(
    input: Arc<dyn ExecutionPlan>,
    num_rows: u32,
    truncate: u32,
    vertical: bool,
    html: bool,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let names: Vec<String> = input
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let style = if html {
        ShowStringStyle::Html
    } else if vertical {
        ShowStringStyle::Vertical
    } else {
        ShowStringStyle::Default
    };
    let format = ShowStringFormat::new(style, truncate as usize);
    let col_name = if html { "html_string" } else { "show_string" };
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        col_name,
        arrow_schema::DataType::Utf8,
        false,
    )]));
    let coalesced: Arc<dyn ExecutionPlan> = Arc::new(CoalescePartitionsExec::new(input));
    Ok(Arc::new(ShowStringExec::new(
        coalesced,
        names,
        num_rows as usize,
        format,
        schema,
    )))
}
