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
use crate::registry::{ExecutionLease, FunctionKernels};

/// Builds a `MemorySourceConfig` execution plan from constant `Values` rows.
pub fn build_values_execution_plan(
    graph: &PlanGraph,
    values: &Values,
    expected_schema: Arc<arrow_schema::Schema>,
    kernels: &dyn FunctionKernels,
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

    for row in &values.rows {
        for (c, &expr_id) in row.iter().enumerate() {
            let phys = build_physical_expression(graph, expr_id, &empty_schema, kernels)?;
            let col_val = phys.evaluate(&one_row_batch)?;
            let array = col_val.into_array(1)?;
            col_chunks[c].push(array);
        }
    }

    let columns: Vec<ArrayRef> = col_chunks
        .into_iter()
        .map(|chunks| {
            let refs: Vec<&dyn datafusion::arrow::array::Array> =
                chunks.iter().map(|a| a.as_ref()).collect();
            Ok(concat(&refs)?)
        })
        .collect::<PlanBackendResult<Vec<_>>>()?;
    let batch = RecordBatch::try_new(Arc::clone(&expected_schema), columns)?;
    Ok(MemorySourceConfig::try_new_exec(
        &[vec![batch]],
        expected_schema,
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
    let gen_name = match call.function {
        sail_plan_core::graph::Deferred::Ready(fn_id) => {
            let def = graph.resources().function(fn_id).ok_or_else(|| {
                PlanBackendError::Admission(format!("invalid function id {}", fn_id.0))
            })?;
            graph
                .symbols()
                .get(def.key.name)
                .unwrap_or("explode")
                .to_ascii_lowercase()
        }
        sail_plan_core::graph::Deferred::Pending(_) => "explode".to_string(),
    };
    let is_inline_wrapped =
        gen_name == "variant_explode" || gen_name == "variant_explode_outer" || gen_name == "stack";
    let kind = if gen_name == "posexplode" || gen_name == "posexplode_outer" {
        GenerateKind::PosExplode
    } else if gen_name == "inline" || gen_name == "inline_outer" || is_inline_wrapped {
        GenerateKind::Inline
    } else {
        GenerateKind::Explode
    };
    let mut raw_arg = if is_inline_wrapped {
        let gen_expr =
            build_physical_expression(graph, generate.generator, &input_schema, kernels)?;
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
        build_physical_expression(graph, first_arg.expression, &input_schema, kernels)?
    };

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
        let mut unnest_fields: Vec<arrow_schema::FieldRef> = input_schema.fields().to_vec();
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
    let mut unnest_fields: Vec<arrow_schema::FieldRef> = input_schema.fields().to_vec();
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
            let phys_exprs = exprs
                .iter()
                .map(|&id| build_physical_expression(graph, id, &input_schema, kernels))
                .collect::<PlanBackendResult<Vec<_>>>()?;
            Ok(Arc::new(ExplicitRepartitionExec::new(
                input,
                Partitioning::Hash(phys_exprs, num_partitions),
            )))
        }
    }
}

/// Builds a `Sample` physical plan using Spark rounding tolerance (`1e-6`), returning `EmptyExec`
/// for zero-fraction samples, pass-through for full-range without-replacement samples, and a
/// seeded Bernoulli `FilterExec` for partial samples.
pub fn build_sample_execution_plan(
    sample: &Sample,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    const SAMPLE_ROUNDING_EPSILON: f64 = 1e-6;

    let lower = f64::from_bits(sample.lower_bound_bits);
    let upper = f64::from_bits(sample.upper_bound_bits);
    let fraction = upper - lower;
    if sample.with_replacement {
        if fraction < -SAMPLE_ROUNDING_EPSILON {
            return Err(PlanBackendError::Admission(format!(
                "Sampling fraction ({fraction}) must be nonnegative with replacement"
            )));
        }
        if fraction <= 0.0 {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                input.schema(),
            )));
        }
        return Ok(input);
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
        return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
            input.schema(),
        )));
    }
    if clamped_lower <= 0.0 && clamped_upper >= 1.0 {
        return Ok(input);
    }

    let seed = sample.seed.unwrap_or(0);
    let rand_udf = Arc::new(datafusion_expr::ScalarUDF::from(
        sail_function::scalar::math::random::Random::new(),
    ));
    let seed_lit: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
        Arc::new(datafusion_physical_expr::expressions::Literal::new(
            datafusion_common::ScalarValue::Int64(Some(seed)),
        ));
    let rand_expr: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
        Arc::new(datafusion_physical_expr::ScalarFunctionExpr::new(
            "rand",
            rand_udf,
            vec![seed_lit],
            Arc::new(arrow_schema::Field::new(
                "rand",
                arrow_schema::DataType::Float64,
                false,
            )),
            Arc::new(datafusion::config::ConfigOptions::default()),
        ));
    let predicate: Arc<dyn datafusion_physical_expr::PhysicalExpr> = if clamped_lower <= 0.0 {
        Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            rand_expr,
            datafusion_expr::Operator::Lt,
            Arc::new(datafusion_physical_expr::expressions::Literal::new(
                datafusion_common::ScalarValue::Float64(Some(clamped_upper)),
            )),
        ))
    } else {
        let ge: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
            Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
                Arc::clone(&rand_expr),
                datafusion_expr::Operator::GtEq,
                Arc::new(datafusion_physical_expr::expressions::Literal::new(
                    datafusion_common::ScalarValue::Float64(Some(clamped_lower)),
                )),
            ));
        let lt: Arc<dyn datafusion_physical_expr::PhysicalExpr> =
            Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
                rand_expr,
                datafusion_expr::Operator::Lt,
                Arc::new(datafusion_physical_expr::expressions::Literal::new(
                    datafusion_common::ScalarValue::Float64(Some(clamped_upper)),
                )),
            ));
        Arc::new(datafusion_physical_expr::expressions::BinaryExpr::new(
            ge,
            datafusion_expr::Operator::And,
            lt,
        ))
    };
    Ok(Arc::new(
        datafusion::physical_plan::filter::FilterExec::try_new(predicate, input)?,
    ))
}

/// Builds a `MonotonicIdExec`.
pub fn build_monotonic_id_execution_plan(
    graph: &PlanGraph,
    node: &MonotonicId,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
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

/// Builds a `SeededRandomExec` placeholder.
pub fn build_seeded_random_execution_plan(
    _graph: &PlanGraph,
    _node: &SeededRandom,
    _expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    Ok(input)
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

/// Builds a `ShowStringExec` for `CommandKind::ShowString` or `CommandKind::HtmlString`.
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
