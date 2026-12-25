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

/// Builds a `SparkGenerateExec` for Spark generator functions (`explode`, `explode_outer`,
/// `posexplode`, `posexplode_outer`, `inline`, `inline_outer`).
pub fn build_generate_execution_plan(
    graph: &PlanGraph,
    generate: &Generate,
    expected_schema: Arc<arrow_schema::Schema>,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let input_schema = input.schema();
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
    let arg_expr = if is_inline_wrapped {
        let gen_expr =
            build_physical_expression(graph, generate.generator, &input_schema, kernels)?;
        if let Some(sf) = gen_expr.downcast_ref::<datafusion_physical_expr::ScalarFunctionExpr>()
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
    Ok(Arc::new(SparkGenerateExec::new(
        input,
        arg_expr,
        kind,
        generate.outer,
        expected_schema,
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GenerateKind {
    Explode,
    PosExplode,
    Inline,
}

#[derive(Debug)]
struct SparkGenerateExec {
    input: Arc<dyn ExecutionPlan>,
    arg_expr: Arc<dyn datafusion_physical_expr::PhysicalExpr>,
    kind: GenerateKind,
    outer: bool,
    schema: Arc<arrow_schema::Schema>,
    properties: Arc<datafusion::physical_plan::PlanProperties>,
}

impl SparkGenerateExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        arg_expr: Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        kind: GenerateKind,
        outer: bool,
        schema: Arc<arrow_schema::Schema>,
    ) -> Self {
        let partitioning = input.properties().output_partitioning().clone();
        let properties = Arc::new(datafusion::physical_plan::PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(Arc::clone(&schema)),
            partitioning,
            datafusion::physical_plan::execution_plan::EmissionType::Incremental,
            datafusion::physical_plan::execution_plan::Boundedness::Bounded,
        ));
        Self {
            input,
            arg_expr,
            kind,
            outer,
            schema,
            properties,
        }
    }
}

impl datafusion::physical_plan::DisplayAs for SparkGenerateExec {
    fn fmt_as(
        &self,
        _t: datafusion::physical_plan::DisplayFormatType,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        write!(
            f,
            "SparkGenerateExec(kind={:?}, outer={})",
            self.kind, self.outer
        )
    }
}

impl ExecutionPlan for SparkGenerateExec {
    fn name(&self) -> &str {
        "SparkGenerateExec"
    }

    fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(
            &Arc<dyn datafusion_physical_expr::PhysicalExpr>,
        ) -> datafusion_common::Result<
            datafusion_common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion_common::Result<datafusion_common::tree_node::TreeNodeRecursion> {
        f(&self.arg_expr)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let child = children.into_iter().next().ok_or_else(|| {
            datafusion_common::DataFusionError::Plan("SparkGenerateExec requires 1 child".into())
        })?;
        Ok(Arc::new(Self::new(
            child,
            Arc::clone(&self.arg_expr),
            self.kind,
            self.outer,
            Arc::clone(&self.schema),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion_common::Result<datafusion::execution::SendableRecordBatchStream> {
        use futures::StreamExt;

        let input_stream = self.input.execute(partition, context)?;
        let arg_expr = Arc::clone(&self.arg_expr);
        let kind = self.kind;
        let outer = self.outer;
        let out_schema = Arc::clone(&self.schema);
        let stream_schema = Arc::clone(&self.schema);
        let mapped = input_stream.map(move |batch_res| {
            let batch = batch_res?;
            eval_generate_batch(&batch, arg_expr.as_ref(), kind, outer, &out_schema)
        });
        Ok(Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(stream_schema, mapped),
        ))
    }
}

fn eval_generate_batch(
    batch: &RecordBatch,
    arg_expr: &dyn datafusion_physical_expr::PhysicalExpr,
    kind: GenerateKind,
    outer: bool,
    out_schema: &Arc<arrow_schema::Schema>,
) -> datafusion_common::Result<RecordBatch> {
    use datafusion::arrow::array::{
        Array, ArrayRef, Int32Array, LargeListArray, ListArray, MapArray, UInt32Array,
        new_null_array,
    };
    use datafusion::arrow::compute::take;

    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(out_schema)));
    }
    let val = arg_expr.evaluate(batch)?.into_array(num_rows)?;
    let input_col_count = batch.num_columns();
    let gen_col_count = out_schema.fields().len() - input_col_count;

    let mut row_indices: Vec<u32> = Vec::new();
    let mut elem_indices: Vec<Option<u32>> = Vec::new();
    let mut pos_values: Vec<Option<i32>> = Vec::new();

    // Extract offsets & values array for List, LargeList, or Map.
    enum Container<'a> {
        List(&'a ListArray),
        LargeList(&'a LargeListArray),
        Map(&'a MapArray),
    }

    let container = if let Some(a) = val.as_any().downcast_ref::<ListArray>() {
        Container::List(a)
    } else if let Some(a) = val.as_any().downcast_ref::<LargeListArray>() {
        Container::LargeList(a)
    } else if let Some(a) = val.as_any().downcast_ref::<MapArray>() {
        Container::Map(a)
    } else {
        return datafusion_common::exec_err!(
            "generator expects List, LargeList, or Map array, got {:?}",
            val.data_type()
        );
    };

    for row in 0..num_rows {
        let (is_null, start, end) = match container {
            Container::List(a) => {
                let offsets = a.value_offsets();
                (
                    a.is_null(row),
                    offsets[row] as usize,
                    offsets[row + 1] as usize,
                )
            }
            Container::LargeList(a) => {
                let offsets = a.value_offsets();
                (
                    a.is_null(row),
                    offsets[row] as usize,
                    offsets[row + 1] as usize,
                )
            }
            Container::Map(a) => {
                let offsets = a.value_offsets();
                (
                    a.is_null(row),
                    offsets[row] as usize,
                    offsets[row + 1] as usize,
                )
            }
        };
        if is_null || start == end {
            if outer {
                row_indices.push(row as u32);
                elem_indices.push(None);
                pos_values.push(None);
            }
        } else {
            for (pos, elem_idx) in (start..end).enumerate() {
                row_indices.push(row as u32);
                elem_indices.push(Some(elem_idx as u32));
                pos_values.push(Some(pos as i32));
            }
        }
    }

    let out_len = row_indices.len();
    if out_len == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(out_schema)));
    }

    let row_idx_arr = UInt32Array::from(row_indices);
    let elem_idx_arr = UInt32Array::from(elem_indices);

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(out_schema.fields().len());
    for c in 0..input_col_count {
        columns.push(take(batch.column(c).as_ref(), &row_idx_arr, None)?);
    }

    match container {
        Container::Map(map_arr) => {
            if kind == GenerateKind::PosExplode {
                columns.push(Arc::new(Int32Array::from(pos_values)));
            }
            columns.push(take(map_arr.keys().as_ref(), &elem_idx_arr, None)?);
            columns.push(take(map_arr.values().as_ref(), &elem_idx_arr, None)?);
        }
        Container::List(list_arr) => {
            push_list_generated_columns(
                list_arr.values(),
                &elem_idx_arr,
                &pos_values,
                kind,
                gen_col_count,
                out_schema,
                input_col_count,
                &mut columns,
            )?;
        }
        Container::LargeList(list_arr) => {
            push_list_generated_columns(
                list_arr.values(),
                &elem_idx_arr,
                &pos_values,
                kind,
                gen_col_count,
                out_schema,
                input_col_count,
                &mut columns,
            )?;
        }
    }

    // Ensure generated column count matches expected schema.
    while columns.len() < out_schema.fields().len() {
        let f = out_schema.field(columns.len());
        columns.push(new_null_array(f.data_type(), out_len));
    }

    Ok(RecordBatch::try_new(Arc::clone(out_schema), columns)?)
}

fn push_list_generated_columns(
    values: &datafusion::arrow::array::ArrayRef,
    elem_idx_arr: &datafusion::arrow::array::UInt32Array,
    pos_values: &[Option<i32>],
    kind: GenerateKind,
    _gen_col_count: usize,
    _out_schema: &Arc<arrow_schema::Schema>,
    _input_col_count: usize,
    columns: &mut Vec<datafusion::arrow::array::ArrayRef>,
) -> datafusion_common::Result<()> {
    use datafusion::arrow::array::{Array, Int32Array, StructArray, make_array};
    use datafusion::arrow::buffer::NullBuffer;
    use datafusion::arrow::compute::take;

    match kind {
        GenerateKind::Explode => {
            columns.push(take(values.as_ref(), elem_idx_arr, None)?);
        }
        GenerateKind::PosExplode => {
            columns.push(Arc::new(Int32Array::from(pos_values.to_vec())));
            columns.push(take(values.as_ref(), elem_idx_arr, None)?);
        }
        GenerateKind::Inline => {
            let taken = take(values.as_ref(), elem_idx_arr, None)?;
            let struct_arr = taken
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Execution(format!(
                        "inline expects list of structs, got {:?}",
                        taken.data_type()
                    ))
                })?;
            // Propagate parent struct null bitmap onto each extracted child column (Spark inline
            // yields NULL for every struct field when the struct element itself is NULL).
            let struct_nulls = struct_arr.nulls();
            for child in struct_arr.columns() {
                if let Some(parent_nulls) = struct_nulls {
                    let combined = NullBuffer::union(Some(parent_nulls), child.nulls());
                    let data = child.to_data().into_builder().nulls(combined).build()?;
                    columns.push(make_array(data));
                } else {
                    columns.push(Arc::clone(child));
                }
            }
        }
    }
    Ok(())
}

/// Builds a `RepartitionExec` or `CoalescePartitionsExec`.
pub fn build_repartition_execution_plan(
    graph: &PlanGraph,
    rep: &Repartition,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
    let num_partitions = rep.num_partitions.unwrap_or(1).max(1) as usize;
    match &rep.kind {
        RepartitionKind::Coalesce => {
            if num_partitions == 1 {
                Ok(Arc::new(CoalescePartitionsExec::new(input)))
            } else {
                Ok(Arc::new(ExplicitRepartitionExec::new(
                    input,
                    Partitioning::RoundRobinBatch(num_partitions),
                )))
            }
        }
        RepartitionKind::RoundRobin => Ok(Arc::new(ExplicitRepartitionExec::new(
            input,
            Partitioning::RoundRobinBatch(num_partitions),
        ))),
        RepartitionKind::Hash(exprs) => {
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
