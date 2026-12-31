// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef, Schema};
use datafusion::config::ConfigOptions;
use datafusion::functions::core::get_field;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};
use datafusion::physical_plan::unnest::{ListUnnest, UnnestExec};
use datafusion_common::{NullHandling, Result as DataFusionResult, ScalarValue, UnnestOptions};
use datafusion_expr::{ReturnFieldArgs, ScalarUDF};
use datafusion_physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use sail_function::scalar::array::array_item_with_position::ArrayItemWithPosition;
use sail_function::scalar::explode::MapExplodeEntry;
use sail_function::scalar::map::map_entries::MapEntries;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_plan_core::graph::{
    Deferred, ExpressionKind, FunctionKind, FunctionPrimitiveKey, Generate, PlanGraph,
};

use crate::arrow::require_symbol;
use crate::error::{PlanBackendError, PlanBackendResult};
use crate::kernel::expression::build_physical_expression;
use crate::kernel::input_file::stage_input_file_metadata;
use crate::kernel::project::project_to_schema;
use crate::kernel::random::stage_seeded_random_calls;
use crate::registry::{BoundFunctionLookup, FunctionKernels};

/// Builds a standard DataFusion `UnnestExec` pipeline for Spark generator functions (`explode`,
/// `explode_outer`, `posexplode`, `posexplode_outer`, `inline`, `inline_outer`,
/// `variant_explode`, `stack`). Using `UnnestExec` provides native distributed codec support
/// and preserves `input_file_name()` metadata pushdown.
pub(crate) fn build_generate_execution_plan(
    graph: &PlanGraph,
    generate: &Generate,
    expected_schema: Arc<Schema>,
    input: Arc<dyn ExecutionPlan>,
    kernels: &dyn FunctionKernels,
    bound_functions: &dyn BoundFunctionLookup,
) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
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
    let Deferred::Ready(fn_id) = call.function else {
        return Err(PlanBackendError::Admission(
            "unresolved generator function".to_string(),
        ));
    };
    let def = graph
        .resources()
        .function(fn_id)
        .ok_or_else(|| PlanBackendError::Admission(format!("invalid function id {}", fn_id.0)))?;
    if def.kind != FunctionKind::Generator {
        return Err(PlanBackendError::Admission(format!(
            "expected generator function kind, got {:?}",
            def.kind
        )));
    }
    let primitive_name = require_symbol(graph.symbols(), def.primitive.name)?;
    if def.primitive.version != FunctionPrimitiveKey::DEFAULT_VERSION {
        return Err(PlanBackendError::MissingKernel {
            name: primitive_name,
            version: def.primitive.version,
        });
    }
    if let Some(bound_id) = crate::registry::parse_leased_udf_id(&primitive_name)
        && let Some(crate::registry::BoundFunctionImplementation::GeneratorUdtf(gen_udtf)) =
            bound_functions.bound_function(bound_id)
    {
        use sail_common::udf::PySparkUdfType;
        use sail_common_datafusion::udf::StreamUDF as _;
        use sail_python_udf::cereal::pyspark_udtf::PySparkUdtfPayload;
        use sail_python_udf::get_udf_name;
        use sail_python_udf::udf::pyspark_udtf::{PySparkUDTF, PySparkUdtfKind};

        let raw_args = call
            .arguments
            .iter()
            .map(|a| {
                build_physical_expression(
                    graph,
                    a.expression,
                    &input_schema,
                    kernels,
                    bound_functions,
                )
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;
        let (input, raw_args) = stage_input_file_metadata(input, raw_args)?;
        let (input, raw_args) = stage_seeded_random_calls(input, raw_args)?;
        let staged_schema = input.schema();
        let passthrough_columns = input_len;
        let mut pre_exprs = Vec::with_capacity(passthrough_columns + raw_args.len());
        for i in 0..passthrough_columns {
            let f = staged_schema.field(i);
            pre_exprs.push(ProjectionExpr::new(
                Arc::new(Column::new(f.name(), i)),
                f.name().clone(),
            ));
        }
        let arg_count = raw_args.len();
        for (idx, expr) in raw_args.into_iter().enumerate() {
            pre_exprs.push(ProjectionExpr::new(expr, format!("__sail_udtf_arg_{idx}")));
        }
        let pre_proj: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(pre_exprs, input)?);
        let pre_schema = pre_proj.schema();
        let input_names: Vec<String> = pre_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let input_types: Vec<DataType> = pre_schema
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let kind = match gen_udtf.eval_type {
            PySparkUdfType::Table => PySparkUdtfKind::Table,
            PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf => PySparkUdtfKind::ArrowTable,
            other => {
                return Err(PlanBackendError::InvalidArgument(format!(
                    "unsupported PySpark UDTF type: {other:?}"
                )));
            }
        };
        let payload = PySparkUdtfPayload::build(
            &gen_udtf.python_version,
            &gen_udtf.command,
            gen_udtf.eval_type,
            arg_count,
            &input_types,
            passthrough_columns,
            &gen_udtf.kwargs,
            &gen_udtf.return_type,
            &gen_udtf.config,
        )
        .map_err(|e| {
            PlanBackendError::DataFusion(datafusion_common::DataFusionError::Execution(
                e.to_string(),
            ))
        })?;
        let udtf = PySparkUDTF::try_new(
            kind,
            get_udf_name(&gen_udtf.name, &payload),
            payload,
            input_names,
            input_types,
            passthrough_columns,
            gen_udtf.return_type.clone(),
            None,
            gen_udtf.deterministic,
            Arc::clone(&gen_udtf.config),
        )?;
        let out_schema = udtf.output_schema();
        let map_exec: Arc<dyn ExecutionPlan> =
            Arc::new(sail_physical_plan::map_partitions::MapPartitionsExec::new(
                pre_proj,
                Arc::new(udtf),
                out_schema,
            ));
        return crate::kernel::project::project_to_schema(map_exec, expected_schema.as_ref());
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

    if matches!(raw_arg.data_type(input_schema.as_ref())?, DataType::Null) {
        let list_null = DataType::List(Arc::new(Field::new("item", DataType::Null, true)));
        raw_arg = Arc::new(CastExpr::new(raw_arg, list_null, None));
    }

    let wrap_udf = |udf: ScalarUDF,
                    args: Vec<Arc<dyn PhysicalExpr>>,
                    schema: &Schema|
     -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
        let arg_fields: Vec<FieldRef> = args
            .iter()
            .map(|a| a.return_field(schema))
            .collect::<DataFusionResult<Vec<_>>>()?;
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
            Arc::new(ConfigOptions::default()),
        )))
    };

    let arg_field = raw_arg.return_field(input_schema.as_ref())?;
    let (is_map, map_key_name, map_val_name) = match arg_field.data_type() {
        DataType::Map(entries_field, _) => match entries_field.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => {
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
    let options = UnnestOptions::new()
        .with_preserve_nulls(generate.outer)
        .with_null_handling(null_handling);

    let mut pre_exprs: Vec<ProjectionExpr> = input_schema
        .fields()
        .iter()
        .take(input_len)
        .enumerate()
        .map(|(i, f)| ProjectionExpr::new(Arc::new(Column::new(f.name(), i)), f.name().clone()))
        .collect();

    if kind == GenerateKind::Inline {
        let elem_fields = match arg_field.data_type() {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                match f.data_type() {
                    DataType::Struct(fields) => fields.clone(),
                    other => {
                        return Err(PlanBackendError::Admission(format!(
                            "inline expects list of structs, got {other:?}"
                        )));
                    }
                }
            }
            other => {
                return Err(PlanBackendError::Admission(format!(
                    "inline expects list of structs, got {other:?}"
                )));
            }
        };
        let mut list_unnests = Vec::with_capacity(elem_fields.len());
        let mut unnest_fields: Vec<FieldRef> = input_schema.fields()[..input_len].to_vec();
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
        let unnest_schema = Arc::new(Schema::new(unnest_fields));
        let unnest: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
            pre_proj,
            list_unnests,
            Vec::new(),
            unnest_schema,
            options,
        )?);
        return project_to_schema(unnest, expected_schema.as_ref());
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
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Arc::new(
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
    let mut unnest_fields: Vec<FieldRef> = input_schema.fields()[..input_len].to_vec();
    unnest_fields.push(elem_field);
    let unnest_schema = Arc::new(Schema::new(unnest_fields));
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
        return project_to_schema(unnest, expected_schema.as_ref());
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
            get_field().as_ref().clone(),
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
