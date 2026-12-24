// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow_schema::Schema as ArrowSchema;
use datafusion::execution::FunctionRegistry;
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::simplify::SimplifyContextBuilder;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::window::WindowExpr;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use datafusion::physical_plan::windows::create_window_expr;
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column as DfColumn, DFSchema, ScalarValue};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{Expr, ExprSchemable, ScalarUDF, WindowFrame};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    AggregateFunctionKernel, AggregateFunctionKernelContext, FunctionBindInput, FunctionBindOutput,
    FunctionKernels, ScalarFunctionKernel, ScalarFunctionKernelContext, WindowFunctionKernel,
    WindowFunctionKernelContext,
};
use sail_plan_core::builtin::BUILTIN_PRIMITIVE_VERSION;
use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    ArgumentDescriptor, ExpressionProperties, FunctionContext, FunctionDefinition, FunctionKind,
    FunctionOptions, ScalarFunctionBinding,
};

use crate::catalog::common::{
    AggFunctionInput, FunctionContextInput, ScalarFunctionInput, WinFunctionInput,
};
use crate::catalog::config::PlanConfig;
use crate::catalog::{
    BUILT_IN_GENERATOR_FUNCTIONS, BUILT_IN_SCALAR_FUNCTIONS, get_built_in_aggregate_function,
    get_built_in_window_function, is_built_in_generator_function,
};
use crate::scalar::register_builtin_scalars;

const SPARK_SCALAR_PREFIX: &str = "spark.scalar.";
const SPARK_CONST_UTF8_PREFIX: &str = "spark.const.utf8.";
const SPARK_AGG_PREFIX: &str = "spark.agg.";
const SPARK_WIN_PREFIX: &str = "spark.win.";
const SPARK_GEN_PREFIX: &str = "spark.gen.";
const SPARK_UDF_PREFIX: &str = "spark.udf.";

/// Planning contract and execution kernel factory for one versioned scalar function primitive.
pub trait ScalarFunctionPrimitive: Send + Sync {
    fn bind(
        &self,
        definition: &FunctionDefinition,
        context: &FunctionContext,
        args: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionBinding>;

    fn build(
        &self,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;
}

/// Process-wide immutable registry of versioned function primitives backed by the full Spark
/// function catalog (`sail-function` + DataFusion + `datafusion-spark`).
pub struct FunctionPrimitiveRegistry {
    scalars: HashMap<(String, u32), Arc<dyn ScalarFunctionPrimitive>>,
    udfs: RwLock<HashMap<String, Arc<ScalarUDF>>>,
}

impl FunctionPrimitiveRegistry {
    pub fn empty() -> Self {
        Self {
            scalars: HashMap::new(),
            udfs: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::empty();
        register_builtin_scalars(&mut registry);
        registry
    }

    pub fn register_scalar(
        &mut self,
        name: impl Into<String>,
        version: u32,
        primitive: Arc<dyn ScalarFunctionPrimitive>,
    ) {
        self.scalars.insert((name.into(), version), primitive);
    }

    pub fn scalar(&self, name: &str, version: u32) -> Option<&Arc<dyn ScalarFunctionPrimitive>> {
        self.scalars.get(&(name.to_string(), version))
    }
}

impl Default for FunctionPrimitiveRegistry {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl FunctionKernels for FunctionPrimitiveRegistry {
    fn supports_primitive(&self, name: &str, version: u32) -> bool {
        if self.scalars.contains_key(&(name.to_string(), version)) {
            return true;
        }
        name.starts_with(SPARK_SCALAR_PREFIX)
            || name.starts_with(SPARK_CONST_UTF8_PREFIX)
            || name.starts_with(SPARK_AGG_PREFIX)
            || name.starts_with(SPARK_WIN_PREFIX)
            || name.starts_with(SPARK_GEN_PREFIX)
            || name.starts_with(SPARK_UDF_PREFIX)
    }

    fn bind_function(
        &self,
        input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<FunctionBindOutput> {
        let raw_name = input
            .name
            .last()
            .ok_or_else(|| PlanBackendError::Unsupported("empty function name".to_string()))?;
        let canonical = raw_name.to_ascii_lowercase();
        let (df_schema, arg_exprs) = build_arg_schema_and_exprs(
            &input.argument_fields,
            &input.argument_constants,
            &input.argument_aliases,
        )?;
        let plan_config = Arc::new(build_plan_config(input.ansi_mode, &input.session_timezone));
        let func_ctx = FunctionContextInput {
            argument_display_names: &input.argument_names,
            plan_config: &plan_config,
            session_context: input.session,
            schema: &df_schema,
        };

        // 1. Window function binding.
        if input.is_window {
            let win_fn = get_built_in_window_function(&canonical)?;
            let expr = win_fn(WinFunctionInput {
                arguments: arg_exprs,
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: WindowFrame::new(None),
                ignore_nulls: input.ignore_nulls,
                distinct: input.is_distinct,
                function_context: func_ctx,
            })?;
            let expr = apply_type_coercion(expr, &df_schema)?;
            let (_, field) = expr.to_field(&df_schema)?;
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name: format!("{SPARK_WIN_PREFIX}{canonical}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Window,
                options: FunctionOptions::pure_total(),
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties: ExpressionProperties::pure_total(),
            });
        }

        // 2. Generator function binding.
        if input.is_generator || is_built_in_generator_function(&canonical) {
            let gen_fn = BUILT_IN_GENERATOR_FUNCTIONS
                .get(canonical.as_str())
                .ok_or_else(|| {
                    PlanBackendError::Unsupported(format!("unknown generator function: {raw_name}"))
                })?;
            let expr = gen_fn(ScalarFunctionInput {
                arguments: arg_exprs,
                function_context: func_ctx,
            })?;
            let expr = apply_type_coercion(expr, &df_schema)?;
            let (_, field) = expr.to_field(&df_schema)?;
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name: format!("{SPARK_GEN_PREFIX}{canonical}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Generator,
                options: FunctionOptions::pure_total(),
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties: ExpressionProperties::pure_total(),
            });
        }

        // 3. Aggregate function binding (when name is an aggregate and not shadowed by scalar, or
        //    when aggregate-only clauses like DISTINCT/FILTER/ORDER BY/IGNORE NULLS are present).
        let prefer_aggregate = input.is_distinct
            || input.has_filter
            || input.has_order_by
            || input.ignore_nulls.is_some()
            || !BUILT_IN_SCALAR_FUNCTIONS.contains_key(canonical.as_str());
        if prefer_aggregate && let Ok(agg_fn) = get_built_in_aggregate_function(&canonical) {
            let expr = agg_fn(AggFunctionInput {
                arguments: arg_exprs,
                distinct: input.is_distinct,
                ignore_nulls: input.ignore_nulls,
                filter: None,
                order_by: Vec::new(),
                preserve_count_argument_columns: false,
                function_context: func_ctx,
            })?;
            let expr = apply_type_coercion(expr, &df_schema)?;
            let (_, field) = expr.to_field(&df_schema)?;
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name: format!("{SPARK_AGG_PREFIX}{canonical}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Aggregate,
                options: FunctionOptions::pure_total(),
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties: ExpressionProperties::pure_total(),
            });
        }

        // 4. Built-in Spark scalar function binding.
        if let Some(scalar_fn) = BUILT_IN_SCALAR_FUNCTIONS.get(canonical.as_str()) {
            let expr = scalar_fn(ScalarFunctionInput {
                arguments: arg_exprs,
                function_context: func_ctx,
            })?;
            let expr = apply_type_coercion(expr, &df_schema)?;
            let expr = simplify_coalesce_expr(expr, &df_schema);
            let (_, field) = expr.to_field(&df_schema)?;
            let deterministic = !is_volatile_spark_function(&canonical);
            let options = FunctionOptions {
                deterministic,
                strict: false,
                fallible: input.ansi_mode,
            };
            let properties = ExpressionProperties {
                volatile: !deterministic,
                fallible: input.ansi_mode,
                constant: deterministic && input.argument_constants.iter().all(Option::is_some),
            };
            let primitive_name = if input.argument_fields.is_empty()
                && let Expr::Literal(ScalarValue::Utf8(Some(val)), _) = &expr
                && matches!(
                    canonical.as_str(),
                    "current_database"
                        | "current_schema"
                        | "current_catalog"
                        | "current_user"
                        | "user"
                ) {
                format!("{SPARK_CONST_UTF8_PREFIX}{val}")
            } else {
                format!("{SPARK_SCALAR_PREFIX}{canonical}")
            };
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name,
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Scalar,
                options,
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties,
            });
        }

        // 5. Registered session UDF / UDAF / UDWF lookup (including Python UDFs).
        if let Ok(udf) = input
            .session
            .udf(raw_name)
            .or_else(|_| input.session.udf(&canonical))
        {
            if let Ok(mut guard) = self.udfs.write() {
                guard.insert(raw_name.clone(), Arc::clone(&udf));
            }
            let expr = apply_type_coercion(udf.call(arg_exprs), &df_schema)?;
            let (_, field) = expr.to_field(&df_schema)?;
            return Ok(FunctionBindOutput {
                key_name: raw_name.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name: format!("{SPARK_UDF_PREFIX}{raw_name}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Scalar,
                options: FunctionOptions {
                    deterministic: true,
                    strict: false,
                    fallible: true,
                },
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties: ExpressionProperties {
                    volatile: false,
                    fallible: true,
                    constant: false,
                },
            });
        }

        Err(PlanBackendError::Unsupported(format!(
            "unknown function: {raw_name}"
        )))
    }

    fn build_scalar_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        if let Some(primitive) = self.scalar(primitive_name, primitive_version) {
            return primitive.build(definition, context);
        }

        let (df_schema, arg_exprs) = build_arg_schema_and_exprs(
            &context.argument_fields,
            &context.argument_constants,
            &context.argument_aliases,
        )?;
        let plan_config = Arc::new(build_plan_config(
            context.ansi_mode,
            &context.session_timezone,
        ));
        let dummy_session = SessionContext::new();
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: &dummy_session,
            schema: &df_schema,
        };

        if let Some(const_val) = primitive_name.strip_prefix(SPARK_CONST_UTF8_PREFIX) {
            let expression: Arc<dyn PhysicalExpr> =
                Arc::new(datafusion::physical_expr::expressions::Literal::new(
                    ScalarValue::Utf8(Some(const_val.to_string())),
                ));
            return Ok(ScalarFunctionKernel { expression });
        }
        let logical_expr =
            if let Some(spark_name) = primitive_name.strip_prefix(SPARK_SCALAR_PREFIX) {
                let scalar_fn = BUILT_IN_SCALAR_FUNCTIONS.get(spark_name).ok_or_else(|| {
                    PlanBackendError::MissingKernel {
                        name: primitive_name.to_string(),
                        version: primitive_version,
                    }
                })?;
                scalar_fn(ScalarFunctionInput {
                    arguments: arg_exprs,
                    function_context: func_ctx,
                })?
            } else if let Some(gen_name) = primitive_name.strip_prefix(SPARK_GEN_PREFIX) {
                let gen_fn = BUILT_IN_GENERATOR_FUNCTIONS.get(gen_name).ok_or_else(|| {
                    PlanBackendError::MissingKernel {
                        name: primitive_name.to_string(),
                        version: primitive_version,
                    }
                })?;
                gen_fn(ScalarFunctionInput {
                    arguments: arg_exprs,
                    function_context: func_ctx,
                })?
            } else if let Some(udf_name) = primitive_name.strip_prefix(SPARK_UDF_PREFIX) {
                let udf = self
                    .udfs
                    .read()
                    .ok()
                    .and_then(|guard| guard.get(udf_name).cloned())
                    .ok_or_else(|| PlanBackendError::MissingKernel {
                        name: primitive_name.to_string(),
                        version: primitive_version,
                    })?;
                udf.call(arg_exprs)
            } else {
                return Err(PlanBackendError::MissingKernel {
                    name: primitive_name.to_string(),
                    version: primitive_version,
                });
            };

        let logical_expr = apply_type_coercion(logical_expr, &df_schema)?;
        let logical_expr = simplify_coalesce_expr(logical_expr, &df_schema);
        let props = ExecutionProps::new();
        let planning_ctx = PhysicalPlanningContext::default();
        let physical = create_physical_expr(&logical_expr, &df_schema, &props, &planning_ctx)?;
        let substituted = substitute_arg_columns(physical, &context.argument_expressions)?;
        Ok(ScalarFunctionKernel {
            expression: substituted,
        })
    }

    fn build_aggregate_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &AggregateFunctionKernelContext,
    ) -> PlanBackendResult<AggregateFunctionKernel> {
        let Some(agg_name) = primitive_name.strip_prefix(SPARK_AGG_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let agg_fn = get_built_in_aggregate_function(agg_name)?;
        let (df_schema, arg_exprs) =
            build_arg_schema_and_exprs(&context.argument_fields, &context.argument_constants, &[])?;
        let plan_config = Arc::new(build_plan_config(
            context.ansi_mode,
            &context.session_timezone,
        ));
        let dummy_session = SessionContext::new();
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: &dummy_session,
            schema: &df_schema,
        };

        let logical_expr = agg_fn(AggFunctionInput {
            arguments: arg_exprs,
            distinct: context.is_distinct,
            ignore_nulls: context.ignore_nulls,
            filter: None,
            order_by: Vec::new(),
            preserve_count_argument_columns: false,
            function_context: func_ctx,
        })?;
        let logical_expr = apply_type_coercion(logical_expr, &df_schema)?;

        let (agg_func, coalesce_empty_list) =
            unwrap_aggregate_expr(logical_expr, &context.return_field)?;
        let props = ExecutionProps::new();
        let planning_ctx = PhysicalPlanningContext::default();
        let physical_args: Vec<Arc<dyn PhysicalExpr>> = agg_func
            .params
            .args
            .iter()
            .map(|e| {
                let phys = create_physical_expr(e, &df_schema, &props, &planning_ctx)?;
                substitute_arg_columns(phys, &context.argument_expressions)
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;

        let mut builder = AggregateExprBuilder::new(agg_func.func, physical_args)
            .schema(Arc::clone(&context.input_schema))
            .alias(context.return_field.name())
            .order_by(context.order_by.clone());
        if agg_func.params.distinct {
            builder = builder.distinct();
        }
        if agg_func.params.null_treatment == Some(datafusion_expr::expr::NullTreatment::IgnoreNulls)
        {
            builder = builder.ignore_nulls();
        }
        let aggregate = Arc::new(builder.build()?);
        Ok(AggregateFunctionKernel {
            aggregate,
            filter: context.filter.clone(),
            coalesce_empty_list,
        })
    }

    fn build_window_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &WindowFunctionKernelContext,
    ) -> PlanBackendResult<WindowFunctionKernel> {
        let Some(win_name) = primitive_name.strip_prefix(SPARK_WIN_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let win_fn = get_built_in_window_function(win_name)?;
        let (df_schema, arg_exprs) =
            build_arg_schema_and_exprs(&context.argument_fields, &context.argument_constants, &[])?;
        let plan_config = Arc::new(build_plan_config(
            context.ansi_mode,
            &context.session_timezone,
        ));
        let dummy_session = SessionContext::new();
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: &dummy_session,
            schema: &df_schema,
        };

        let logical_expr = win_fn(WinFunctionInput {
            arguments: arg_exprs,
            partition_by: Vec::new(),
            order_by: Vec::new(),
            window_frame: WindowFrame::new(None),
            ignore_nulls: context.ignore_nulls,
            distinct: context.is_distinct,
            function_context: func_ctx,
        })?;
        let logical_expr = apply_type_coercion(logical_expr, &df_schema)?;

        let win_func = unwrap_window_expr(logical_expr)?;
        let props = ExecutionProps::new();
        let planning_ctx = PhysicalPlanningContext::default();
        let physical_args: Vec<Arc<dyn PhysicalExpr>> = win_func
            .params
            .args
            .iter()
            .map(|e| {
                let phys = create_physical_expr(e, &df_schema, &props, &planning_ctx)?;
                substitute_arg_columns(phys, &context.argument_expressions)
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;

        let ignore_nulls = win_func.params.null_treatment
            == Some(datafusion_expr::expr::NullTreatment::IgnoreNulls);
        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &win_func.fun,
            context.output_name.clone(),
            &physical_args,
            &context.partition_by,
            &context.order_by,
            Arc::new(context.window_frame.clone()),
            Arc::clone(&context.input_schema),
            ignore_nulls,
            win_func.params.distinct,
            None,
        )?;
        Ok(WindowFunctionKernel { window_expr })
    }

    fn resolve_table_function(
        &self,
        name: &str,
    ) -> Option<Arc<datafusion::catalog::TableFunction>> {
        crate::catalog::get_built_in_table_function(&name.to_ascii_lowercase()).ok()
    }

    fn list_built_in_function_statuses(
        &self,
    ) -> Vec<sail_common_datafusion::catalog::FunctionStatus> {
        crate::catalog::list_built_in_function_statuses()
    }
}

fn build_plan_config(ansi_mode: bool, session_timezone: &str) -> PlanConfig {
    let mut cfg = PlanConfig {
        ansi_mode,
        ..PlanConfig::default()
    };
    if !session_timezone.is_empty() {
        cfg = cfg.with_session_timezone(session_timezone);
    }
    cfg
}

fn simplify_coalesce_expr(expr: Expr, df_schema: &Arc<DFSchema>) -> Expr {
    match expr {
        Expr::ScalarFunction(func) if func.func.name() == "coalesce" => {
            let simplify_ctx = SimplifyContextBuilder::default()
                .with_schema(Arc::clone(df_schema))
                .build();
            let args = func.args.clone();
            match func.func.simplify(args, &simplify_ctx) {
                Ok(datafusion_expr::simplify::ExprSimplifyResult::Simplified(simplified)) => {
                    simplified
                }
                _ => Expr::ScalarFunction(func),
            }
        }
        other => other,
    }
}

fn apply_type_coercion(expr: Expr, df_schema: &DFSchema) -> PlanBackendResult<Expr> {
    let mut rewriter = TypeCoercionRewriter::new(df_schema);
    let coerced = expr.rewrite(&mut rewriter)?;
    Ok(coerced.data)
}

fn build_arg_schema_and_exprs(
    argument_fields: &[Arc<arrow_schema::Field>],
    argument_constants: &[Option<ScalarValue>],
    argument_aliases: &[Option<String>],
) -> PlanBackendResult<(Arc<DFSchema>, Vec<Expr>)> {
    let mut schema_fields = Vec::with_capacity(argument_fields.len());
    let mut exprs = Vec::with_capacity(argument_fields.len());
    for (i, field) in argument_fields.iter().enumerate() {
        let col_name = format!("__arg_{i}");
        schema_fields.push(Arc::new(
            arrow_schema::Field::new(&col_name, field.data_type().clone(), field.is_nullable())
                .with_metadata(field.metadata().clone()),
        ));
        let mut expr = if let Some(Some(scalar)) = argument_constants.get(i) {
            Expr::Literal(scalar.clone(), None)
        } else {
            Expr::Column(DfColumn::new_unqualified(col_name))
        };
        if let Some(Some(alias)) = argument_aliases.get(i) {
            expr = expr.alias(alias.as_str());
        }
        exprs.push(expr);
    }
    let arrow_schema = Arc::new(ArrowSchema::new(schema_fields));
    let df_schema = Arc::new(DFSchema::try_from(arrow_schema)?);
    Ok((df_schema, exprs))
}

fn substitute_arg_columns(
    expr: Arc<dyn PhysicalExpr>,
    arg_exprs: &[Arc<dyn PhysicalExpr>],
) -> PlanBackendResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if let Some(col) = node.downcast_ref::<Column>()
            && let Some(idx_str) = col.name().strip_prefix("__arg_")
            && let Ok(idx) = idx_str.parse::<usize>()
            && let Some(arg_expr) = arg_exprs.get(idx)
        {
            return Ok(Transformed::yes(Arc::clone(arg_expr)));
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}

fn unwrap_aggregate_expr(
    expr: Expr,
    return_field: &arrow_schema::Field,
) -> PlanBackendResult<(
    datafusion_expr::expr::AggregateFunction,
    Option<Arc<arrow_schema::Field>>,
)> {
    match expr {
        Expr::AggregateFunction(agg) => Ok((agg, None)),
        Expr::Cast(cast) => unwrap_aggregate_expr(*cast.expr, return_field),
        Expr::TryCast(cast) => unwrap_aggregate_expr(*cast.expr, return_field),
        Expr::Alias(alias) => unwrap_aggregate_expr(*alias.expr, return_field),
        Expr::ScalarFunction(func) if func.args.len() == 2 => {
            if let Expr::AggregateFunction(agg) = &func.args[0] {
                let elem = match return_field.data_type() {
                    arrow_schema::DataType::List(item) => Some(Arc::clone(item)),
                    _ => None,
                };
                return Ok((agg.clone(), elem));
            }
            Err(PlanBackendError::Unsupported(format!(
                "unsupported composite aggregate expression: {func:?}"
            )))
        }
        other => Err(PlanBackendError::Unsupported(format!(
            "expected aggregate function expression, got {other:?}"
        ))),
    }
}

fn unwrap_window_expr(expr: Expr) -> PlanBackendResult<datafusion_expr::expr::WindowFunction> {
    match expr {
        Expr::WindowFunction(win) => Ok(*win),
        Expr::Cast(cast) => unwrap_window_expr(*cast.expr),
        Expr::Alias(alias) => unwrap_window_expr(*alias.expr),
        other => Err(PlanBackendError::Unsupported(format!(
            "expected window function expression, got {other:?}"
        ))),
    }
}

fn is_volatile_spark_function(name: &str) -> bool {
    matches!(
        name,
        "rand"
            | "random"
            | "randn"
            | "randstr"
            | "uniform"
            | "uuid"
            | "monotonically_increasing_id"
            | "spark_partition_id"
            | "input_file_name"
            | "input_file_block_start"
            | "input_file_block_length"
            | "current_timestamp"
            | "now"
            | "current_date"
            | "curdate"
    )
}
