// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow_schema::{Field, FieldRef, Schema as ArrowSchema};
use datafusion::config::ConfigOptions;
use datafusion::execution::FunctionRegistry;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::window::WindowExpr;
use datafusion::physical_plan::windows::create_window_expr;
use datafusion_common::ScalarValue;
use datafusion_expr::{AggregateUDF, Operator, ScalarUDF, WindowFunctionDefinition};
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
use crate::expr::{
    FunctionExpr, PhysicalEvalContext, TypeEvalContext, call_udf, cast_physical_if_needed,
    coerce_aggregate_udf_fields, coerce_window_udf_fields,
};
use crate::scalar::register_builtin_scalars;

const SPARK_SCALAR_PREFIX: &str = "spark.scalar.";
const SPARK_CONST_UTF8_PREFIX: &str = "spark.const.utf8.";
const SPARK_AGG_PREFIX: &str = "spark.agg.";
const SPARK_WIN_PREFIX: &str = "spark.win.";
const SPARK_GEN_PREFIX: &str = "spark.gen.";
const SPARK_UDF_PREFIX: &str = "spark.udf.";
const SPARK_UDAF_PREFIX: &str = "spark.udaf.";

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
    scalars: Arc<HashMap<(String, u32), Arc<dyn ScalarFunctionPrimitive>>>,
    udfs: Arc<RwLock<HashMap<String, Arc<ScalarUDF>>>>,
    udafs: Arc<RwLock<HashMap<String, Arc<AggregateUDF>>>>,
    map_key_dedup_policy_last_win: bool,
    legacy_size_of_null: bool,
    json_generator_ignore_null_fields: bool,
    legacy_allow_parameterless_count: bool,
}

impl FunctionPrimitiveRegistry {
    pub fn empty() -> Self {
        Self {
            scalars: Arc::new(HashMap::new()),
            udfs: Arc::new(RwLock::new(HashMap::new())),
            udafs: Arc::new(RwLock::new(HashMap::new())),
            map_key_dedup_policy_last_win: false,
            legacy_size_of_null: true,
            json_generator_ignore_null_fields: true,
            legacy_allow_parameterless_count: false,
        }
    }

    pub fn with_builtins() -> Self {
        let mut registry = Self::empty();
        register_builtin_scalars(&mut registry);
        registry
    }

    pub fn with_session_options(
        &self,
        map_key_dedup_policy_last_win: bool,
        legacy_size_of_null: bool,
        json_generator_ignore_null_fields: bool,
        legacy_allow_parameterless_count: bool,
    ) -> Self {
        Self {
            scalars: Arc::clone(&self.scalars),
            udfs: Arc::clone(&self.udfs),
            udafs: Arc::clone(&self.udafs),
            map_key_dedup_policy_last_win,
            legacy_size_of_null,
            json_generator_ignore_null_fields,
            legacy_allow_parameterless_count,
        }
    }

    pub fn register_scalar(
        &mut self,
        name: impl Into<String>,
        version: u32,
        primitive: Arc<dyn ScalarFunctionPrimitive>,
    ) {
        Arc::make_mut(&mut self.scalars).insert((name.into(), version), primitive);
    }

    pub fn scalar(&self, name: &str, version: u32) -> Option<&Arc<dyn ScalarFunctionPrimitive>> {
        self.scalars.get(&(name.to_string(), version))
    }

    fn build_plan_config(&self, ansi_mode: bool, session_timezone: &str) -> PlanConfig {
        let mut cfg = PlanConfig {
            ansi_mode,
            map_key_dedup_policy: if self.map_key_dedup_policy_last_win {
                crate::catalog::config::MapKeyDedupPolicy::LastWin
            } else {
                crate::catalog::config::MapKeyDedupPolicy::Exception
            },
            legacy_size_of_null: self.legacy_size_of_null,
            json_generator_ignore_null_fields: self.json_generator_ignore_null_fields,
            legacy_allow_parameterless_count: self.legacy_allow_parameterless_count,
            ..PlanConfig::default()
        };
        if !session_timezone.is_empty() {
            cfg = cfg.with_session_timezone(session_timezone);
        }
        cfg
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
            || name.starts_with(SPARK_UDAF_PREFIX)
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
        let plan_config =
            Arc::new(self.build_plan_config(input.ansi_mode, &input.session_timezone));

        let mut all_fields = input.argument_fields.clone();
        let mut all_constants = input.argument_constants.clone();
        let mut all_aliases = input.argument_aliases.clone();
        let arg_exprs: Vec<FunctionExpr> = (0..input.argument_fields.len())
            .map(
                |i| match input.argument_lambdas.get(i).and_then(|l| l.as_ref()) {
                    Some(params) => FunctionExpr::Lambda {
                        params: params.clone(),
                        body: Box::new(FunctionExpr::Arg(i)),
                    },
                    None => FunctionExpr::Arg(i),
                },
            )
            .collect();
        let order_by_start = all_fields.len();
        for f in &input.order_by_fields {
            all_fields.push(Arc::clone(f));
            all_constants.push(None);
            all_aliases.push(None);
        }
        let order_by_args: Vec<FunctionExpr> = (order_by_start..all_fields.len())
            .map(FunctionExpr::Arg)
            .collect();

        let type_ctx = TypeEvalContext::new(
            &all_fields,
            &all_constants,
            &all_aliases,
            &plan_config.session_timezone,
        );
        let func_ctx = FunctionContextInput {
            argument_display_names: &input.argument_names,
            plan_config: &plan_config,
            type_ctx: &type_ctx,
            session_context: Some(input.session),
        };

        // 0. User-defined / catalog-registered UDFs and UDAFs take precedence over built-ins.
        if input.is_user_defined && !input.is_generator {
            if let Ok(udaf) = input
                .session
                .udaf(raw_name)
                .or_else(|_| input.session.udaf(&canonical))
            {
                if let Ok(mut guard) = self.udafs.write() {
                    guard.insert(raw_name.clone(), Arc::clone(&udaf));
                }
                let field_args: Vec<FieldRef> = if input.argument_fields.is_empty() {
                    vec![Arc::new(Field::new(
                        "arg0",
                        arrow_schema::DataType::Int64,
                        false,
                    ))]
                } else {
                    input.argument_fields.clone()
                };
                let field = udaf.return_field(&field_args)?;
                return Ok(FunctionBindOutput {
                    key_name: raw_name.clone(),
                    key_version: BUILTIN_PRIMITIVE_VERSION,
                    primitive_name: format!("{SPARK_UDAF_PREFIX}{raw_name}"),
                    primitive_version: BUILTIN_PRIMITIVE_VERSION,
                    kind: FunctionKind::Aggregate,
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
            if !input.is_window
                && let Ok(udf) = input
                    .session
                    .udf(raw_name)
                    .or_else(|_| input.session.udf(&canonical))
            {
                if let Ok(mut guard) = self.udfs.write() {
                    guard.insert(raw_name.clone(), Arc::clone(&udf));
                }
                let expr = call_udf(udf, arg_exprs);
                let field = expr.infer_field(&type_ctx)?;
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
        }

        // 1. Window function binding.
        if input.is_window {
            if let Ok(win_fn) = get_built_in_window_function(&canonical) {
                let expr = win_fn(WinFunctionInput {
                    arguments: arg_exprs,
                    ignore_nulls: input.ignore_nulls,
                    distinct: input.is_distinct,
                    function_context: func_ctx,
                })?;
                let field = expr.infer_field(&type_ctx)?;
                return Ok(FunctionBindOutput {
                    key_name: canonical.clone(),
                    key_version: 3,
                    primitive_name: format!("{SPARK_WIN_PREFIX}{canonical}"),
                    primitive_version: BUILTIN_PRIMITIVE_VERSION,
                    kind: FunctionKind::Window,
                    options: FunctionOptions::pure_total(),
                    coercions: vec![None; input.argument_fields.len()],
                    return_field: field.as_ref().clone(),
                    properties: ExpressionProperties::pure_total(),
                });
            }
            if let Ok(udaf) = input
                .session
                .udaf(raw_name)
                .or_else(|_| input.session.udaf(&canonical))
            {
                if let Ok(mut guard) = self.udafs.write() {
                    guard.insert(raw_name.clone(), Arc::clone(&udaf));
                }
                let field_args: Vec<FieldRef> = if input.argument_fields.is_empty() {
                    vec![Arc::new(Field::new(
                        "arg0",
                        arrow_schema::DataType::Int64,
                        false,
                    ))]
                } else {
                    input.argument_fields.clone()
                };
                let field = udaf.return_field(&field_args)?;
                return Ok(FunctionBindOutput {
                    key_name: raw_name.clone(),
                    key_version: 3,
                    primitive_name: format!("{SPARK_UDAF_PREFIX}{raw_name}"),
                    primitive_version: BUILTIN_PRIMITIVE_VERSION,
                    kind: FunctionKind::Window,
                    options: FunctionOptions::pure_total(),
                    coercions: vec![None; input.argument_fields.len()],
                    return_field: field.as_ref().clone(),
                    properties: ExpressionProperties::pure_total(),
                });
            }
            return Err(PlanBackendError::Unsupported(format!(
                "unknown window function: {raw_name}"
            )));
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
            let field = expr.infer_field(&type_ctx)?;
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: 4,
                primitive_name: format!("{SPARK_GEN_PREFIX}{canonical}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Generator,
                options: FunctionOptions::pure_total(),
                coercions: vec![None; input.argument_fields.len()],
                return_field: field.as_ref().clone(),
                properties: ExpressionProperties::pure_total(),
            });
        }

        // 3. Aggregate function binding.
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
                has_filter: input.has_filter,
                order_by_args,
                function_context: func_ctx,
            })?;
            let field = expr.infer_field(&type_ctx)?;
            let return_field = preserve_aggregate_type_metadata(
                &canonical,
                field.as_ref(),
                &input.argument_fields,
            );
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: 2,
                primitive_name: format!("{SPARK_AGG_PREFIX}{canonical}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Aggregate,
                options: FunctionOptions::pure_total(),
                coercions: vec![None; input.argument_fields.len()],
                return_field,
                properties: ExpressionProperties::pure_total(),
            });
        }

        // 4. Built-in Spark scalar function binding.
        if let Some(scalar_fn) = BUILT_IN_SCALAR_FUNCTIONS.get(canonical.as_str()) {
            let expr = scalar_fn(ScalarFunctionInput {
                arguments: arg_exprs,
                function_context: func_ctx,
            })?;
            let field = expr.infer_field(&type_ctx)?;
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
                && let FunctionExpr::Literal(ScalarValue::Utf8(Some(val))) = &expr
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

        // 5. Registered session UDF / UDAF lookup (including Python UDFs and UDAFs).
        if let Ok(udaf) = input
            .session
            .udaf(raw_name)
            .or_else(|_| input.session.udaf(&canonical))
        {
            if let Ok(mut guard) = self.udafs.write() {
                guard.insert(raw_name.clone(), Arc::clone(&udaf));
            }
            let field_args: Vec<FieldRef> = if input.argument_fields.is_empty() {
                vec![Arc::new(Field::new(
                    "arg0",
                    arrow_schema::DataType::Int64,
                    false,
                ))]
            } else {
                input.argument_fields.clone()
            };
            let field = udaf.return_field(&field_args)?;
            return Ok(FunctionBindOutput {
                key_name: raw_name.clone(),
                key_version: BUILTIN_PRIMITIVE_VERSION,
                primitive_name: format!("{SPARK_UDAF_PREFIX}{raw_name}"),
                primitive_version: BUILTIN_PRIMITIVE_VERSION,
                kind: FunctionKind::Aggregate,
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
        if let Ok(udf) = input
            .session
            .udf(raw_name)
            .or_else(|_| input.session.udf(&canonical))
        {
            if let Ok(mut guard) = self.udfs.write() {
                guard.insert(raw_name.clone(), Arc::clone(&udf));
            }
            let expr = call_udf(udf, arg_exprs);
            let field = expr.infer_field(&type_ctx)?;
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

        if let Some(const_val) = primitive_name.strip_prefix(SPARK_CONST_UTF8_PREFIX) {
            let expression: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Utf8(Some(const_val.to_string()))));
            return Ok(ScalarFunctionKernel { expression });
        }

        let plan_config =
            Arc::new(self.build_plan_config(context.ansi_mode, &context.session_timezone));
        let arg_exprs: Vec<FunctionExpr> = (0..context.argument_fields.len())
            .map(
                |i| match context.argument_lambdas.get(i).and_then(|l| l.as_ref()) {
                    Some(params) => FunctionExpr::Lambda {
                        params: params.clone(),
                        body: Box::new(FunctionExpr::Arg(i)),
                    },
                    None => FunctionExpr::Arg(i),
                },
            )
            .collect();
        let type_ctx = TypeEvalContext::new(
            &context.argument_fields,
            &context.argument_constants,
            &context.argument_aliases,
            &plan_config.session_timezone,
        );
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            type_ctx: &type_ctx,
            session_context: None,
        };

        let recipe = if let Some(spark_name) = primitive_name.strip_prefix(SPARK_SCALAR_PREFIX) {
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
            call_udf(udf, arg_exprs)
        } else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };

        let phys_ctx = PhysicalEvalContext::new(
            &context.argument_expressions,
            &context.argument_fields,
            &context.argument_constants,
            &context.argument_aliases,
            context.input_schema.as_ref(),
            &plan_config.session_timezone,
            Arc::new(ConfigOptions::default()),
        )
        .with_operation_timestamp_microseconds(context.operation_timestamp_microseconds);
        let expression = recipe.to_physical_expr(&phys_ctx)?;
        Ok(ScalarFunctionKernel { expression })
    }

    fn build_aggregate_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &AggregateFunctionKernelContext,
    ) -> PlanBackendResult<AggregateFunctionKernel> {
        if let Some(udaf_name) = primitive_name.strip_prefix(SPARK_UDAF_PREFIX) {
            let udaf = self
                .udafs
                .read()
                .ok()
                .and_then(|guard| guard.get(udaf_name).cloned())
                .ok_or_else(|| PlanBackendError::MissingKernel {
                    name: primitive_name.to_string(),
                    version: primitive_version,
                })?;
            let physical_args: Vec<Arc<dyn PhysicalExpr>> =
                if context.argument_expressions.is_empty() {
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(0))))]
                } else {
                    context.argument_expressions.clone()
                };
            let mut builder = AggregateExprBuilder::new(udaf, physical_args)
                .schema(Arc::clone(&context.input_schema))
                .alias(context.return_field.name())
                .order_by(context.order_by.clone());
            if context.is_distinct {
                builder = builder.distinct();
            }
            if context.ignore_nulls.unwrap_or(false) {
                builder = builder.ignore_nulls();
            }
            return Ok(AggregateFunctionKernel {
                aggregate: Some(Arc::new(builder.build()?)),
                filter: context.filter.clone(),
                post_expr: None,
            });
        }
        let Some(agg_name) = primitive_name.strip_prefix(SPARK_AGG_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let agg_fn = get_built_in_aggregate_function(agg_name)?;
        let plan_config =
            Arc::new(self.build_plan_config(context.ansi_mode, &context.session_timezone));

        let mut all_exprs = context.argument_expressions.clone();
        let mut all_fields = context.argument_fields.clone();
        let mut all_constants = context.argument_constants.clone();
        let mut all_aliases: Vec<Option<String>> = vec![None; context.argument_fields.len()];
        let arg_exprs: Vec<FunctionExpr> = (0..context.argument_fields.len())
            .map(FunctionExpr::Arg)
            .collect();
        let order_by_start = all_fields.len();
        for sort_expr in &context.order_by {
            let field = sort_expr.expr.return_field(context.input_schema.as_ref())?;
            all_exprs.push(Arc::clone(&sort_expr.expr));
            all_fields.push(field);
            all_constants.push(None);
            all_aliases.push(None);
        }
        let order_by_args: Vec<FunctionExpr> = (order_by_start..all_fields.len())
            .map(FunctionExpr::Arg)
            .collect();

        let type_ctx = TypeEvalContext::new(
            &all_fields,
            &all_constants,
            &all_aliases,
            &plan_config.session_timezone,
        );
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            type_ctx: &type_ctx,
            session_context: None,
        };

        let recipe = agg_fn(AggFunctionInput {
            arguments: arg_exprs,
            distinct: context.is_distinct,
            ignore_nulls: context.ignore_nulls,
            has_filter: context.filter.is_some(),
            order_by_args,
            function_context: func_ctx,
        })?;

        let phys_ctx = PhysicalEvalContext::new(
            &all_exprs,
            &all_fields,
            &all_constants,
            &all_aliases,
            context.input_schema.as_ref(),
            &plan_config.session_timezone,
            Arc::new(ConfigOptions::default()),
        );

        let mut extracted_agg: Option<ExtractedAggregate> = None;
        let post_recipe = extract_aggregate_node(recipe, &mut extracted_agg, all_fields.len())?;
        let Some(agg) = extracted_agg else {
            let const_expr = post_recipe.to_physical_expr(&phys_ctx)?;
            return Ok(AggregateFunctionKernel {
                aggregate: None,
                filter: None,
                post_expr: Some(const_expr),
            });
        };

        let raw_arg_fields: Vec<FieldRef> =
            agg.args
                .iter()
                .map(|a| a.infer_field(&type_ctx))
                .collect::<crate::catalog::error::PlanResult<Vec<_>>>()?;
        let coerced_arg_fields = coerce_aggregate_udf_fields(&agg.udf, &raw_arg_fields)?;
        let mut physical_args = Vec::with_capacity(agg.args.len());
        for (idx, a) in agg.args.iter().enumerate() {
            let phys = a.to_physical_expr(&phys_ctx)?;
            physical_args.push(cast_physical_if_needed(
                phys,
                raw_arg_fields[idx].data_type(),
                coerced_arg_fields[idx].data_type(),
            ));
        }

        let mut filter = context.filter.clone();
        if let Some(extra) = agg.extra_filter {
            let extra_phys = extra.to_physical_expr(&phys_ctx)?;
            filter = Some(match filter {
                Some(existing) => Arc::new(BinaryExpr::new(existing, Operator::And, extra_phys)),
                None => extra_phys,
            });
        }

        let agg_return_field = agg.udf.return_field(&coerced_arg_fields)?;
        let mut builder = AggregateExprBuilder::new(agg.udf, physical_args)
            .schema(Arc::clone(&context.input_schema))
            .alias(context.return_field.name())
            .order_by(context.order_by.clone());
        if agg.distinct {
            builder = builder.distinct();
        }
        if agg.ignore_nulls {
            builder = builder.ignore_nulls();
        }
        let aggregate = Arc::new(builder.build()?);

        let post_expr = if matches!(post_recipe, FunctionExpr::Arg(idx) if idx == all_fields.len())
        {
            None
        } else {
            let agg_slot_idx = all_fields.len();
            let agg_col_field =
                Arc::new(agg_return_field.as_ref().clone().with_name("__agg_result"));
            let agg_col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("__agg_result", 0));
            let post_schema = ArrowSchema::new(vec![Arc::clone(&agg_col_field)]);
            all_exprs.push(agg_col_expr);
            all_fields.push(agg_col_field);
            all_constants.push(None);
            all_aliases.push(None);
            debug_assert_eq!(agg_slot_idx + 1, all_fields.len());
            let post_ctx = PhysicalEvalContext::new(
                &all_exprs,
                &all_fields,
                &all_constants,
                &all_aliases,
                &post_schema,
                &plan_config.session_timezone,
                Arc::new(ConfigOptions::default()),
            );
            Some(post_recipe.to_physical_expr(&post_ctx)?)
        };

        Ok(AggregateFunctionKernel {
            aggregate: Some(aggregate),
            filter,
            post_expr,
        })
    }

    fn build_window_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &WindowFunctionKernelContext,
    ) -> PlanBackendResult<WindowFunctionKernel> {
        if let Some(udaf_name) = primitive_name.strip_prefix(SPARK_UDAF_PREFIX) {
            let udaf = self
                .udafs
                .read()
                .ok()
                .and_then(|guard| guard.get(udaf_name).cloned())
                .ok_or_else(|| PlanBackendError::MissingKernel {
                    name: primitive_name.to_string(),
                    version: primitive_version,
                })?;
            let physical_args: Vec<Arc<dyn PhysicalExpr>> =
                if context.argument_expressions.is_empty() {
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(0))))]
                } else {
                    context.argument_expressions.clone()
                };
            let window_expr: Arc<dyn WindowExpr> = create_window_expr(
                &WindowFunctionDefinition::AggregateUDF(udaf),
                context.output_name.clone(),
                &physical_args,
                &context.partition_by,
                &context.order_by,
                Arc::new(context.window_frame.clone()),
                Arc::clone(&context.input_schema),
                context.ignore_nulls.unwrap_or(false),
                context.is_distinct,
                None,
            )?;
            return Ok(WindowFunctionKernel {
                window_expr: Some(window_expr),
                post_expr: None,
            });
        }
        let Some(win_name) = primitive_name.strip_prefix(SPARK_WIN_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let win_fn = get_built_in_window_function(win_name)?;
        let plan_config =
            Arc::new(self.build_plan_config(context.ansi_mode, &context.session_timezone));

        let mut all_exprs = context.argument_expressions.clone();
        let mut all_fields = context.argument_fields.clone();
        let mut all_constants = context.argument_constants.clone();
        let mut all_aliases: Vec<Option<String>> = vec![None; context.argument_fields.len()];
        let arg_exprs: Vec<FunctionExpr> = (0..context.argument_fields.len())
            .map(FunctionExpr::Arg)
            .collect();

        let type_ctx = TypeEvalContext::new(
            &all_fields,
            &all_constants,
            &all_aliases,
            &plan_config.session_timezone,
        );
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            type_ctx: &type_ctx,
            session_context: None,
        };

        let recipe = win_fn(WinFunctionInput {
            arguments: arg_exprs,
            ignore_nulls: context.ignore_nulls,
            distinct: context.is_distinct,
            function_context: func_ctx,
        })?;

        let phys_ctx = PhysicalEvalContext::new(
            &all_exprs,
            &all_fields,
            &all_constants,
            &all_aliases,
            context.input_schema.as_ref(),
            &plan_config.session_timezone,
            Arc::new(ConfigOptions::default()),
        );

        let mut extracted_win: Option<ExtractedWindow> = None;
        let post_recipe = extract_window_node(recipe, &mut extracted_win, all_fields.len())?;
        let Some(win) = extracted_win else {
            let const_expr = post_recipe.to_physical_expr(&phys_ctx)?;
            return Ok(WindowFunctionKernel {
                window_expr: None,
                post_expr: Some(const_expr),
            });
        };

        let raw_arg_fields: Vec<FieldRef> =
            win.args
                .iter()
                .map(|a| a.infer_field(&type_ctx))
                .collect::<crate::catalog::error::PlanResult<Vec<_>>>()?;
        let (coerced_arg_fields, win_return_field) = match &win.fun {
            WindowFunctionDefinition::WindowUDF(udwf) => {
                let coerced = coerce_window_udf_fields(udwf, &raw_arg_fields)?;
                let ret = udwf.field(datafusion_expr::function::WindowUDFFieldArgs::new(
                    &coerced,
                    udwf.name(),
                ))?;
                (coerced, ret)
            }
            WindowFunctionDefinition::AggregateUDF(udaf) => {
                let coerced = coerce_aggregate_udf_fields(udaf, &raw_arg_fields)?;
                let ret = udaf.return_field(&coerced)?;
                (coerced, ret)
            }
        };

        let mut physical_args = Vec::with_capacity(win.args.len());
        for (idx, a) in win.args.iter().enumerate() {
            let phys = a.to_physical_expr(&phys_ctx)?;
            physical_args.push(cast_physical_if_needed(
                phys,
                raw_arg_fields[idx].data_type(),
                coerced_arg_fields[idx].data_type(),
            ));
        }

        let window_expr: Arc<dyn WindowExpr> = create_window_expr(
            &win.fun,
            context.output_name.clone(),
            &physical_args,
            &context.partition_by,
            &context.order_by,
            Arc::new(context.window_frame.clone()),
            Arc::clone(&context.input_schema),
            win.ignore_nulls,
            win.distinct,
            None,
        )?;

        let post_expr = if matches!(post_recipe, FunctionExpr::Arg(idx) if idx == all_fields.len())
        {
            None
        } else {
            let win_col_field = Arc::new(
                Field::new(
                    "__win_result",
                    win_return_field.data_type().clone(),
                    win_return_field.is_nullable(),
                )
                .with_metadata(win_return_field.metadata().clone()),
            );
            let win_col_expr: Arc<dyn PhysicalExpr> = Arc::new(Column::new("__win_result", 0));
            let post_schema = ArrowSchema::new(vec![Arc::clone(&win_col_field)]);
            all_exprs.push(win_col_expr);
            all_fields.push(win_col_field);
            all_constants.push(None);
            all_aliases.push(None);
            let post_ctx = PhysicalEvalContext::new(
                &all_exprs,
                &all_fields,
                &all_constants,
                &all_aliases,
                &post_schema,
                &plan_config.session_timezone,
                Arc::new(ConfigOptions::default()),
            );
            Some(post_recipe.to_physical_expr(&post_ctx)?)
        };

        Ok(WindowFunctionKernel {
            window_expr: Some(window_expr),
            post_expr,
        })
    }

    fn list_built_in_function_statuses(
        &self,
    ) -> Vec<sail_common_datafusion::catalog::FunctionStatus> {
        crate::catalog::list_built_in_function_statuses()
    }
}

fn is_type_metadata_key(key: &str) -> bool {
    matches!(
        key,
        sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY
            | sail_common::spec::SAIL_SPARK_UDT_METADATA_KEY
            | "ARROW:extension:name"
            | "ARROW:extension:metadata"
    )
}

fn preserve_aggregate_type_metadata(
    canonical: &str,
    field: &Field,
    arg_fields: &[FieldRef],
) -> Field {
    let mut meta: std::collections::HashMap<String, String> = field
        .metadata()
        .iter()
        .filter(|(k, _)| is_type_metadata_key(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let preserves_arg0 = matches!(
        canonical,
        "min"
            | "max"
            | "first"
            | "first_value"
            | "last"
            | "last_value"
            | "any_value"
            | "min_by"
            | "max_by"
            | "sum"
            | "try_sum"
    );
    if preserves_arg0
        && let Some(arg0) = arg_fields.first()
        && arg0.data_type() == field.data_type()
    {
        for (k, v) in arg0.metadata() {
            if is_type_metadata_key(k) {
                meta.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }
    field.clone().with_metadata(meta)
}

struct ExtractedAggregate {
    udf: Arc<AggregateUDF>,
    args: Vec<FunctionExpr>,
    distinct: bool,
    ignore_nulls: bool,
    extra_filter: Option<FunctionExpr>,
}

struct ExtractedWindow {
    fun: WindowFunctionDefinition,
    args: Vec<FunctionExpr>,
    distinct: bool,
    ignore_nulls: bool,
}

fn extract_aggregate_node(
    expr: FunctionExpr,
    out: &mut Option<ExtractedAggregate>,
    slot_idx: usize,
) -> PlanBackendResult<FunctionExpr> {
    match expr {
        FunctionExpr::AggregateUdf {
            udf,
            args,
            distinct,
            ignore_nulls,
            extra_filter,
        } => {
            if out.is_none() {
                *out = Some(ExtractedAggregate {
                    udf,
                    args,
                    distinct,
                    ignore_nulls,
                    extra_filter: extra_filter.map(|f| *f),
                });
            }
            Ok(FunctionExpr::Arg(slot_idx))
        }
        FunctionExpr::Alias { expr, name } => Ok(FunctionExpr::Alias {
            expr: Box::new(extract_aggregate_node(*expr, out, slot_idx)?),
            name,
        }),
        FunctionExpr::WithMetadata { expr, metadata } => Ok(FunctionExpr::WithMetadata {
            expr: Box::new(extract_aggregate_node(*expr, out, slot_idx)?),
            metadata,
        }),
        FunctionExpr::Cast {
            expr,
            data_type,
            safe,
        } => Ok(FunctionExpr::Cast {
            expr: Box::new(extract_aggregate_node(*expr, out, slot_idx)?),
            data_type,
            safe,
        }),
        FunctionExpr::Binary { left, op, right } => Ok(FunctionExpr::Binary {
            left: Box::new(extract_aggregate_node(*left, out, slot_idx)?),
            op,
            right: Box::new(extract_aggregate_node(*right, out, slot_idx)?),
        }),
        FunctionExpr::Negative(e) => Ok(FunctionExpr::Negative(Box::new(extract_aggregate_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::Not(e) => Ok(FunctionExpr::Not(Box::new(extract_aggregate_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::IsNull(e) => Ok(FunctionExpr::IsNull(Box::new(extract_aggregate_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::IsNotNull(e) => Ok(FunctionExpr::IsNotNull(Box::new(
            extract_aggregate_node(*e, out, slot_idx)?,
        ))),
        FunctionExpr::Case {
            expr,
            when_then,
            else_expr,
        } => Ok(FunctionExpr::Case {
            expr: expr
                .map(|e| extract_aggregate_node(*e, out, slot_idx).map(Box::new))
                .transpose()?,
            when_then: when_then
                .into_iter()
                .map(|(w, t)| {
                    Ok((
                        extract_aggregate_node(w, out, slot_idx)?,
                        extract_aggregate_node(t, out, slot_idx)?,
                    ))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?,
            else_expr: else_expr
                .map(|e| extract_aggregate_node(*e, out, slot_idx).map(Box::new))
                .transpose()?,
        }),
        FunctionExpr::ScalarUdf { udf, args } => Ok(FunctionExpr::ScalarUdf {
            udf,
            args: args
                .into_iter()
                .map(|a| extract_aggregate_node(a, out, slot_idx))
                .collect::<PlanBackendResult<Vec<_>>>()?,
        }),
        other => Ok(other),
    }
}

fn extract_window_node(
    expr: FunctionExpr,
    out: &mut Option<ExtractedWindow>,
    slot_idx: usize,
) -> PlanBackendResult<FunctionExpr> {
    match expr {
        FunctionExpr::WindowUdf {
            fun,
            args,
            distinct,
            ignore_nulls,
        } => {
            if out.is_none() {
                *out = Some(ExtractedWindow {
                    fun,
                    args,
                    distinct,
                    ignore_nulls,
                });
            }
            Ok(FunctionExpr::Arg(slot_idx))
        }
        FunctionExpr::Alias { expr, name } => Ok(FunctionExpr::Alias {
            expr: Box::new(extract_window_node(*expr, out, slot_idx)?),
            name,
        }),
        FunctionExpr::WithMetadata { expr, metadata } => Ok(FunctionExpr::WithMetadata {
            expr: Box::new(extract_window_node(*expr, out, slot_idx)?),
            metadata,
        }),
        FunctionExpr::Cast {
            expr,
            data_type,
            safe,
        } => Ok(FunctionExpr::Cast {
            expr: Box::new(extract_window_node(*expr, out, slot_idx)?),
            data_type,
            safe,
        }),
        FunctionExpr::Binary { left, op, right } => Ok(FunctionExpr::Binary {
            left: Box::new(extract_window_node(*left, out, slot_idx)?),
            op,
            right: Box::new(extract_window_node(*right, out, slot_idx)?),
        }),
        FunctionExpr::Negative(e) => Ok(FunctionExpr::Negative(Box::new(extract_window_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::Not(e) => Ok(FunctionExpr::Not(Box::new(extract_window_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::IsNull(e) => Ok(FunctionExpr::IsNull(Box::new(extract_window_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::IsNotNull(e) => Ok(FunctionExpr::IsNotNull(Box::new(extract_window_node(
            *e, out, slot_idx,
        )?))),
        FunctionExpr::Case {
            expr,
            when_then,
            else_expr,
        } => Ok(FunctionExpr::Case {
            expr: expr
                .map(|e| extract_window_node(*e, out, slot_idx).map(Box::new))
                .transpose()?,
            when_then: when_then
                .into_iter()
                .map(|(w, t)| {
                    Ok((
                        extract_window_node(w, out, slot_idx)?,
                        extract_window_node(t, out, slot_idx)?,
                    ))
                })
                .collect::<PlanBackendResult<Vec<_>>>()?,
            else_expr: else_expr
                .map(|e| extract_window_node(*e, out, slot_idx).map(Box::new))
                .transpose()?,
        }),
        FunctionExpr::ScalarUdf { udf, args } => Ok(FunctionExpr::ScalarUdf {
            udf,
            args: args
                .into_iter()
                .map(|a| extract_window_node(a, out, slot_idx))
                .collect::<PlanBackendResult<Vec<_>>>()?,
        }),
        other => Ok(other),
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
