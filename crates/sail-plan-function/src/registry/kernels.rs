// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};

use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::AggregateExprBuilder;
use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
use datafusion::physical_expr::window::WindowExpr;
use datafusion::physical_plan::windows::create_window_expr;
use datafusion_common::ScalarValue;
use datafusion_expr::{Operator, ScalarUDF, WindowFunctionDefinition};
use sail_common_datafusion::catalog::FunctionStatus;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    AggregateFunctionKernel, AggregateFunctionKernelContext, BoundFunctionImplementation,
    DiscoveredFunction, FunctionBindInput, FunctionBindOutput, FunctionKernels, FunctionLookupStep,
    FunctionStability, ScalarFunctionKernel, ScalarFunctionKernelContext, WindowFunctionKernel,
    WindowFunctionKernelContext,
};
use sail_plan_core::graph::{
    ExpressionProperties, FunctionDefinition, FunctionKind, FunctionOptions, FunctionPrimitiveKey,
    GeneratorOutputShape,
};

use crate::binding::{
    preserve_aggregate_type_metadata, preserve_scalar_type_metadata, try_build_safe_expansion,
};
use crate::builtin::common::{
    AggFunctionInput, FunctionContextInput, ScalarFunctionInput, WinFunctionInput,
};
use crate::builtin::{
    BUILT_IN_GENERATOR_FUNCTIONS, BUILT_IN_SCALAR_FUNCTIONS, is_built_in_generator_function,
    require_built_in_aggregate_function, require_built_in_window_function,
};
use crate::context::FunctionContext;
use crate::kernel::scalar::BoundExprValue;
use crate::kernel::{
    BoundExpr, KernelEnv, SemanticCoercionRecorder, call_udf,
    verify_no_uncoerced_semantic_arguments,
};
use crate::registry::FunctionPrimitiveRegistry;
use crate::registry::constant::{build_synthetic_arg_exprs, try_materialize_query_stable_literal};

const SPARK_SCALAR_PREFIX: &str = "spark.scalar.";
const SPARK_AGG_PREFIX: &str = "spark.agg.";
const SPARK_WIN_PREFIX: &str = "spark.win.";
const SPARK_GEN_PREFIX: &str = "spark.gen.";

impl FunctionKernels for FunctionPrimitiveRegistry {
    fn discover_function(
        &self,
        name: &[String],
        is_internal: Option<bool>,
    ) -> Option<DiscoveredFunction> {
        self.resolver().discover(name, is_internal)
    }

    fn plan_function_lookup(
        &self,
        name: &[String],
        inline_id: Option<u32>,
        is_user_defined: bool,
        is_internal: Option<bool>,
    ) -> Vec<FunctionLookupStep> {
        self.resolver()
            .plan_lookup(name, inline_id, is_user_defined, is_internal)
    }

    fn infer_scalar_udf_field(
        &self,
        udf: Arc<ScalarUDF>,
        input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<arrow_schema::Field> {
        let plan_config = FunctionContext::from_operation(
            input.ansi_mode,
            &input.session_timezone,
            &input.session_user_id,
            input.operation_timestamp_microseconds,
            input.policy_options,
        );
        let arg_exprs = build_synthetic_arg_exprs(
            &input.argument_fields,
            &input.argument_constants,
            &input.argument_aliases,
            &input.argument_lambdas,
            &plan_config.session_timezone,
            input.operation_timestamp_microseconds,
            None,
        );
        let val = call_udf(udf, arg_exprs).into_value()?;
        Ok(val.field.as_ref().clone())
    }

    fn bind_function(
        &self,
        input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<FunctionBindOutput> {
        let display_name = if input.name.is_empty() {
            return Err(PlanBackendError::Unsupported(
                "empty function name".to_string(),
            ));
        } else {
            input.name.join(".")
        };
        let discovered = self
            .resolver()
            .discover(input.name, input.is_internal)
            .ok_or_else(|| {
                if input.is_window {
                    PlanBackendError::Unsupported(format!(
                        "unknown window function: {display_name}"
                    ))
                } else {
                    PlanBackendError::Unsupported(format!("unknown function: {display_name}"))
                }
            })?;
        let canonical = discovered.canonical_name.clone();
        let raw_name = display_name.as_str();
        let plan_config = Arc::new(FunctionContext::from_operation(
            input.ansi_mode,
            &input.session_timezone,
            &input.session_user_id,
            input.operation_timestamp_microseconds,
            input.policy_options,
        ));

        let mut all_fields = input.argument_fields.clone();
        let mut all_constants = input.argument_constants.clone();
        let mut all_aliases = input.argument_aliases.clone();
        let mut all_lambdas = input.argument_lambdas.clone();
        let arg_count = all_fields.len();
        for f in &input.order_by_fields {
            all_fields.push(Arc::clone(f));
            all_constants.push(None);
            all_aliases.push(None);
            all_lambdas.push(None);
        }
        let coercion_recorder = Arc::new(Mutex::new(SemanticCoercionRecorder::new(arg_count)));
        let mut all_args = build_synthetic_arg_exprs(
            &all_fields,
            &all_constants,
            &all_aliases,
            &all_lambdas,
            &plan_config.session_timezone,
            input.operation_timestamp_microseconds,
            Some(Arc::clone(&coercion_recorder)),
        );
        let order_by_arguments = all_args.split_off(arg_count);
        let arg_exprs = all_args;

        let func_ctx = FunctionContextInput {
            argument_display_names: &input.argument_names,
            plan_config: &plan_config,
            session_context: Some(input.session),
            default_catalog: input.default_catalog.as_deref(),
            default_database: input.default_database.as_deref(),
        };

        let recorded_coercions = || -> Vec<Option<arrow_schema::DataType>> {
            coercion_recorder
                .lock()
                .map(|guard| guard.finish())
                .unwrap_or_else(|_| vec![None; arg_count])
        };

        // 1. Window function binding.
        if input.is_window {
            if let Ok(win_fn) = require_built_in_window_function(&canonical) {
                let plan = win_fn(WinFunctionInput {
                    arguments: arg_exprs,
                    ignore_nulls: input.ignore_nulls,
                    distinct: input.is_distinct,
                    function_context: func_ctx,
                })?;
                let coercions = recorded_coercions();
                return Ok(FunctionBindOutput {
                    key_name: canonical.clone(),
                    key_version: 3,
                    primitive_name: format!("{SPARK_WIN_PREFIX}{canonical}"),
                    primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
                    kind: FunctionKind::Window,
                    options: FunctionOptions {
                        deterministic: discovered.stability != FunctionStability::Volatile,
                        strict: discovered.strict,
                        fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                        foldable: false,
                        generator_shape: GeneratorOutputShape::None,
                    },
                    coercions,
                    return_field: plan.return_field.as_ref().clone(),
                    properties: ExpressionProperties {
                        volatile: discovered.stability == FunctionStability::Volatile,
                        fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                        constant: false,
                    },
                    folded_literal: None,
                    expansion: None,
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
            let val = gen_fn(ScalarFunctionInput {
                arguments: arg_exprs,
                function_context: func_ctx,
            })?
            .into_value()?;
            let coercions = recorded_coercions();
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: 4,
                primitive_name: format!("{SPARK_GEN_PREFIX}{canonical}"),
                primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
                kind: FunctionKind::Generator,
                options: FunctionOptions {
                    deterministic: discovered.stability != FunctionStability::Volatile,
                    strict: discovered.strict,
                    fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                    foldable: false,
                    generator_shape: discovered.capabilities.generator_shape,
                },
                coercions,
                return_field: val.field.as_ref().clone(),
                properties: ExpressionProperties {
                    volatile: discovered.stability == FunctionStability::Volatile,
                    fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                    constant: false,
                },
                folded_literal: None,
                expansion: None,
            });
        }

        // 3. Aggregate function binding.
        let prefer_aggregate = input.is_distinct
            || input.has_filter
            || input.has_order_by
            || input.ignore_nulls.is_some()
            || !BUILT_IN_SCALAR_FUNCTIONS.contains_key(canonical.as_str());
        if prefer_aggregate && let Ok(agg_fn) = require_built_in_aggregate_function(&canonical) {
            let plan = agg_fn(AggFunctionInput {
                arguments: arg_exprs,
                distinct: input.is_distinct,
                ignore_nulls: input.ignore_nulls,
                has_filter: input.has_filter,
                order_by_arguments,
                function_context: func_ctx,
            })?;
            let return_field = preserve_aggregate_type_metadata(
                &canonical,
                plan.return_field.as_ref(),
                &input.argument_fields,
            );
            let coercions = recorded_coercions();
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: 2,
                primitive_name: format!("{SPARK_AGG_PREFIX}{canonical}"),
                primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
                kind: FunctionKind::Aggregate,
                options: FunctionOptions {
                    deterministic: discovered.stability != FunctionStability::Volatile,
                    strict: discovered.strict,
                    fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                    foldable: false,
                    generator_shape: GeneratorOutputShape::None,
                },
                coercions,
                return_field,
                properties: ExpressionProperties {
                    volatile: discovered.stability == FunctionStability::Volatile,
                    fallible: discovered.fallibility.is_fallible(input.ansi_mode),
                    constant: false,
                },
                folded_literal: None,
                expansion: None,
            });
        }

        // 4. Built-in Spark scalar function binding.
        if let Some(scalar_fn) = BUILT_IN_SCALAR_FUNCTIONS.get(canonical.as_str()) {
            let val = scalar_fn(ScalarFunctionInput {
                arguments: arg_exprs,
                function_context: func_ctx,
            })?
            .into_value()?;
            let return_field = preserve_scalar_type_metadata(
                &canonical,
                val.field.as_ref(),
                &input.argument_fields,
            );
            let folded_literal = try_materialize_query_stable_literal(
                &canonical,
                discovered.stability,
                &val,
                &return_field,
                &input.argument_fields,
                &input.argument_constants,
            );
            let expansion = if folded_literal.is_none() {
                try_build_safe_expansion(&canonical, input, &return_field).map(Box::new)
            } else {
                None
            };
            let coercions = if folded_literal.is_some() || expansion.is_some() {
                vec![None; input.argument_fields.len()]
            } else {
                recorded_coercions()
            };
            let (options, properties) = if folded_literal.is_some() {
                (
                    FunctionOptions::pure_total(),
                    ExpressionProperties::constant_total(),
                )
            } else {
                let deterministic = discovered.stability != FunctionStability::Volatile;
                let foldable = discovered.foldable_at_plan_time
                    && discovered.stability == FunctionStability::Immutable;
                let fallible = discovered.fallibility.is_fallible(input.ansi_mode);
                let options = FunctionOptions {
                    deterministic,
                    strict: discovered.strict,
                    fallible,
                    foldable,
                    generator_shape: GeneratorOutputShape::None,
                };
                let properties = ExpressionProperties {
                    volatile: !deterministic,
                    fallible,
                    constant: foldable && input.argument_constants.iter().all(Option::is_some),
                };
                (options, properties)
            };
            return Ok(FunctionBindOutput {
                key_name: canonical.clone(),
                key_version: FunctionPrimitiveKey::DEFAULT_VERSION,
                primitive_name: format!("{SPARK_SCALAR_PREFIX}{canonical}"),
                primitive_version: FunctionPrimitiveKey::DEFAULT_VERSION,
                kind: FunctionKind::Scalar,
                options,
                coercions,
                return_field,
                properties,
                folded_literal,
                expansion,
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
        _definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel> {
        let plan_config = Arc::new(FunctionContext::from_operation(
            context.ansi_mode,
            &context.session_timezone,
            "",
            context.operation_timestamp_microseconds,
            context.policy_options,
        ));
        let recorder = Arc::new(Mutex::new(SemanticCoercionRecorder::new(
            context.argument_fields.len(),
        )));
        let env = KernelEnv::for_kernel_build(
            Arc::clone(&context.input_schema),
            Arc::clone(&plan_config.session_timezone),
            context.operation_timestamp_microseconds,
            Arc::clone(&recorder),
        );
        let arg_exprs: Vec<BoundExpr> = (0..context.argument_fields.len())
            .map(|i| {
                BoundExpr::from_input_arg(
                    i,
                    Arc::clone(&context.argument_expressions[i]),
                    Arc::clone(&context.argument_fields[i]),
                    context.argument_constants.get(i).cloned().flatten(),
                    context.argument_aliases.get(i).cloned().flatten(),
                    context.argument_lambdas.get(i).cloned().flatten(),
                    env.clone(),
                )
            })
            .collect();
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: None,
            default_catalog: None,
            default_database: None,
        };

        if primitive_version != FunctionPrimitiveKey::DEFAULT_VERSION {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        }

        let bound = if let Some(BoundFunctionImplementation::Scalar(udf)) = &context.bound_function
        {
            call_udf(Arc::clone(udf), arg_exprs)
        } else if let Some(spark_name) = primitive_name.strip_prefix(SPARK_SCALAR_PREFIX) {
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
        } else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };

        let val = bound.into_value()?;
        if let Ok(guard) = recorder.lock() {
            verify_no_uncoerced_semantic_arguments(&guard, &context.argument_fields)?;
        }
        Ok(ScalarFunctionKernel {
            expression: val.expression,
        })
    }

    fn build_aggregate_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &AggregateFunctionKernelContext,
    ) -> PlanBackendResult<AggregateFunctionKernel> {
        if primitive_version != FunctionPrimitiveKey::DEFAULT_VERSION {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        }
        if let Some(BoundFunctionImplementation::Aggregate(udaf)) = &context.bound_function {
            let physical_arguments: Vec<Arc<dyn PhysicalExpr>> =
                if context.argument_expressions.is_empty() {
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(0))))]
                } else {
                    context.argument_expressions.clone()
                };
            let mut builder = AggregateExprBuilder::new(Arc::clone(udaf), physical_arguments)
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
                post_expression: None,
            });
        }
        let Some(agg_name) = primitive_name.strip_prefix(SPARK_AGG_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let agg_fn = require_built_in_aggregate_function(agg_name)?;
        let plan_config = Arc::new(FunctionContext::from_operation(
            context.ansi_mode,
            &context.session_timezone,
            "",
            0,
            context.policy_options,
        ));
        let recorder = Arc::new(Mutex::new(SemanticCoercionRecorder::new(
            context.argument_fields.len(),
        )));
        let env = KernelEnv::for_kernel_build(
            Arc::clone(&context.input_schema),
            Arc::clone(&plan_config.session_timezone),
            0,
            Arc::clone(&recorder),
        );

        let arg_exprs: Vec<BoundExpr> = (0..context.argument_fields.len())
            .map(|i| {
                BoundExpr::from_input_arg(
                    i,
                    Arc::clone(&context.argument_expressions[i]),
                    Arc::clone(&context.argument_fields[i]),
                    context.argument_constants.get(i).cloned().flatten(),
                    None,
                    None,
                    env.clone(),
                )
            })
            .collect();
        let order_by_arguments: Vec<BoundExpr> = context
            .order_by
            .iter()
            .map(|sort_expr| {
                let field = sort_expr.expr.return_field(context.input_schema.as_ref())?;
                Ok(BoundExpr::ok(BoundExprValue {
                    expression: Arc::clone(&sort_expr.expr),
                    field,
                    constant: None,
                    alias: None,
                    argument_index: None,
                    lambda_parameters: None,
                    env: Some(env.clone()),
                }))
            })
            .collect::<PlanBackendResult<Vec<_>>>()?;

        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: None,
            default_catalog: None,
            default_database: None,
        };

        let plan = agg_fn(AggFunctionInput {
            arguments: arg_exprs,
            distinct: context.is_distinct,
            ignore_nulls: context.ignore_nulls,
            has_filter: context.filter.is_some(),
            order_by_arguments,
            function_context: func_ctx,
        })?;
        if let Ok(guard) = recorder.lock() {
            verify_no_uncoerced_semantic_arguments(&guard, &context.argument_fields)?;
        }

        let Some(udf) = plan.udf else {
            return Ok(AggregateFunctionKernel {
                aggregate: None,
                filter: None,
                post_expression: plan.post_expression,
            });
        };

        let mut filter = context.filter.clone();
        if let Some(extra_phys) = plan.extra_filter {
            filter = Some(match filter {
                Some(existing) => Arc::new(BinaryExpr::new(existing, Operator::And, extra_phys)),
                None => extra_phys,
            });
        }

        let mut builder = AggregateExprBuilder::new(udf, plan.physical_arguments)
            .schema(Arc::clone(&context.input_schema))
            .alias(context.return_field.name())
            .order_by(context.order_by.clone());
        if plan.distinct {
            builder = builder.distinct();
        }
        if plan.ignore_nulls {
            builder = builder.ignore_nulls();
        }
        let aggregate = Arc::new(builder.build()?);

        Ok(AggregateFunctionKernel {
            aggregate: Some(aggregate),
            filter,
            post_expression: plan.post_expression,
        })
    }

    fn build_window_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        context: &WindowFunctionKernelContext,
    ) -> PlanBackendResult<WindowFunctionKernel> {
        if primitive_version != FunctionPrimitiveKey::DEFAULT_VERSION {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        }
        if let Some(BoundFunctionImplementation::Aggregate(udaf)) = &context.bound_function {
            let physical_arguments: Vec<Arc<dyn PhysicalExpr>> =
                if context.argument_expressions.is_empty() {
                    vec![Arc::new(Literal::new(ScalarValue::Int64(Some(0))))]
                } else {
                    context.argument_expressions.clone()
                };
            let window_expression: Arc<dyn WindowExpr> = create_window_expr(
                &WindowFunctionDefinition::AggregateUDF(Arc::clone(udaf)),
                context.output_name.clone(),
                &physical_arguments,
                &context.partition_by,
                &context.order_by,
                Arc::new(context.window_frame.clone()),
                Arc::clone(&context.input_schema),
                context.ignore_nulls.unwrap_or(false),
                context.is_distinct,
                None,
            )?;
            return Ok(WindowFunctionKernel {
                window_expression: Some(window_expression),
                post_expression: None,
            });
        }
        let Some(win_name) = primitive_name.strip_prefix(SPARK_WIN_PREFIX) else {
            return Err(PlanBackendError::MissingKernel {
                name: primitive_name.to_string(),
                version: primitive_version,
            });
        };
        let win_fn = require_built_in_window_function(win_name)?;
        let plan_config = Arc::new(FunctionContext::from_operation(
            context.ansi_mode,
            &context.session_timezone,
            "",
            0,
            context.policy_options,
        ));
        let recorder = Arc::new(Mutex::new(SemanticCoercionRecorder::new(
            context.argument_fields.len(),
        )));
        let env = KernelEnv::for_kernel_build(
            Arc::clone(&context.input_schema),
            Arc::clone(&plan_config.session_timezone),
            0,
            Arc::clone(&recorder),
        );

        let arg_exprs: Vec<BoundExpr> = (0..context.argument_fields.len())
            .map(|i| {
                BoundExpr::from_input_arg(
                    i,
                    Arc::clone(&context.argument_expressions[i]),
                    Arc::clone(&context.argument_fields[i]),
                    context.argument_constants.get(i).cloned().flatten(),
                    None,
                    None,
                    env.clone(),
                )
            })
            .collect();
        let func_ctx = FunctionContextInput {
            argument_display_names: &context.argument_names,
            plan_config: &plan_config,
            session_context: None,
            default_catalog: None,
            default_database: None,
        };

        let plan = win_fn(WinFunctionInput {
            arguments: arg_exprs,
            ignore_nulls: context.ignore_nulls,
            distinct: context.is_distinct,
            function_context: func_ctx,
        })?;
        if let Ok(guard) = recorder.lock() {
            verify_no_uncoerced_semantic_arguments(&guard, &context.argument_fields)?;
        }

        let Some(fun) = plan.fun else {
            return Ok(WindowFunctionKernel {
                window_expression: None,
                post_expression: plan.post_expression,
            });
        };

        let window_expression: Arc<dyn WindowExpr> = create_window_expr(
            &fun,
            context.output_name.clone(),
            &plan.physical_arguments,
            &context.partition_by,
            &context.order_by,
            Arc::new(context.window_frame.clone()),
            Arc::clone(&context.input_schema),
            plan.ignore_nulls,
            plan.distinct,
            None,
        )?;

        Ok(WindowFunctionKernel {
            window_expression: Some(window_expression),
            post_expression: plan.post_expression,
        })
    }

    fn list_built_in_function_statuses(&self) -> Vec<FunctionStatus> {
        self.resolver().list_public_function_statuses()
    }
}
