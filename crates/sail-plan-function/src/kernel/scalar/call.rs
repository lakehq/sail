// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, FieldRef};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::{
    CastExpr, LambdaExpr, LambdaVariable, Literal, lambda as physical_lambda,
};
use datafusion::physical_expr::{HigherOrderFunctionExpr, PhysicalExpr, ScalarFunctionExpr};
use datafusion_common::ScalarValue;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_expr::type_coercion::functions::value_fields_with_higher_order_udf;
use datafusion_expr::{
    HigherOrderReturnFieldArgs, HigherOrderUDF, LambdaParametersProgress, ReturnFieldArgs,
    ScalarUDF, ValueOrLambda,
};

use crate::error::PlanFunctionResult;
use crate::kernel::scalar::bound::{BoundExpr, BoundExprValue};
use crate::kernel::scalar::cast::coerce_bound_value_expr;
use crate::kernel::scalar::env::{KernelEnv, merge_env};
use crate::kernel::scalar::types::coerce_scalar_udf_fields;

pub(crate) fn call_udf(udf: impl Into<Arc<ScalarUDF>>, args: Vec<BoundExpr>) -> BoundExpr {
    BoundExpr::try_build(|| {
        let udf: Arc<ScalarUDF> = udf.into();
        let mut vals = Vec::with_capacity(args.len());
        let mut env: Option<KernelEnv> = None;
        for arg in args {
            let v = arg.into_value()?;
            env = merge_env(env, v.env.clone());
            vals.push(v);
        }

        let raw_fields: Vec<FieldRef> = vals.iter().map(|v| Arc::clone(&v.field)).collect();
        let coerced_fields = coerce_scalar_udf_fields(&udf, &raw_fields)?;
        let mut phys_args = Vec::with_capacity(vals.len());
        let mut scalar_opts = Vec::with_capacity(vals.len());
        for (idx, val) in vals.into_iter().enumerate() {
            let target_dt = coerced_fields[idx].data_type();
            let coerced = coerce_bound_value_expr(&env, &val, target_dt, udf.name())?;
            phys_args.push(coerced);
            scalar_opts.push(val.constant.and_then(|sv| {
                if sv.data_type() == *target_dt {
                    Some(sv)
                } else if sv.is_null() {
                    ScalarValue::try_from(target_dt).ok()
                } else {
                    sv.cast_to(target_dt).ok()
                }
            }));
        }
        let scalar_refs: Vec<Option<&ScalarValue>> =
            scalar_opts.iter().map(|s| s.as_ref()).collect();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &coerced_fields,
            scalar_arguments: &scalar_refs,
        })?;
        let config_options = env
            .as_ref()
            .map(|e| Arc::clone(&e.config_options))
            .unwrap_or_else(|| Arc::new(ConfigOptions::default()));
        let phys: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
            udf.name(),
            Arc::clone(&udf),
            phys_args,
            Arc::clone(&return_field),
            config_options,
        ));
        Ok(BoundExprValue {
            expression: phys,
            field: return_field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}

pub(crate) fn lambda(params: Vec<String>, body: BoundExpr) -> BoundExpr {
    BoundExpr::try_build(|| {
        let val = body.into_value()?;
        let phys = physical_lambda(params.clone(), val.expression)?;
        Ok(BoundExprValue {
            expression: phys,
            field: val.field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: Some(params),
            env: val.env,
        })
    })
}

pub(crate) fn lambda_var(name: impl Into<String>, field: Option<FieldRef>) -> BoundExpr {
    let name = name.into();
    let named_field = match field {
        Some(f) => Arc::new(f.as_ref().clone().with_name(name)),
        None => Arc::new(Field::new(name, DataType::Null, true)),
    };
    BoundExpr::ok(BoundExprValue {
        expression: Arc::new(LambdaVariable::new(usize::MAX, Arc::clone(&named_field))),
        field: named_field,
        constant: None,
        alias: None,
        argument_index: None,
        lambda_parameters: None,
        env: None,
    })
}

pub(crate) fn call_higher_order(
    udf: impl Into<Arc<HigherOrderUDF>>,
    args: Vec<BoundExpr>,
) -> BoundExpr {
    BoundExpr::try_build(|| {
        let udf: Arc<HigherOrderUDF> = udf.into();
        let mut vals = Vec::with_capacity(args.len());
        let mut env: Option<KernelEnv> = None;
        for arg in args {
            let v = arg.into_value()?;
            env = merge_env(env, v.env.clone());
            vals.push(v);
        }
        let resolved_env = env.clone().unwrap_or_else(KernelEnv::default_env);
        let raw_arg_fields: Vec<ValueOrLambda<FieldRef, FieldRef>> = vals
            .iter()
            .map(|v| {
                if v.lambda_parameters.is_some() {
                    ValueOrLambda::Lambda(Arc::clone(&v.field))
                } else {
                    ValueOrLambda::Value(Arc::clone(&v.field))
                }
            })
            .collect();
        let coerced_fields = value_fields_with_higher_order_udf(&raw_arg_fields, &udf)?;

        let mut progress_fields: Vec<ValueOrLambda<FieldRef, Option<FieldRef>>> =
            Vec::with_capacity(vals.len());
        let mut value_phys: Vec<Option<Arc<dyn PhysicalExpr>>> = Vec::with_capacity(vals.len());
        for (idx, val) in vals.iter().enumerate() {
            if val.lambda_parameters.is_some() {
                progress_fields.push(ValueOrLambda::Lambda(Some(Arc::clone(&val.field))));
                value_phys.push(None);
            } else {
                let target_dt = match &coerced_fields[idx] {
                    ValueOrLambda::Value(f) | ValueOrLambda::Lambda(f) => f.data_type(),
                };
                let phys = coerce_bound_value_expr(&env, val, target_dt, udf.name())?;
                let actual_field = phys.return_field(resolved_env.input_schema.as_ref())?;
                progress_fields.push(ValueOrLambda::Value(actual_field));
                value_phys.push(Some(phys));
            }
        }

        let param_lists = match udf.lambda_parameters(0, &progress_fields)? {
            LambdaParametersProgress::Complete(lists) => lists,
            LambdaParametersProgress::Partial(partial) => partial.into_iter().flatten().collect(),
        };

        let mut has_placeholder_lambda = false;
        let mut lambda_iter = param_lists.into_iter();
        let mut phys_args = Vec::with_capacity(vals.len());
        for (idx, val) in vals.into_iter().enumerate() {
            if let Some(params) = val.lambda_parameters {
                let param_fields = lambda_iter.next().unwrap_or_default();
                // Extract inner body if `val.expression` is already a `LambdaExpr`. Otherwise treat
                // `val.expression` directly as the lambda body expression.
                let body_expr = if let Some(le) = val.expression.downcast_ref::<LambdaExpr>() {
                    Arc::clone(le.body())
                } else {
                    has_placeholder_lambda = true;
                    val.expression
                };
                let base_len = resolved_env.input_schema.fields().len();
                let effective_params: Vec<String> = params
                    .iter()
                    .map(|name| {
                        let used = body_expr
                            .exists(|node| {
                                if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
                                    return Ok(lv.field().name() == name);
                                }
                                Ok(false)
                            })
                            .unwrap_or(false);
                        if !used && resolved_env.input_schema.index_of(name).is_ok() {
                            let mut fresh = name.clone();
                            while resolved_env.input_schema.index_of(&fresh).is_ok() {
                                fresh.push('_');
                            }
                            fresh
                        } else {
                            name.clone()
                        }
                    })
                    .collect();
                let bindings: Vec<(String, FieldRef)> = effective_params
                    .iter()
                    .zip(param_fields)
                    .map(|(name, f)| {
                        (
                            name.clone(),
                            Arc::new(f.as_ref().clone().with_name(name.clone())),
                        )
                    })
                    .collect();
                let reconciled = reconcile_lambda_variable_fields(body_expr, base_len, &bindings)?;
                let built_lambda = physical_lambda(effective_params, reconciled)?;
                phys_args.push(built_lambda);
            } else if let Some(phys) = value_phys[idx].take() {
                phys_args.push(phys);
            }
        }

        let return_field = udf.return_field_from_args(HigherOrderReturnFieldArgs {
            arg_fields: &coerced_fields,
            scalar_arguments: &vec![None; coerced_fields.len()],
        })?;
        let phys: Arc<dyn PhysicalExpr> = match HigherOrderFunctionExpr::try_new_with_schema(
            Arc::clone(&udf),
            phys_args,
            resolved_env.input_schema.as_ref(),
            Arc::clone(&resolved_env.config_options),
        ) {
            Ok(ho) => Arc::new(ho),
            Err(_) if has_placeholder_lambda => {
                // During bind-time placeholder schema construction, lambda body placeholders
                // reference synthetic column slots. Return a typed placeholder carrying the exact
                // inferred field.
                let null_sv = ScalarValue::try_new_null(return_field.data_type())
                    .unwrap_or(ScalarValue::Null);
                Arc::new(Literal::new(null_sv))
            }
            Err(e) => return Err(e.into()),
        };
        Ok(BoundExprValue {
            expression: phys,
            field: return_field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}

fn reconcile_lambda_variable_fields(
    expr: Arc<dyn PhysicalExpr>,
    base_len: usize,
    bindings: &[(String, FieldRef)],
) -> PlanFunctionResult<Arc<dyn PhysicalExpr>> {
    let transformed = expr.transform_up(|node| {
        if let Some(lv) = node.downcast_ref::<LambdaVariable>() {
            let idx = lv.index();
            if idx == usize::MAX
                && let Some(pos) = bindings
                    .iter()
                    .position(|(name, _)| name == lv.field().name())
            {
                let target_field = &bindings[pos].1;
                let data_type = lv.field().data_type().clone();
                let rebuilt: Arc<dyn PhysicalExpr> = Arc::new(LambdaVariable::new(
                    base_len + pos,
                    Arc::clone(target_field),
                ));
                let rebuilt =
                    if data_type != DataType::Null && &data_type != target_field.data_type() {
                        Arc::new(CastExpr::new(rebuilt, data_type, None))
                    } else {
                        rebuilt
                    };
                return Ok(Transformed::yes(rebuilt));
            }
            if idx >= base_len && idx < base_len + bindings.len() {
                let target_field = &bindings[idx - base_len].1;
                if lv.field().as_ref() != target_field.as_ref() {
                    let data_type = lv.field().data_type().clone();
                    let rebuilt: Arc<dyn PhysicalExpr> =
                        Arc::new(LambdaVariable::new(idx, Arc::clone(target_field)));
                    let rebuilt = if &data_type != target_field.data_type() {
                        Arc::new(CastExpr::new(rebuilt, data_type, None))
                    } else {
                        rebuilt
                    };
                    return Ok(Transformed::yes(rebuilt));
                }
            }
        }
        Ok(Transformed::no(node))
    })?;
    Ok(transformed.data)
}
