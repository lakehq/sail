// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr, CaseExpr, InListExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
};
use datafusion_common::ScalarValue;
use datafusion_expr::Operator;
use datafusion_expr_common::type_coercion::binary::like_coercion;

use crate::error::PlanFunctionError;
use crate::kernel::scalar::bound::{BoundExpr, BoundExprValue, CaseBuilder};
use crate::kernel::scalar::cast::{cast_physical_if_needed, coerce_bound_value_expr};
use crate::kernel::scalar::env::{
    KernelEnv, empty_arrow_schema, env_timezone, merge_env, record_private_arg_use,
};
use crate::kernel::scalar::types::{
    binary_coercion_targets, binary_result_type, common_branch_type,
};

pub(crate) fn lit<T: Into<ScalarValue>>(value: T) -> BoundExpr {
    let sv: ScalarValue = value.into();
    let field = Arc::new(Field::new("literal", sv.data_type(), sv.is_null()));
    BoundExpr::ok(BoundExprValue {
        expression: Arc::new(Literal::new(sv.clone())),
        field,
        constant: Some(sv),
        alias: None,
        argument_index: None,
        lambda_parameters: None,
        env: None,
    })
}

pub(crate) fn when(when_expr: BoundExpr, then_expr: BoundExpr) -> CaseBuilder {
    CaseBuilder {
        expr: None,
        when_then: vec![(when_expr, then_expr)],
    }
}

pub(crate) fn case_expr(
    base: Option<BoundExpr>,
    when_then: Vec<(BoundExpr, BoundExpr)>,
    else_expression: Option<BoundExpr>,
) -> BoundExpr {
    BoundExpr::try_build(|| {
        let mut env: Option<KernelEnv> = None;
        let base_val = match base {
            Some(b) => {
                let v = b.into_value()?;
                env = merge_env(env, v.env.clone());
                Some(v)
            }
            None => None,
        };
        let mut wt_vals = Vec::with_capacity(when_then.len());
        for (w, t) in when_then {
            let wv = w.into_value()?;
            let tv = t.into_value()?;
            env = merge_env(env, wv.env.clone());
            env = merge_env(env, tv.env.clone());
            wt_vals.push((wv, tv));
        }
        let else_val = match else_expression {
            Some(e) => {
                let v = e.into_value()?;
                env = merge_env(env, v.env.clone());
                Some(v)
            }
            None => None,
        };

        let tz = env_timezone(&env).to_string();
        let mut branch_fields = Vec::with_capacity(wt_vals.len() + 1);
        for (_, tv) in &wt_vals {
            branch_fields.push(Arc::clone(&tv.field));
        }
        if let Some(ev) = &else_val {
            branch_fields.push(Arc::clone(&ev.field));
        }
        let target_then_dt = common_branch_type(&branch_fields, &tz)?;
        let nullable = else_val.is_none() || branch_fields.iter().any(|f| f.is_nullable());

        let (base_phys, when_target_dt) = if let Some(bv) = base_val {
            let mut when_fields = vec![Arc::clone(&bv.field)];
            for (wv, _) in &wt_vals {
                when_fields.push(Arc::clone(&wv.field));
            }
            let common = common_branch_type(&when_fields, &tz)?;
            let bp = coerce_bound_value_expr(&env, &bv, &common, "case")?;
            (Some(bp), Some(common))
        } else {
            (None, None)
        };

        let mut phys_pairs = Vec::with_capacity(wt_vals.len());
        for (wv, tv) in wt_vals {
            let wp = match &when_target_dt {
                Some(dt) => coerce_bound_value_expr(&env, &wv, dt, "case")?,
                None => {
                    if !matches!(wv.field.data_type(), DataType::Boolean | DataType::Null) {
                        return Err(PlanFunctionError::invalid(format!(
                            "CASE/IF condition must be Boolean, got {:?}",
                            wv.field.data_type()
                        )));
                    }
                    coerce_bound_value_expr(&env, &wv, &DataType::Boolean, "case")?
                }
            };
            let tp = coerce_bound_value_expr(&env, &tv, &target_then_dt, "case")?;
            phys_pairs.push((wp, tp));
        }
        let phys_else = match else_val {
            Some(ev) => Some(coerce_bound_value_expr(&env, &ev, &target_then_dt, "case")?),
            None => None,
        };
        let phys = Arc::new(CaseExpr::try_new(base_phys, phys_pairs, phys_else)?);
        let field = Arc::new(Field::new("case", target_then_dt, nullable));
        Ok(BoundExprValue {
            expression: phys,
            field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}

pub(crate) fn binary(left: BoundExpr, op: Operator, right: BoundExpr) -> BoundExpr {
    BoundExpr::try_build(|| {
        let lv = left.into_value()?;
        let rv = right.into_value()?;
        let env = merge_env(lv.env.clone(), rv.env.clone());
        let tz = env_timezone(&env);
        let result_dt = binary_result_type(lv.field.data_type(), op, rv.field.data_type(), tz)?;
        let (l_target, r_target) =
            binary_coercion_targets(lv.field.data_type(), op, rv.field.data_type(), tz)?;
        let l_coerced = coerce_bound_value_expr(&env, &lv, &l_target, "binary")?;
        let r_coerced = coerce_bound_value_expr(&env, &rv, &r_target, "binary")?;
        let nullable = if matches!(op, Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) {
            false
        } else if matches!(op, Operator::Divide | Operator::Modulo) {
            true
        } else {
            lv.field.is_nullable() || rv.field.is_nullable()
        };
        let field = Arc::new(Field::new("binary", result_dt, nullable));
        Ok(BoundExprValue {
            expression: Arc::new(BinaryExpr::new(l_coerced, op, r_coerced)),
            field,
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}

pub(crate) fn not(expr: BoundExpr) -> BoundExpr {
    BoundExpr::try_build(|| {
        let val = expr.into_value()?;
        record_private_arg_use(&val.env, val.argument_index);
        let phys =
            cast_physical_if_needed(val.expression, val.field.data_type(), &DataType::Boolean);
        let constant = match val.constant {
            Some(ScalarValue::Boolean(b)) => Some(ScalarValue::Boolean(b.map(|v| !v))),
            _ => None,
        };
        Ok(BoundExprValue {
            expression: Arc::new(NotExpr::new(phys)),
            field: Arc::new(Field::new(
                "not",
                DataType::Boolean,
                val.field.is_nullable(),
            )),
            constant,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env: val.env,
        })
    })
}

pub(crate) fn is_null(expr: BoundExpr) -> BoundExpr {
    BoundExpr::try_build(|| {
        let val = expr.into_value()?;
        record_private_arg_use(&val.env, val.argument_index);
        let constant = val
            .constant
            .as_ref()
            .map(|sv| ScalarValue::Boolean(Some(sv.is_null())));
        Ok(BoundExprValue {
            expression: Arc::new(IsNullExpr::new(val.expression)),
            field: Arc::new(Field::new("is_null", DataType::Boolean, false)),
            constant,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env: val.env,
        })
    })
}

pub(crate) fn or(left: BoundExpr, right: BoundExpr) -> BoundExpr {
    left.or(right)
}

pub(crate) fn in_list(expr: BoundExpr, list: Vec<BoundExpr>, negated: bool) -> BoundExpr {
    BoundExpr::try_build(|| {
        let ev = expr.into_value()?;
        let mut env = ev.env;
        let mut list_vals = Vec::with_capacity(list.len());
        for item in list {
            let iv = item.into_value()?;
            env = merge_env(env, iv.env.clone());
            list_vals.push(iv);
        }
        let tz = env_timezone(&env);
        let mut all_fields = vec![Arc::clone(&ev.field)];
        for iv in &list_vals {
            all_fields.push(Arc::clone(&iv.field));
        }
        let target_dt = common_branch_type(&all_fields, tz)?;
        let nullable = ev.field.is_nullable() || list_vals.iter().any(|iv| iv.field.is_nullable());
        record_private_arg_use(&env, ev.argument_index);
        for iv in &list_vals {
            record_private_arg_use(&env, iv.argument_index);
        }
        let ep = cast_physical_if_needed(ev.expression, ev.field.data_type(), &target_dt);
        let phys_list: Vec<Arc<dyn PhysicalExpr>> = list_vals
            .into_iter()
            .map(|iv| cast_physical_if_needed(iv.expression, iv.field.data_type(), &target_dt))
            .collect();
        let schema = if let Some(env) = env.as_ref() {
            env.input_schema.as_ref()
        } else {
            empty_arrow_schema()
        };
        let phys: Arc<dyn PhysicalExpr> =
            Arc::new(InListExpr::try_new(ep, phys_list, negated, schema)?);
        Ok(BoundExprValue {
            expression: phys,
            field: Arc::new(Field::new("in_list", DataType::Boolean, nullable)),
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}

pub(crate) fn like(
    negated: bool,
    expr: BoundExpr,
    pattern: BoundExpr,
    _escape_char: Option<char>,
    case_insensitive: bool,
) -> BoundExpr {
    BoundExpr::try_build(|| {
        let ev = expr.into_value()?;
        let pv = pattern.into_value()?;
        let env = merge_env(ev.env, pv.env);
        record_private_arg_use(&env, ev.argument_index);
        record_private_arg_use(&env, pv.argument_index);
        let target_dt =
            like_coercion(ev.field.data_type(), pv.field.data_type()).unwrap_or(DataType::Utf8);
        let ep = cast_physical_if_needed(ev.expression, ev.field.data_type(), &target_dt);
        let pp = cast_physical_if_needed(pv.expression, pv.field.data_type(), &target_dt);
        let nullable = ev.field.is_nullable() || pv.field.is_nullable();
        Ok(BoundExprValue {
            expression: Arc::new(LikeExpr::new(negated, case_insensitive, ep, pp)),
            field: Arc::new(Field::new("like", DataType::Boolean, nullable)),
            constant: None,
            alias: None,
            argument_index: None,
            lambda_parameters: None,
            env,
        })
    })
}
