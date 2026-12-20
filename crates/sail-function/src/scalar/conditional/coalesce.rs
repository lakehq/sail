// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/apache/datafusion/blob/90b55e38b5de8e74a17e24bf7ea7259cbcdab022/datafusion/functions/src/core/coalesce.rs

use std::sync::Arc;

use arrow::array::{BooleanArray, new_null_array};
use arrow::compute::kernels::zip::zip;
use arrow::compute::{and, is_not_null, is_null};
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_datafusion_err, plan_err,
};
use datafusion_expr::conditional_expressions::CaseBuilder;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, cast,
};
use datafusion_functions::core::greatest::GreatestFunc;
use datafusion_functions::core::least::LeastFunc;
use datafusion_functions::core::nullif::NullIfFunc;
use itertools::Itertools;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::{
    coerce_nested_type, coerced_type_field, field_with_type_metadata, widest_interval_metadata,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, try_type_union_resolution,
};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::conditional::coalesce_lazy::CoalesceLazy;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CoalesceFunc {
    pub(super) signature: Signature,
}

impl Default for CoalesceFunc {
    fn default() -> Self {
        CoalesceFunc::new()
    }
}

impl CoalesceFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CoalesceFunc {
    fn name(&self) -> &str {
        // IMPORTANT: Do not change the name. DataFusion optimizer rules find these functions by name.
        "coalesce"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        // If any of the arguments in coalesce is non-null, the result is non-null
        let nullable = args.arg_fields.iter().all(|f| f.is_nullable());
        let arg_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let return_type = if is_all_null_or_time(&arg_types) {
            try_type_union_resolution(&arg_types)?
                .into_iter()
                .next()
                .ok_or_else(|| plan_datafusion_err!("coalesce must have at least one argument"))?
        } else {
            let Some(dt) = args
                .arg_fields
                .iter()
                .map(|f| f.data_type())
                .find_or_first(|d| !d.is_null())
                .cloned()
            else {
                return plan_err!("coalesce must have at least one argument");
            };
            dt
        };
        let sources = args
            .arg_fields
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>();
        let mut field =
            coerced_type_field(&Field::new(self.name(), return_type, nullable), &sources)?;
        if matches!(
            unwrap_dictionary_and_ree(field.data_type()),
            DataType::Duration(_)
                | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
        ) {
            let fields = args
                .arg_fields
                .iter()
                .map(|f| f.as_ref())
                .zip(args.scalar_arguments.iter().copied());
            match widest_interval_metadata(fields)? {
                Some(interval) => {
                    field
                        .metadata_mut()
                        .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), interval);
                }
                None => {
                    field
                        .metadata_mut()
                        .remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
                }
            }
        }
        Ok(Arc::new(field))
    }

    /// coalesce evaluates to the first value which is not NULL
    ///
    /// Reached when [`Self::simplify`] keeps the call (for example, to avoid
    /// re-evaluating a volatile argument or to preserve or strip field
    /// metadata); evaluates each argument exactly once.
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let return_field = args.return_field;
        let args = args.args;
        // do not accept 0 arguments.
        if args.is_empty() {
            return exec_err!(
                "coalesce was called with {} arguments. It requires at least 1.",
                args.len()
            );
        }
        if let [arg] = args.as_slice() {
            let arg_matches_return = match arg {
                ColumnarValue::Array(array) => {
                    !array.data_type().is_null() && array.data_type() == return_field.data_type()
                }
                ColumnarValue::Scalar(scalar) => {
                    !scalar.data_type().is_null() && scalar.data_type() == *return_field.data_type()
                }
            };
            if arg_matches_return {
                return args.one();
            }
        }
        let return_type = return_field.data_type().clone();

        let mut return_array = args.iter().filter_map(|x| match x {
            ColumnarValue::Array(array) => Some(array.len()),
            _ => None,
        });

        if let Some(size) = return_array.next() {
            // start with nulls as default output
            let mut current_value = new_null_array(&return_type, size);
            let mut remainder = BooleanArray::from(vec![true; size]);

            for arg in args {
                // Fixed[16] and TIME coercion preserve untyped NULL for identity/precision
                // consensus.
                if arg.data_type().is_null() {
                    continue;
                }
                match arg {
                    ColumnarValue::Array(array) => {
                        let array = if array.data_type() == &return_type {
                            array
                        } else {
                            arrow::compute::cast(array.as_ref(), &return_type)?
                        };
                        let to_apply = and(&remainder, &is_not_null(array.as_ref())?)?;
                        current_value = zip(&to_apply, &array, &current_value)?;
                        remainder = and(&remainder, &is_null(&array)?)?;
                    }
                    ColumnarValue::Scalar(value) => {
                        if value.is_null() {
                            continue;
                        } else {
                            let value = if value.data_type() == return_type {
                                value
                            } else {
                                value.cast_to(&return_type)?
                            };
                            let last_value = value.to_scalar()?;
                            current_value = zip(&remainder, &last_value, &current_value)?;
                            break;
                        }
                    }
                }
                if remainder.true_count() == 0 {
                    break;
                }
            }
            Ok(ColumnarValue::Array(current_value))
        } else {
            match args
                .iter()
                .find(|x| matches!(x, ColumnarValue::Scalar(s) if !s.is_null()))
            {
                Some(ColumnarValue::Scalar(value)) => {
                    let value = if value.data_type() == return_type {
                        value.clone()
                    } else {
                        value.cast_to(&return_type)?
                    };
                    Ok(ColumnarValue::Scalar(value))
                }
                Some(value) => Ok(value.clone()),
                None => Ok(ColumnarValue::Scalar(ScalarValue::try_from(&return_type)?)),
            }
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if args.is_empty() {
            return plan_err!("coalesce must have at least one argument");
        }

        if let [arg] = args.as_slice() {
            let (_, arg_field) = arg.to_field(info.schema())?;
            if !arg_field.metadata().is_empty() {
                let scalar_argument = match arg {
                    Expr::Literal(v, _) => Some(v),
                    _ => None,
                };
                let return_field = self.return_field_from_args(ReturnFieldArgs {
                    arg_fields: &[Arc::clone(&arg_field)],
                    scalar_arguments: &[scalar_argument],
                })?;
                if arg_field.metadata() != return_field.metadata() {
                    // Keep `CoalesceFunc` so non-type column metadata (e.g. `comment`,
                    // `PARQUET:field_id`) is stripped as required by `return_field_from_args`.
                    return Ok(ExprSimplifyResult::Original(args));
                }
            }
            return Ok(ExprSimplifyResult::Simplified(args.one()?));
        }

        let arg_fields: Vec<FieldRef> = args
            .iter()
            .map(|arg| arg.to_field(info.schema()).map(|(_, f)| f))
            .collect::<Result<Vec<_>>>()?;
        let scalar_arguments = args
            .iter()
            .map(|arg| match arg {
                Expr::Literal(v, _) => Some(v),
                _ => None,
            })
            .collect::<Vec<_>>();
        let return_field = self.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        })?;
        if !return_field.metadata().is_empty() {
            // Upstream DataFusion 56's `Expr::Case::to_field` drops top-level field
            // metadata (e.g. `arrow.uuid`, `geoarrow.wkb`, `SAIL::spark::interval`,
            // `SAIL::spark::udt`, `sail:time_precision`). Keep `CoalesceFunc` when all
            // later arguments are columns or literals (cheap and cannot fail, same
            // invariant as the volatile path below); otherwise rewrite to `CoalesceLazy`
            // carrying the resolved return metadata so both short-circuit evaluation and
            // top-level metadata are preserved.
            if args
                .get(1..)
                .is_some_and(|rest| rest.iter().all(is_column_or_literal))
            {
                return Ok(ExprSimplifyResult::Original(args));
            }
            let metadata = return_field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            return Ok(ExprSimplifyResult::Simplified(
                CoalesceLazy::call_with_metadata(args, metadata)?,
            ));
        }

        // `coalesce(a, b)` is rewritten to the (lazy, fast)
        // `CASE WHEN a IS NOT NULL THEN a ELSE b END`, which names every argument
        // but the last one twice. A volatile argument named twice is evaluated
        // twice, so the rewrite stops at the first volatile non-final argument
        // and the rest is left to the `invoke_with_args` kernel, which evaluates
        // each argument once. See https://github.com/apache/datafusion/issues/25477
        let (init, last) = args.split_at(args.len() - 1);
        let (prefix, rest) = match init.iter().position(|arg| arg.is_volatile()) {
            None => (init, last[0].clone()),
            // The kernel evaluates every argument eagerly, so an argument
            // after a non-NULL volatile one would still be evaluated (and could
            // fail), unlike Spark's lazy `Coalesce`. Use `CoalesceLazy` for the
            // rest unless every later argument is a column or a literal, which
            // is cheap and cannot fail (this also keeps the plan shape of
            // `coalesce(input_file_name(), '')`).
            Some(i) if !args[i + 1..].iter().all(is_column_or_literal) => {
                if i == 0 {
                    return Ok(ExprSimplifyResult::Simplified(CoalesceLazy::call(args)?));
                }
                (&init[..i], CoalesceLazy::call(args[i..].to_vec())?)
            }
            Some(0) => return Ok(ExprSimplifyResult::Original(args)),
            Some(i) => (
                &init[..i],
                Expr::ScalarFunction(ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::new_from_impl(CoalesceFunc::new())),
                    args[i..].to_vec(),
                )),
            ),
        };

        let return_type = return_field.data_type();
        let cast_if_needed = |expr: Expr| -> Result<Expr> {
            if expr.get_type(info.schema())? == *return_type {
                Ok(expr)
            } else {
                Ok(cast(expr, return_type.clone()))
            }
        };
        let whens = prefix.iter().map(|x| x.clone().is_not_null()).collect();
        let thens = prefix
            .iter()
            .cloned()
            .map(&cast_if_needed)
            .collect::<Result<Vec<_>>>()?;
        let else_expr = cast_if_needed(rest)?;
        Ok(ExprSimplifyResult::Simplified(
            CaseBuilder::new(None, whens, thens, Some(Box::new(else_expr))).end()?,
        ))
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        let [first, rest @ ..] = args else {
            return None;
        };
        Some((vec![first], rest.iter().collect()))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return exec_err!("coalesce must have at least one argument");
        }

        // DataFusion inserts casts before deriving the return field. Preserve
        // untyped NULL here so it cannot become a typed fixed[16] UUID veto,
        // and preserve untyped NULL / mixed-unit TIME inputs so precision
        // metadata is widened accurately before casting.
        if is_all_null_or_fixed16(arg_types) || is_all_null_or_time(arg_types) {
            return Ok(arg_types.to_vec());
        }
        let mut coerced = try_type_union_resolution(arg_types)?;
        if let Some(common) = coerced.first()
            && common.is_nested()
        {
            let sources = arg_types.iter().collect::<Vec<_>>();
            let resolved = coerce_nested_type(common.clone(), &sources)?;
            coerced.fill(resolved);
        }
        Ok(coerced)
    }
}

fn is_all_null_or_fixed16(arg_types: &[DataType]) -> bool {
    arg_types.contains(&DataType::FixedSizeBinary(16))
        && arg_types
            .iter()
            .all(|t| matches!(t, DataType::Null | DataType::FixedSizeBinary(16)))
}

fn is_all_null_or_time(arg_types: &[DataType]) -> bool {
    arg_types
        .iter()
        .any(|t| matches!(t, DataType::Time32(_) | DataType::Time64(_)))
        && arg_types.iter().all(|t| {
            matches!(
                t,
                DataType::Null | DataType::Time32(_) | DataType::Time64(_)
            )
        })
}

fn align_columnar_to_type(value: ColumnarValue, target_type: &DataType) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => {
            if array.data_type() == target_type {
                Ok(ColumnarValue::Array(array))
            } else if array.data_type().is_null() {
                Ok(ColumnarValue::Array(new_null_array(
                    target_type,
                    array.len(),
                )))
            } else {
                Ok(ColumnarValue::Array(arrow::compute::cast(
                    array.as_ref(),
                    target_type,
                )?))
            }
        }
        ColumnarValue::Scalar(scalar) => {
            if &scalar.data_type() == target_type {
                Ok(ColumnarValue::Scalar(scalar))
            } else if scalar.is_null() {
                Ok(ColumnarValue::Scalar(ScalarValue::try_new_null(
                    target_type,
                )?))
            } else {
                Ok(ColumnarValue::Scalar(scalar.cast_to(target_type)?))
            }
        }
    }
}

fn resolve_greatest_least_type(name: &str, arg_types: &[DataType]) -> Result<DataType> {
    let Some((first, rest)) = arg_types.split_first() else {
        return plan_err!("{name} was called without any arguments. It requires at least 1.");
    };
    let mut common = first.clone();
    for dt in rest {
        let Some(next) = comparison_coercion(&common, dt) else {
            return plan_err!("Cannot find a common type for arguments to {name}");
        };
        common = next;
    }
    if common.is_nested() {
        let sources = arg_types.iter().collect::<Vec<_>>();
        common = coerce_nested_type(common, &sources)?;
    }
    Ok(common)
}

fn coerce_greatest_least_types(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    let common = resolve_greatest_least_type(name, arg_types)?;
    if is_all_null_or_fixed16(arg_types) || is_all_null_or_time(arg_types) {
        return Ok(arg_types.to_vec());
    }
    Ok(vec![common; arg_types.len()])
}

fn greatest_least_return_field(name: &str, args: ReturnFieldArgs) -> Result<FieldRef> {
    let arg_types = args
        .arg_fields
        .iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();
    let common = resolve_greatest_least_type(name, &arg_types)?;
    let sources = args
        .arg_fields
        .iter()
        .map(AsRef::as_ref)
        .collect::<Vec<_>>();
    let mut field = coerced_type_field(&Field::new(name, common, true), &sources)?;
    if matches!(
        unwrap_dictionary_and_ree(field.data_type()),
        DataType::Duration(_) | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
    ) {
        let fields = args
            .arg_fields
            .iter()
            .map(|f| f.as_ref())
            .zip(args.scalar_arguments.iter().copied());
        match widest_interval_metadata(fields)? {
            Some(interval) => {
                field
                    .metadata_mut()
                    .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), interval);
            }
            None => {
                field
                    .metadata_mut()
                    .remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
            }
        }
    }
    Ok(Arc::new(field))
}

fn invoke_greatest_least(
    delegate: &impl ScalarUDFImpl,
    args: ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let target_type = args.return_field.data_type().clone();
    if args.args.iter().all(|a| a.data_type() == target_type) {
        return delegate.invoke_with_args(args);
    }
    let aligned_args = args
        .args
        .into_iter()
        .map(|arg| align_columnar_to_type(arg, &target_type))
        .collect::<Result<Vec<_>>>()?;
    let arg_fields = args
        .arg_fields
        .into_iter()
        .map(|f| Arc::new(f.as_ref().clone().with_data_type(target_type.clone())))
        .collect();
    delegate.invoke_with_args(ScalarFunctionArgs {
        args: aligned_args,
        arg_fields,
        number_rows: args.number_rows,
        return_field: args.return_field,
        config_options: args.config_options,
    })
}

/// Spark-compatible `greatest` delegating to DataFusion's `GreatestFunc` while preserving
/// logical-type metadata (including widened `sail:time_precision`, interval qualifiers, and UUID
/// consensus) and supporting cross-unit `TIME` coercion.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkGreatest {
    delegate: GreatestFunc,
}

impl Default for SparkGreatest {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkGreatest {
    pub fn new() -> Self {
        Self {
            delegate: GreatestFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkGreatest {
    fn name(&self) -> &str {
        self.delegate.name()
    }

    fn signature(&self) -> &Signature {
        self.delegate.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        greatest_least_return_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_greatest_least(&self.delegate, args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

/// Spark-compatible `least` delegating to DataFusion's `LeastFunc` while preserving logical-type
/// metadata (including widened `sail:time_precision`, interval qualifiers, and UUID consensus) and
/// supporting cross-unit `TIME` coercion.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkLeast {
    delegate: LeastFunc,
}

impl Default for SparkLeast {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkLeast {
    pub fn new() -> Self {
        Self {
            delegate: LeastFunc::new(),
        }
    }
}

impl ScalarUDFImpl for SparkLeast {
    fn name(&self) -> &str {
        self.delegate.name()
    }

    fn signature(&self) -> &Signature {
        self.delegate.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        greatest_least_return_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_greatest_least(&self.delegate, args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_greatest_least_types(self.name(), arg_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

/// Spark-compatible `nullif` delegating to DataFusion's `NullIfFunc` while preserving argument
/// 0's logical-type metadata (e.g. `NULLIF(TIME(p1), TIME(p2)) -> TIME(p1)`) and widening
/// mismatched `TIME` comparison units cleanly at execution time.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkNullIf {
    delegate: NullIfFunc,
    signature: Signature,
}

impl Default for SparkNullIf {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkNullIf {
    pub fn new() -> Self {
        Self {
            delegate: NullIfFunc::new(),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkNullIf {
    fn name(&self) -> &str {
        self.delegate.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [lhs, _rhs] = take_function_args(self.name(), args.arg_fields)?;
        Ok(Arc::new(field_with_type_metadata(
            self.name(),
            lhs.as_ref(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [lhs, rhs] = take_function_args(self.name(), &args.args)?;
        let lhs_dt = lhs.data_type();
        let rhs_dt = rhs.data_type();
        let return_dt = args.return_field.data_type().clone();
        if lhs_dt == rhs_dt && lhs_dt == return_dt {
            return self.delegate.invoke_with_args(args);
        }
        let cmp_dt = comparison_coercion(&lhs_dt, &rhs_dt).ok_or_else(|| {
            exec_datafusion_err!(
                "Cannot find a common type for arguments to {}: {lhs_dt} and {rhs_dt}",
                self.name()
            )
        })?;
        let [lhs, rhs] = take_function_args(self.name(), args.args)?;
        let lhs_cmp = align_columnar_to_type(lhs, &cmp_dt)?;
        let rhs_cmp = align_columnar_to_type(rhs, &cmp_dt)?;
        let arg_fields = args
            .arg_fields
            .into_iter()
            .map(|f| Arc::new(f.as_ref().clone().with_data_type(cmp_dt.clone())))
            .collect();
        let cmp_return_field = Arc::new(args.return_field.as_ref().clone().with_data_type(cmp_dt));
        let result = self.delegate.invoke_with_args(ScalarFunctionArgs {
            args: vec![lhs_cmp, rhs_cmp],
            arg_fields,
            number_rows: args.number_rows,
            return_field: cmp_return_field,
            config_options: args.config_options,
        })?;
        align_columnar_to_type(result, &return_dt)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [lhs, rhs] = take_function_args(self.name(), arg_types)?;
        if matches!(lhs, DataType::Time32(_) | DataType::Time64(_))
            && matches!(
                rhs,
                DataType::Null | DataType::Time32(_) | DataType::Time64(_)
            )
        {
            return Ok(vec![lhs.clone(), rhs.clone()]);
        }
        if lhs.is_null() && rhs.is_null() {
            return Ok(vec![DataType::Utf8View, DataType::Utf8View]);
        }
        let Some(common) = comparison_coercion(lhs, rhs) else {
            return plan_err!(
                "Cannot find a common type for arguments to {}: {lhs} and {rhs}",
                self.name()
            );
        };
        let common = if common.is_nested() {
            coerce_nested_type(common, &[lhs, rhs])?
        } else {
            common
        };
        Ok(vec![common.clone(), common])
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

// See `CoalesceFunc::simplify`.
fn is_column_or_literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_) | Expr::Literal(..))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray,
    };
    use datafusion::arrow::datatypes::DataType;
    use datafusion::dataframe::DataFrame;
    use datafusion::prelude::SessionContext;
    use datafusion_common::{Result, ScalarValue};
    use datafusion_expr::{Expr, ScalarUDF, cast, col, lit, when};

    use super::CoalesceFunc;
    use crate::scalar::math::random::Random;
    use crate::scalar::misc::raise_error::RaiseError;

    // The result keeps only the type metadata of the arguments; see `coerced_type_field`.
    #[test]
    fn coalesce_return_field_keeps_only_type_metadata() -> Result<()> {
        use datafusion::arrow::datatypes::Field;
        use datafusion_expr::{ReturnFieldArgs, ScalarUDFImpl};

        let a = Arc::new(Field::new("a", DataType::Int32, true).with_metadata(
            std::collections::HashMap::from([
                ("ARROW:extension:name".to_string(), "ext.type".to_string()),
                ("SPARK::metadata::json".to_string(), "{}".to_string()),
            ]),
        ));
        let b = Arc::new(Field::new("b", DataType::Int32, true).with_metadata(
            std::collections::HashMap::from([("PARQUET:field_id".to_string(), "2".to_string())]),
        ));
        let field = CoalesceFunc::new().return_field_from_args(ReturnFieldArgs {
            arg_fields: &[a, b],
            scalar_arguments: &[None, None],
        })?;
        let keys = field
            .metadata()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(keys, vec!["ARROW:extension:name"]);
        Ok(())
    }

    #[test]
    fn coalesce_uuid_requires_typed_input_consensus() -> Result<()> {
        use arrow::datatypes::Field;
        use datafusion_expr::{
            HigherOrderReturnFieldArgs, HigherOrderUDFImpl, ReturnFieldArgs, ScalarUDFImpl,
            ValueOrLambda,
        };
        use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY, is_uuid_field};

        use crate::scalar::conditional::coalesce_lazy::CoalesceLazy;

        let uuid = Arc::new(
            Field::new("u", DataType::FixedSizeBinary(16), true).with_metadata(
                std::collections::HashMap::from([(
                    UUID_METADATA_KEY.to_string(),
                    UUID_EXTENSION_NAME.to_string(),
                )]),
            ),
        );
        let fixed = Arc::new(Field::new("f", DataType::FixedSizeBinary(16), true));
        let null = Arc::new(Field::new("null", DataType::Null, true));
        let typed_null = ScalarValue::FixedSizeBinary(16, None);
        for (other, scalar, expected) in [
            (Arc::clone(&uuid), None, true),
            (Arc::clone(&uuid), Some(&typed_null), true),
            (null, Some(&ScalarValue::Null), true),
            (Arc::clone(&fixed), None, false),
            (fixed, Some(&typed_null), false),
        ] {
            for reverse in [false, true] {
                let mut fields = [Arc::clone(&uuid), Arc::clone(&other)];
                let mut scalars = [None, scalar];
                if reverse {
                    fields.reverse();
                    scalars.reverse();
                }
                let field = CoalesceFunc::new().return_field_from_args(ReturnFieldArgs {
                    arg_fields: &fields,
                    scalar_arguments: &scalars,
                })?;
                assert_eq!(field.data_type(), &DataType::FixedSizeBinary(16));
                assert!(field.is_nullable());
                assert_eq!(is_uuid_field(&field), expected);
                assert_eq!(field.metadata().len(), usize::from(expected));
                let lazy_udf = if field.metadata().is_empty() {
                    CoalesceLazy::new()
                } else {
                    CoalesceLazy::with_metadata(
                        field
                            .metadata()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    )
                };
                let lazy = lazy_udf.return_field_from_args(HigherOrderReturnFieldArgs {
                    arg_fields: &[
                        ValueOrLambda::Value(Arc::clone(&fields[0])),
                        ValueOrLambda::Lambda(Arc::clone(&fields[1])),
                    ],
                    scalar_arguments: &scalars,
                })?;
                assert_eq!(field, lazy);
                let stripped_lambda = Arc::new(Field::new(
                    fields[1].name(),
                    fields[1].data_type().clone(),
                    fields[1].is_nullable(),
                ));
                let lazy_logical = lazy_udf.return_field_from_args(HigherOrderReturnFieldArgs {
                    arg_fields: &[
                        ValueOrLambda::Value(Arc::clone(&fields[0])),
                        ValueOrLambda::Lambda(stripped_lambda),
                    ],
                    scalar_arguments: &scalars,
                })?;
                assert_eq!(lazy_logical, lazy);
            }
        }
        // A stale marker on a different physical type must never survive.
        let binary = Arc::new(uuid.as_ref().clone().with_data_type(DataType::Binary));
        let field = CoalesceFunc::new().return_field_from_args(ReturnFieldArgs {
            arg_fields: &[binary],
            scalar_arguments: &[None],
        })?;
        assert!(!field.metadata().contains_key(UUID_METADATA_KEY));
        Ok(())
    }

    #[test]
    fn coalesce_only_removes_uuid_extension_parameters() -> Result<()> {
        use arrow::datatypes::Field;
        use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
        use datafusion_expr::{ReturnFieldArgs, ScalarUDFImpl};
        use sail_common_datafusion::uuid::UUID_EXTENSION_NAME;

        for name in [UUID_EXTENSION_NAME, "other.extension", "parquet.variant"] {
            let typed = Arc::new(
                Field::new("typed", DataType::FixedSizeBinary(16), true).with_metadata([
                    (EXTENSION_TYPE_NAME_KEY.to_owned(), name.to_owned()),
                    (EXTENSION_TYPE_METADATA_KEY.to_owned(), String::new()),
                ]),
            );
            let fixed = Arc::new(Field::new("fixed", DataType::FixedSizeBinary(16), true));
            for fields in [
                [typed.clone(), fixed.clone()],
                [fixed.clone(), typed.clone()],
            ] {
                let result = CoalesceFunc::new().return_field_from_args(ReturnFieldArgs {
                    arg_fields: &fields,
                    scalar_arguments: &[None, None],
                })?;
                if name == UUID_EXTENSION_NAME {
                    assert!(result.metadata().is_empty());
                } else {
                    assert_eq!(result.metadata(), typed.metadata());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn coalesce_fixed_null_coercion_preserves_untyped_null() -> Result<()> {
        use datafusion_expr::ScalarUDFImpl;

        let function = CoalesceFunc::new();
        for types in [
            vec![DataType::Null, DataType::FixedSizeBinary(16)],
            vec![DataType::FixedSizeBinary(16), DataType::Null],
            vec![DataType::FixedSizeBinary(16)],
            vec![DataType::FixedSizeBinary(16); 2],
            vec![
                DataType::Null,
                DataType::FixedSizeBinary(16),
                DataType::Null,
                DataType::FixedSizeBinary(16),
            ],
        ] {
            assert_eq!(function.coerce_types(&types)?, types);
        }
        // Mixed binary inputs still delegate to upstream union resolution.
        // Its category check currently rejects them before binary widening.
        for types in [
            vec![DataType::FixedSizeBinary(16), DataType::Binary],
            vec![
                DataType::Null,
                DataType::FixedSizeBinary(16),
                DataType::Binary,
            ],
            vec![
                DataType::Binary,
                DataType::FixedSizeBinary(16),
                DataType::Null,
            ],
        ] {
            assert_eq!(
                function.coerce_types(&types).map_err(|e| e.to_string()),
                datafusion_expr::binary::try_type_union_resolution(&types)
                    .map_err(|e| e.to_string())
            );
        }
        assert_eq!(
            function.coerce_types(&[DataType::Null, DataType::Null])?,
            vec![DataType::Null; 2]
        );
        assert_eq!(
            function.coerce_types(&[DataType::Null, DataType::Int64])?,
            vec![DataType::Int64; 2]
        );
        Ok(())
    }

    #[test]
    fn coalesce_fixed_null_kernel_uses_return_type() -> Result<()> {
        use arrow::array::{FixedSizeBinaryArray, NullArray};
        use arrow::datatypes::Field;
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};

        let fixed = Arc::new(Field::new("v", DataType::FixedSizeBinary(16), true));
        let value = [0x5a; 16];
        let array = Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(value.as_slice()), None].into_iter(),
            16,
        )?) as ArrayRef;
        for reverse in [false, true] {
            for null in [
                ColumnarValue::Scalar(ScalarValue::Null),
                ColumnarValue::Array(Arc::new(NullArray::new(2))),
            ] {
                let mut args = vec![null, ColumnarValue::Array(Arc::clone(&array))];
                if reverse {
                    args.reverse();
                }
                let arg_fields = args
                    .iter()
                    .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
                    .collect();
                let result = CoalesceFunc::new()
                    .invoke_with_args(ScalarFunctionArgs {
                        args,
                        arg_fields,
                        number_rows: 2,
                        return_field: Arc::clone(&fixed),
                        config_options: Arc::new(ConfigOptions::default()),
                    })?
                    .into_array(2)?;
                assert_eq!(result.as_ref(), array.as_ref());
            }
            let mut args = vec![
                ColumnarValue::Scalar(ScalarValue::Null),
                ColumnarValue::Scalar(ScalarValue::FixedSizeBinary(16, None)),
            ];
            if reverse {
                args.reverse();
            }
            let arg_fields = args
                .iter()
                .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
                .collect();
            let result = CoalesceFunc::new().invoke_with_args(ScalarFunctionArgs {
                args,
                arg_fields,
                number_rows: 1,
                return_field: Arc::clone(&fixed),
                config_options: Arc::new(ConfigOptions::default()),
            })?;
            assert!(matches!(
                result,
                ColumnarValue::Scalar(ScalarValue::FixedSizeBinary(16, None))
            ));
        }
        Ok(())
    }

    #[test]
    fn coalesce_lazy_fixed_untyped_null_arguments() -> Result<()> {
        use arrow::array::{FixedSizeBinaryArray, NullArray};
        use arrow::datatypes::{Field, FieldRef};
        use datafusion::physical_expr::expressions::{Column, Literal};
        use datafusion_common::config::ConfigOptions;
        use datafusion_expr::{
            ColumnarValue, HigherOrderFunctionArgs, HigherOrderUDFImpl, LambdaArgument,
            ValueOrLambda,
        };

        use crate::scalar::conditional::coalesce_lazy::CoalesceLazy;

        let fixed_array = |values: [Option<[u8; 16]>; 4]| -> Result<ArrayRef> {
            Ok(Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), 16)?,
            ))
        };
        let captured = |array: ArrayRef| -> Result<(LambdaArgument, FieldRef)> {
            let field = Arc::new(Field::new("capture", array.data_type().clone(), true));
            let captures = RecordBatch::try_from_iter([("capture", array)])?;
            Ok((
                LambdaArgument::new(
                    vec![Arc::new(Field::new("unused", DataType::Null, true))],
                    Arc::new(Column::new("capture", 0)),
                    Some(captures),
                    &[],
                ),
                field,
            ))
        };
        let invoke = |first: ArrayRef,
                      lambdas: Vec<(LambdaArgument, FieldRef)>|
         -> Result<ArrayRef> {
            let mut fields = vec![ValueOrLambda::Value(Arc::new(Field::new(
                "first",
                first.data_type().clone(),
                true,
            )))];
            let mut args = vec![ValueOrLambda::Value(ColumnarValue::Array(first))];
            for (lambda, field) in lambdas {
                args.push(ValueOrLambda::Lambda(lambda));
                fields.push(ValueOrLambda::Lambda(field));
            }
            CoalesceLazy::new()
                .invoke_with_args(HigherOrderFunctionArgs {
                    args,
                    arg_fields: fields,
                    number_rows: 4,
                    return_field: Arc::new(Field::new("v", DataType::FixedSizeBinary(16), true)),
                    config_options: Arc::new(ConfigOptions::default()),
                })?
                .into_array(4)
        };
        let null = Arc::new(NullArray::new(4)) as ArrayRef;
        let fallback = fixed_array([Some([1; 16]), Some([2; 16]), None, Some([4; 16])])?;
        // An untyped NullArray first argument must be cast before interleaving.
        let result = invoke(Arc::clone(&null), vec![captured(Arc::clone(&fallback))?])?;
        assert_eq!(result.as_ref(), fallback.as_ref());

        for null_lambda in [
            captured(Arc::clone(&null))?,
            (
                LambdaArgument::new(
                    vec![Arc::new(Field::new("unused", DataType::Null, true))],
                    Arc::new(Literal::new(ScalarValue::Null)),
                    None,
                    &[],
                ),
                Arc::new(Field::new("null", DataType::Null, true)),
            ),
        ] {
            // Both captured NullArray and scalar NULL bodies leave all rows pending.
            let result = invoke(
                Arc::clone(&null),
                vec![null_lambda.clone(), captured(Arc::clone(&fallback))?],
            )?;
            assert_eq!(result.as_ref(), fallback.as_ref());

            // The same NULL bodies run only for rows 1 and 2. The fixed fallback
            // must gather those captured rows, preserving row 2's final NULL.
            let first = fixed_array([Some([9; 16]), None, None, Some([8; 16])])?;
            let result = invoke(first, vec![null_lambda, captured(Arc::clone(&fallback))?])?;
            let expected = fixed_array([Some([9; 16]), Some([2; 16]), None, Some([8; 16])])?;
            assert_eq!(result.as_ref(), expected.as_ref());
        }
        Ok(())
    }

    #[test]
    fn coalesce_interval_metadata_still_uses_scalar_nulls()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        use arrow::datatypes::{Field, IntervalUnit};
        use datafusion_expr::{ReturnFieldArgs, ScalarUDFImpl};
        use sail_common::spec::{
            IntervalFieldType, IntervalUnit as SparkIntervalUnit, SAIL_SPARK_INTERVAL_METADATA_KEY,
            SparkIntervalMetadata,
        };

        let year = SparkIntervalMetadata::try_new(
            SparkIntervalUnit::YearMonth,
            Some(IntervalFieldType::Year),
            Some(IntervalFieldType::Year),
        )?
        .ok_or_else(|| datafusion_common::internal_datafusion_err!("expected interval metadata"))?
        .to_json()?;
        let plain = Field::new("i", DataType::Interval(IntervalUnit::YearMonth), true);
        let qualified = Arc::new(
            plain
                .clone()
                .with_metadata(std::collections::HashMap::from([(
                    SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    year.clone(),
                )])),
        );
        let null = ScalarValue::IntervalYearMonth(None);
        for (scalar, expected) in [(Some(&null), Some(&year)), (None, None)] {
            let field = CoalesceFunc::new().return_field_from_args(ReturnFieldArgs {
                arg_fields: &[Arc::clone(&qualified), Arc::new(plain.clone())],
                scalar_arguments: &[None, scalar],
            })?;
            assert_eq!(
                field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY),
                expected
            );
        }
        Ok(())
    }

    fn coalesce(args: Vec<Expr>) -> Expr {
        ScalarUDF::from(CoalesceFunc::new()).call(args)
    }

    fn rand() -> Expr {
        ScalarUDF::from(Random::new()).call(vec![])
    }

    fn raise_error(message: Expr) -> Expr {
        cast(
            ScalarUDF::from(RaiseError::new()).call(vec![message]),
            DataType::Float64,
        )
    }

    fn table(columns: Vec<(&str, ArrayRef)>) -> Result<DataFrame> {
        let batch = RecordBatch::try_from_iter(columns)?;
        SessionContext::new().read_batch(batch)
    }

    fn nullable_doubles() -> Result<DataFrame> {
        table(vec![(
            "a",
            Arc::new(Float64Array::from(vec![None, Some(1.0)])) as ArrayRef,
        )])
    }

    /// Each probe: (name, dataframe with a single output column `v`).
    fn probes() -> Result<Vec<(&'static str, DataFrame)>> {
        let three = table(vec![(
            "m",
            Arc::new(StringArray::from(vec!["boom"; 3])) as ArrayRef,
        )])?;
        let many = table(vec![(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10_000)) as ArrayRef,
        )])?;
        let sometimes_null =
            when(rand().lt(lit(0.5)), lit(ScalarValue::Int64(None))).otherwise(lit(1_i64))?;
        Ok(vec![
            // Volatile first argument that is never null: later arguments
            // must not be evaluated, so the error is never raised.
            (
                "volatile_first_literal_error",
                three.clone().select(vec![
                    coalesce(vec![rand(), raise_error(lit("boom"))]).alias("v"),
                ])?,
            ),
            // The error message comes from a column.
            (
                "volatile_first_column_error",
                three.select(vec![
                    coalesce(vec![rand(), raise_error(col("m"))]).alias("v"),
                ])?,
            ),
            // Volatile argument in the middle: only the rest after the
            // non-volatile prefix stays a `coalesce` call.
            (
                "volatile_middle_error",
                nullable_doubles()?.select(vec![
                    coalesce(vec![col("a"), rand(), raise_error(lit("boom"))]).alias("v"),
                ])?,
            ),
            // Volatile last argument: only evaluated where `a` is null.
            (
                "volatile_last",
                nullable_doubles()?.select(vec![coalesce(vec![col("a"), rand()]).alias("v")])?,
            ),
            // A volatile, sometimes-null first argument must be evaluated once:
            // the result is never null when the last argument is non-null.
            (
                "volatile_sometimes_null",
                many.select(vec![coalesce(vec![sometimes_null, lit(2_i64)]).alias("v")])?,
            ),
        ])
    }

    /// Spark semantics: every probe succeeds and `v` is never null.
    async fn null_count(df: DataFrame) -> Result<usize> {
        let batches = df.collect().await?;
        Ok(batches.iter().map(|b| b.column(0).null_count()).sum())
    }

    /// Later arguments of the lazy path are evaluated on the rows that are
    /// still NULL, and each row takes the first non-NULL value.
    #[tokio::test]
    async fn coalesce_lazy_takes_the_first_non_null_value() -> Result<()> {
        let x = || col("x");
        let df = table(vec![(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
        )])?
        .select(vec![
            coalesce(vec![
                // Volatile, and NULL where x % 3 = 0.
                when(
                    rand().lt(lit(2.0)).and((x() % lit(3_i64)).eq(lit(0_i64))),
                    lit(ScalarValue::Int64(None)),
                )
                .otherwise(x())?,
                // NULL where x % 2 = 0.
                when(
                    (x() % lit(2_i64)).eq(lit(0_i64)),
                    lit(ScalarValue::Int64(None)),
                )
                .otherwise(x() * lit(10_i64))?,
                x() * lit(100_i64),
            ])
            .alias("v"),
        ])?;
        let plan = df
            .clone()
            .into_optimized_plan()?
            .display_indent()
            .to_string();
        assert!(plan.contains("coalesce_lazy"), "{plan}");
        let batches = df.collect().await?;
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|array| array.iter().collect::<Vec<_>>())
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        let expected = (0..10_i64)
            .map(|x| match (x % 3, x % 2) {
                (0, 0) => Some(x * 100),
                (0, _) => Some(x * 10),
                _ => Some(x),
            })
            .collect::<Vec<_>>();
        assert_eq!(values, expected);
        Ok(())
    }

    /// When the first argument is NULL on every row, the next argument is
    /// evaluated on the whole batch.
    #[tokio::test]
    async fn coalesce_lazy_first_argument_null_on_every_row() -> Result<()> {
        let df = table(vec![(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
        )])?
        .select(vec![
            coalesce(vec![
                when(rand().lt(lit(2.0)), lit(ScalarValue::Int64(None))).end()?,
                col("x") * lit(10_i64),
            ])
            .alias("v"),
        ])?;
        let plan = df
            .clone()
            .into_optimized_plan()?
            .display_indent()
            .to_string();
        assert!(plan.contains("coalesce_lazy"), "{plan}");
        let batches = df.collect().await?;
        let values = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|array| array.iter().collect::<Vec<_>>())
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            (0..10_i64).map(|x| Some(x * 10)).collect::<Vec<_>>()
        );
        Ok(())
    }

    async fn collect_int64(df: DataFrame) -> Result<Vec<Option<i64>>> {
        let plan = df
            .clone()
            .into_optimized_plan()?
            .display_indent()
            .to_string();
        assert!(plan.contains("coalesce_lazy"), "{plan}");
        let batches = df.collect().await?;
        Ok(batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .map(|array| array.iter().collect::<Vec<_>>())
                    .unwrap_or_default()
            })
            .collect())
    }

    /// Covers a lazy argument evaluated on every row whose body uses no
    /// columns, an all-rows argument followed by a partial one, and rows that
    /// stay NULL after every argument.
    #[tokio::test]
    async fn coalesce_lazy_mixed_pending_rows_and_trailing_nulls() -> Result<()> {
        let x = || col("x");
        let null = || lit(ScalarValue::Int64(None));
        let df = table(vec![(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
        )])?
        .select(vec![
            coalesce(vec![
                // NULL on every row.
                when(rand().lt(lit(2.0)), null()).end()?,
                // Evaluated on every row, uses no columns, NULL on every row.
                when(rand().lt(lit(2.0)), null()).end()?,
                // Evaluated on every row; NULL where x is even.
                when((x() % lit(2_i64)).eq(lit(0_i64)), null()).otherwise(x() * lit(10_i64))?,
                // Evaluated on the even rows; NULL where x % 3 = 0.
                when((x() % lit(3_i64)).eq(lit(0_i64)), null()).otherwise(x() * lit(100_i64))?,
            ])
            .alias("v"),
        ])?;
        let expected = (0..10_i64)
            .map(|x| match (x % 2, x % 3) {
                (1, _) => Some(x * 10),
                (_, 0) => None,
                _ => Some(x * 100),
            })
            .collect::<Vec<_>>();
        assert_eq!(collect_int64(df).await?, expected);
        Ok(())
    }

    /// The lazy path with a struct return type.
    #[tokio::test]
    async fn coalesce_lazy_struct_values() -> Result<()> {
        use datafusion::functions::core::expr_fn::{get_field, named_struct};

        let x = || col("x");
        let df = table(vec![(
            "x",
            Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
        )])?
        .select(vec![
            get_field(
                coalesce(vec![
                    when(
                        rand().lt(lit(2.0)).and((x() % lit(2_i64)).eq(lit(0_i64))),
                        lit(ScalarValue::Null),
                    )
                    .otherwise(named_struct(vec![lit("a"), x()]))?,
                    named_struct(vec![lit("a"), x() * lit(10_i64)]),
                ]),
                "a",
            )
            .alias("v"),
        ])?;
        let expected = (0..10_i64)
            .map(|x| Some(if x % 2 == 0 { x * 10 } else { x }))
            .collect::<Vec<_>>();
        assert_eq!(collect_int64(df).await?, expected);
        Ok(())
    }

    /// Like Spark's `Coalesce`, arguments are evaluated lazily and at most
    /// once per row, also when an argument is volatile.
    #[tokio::test]
    async fn coalesce_volatile_arguments_follow_spark_semantics() -> Result<()> {
        let mut failures = vec![];
        for (name, df) in probes()? {
            match null_count(df).await {
                Ok(0) => {}
                Ok(n) => failures.push(format!("{name}: {n} null results")),
                Err(e) => failures.push(format!("{name}: {e}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    }

    #[test]
    fn coalesce_simplify_preserves_and_strips_field_metadata() -> Result<()> {
        use std::collections::HashMap;

        use arrow::datatypes::Field;
        use datafusion_common::{DFSchema, internal_err};
        use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
        use datafusion_expr::{ExprSchemable, ScalarUDFImpl};
        use sail_common_datafusion::uuid::{UUID_EXTENSION_NAME, UUID_METADATA_KEY};

        let comment_field = Field::new("commented", DataType::Int32, true)
            .with_metadata(HashMap::from([("comment".to_string(), "note".to_string())]));
        let plain_field = Field::new("plain", DataType::Int32, true);
        let uuid_field =
            Field::new("uuid", DataType::FixedSizeBinary(16), true).with_metadata(HashMap::from([
                (
                    UUID_METADATA_KEY.to_string(),
                    UUID_EXTENSION_NAME.to_string(),
                ),
            ]));
        let uuid_commented_field =
            Field::new("uuid_commented", DataType::FixedSizeBinary(16), true).with_metadata(
                HashMap::from([
                    (
                        UUID_METADATA_KEY.to_string(),
                        UUID_EXTENSION_NAME.to_string(),
                    ),
                    ("comment".to_string(), "note".to_string()),
                ]),
            );
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![comment_field, plain_field, uuid_field, uuid_commented_field].into(),
            HashMap::new(),
        )?);
        let info = SimplifyContext::builder()
            .with_schema(Arc::clone(&schema))
            .build();
        let func = CoalesceFunc::new();

        // 1-arg with non-type column metadata stays Original so column metadata is stripped.
        let result = func.simplify(vec![col("commented")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Original(args) if args == vec![col("commented")]
        ));

        // 1-arg with both type and column metadata stays Original so column metadata is stripped.
        let result = func.simplify(vec![col("uuid_commented")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Original(args) if args == vec![col("uuid_commented")]
        ));

        // 1-arg without non-type metadata simplifies to the bare column.
        let result = func.simplify(vec![col("plain")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Simplified(expr) if expr == col("plain")
        ));
        let result = func.simplify(vec![col("uuid")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Simplified(expr) if expr == col("uuid")
        ));

        // Multi-arg with top-level type metadata and column/literal fallbacks stays Original
        // instead of rewriting to Case (which drops top-level metadata).
        let result = func.simplify(vec![col("uuid"), col("uuid")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Original(args) if args == vec![col("uuid"), col("uuid")]
        ));

        // Multi-arg with top-level type metadata and a non-column/literal fallback simplifies
        // to `CoalesceLazy` carrying return metadata so both lazy short-circuit evaluation
        // and top-level metadata (`arrow.uuid`) are preserved.
        let nested = coalesce(vec![col("uuid"), col("uuid")]);
        let result = func.simplify(vec![col("uuid"), nested], &info)?;
        let ExprSimplifyResult::Simplified(expr) = result else {
            return internal_err!("expected CoalesceLazy simplification");
        };
        assert!(matches!(expr, Expr::HigherOrderFunction(_)));
        let (_, field) = expr.to_field(schema.as_ref())?;
        assert_eq!(
            field.metadata().get(UUID_METADATA_KEY).map(String::as_str),
            Some(UUID_EXTENSION_NAME)
        );

        // Multi-arg without top-level metadata still simplifies to Case.
        let result = func.simplify(vec![col("plain"), col("plain")], &info)?;
        assert!(matches!(
            result,
            ExprSimplifyResult::Simplified(Expr::Case(_))
        ));

        // Multi-arg with only non-type column metadata simplifies to Case (which strips it).
        let result = func.simplify(vec![col("commented"), col("commented")], &info)?;
        let ExprSimplifyResult::Simplified(expr) = result else {
            return internal_err!("expected Case simplification");
        };
        assert!(matches!(expr, Expr::Case(_)));
        let (_, field) = expr.to_field(schema.as_ref())?;
        assert!(field.metadata().is_empty());

        Ok(())
    }
}
