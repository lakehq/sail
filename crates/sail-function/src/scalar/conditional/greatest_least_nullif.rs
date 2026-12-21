// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, new_empty_array, new_null_array};
use arrow::compute::cast_with_options;
use arrow::compute::kernels::nullif::nullif;
use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion_common::config::ConfigOptions;
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::nested_struct::{cast_column, requires_nested_struct_cast};
use datafusion_common::utils::take_function_args;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_functions::core::greatest::GreatestFunc;
use datafusion_functions::core::least::LeastFunc;
use datafusion_functions::core::nullif::NullIfFunc;
use datafusion_physical_expr_common::datum::compare_with_eq;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::array::transform::{
    can_relabel_zero_copy, equals_datatype_aligned, relabel_array,
};
use sail_common_datafusion::data_type::{
    has_stacked_encoding, unpacked_values_nullable, unwrap_dictionary_and_ree,
    widen_ree_values_nullable,
};
use sail_common_datafusion::metadata::{
    SAIL_TIME_PRECISION_METADATA_KEY, coerce_nested_type,
    coerce_type_field_preserving_nested_metadata, coerced_type_field, field_time_precision,
    field_with_time_precision, field_with_type_metadata, widest_interval_metadata,
};
use sail_common_datafusion::session::time_zone::SparkSessionTimeZone;
use sail_common_datafusion::type_coercion::binary_type_coercion::{
    comparison_coercion, comparison_coercion_with_session_timezone, sanitize_coerced_type,
};
use sail_common_datafusion::utils::scalar::scalar_from_array;

use crate::scalar::conditional::coalesce::{is_all_null_or_fixed16, is_all_null_or_time};
use crate::scalar::datetime::lower_cast::{
    is_session_timezone_sensitive_cast, requires_encoded_struct_container_cast,
};
use crate::scalar::datetime::timestamp_cast::ContainerTemporalCast;
use crate::scalar::datetime::utils::common::unpack_if_encoded;

fn can_zero_copy_relabel(src: &DataType, target: &DataType) -> bool {
    can_relabel_zero_copy(src, target)
        && (equals_datatype_aligned(src, target) || &widen_ree_values_nullable(src) == target)
}

fn cast_array_to_type(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    let src_dt = array.data_type();
    if src_dt == target_type {
        return Ok(Arc::clone(array));
    }
    if src_dt.is_null() {
        return Ok(new_null_array(target_type, array.len()));
    }
    if can_zero_copy_relabel(src_dt, target_type) {
        return relabel_array(array, target_type);
    }
    // Upstream `arrow-cast 60.2.0` (`pack_array_to_dictionary_via_primitive`) casts non-dictionary
    // temporal inputs directly to raw `Int32`/`Int64` ticks without scaling units to `value_type`
    // first. Scale to `value_type` before dictionary packing.
    let pre_casted_holder;
    let array = if !matches!(src_dt, DataType::Dictionary(_, _))
        && let DataType::Dictionary(_, value_type) = target_type
        && src_dt != value_type.as_ref()
    {
        pre_casted_holder = cast_array_to_type(array, value_type)?;
        &pre_casted_holder
    } else {
        array
    };
    let src_dt = array.data_type();
    let casted = if requires_nested_struct_cast(src_dt, target_type) {
        cast_column(array, target_type, &DEFAULT_CAST_OPTIONS)?
    } else {
        cast_with_options(array.as_ref(), target_type, &DEFAULT_CAST_OPTIONS)?
    };
    if casted.data_type() != target_type && can_zero_copy_relabel(casted.data_type(), target_type) {
        relabel_array(&casted, target_type)
    } else {
        Ok(casted)
    }
}

fn cast_scalar_to_type(scalar: ScalarValue, target_type: &DataType) -> Result<ScalarValue> {
    let src_dt = scalar.data_type();
    if &src_dt == target_type {
        return Ok(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type);
    }
    if let (
        ScalarValue::RunEndEncoded(_, _, inner),
        DataType::RunEndEncoded(run_ends_field, values_field),
    ) = (&scalar, target_type)
    {
        let inner_casted = cast_scalar_to_type((**inner).clone(), values_field.data_type())?;
        return Ok(ScalarValue::RunEndEncoded(
            Arc::clone(run_ends_field),
            Arc::clone(values_field),
            Box::new(inner_casted),
        ));
    }
    if let (ScalarValue::Dictionary(key_type, inner), DataType::Dictionary(target_key, target_val)) =
        (&scalar, target_type)
        && key_type == target_key
    {
        let inner_casted = cast_scalar_to_type((**inner).clone(), target_val)?;
        return Ok(ScalarValue::Dictionary(
            key_type.clone(),
            Box::new(inner_casted),
        ));
    }
    if can_zero_copy_relabel(&src_dt, target_type) {
        let array = scalar.to_array_of_size(1)?;
        let relabeled = relabel_array(&array, target_type)?;
        return scalar_from_array(&relabeled, 0);
    }
    let scalar = if !matches!(src_dt, DataType::Dictionary(_, _))
        && let DataType::Dictionary(_, value_type) = target_type
        && &src_dt != value_type.as_ref()
    {
        cast_scalar_to_type(scalar, value_type)?
    } else {
        scalar
    };
    let src_dt = scalar.data_type();
    let casted = if requires_nested_struct_cast(&src_dt, target_type) {
        let array = scalar.to_array_of_size(1)?;
        let casted = cast_column(&array, target_type, &DEFAULT_CAST_OPTIONS)?;
        scalar_from_array(&casted, 0)?
    } else {
        scalar.cast_to(target_type)?
    };
    if &casted.data_type() != target_type {
        if let (
            ScalarValue::RunEndEncoded(_, _, inner),
            DataType::RunEndEncoded(run_ends_field, values_field),
        ) = (&casted, target_type)
        {
            let inner_casted = cast_scalar_to_type((**inner).clone(), values_field.data_type())?;
            return Ok(ScalarValue::RunEndEncoded(
                Arc::clone(run_ends_field),
                Arc::clone(values_field),
                Box::new(inner_casted),
            ));
        }
        if can_zero_copy_relabel(&casted.data_type(), target_type) {
            let array = casted.to_array_of_size(1)?;
            let relabeled = relabel_array(&array, target_type)?;
            return scalar_from_array(&relabeled, 0);
        }
    }
    Ok(casted)
}

pub(super) fn cast_array_to_field(
    array: &ArrayRef,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ArrayRef> {
    let target_type = target_field.data_type();
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    if array.data_type().is_null() {
        return Ok(new_null_array(target_type, array.len()));
    }
    if is_session_timezone_sensitive_cast(array.data_type(), target_type)
        || requires_encoded_struct_container_cast(array.data_type(), target_type)
    {
        let (tz_id, _, ansi_mode) = SparkSessionTimeZone::resolve(config_options)?;
        // Top-level nullability of `target_field` reflects the combined expression output, not
        // whether an individual argument conversion may yield NULL under non-ANSI mode.
        let cast_target = Arc::new(target_field.clone().with_nullable(true));
        let udf = ContainerTemporalCast::new(
            Arc::clone(&cast_target),
            Some(Arc::from(tz_id)),
            ansi_mode,
            false,
        );
        let arg_field = Arc::new(
            source_field
                .cloned()
                .unwrap_or_else(|| Field::new("arg", array.data_type().clone(), true)),
        );
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::clone(array))],
            arg_fields: vec![arg_field],
            number_rows: array.len(),
            return_field: cast_target,
            config_options: Arc::clone(config_options),
        })?;
        return out.into_array(array.len());
    }
    cast_array_to_type(array, target_type)
}

pub(super) fn cast_scalar_to_field(
    scalar: ScalarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ScalarValue> {
    let target_type = target_field.data_type();
    let src_dt = scalar.data_type();
    if &src_dt == target_type {
        return Ok(scalar);
    }
    if scalar.is_null() {
        return ScalarValue::try_new_null(target_type);
    }
    if is_session_timezone_sensitive_cast(&src_dt, target_type)
        || requires_encoded_struct_container_cast(&src_dt, target_type)
    {
        let array = scalar.to_array_of_size(1)?;
        let out = cast_array_to_field(&array, source_field, target_field, config_options)?;
        let casted = scalar_from_array(&out, 0)?;
        return if &casted.data_type() == target_type {
            Ok(casted)
        } else {
            cast_scalar_to_type(casted, target_type)
        };
    }
    cast_scalar_to_type(scalar, target_type)
}

fn align_columnar_to_field(
    value: ColumnarValue,
    source_field: Option<&Field>,
    target_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(cast_array_to_field(
            &array,
            source_field,
            target_field,
            config_options,
        )?)),
        ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(cast_scalar_to_field(
            scalar,
            source_field,
            target_field,
            config_options,
        )?)),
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
    let sources = arg_types.iter().collect::<Vec<_>>();
    coerce_nested_type(common, &sources)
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
    let mut field =
        coerce_type_field_preserving_nested_metadata(&Field::new(name, common, true), &sources)?;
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
        .enumerate()
        .map(|(idx, arg)| {
            let source_field = args.arg_fields.get(idx).map(Arc::as_ref);
            align_columnar_to_field(
                arg,
                source_field,
                args.return_field.as_ref(),
                &args.config_options,
            )
        })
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
/// 0's type and logical-type metadata (e.g. `NULLIF(INT, BIGINT) -> INT`,
/// `NULLIF(TIME(p1), TIME(p2)) -> TIME(p1)`, and sanitized nested/encoded containers) and
/// comparing arguments in their common type at execution time.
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
        let mut field = field_with_type_metadata(self.name(), lhs.as_ref(), true);
        let target_dt = sanitize_coerced_type(field.data_type());
        if &target_dt != field.data_type() {
            field = field.with_data_type(target_dt);
        }
        if let Some(precision) = field_time_precision(lhs.as_ref()) {
            field = field_with_time_precision(field, precision);
        }
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [lhs, rhs] = take_function_args(self.name(), &args.args)?;
        let lhs_dt = lhs.data_type();
        let rhs_dt = rhs.data_type();
        let return_dt = args.return_field.data_type().clone();
        if args.number_rows == 0
            && (matches!(lhs, ColumnarValue::Array(_)) || matches!(rhs, ColumnarValue::Array(_)))
        {
            return Ok(ColumnarValue::Array(new_empty_array(&return_dt)));
        }
        if unwrap_dictionary_and_ree(&lhs_dt).is_null()
            || unwrap_dictionary_and_ree(&rhs_dt).is_null()
            || matches!(lhs, ColumnarValue::Scalar(s) if s.is_null())
            || matches!(rhs, ColumnarValue::Scalar(s) if s.is_null())
        {
            let [lhs_field, _] = take_function_args(self.name(), &args.arg_fields)?;
            let lhs_field = Arc::clone(lhs_field);
            let [lhs, _] = take_function_args(self.name(), args.args)?;
            return align_nullif_output(
                lhs,
                lhs_field.as_ref(),
                args.return_field.as_ref(),
                &args.config_options,
            );
        }
        if lhs_dt == rhs_dt
            && lhs_dt == return_dt
            && !has_stacked_encoding(&lhs_dt)
            && sanitize_coerced_type(&lhs_dt) == lhs_dt
            && (!matches!(
                &lhs_dt,
                DataType::RunEndEncoded(_, _) | DataType::Dictionary(_, _)
            ) || widen_ree_values_nullable(&lhs_dt) == lhs_dt)
        {
            let [lhs_field, _] = take_function_args(self.name(), &args.arg_fields)?;
            let lhs_field = Arc::clone(lhs_field);
            let return_field = Arc::clone(&args.return_field);
            let config_options = Arc::clone(&args.config_options);
            let result = self.delegate.invoke_with_args(args)?;
            return align_nullif_output(
                result,
                lhs_field.as_ref(),
                return_field.as_ref(),
                &config_options,
            );
        }
        let (tz_id, _, _) = SparkSessionTimeZone::resolve(&args.config_options)?;
        let cmp_dt = comparison_coercion_with_session_timezone(&lhs_dt, &rhs_dt, Some(tz_id))
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Cannot find a common type for arguments to {}: {lhs_dt} and {rhs_dt}",
                    self.name()
                )
            })?;
        let cmp_dt = coerce_nested_type(cmp_dt, &[&lhs_dt, &rhs_dt])?;
        let cmp_stacked = has_stacked_encoding(&cmp_dt);
        let unpack_union_cmp =
            cmp_stacked && matches!(unwrap_dictionary_and_ree(&cmp_dt), DataType::Union(_, _));
        let cmp_dt = if cmp_stacked && !unpack_union_cmp {
            unwrap_dictionary_and_ree(&cmp_dt).clone()
        } else {
            cmp_dt
        };
        let [lhs_field, rhs_field] = take_function_args(self.name(), &args.arg_fields)?;
        let lhs_field = Arc::clone(lhs_field);
        let rhs_field = Arc::clone(rhs_field);
        let cmp_field = coerced_type_field(
            &Field::new("cmp", cmp_dt.clone(), true),
            &[lhs_field.as_ref(), rhs_field.as_ref()],
        )?;
        let is_nested = unwrap_dictionary_and_ree(&cmp_dt).is_nested();
        let [lhs, rhs] = take_function_args(self.name(), args.args)?;
        let mut lhs_cmp = align_columnar_to_field(
            lhs.clone(),
            Some(lhs_field.as_ref()),
            &cmp_field,
            &args.config_options,
        )?;
        let mut rhs_cmp = align_columnar_to_field(
            rhs,
            Some(rhs_field.as_ref()),
            &cmp_field,
            &args.config_options,
        )?;
        if unpack_union_cmp {
            lhs_cmp = unpack_if_encoded(lhs_cmp)?;
            rhs_cmp = unpack_if_encoded(rhs_cmp)?;
        }
        let lhs = if lhs.data_type() != return_dt {
            align_nullif_output(
                lhs,
                lhs_field.as_ref(),
                args.return_field.as_ref(),
                &args.config_options,
            )?
        } else {
            widen_ree_columnar(lhs)?
        };

        let result = match (lhs, lhs_cmp, rhs_cmp) {
            (
                ColumnarValue::Array(lhs_arr),
                ColumnarValue::Array(lhs_cmp_arr),
                ColumnarValue::Scalar(rhs_cmp_s),
            ) => {
                let rhs_s = rhs_cmp_s.to_scalar()?;
                let eq_array = compare_with_eq(&lhs_cmp_arr, &rhs_s, is_nested)?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Array(lhs_arr),
                ColumnarValue::Array(lhs_cmp_arr),
                ColumnarValue::Array(rhs_cmp_arr),
            ) => {
                let eq_array = compare_with_eq(&lhs_cmp_arr, &rhs_cmp_arr, is_nested)?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Scalar(lhs_s),
                ColumnarValue::Scalar(lhs_cmp_s),
                ColumnarValue::Array(rhs_cmp_arr),
            ) => {
                let lhs_cmp_scalar = lhs_cmp_s.to_scalar()?;
                let eq_array = compare_with_eq(&lhs_cmp_scalar, &rhs_cmp_arr, is_nested)?;
                let lhs_arr = lhs_s.to_array_of_size(rhs_cmp_arr.len())?;
                ColumnarValue::Array(nullif(lhs_arr.as_ref(), &eq_array)?)
            }
            (
                ColumnarValue::Scalar(lhs_s),
                ColumnarValue::Scalar(lhs_cmp_s),
                ColumnarValue::Scalar(rhs_cmp_s),
            ) => {
                let is_equal = if lhs_cmp_s.is_null() || rhs_cmp_s.is_null() {
                    false
                } else {
                    let eq_arr = compare_with_eq(
                        &lhs_cmp_s.to_scalar()?,
                        &rhs_cmp_s.to_scalar()?,
                        is_nested,
                    )?;
                    eq_arr.iter().next() == Some(Some(true))
                };
                if is_equal {
                    ColumnarValue::Scalar(ScalarValue::try_new_null(&return_dt)?)
                } else {
                    ColumnarValue::Scalar(lhs_s)
                }
            }
            _ => {
                return exec_err!(
                    "Unexpected columnar value shape in {}: {lhs_dt} and {rhs_dt}",
                    self.name()
                );
            }
        };
        align_nullif_output(
            result,
            lhs_field.as_ref(),
            args.return_field.as_ref(),
            &args.config_options,
        )
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [lhs, rhs] = take_function_args(self.name(), arg_types)?;
        if unwrap_dictionary_and_ree(lhs).is_null() && unwrap_dictionary_and_ree(rhs).is_null() {
            return Ok(vec![DataType::Utf8View, DataType::Utf8View]);
        }
        let lhs_target = nullif_coerce_type(lhs);
        if lhs == rhs {
            return Ok(vec![lhs_target.clone(), lhs_target]);
        }
        let Some(common) = comparison_coercion(&lhs_target, rhs) else {
            return plan_err!(
                "Cannot find a common type for arguments to {}: {lhs} and {rhs}",
                self.name()
            );
        };
        let rhs_sanitized = nullif_coerce_type(rhs);
        let rhs_target = if unwrap_dictionary_and_ree(rhs).is_null()
            || equals_datatype_aligned(&rhs_sanitized, &common)
            || equals_datatype_aligned(&strip_encodings(&rhs_sanitized), &strip_encodings(&common))
        {
            rhs_sanitized
        } else {
            let target = strip_encodings(&common);
            coerce_nested_type(target, &[lhs, rhs])?
        };
        Ok(vec![lhs_target, rhs_target])
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.delegate.documentation()
    }
}

/// Returns the coerced input type for an argument to `SparkNullIf`, preserving top-level
/// `Time32`/`Time64` (so inner `RunEndEncoded` `values` `sail:time_precision` survives until
/// `return_field_from_args` lifts it) and default-attribute top-level `RunEndEncoded` wrappers
/// (which `invoke_with_args` widens zero-copy via `relabel_array`), while sanitizing all other
/// unsafe encodings (stacked, unpackable `Dictionary`, custom-attribute `RunEndEncoded`, and
/// nested containers) recursively via `sanitize_coerced_type`.
fn nullif_coerce_type(dt: &DataType) -> DataType {
    if matches!(
        unwrap_dictionary_and_ree(dt),
        DataType::Time32(_) | DataType::Time64(_)
    ) {
        return dt.clone();
    }
    let sanitized = sanitize_coerced_type(dt);
    if sanitized == widen_ree_values_nullable(dt) {
        dt.clone()
    } else {
        sanitized
    }
}

/// Recursively removes `Dictionary` and `RunEndEncoded` wrappers (except those wrapping `Union`
/// leaves, which Arrow cannot unpack via `Cast`), widening nested child nullability when an
/// encoding with potentially null inner values is stripped (preserving non-nullable `Map`
/// entries and keys).
fn strip_encodings(dt: &DataType) -> DataType {
    if matches!(unwrap_dictionary_and_ree(dt), DataType::Union(_, _)) {
        return dt.clone();
    }
    let strip_field = |f: &FieldRef, allow_widen_nullable: bool| -> FieldRef {
        let stripped = strip_encodings(f.data_type());
        if &stripped == f.data_type() {
            Arc::clone(f)
        } else {
            let mut field = f.as_ref().clone().with_data_type(stripped);
            if allow_widen_nullable && unpacked_values_nullable(f.data_type()) {
                field = field.with_nullable(true);
            }
            if matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_))
                && !field
                    .metadata()
                    .contains_key(SAIL_TIME_PRECISION_METADATA_KEY)
                && let Some(precision) = field_time_precision(f.as_ref())
            {
                field = field_with_time_precision(field, precision);
            }
            Arc::new(field)
        }
    };
    match dt {
        DataType::Dictionary(_, v) => strip_encodings(v),
        DataType::RunEndEncoded(_, v) => strip_encodings(v.data_type()),
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|f| strip_field(f, true)).collect())
        }
        DataType::List(f) => DataType::List(strip_field(f, true)),
        DataType::LargeList(f) => DataType::LargeList(strip_field(f, true)),
        DataType::FixedSizeList(f, size) => DataType::FixedSizeList(strip_field(f, true), *size),
        DataType::ListView(f) => DataType::ListView(strip_field(f, true)),
        DataType::LargeListView(f) => DataType::LargeListView(strip_field(f, true)),
        DataType::Map(entries, sorted) => match entries.data_type() {
            DataType::Struct(fields) => {
                let fields = fields
                    .iter()
                    .enumerate()
                    .map(|(idx, f)| strip_field(f, idx != 0))
                    .collect();
                DataType::Map(
                    Arc::new(
                        entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(fields)),
                    ),
                    *sorted,
                )
            }
            _ => DataType::Map(strip_field(entries, false), *sorted),
        },
        other => other.clone(),
    }
}

fn widen_ree_columnar(value: ColumnarValue) -> Result<ColumnarValue> {
    let dt = value.data_type();
    let widened = widen_ree_values_nullable(&dt);
    if widened == dt {
        return Ok(value);
    }
    match value {
        ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(relabel_array(&arr, &widened)?)),
        ColumnarValue::Scalar(s) => Ok(ColumnarValue::Scalar(cast_scalar_to_type(s, &widened)?)),
    }
}

fn align_nullif_output(
    value: ColumnarValue,
    source_field: &Field,
    return_field: &Field,
    config_options: &Arc<ConfigOptions>,
) -> Result<ColumnarValue> {
    let return_dt = return_field.data_type();
    if &value.data_type() == return_dt {
        return Ok(value);
    }
    if let ColumnarValue::Array(arr) = &value
        && can_zero_copy_relabel(arr.data_type(), return_dt)
    {
        return Ok(ColumnarValue::Array(relabel_array(arr, return_dt)?));
    }
    align_columnar_to_field(value, Some(source_field), return_field, config_options)
}
