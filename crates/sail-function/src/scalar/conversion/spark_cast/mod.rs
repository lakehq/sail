// SPDX-License-Identifier: Apache-2.0

mod container;
pub mod semantics;
pub(crate) mod temporal;

use std::sync::Arc;

use arrow::array::{Array, RecordBatch, RecordBatchOptions, new_empty_array};
use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::record_batch::cast_record_batch_positionally;
use sail_common_datafusion::data_type::{
    CastSemantics, logical_values_nullable, unwrap_dictionary_and_ree,
};
pub use sail_common_datafusion::data_type::{
    needs_interval_field_truncation, needs_time_precision_truncation,
};
use sail_common_datafusion::session::time_zone::{
    effective_query_start_utc_micros, session_time_zone,
};
pub use semantics::{
    build_store_assignment_timestamp_physical_expr, cast_uses_query_start,
    contains_temporal_or_interval_type, needs_spark_cast, spark_cast_preimage,
    store_assignment_timestamp_target_type,
};

use self::container::{SparkCastContext, reconcile_source_field, run_spark_cast};
use self::semantics::{fields_match_nested_metadata_and_nullability, is_monotone_spark_cast};
use crate::error::invalid_arg_count_exec_err;
use crate::scalar::datetime::utils::common::{
    PinnedTimeZone, resolve_pinned_tz, wrap_columnar_output,
};

/// Single unified Spark cast UDF for all scalar and container casts whose semantics differ from
/// raw Arrow `CastExpr`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SparkCast {
    target_field: FieldRef,
    timezone: Option<PinnedTimeZone>,
    ansi_mode: bool,
    is_try: bool,
    uses_query_start: bool,
    strict: bool,
    signature: Signature,
}

impl SparkCast {
    pub fn new(
        target_field: FieldRef,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
        uses_query_start: bool,
        strict: bool,
    ) -> Self {
        let volatility = if uses_query_start {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            target_field,
            timezone: PinnedTimeZone::from_opt(timezone),
            ansi_mode,
            is_try,
            uses_query_start,
            strict,
            signature: Signature::any(1, volatility),
        }
    }

    /// Constructs a `SparkCast` computing `uses_query_start` and `strict` automatically from the
    /// exact source/target fields and optional operand expression.
    pub fn for_cast(
        source_field: &Field,
        target_field: FieldRef,
        arg_expr: Option<&Expr>,
        timezone: Option<Arc<str>>,
        ansi_mode: bool,
        is_try: bool,
    ) -> Self {
        let uses_query_start = cast_uses_query_start(source_field, target_field.as_ref(), arg_expr);
        let pinned_tz = PinnedTimeZone::from_opt(timezone);
        let sem = CastSemantics::classify(
            source_field,
            target_field.as_ref(),
            pinned_tz.as_ref().and_then(PinnedTimeZone::parsed),
        );
        let produces_null = sem.can_produce_null(ansi_mode, is_try);
        let strict = !produces_null
            && !source_field.data_type().is_null()
            && !logical_values_nullable(source_field.data_type());
        let volatility = if uses_query_start {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        Self {
            target_field,
            timezone: pinned_tz,
            ansi_mode,
            is_try,
            uses_query_start,
            strict,
            signature: Signature::any(1, volatility),
        }
    }

    pub fn target_field(&self) -> &FieldRef {
        &self.target_field
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_ref().map(PinnedTimeZone::as_str)
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    pub fn uses_query_start(&self) -> bool {
        self.uses_query_start
    }

    pub fn is_strict_cast(&self) -> bool {
        self.strict
    }

    pub fn null_on_error(&self) -> bool {
        self.is_try || !self.ansi_mode
    }

    #[inline]
    fn parsed_tz(&self) -> Option<SparkTimeZone> {
        self.timezone.as_ref().and_then(PinnedTimeZone::parsed)
    }

    /// Returns `true` when evaluating this cast on `input_dt` can raise a runtime error
    /// (including ANSI parse/overflow errors and `Map` key casts that can produce `NULL` keys).
    pub fn can_fail(&self, input_dt: &DataType) -> bool {
        let src_field = Field::new("arg", input_dt.clone(), true);
        CastSemantics::classify(&src_field, &self.target_field, self.parsed_tz())
            .can_fail(self.ansi_mode, self.is_try)
    }

    fn resolve_timezone_arc(&self, config: &ConfigOptions) -> Arc<str> {
        self.timezone
            .as_ref()
            .map(|tz| Arc::clone(tz.as_arc()))
            .or_else(|| session_time_zone(config).map(Arc::from))
            .unwrap_or_else(|| Arc::from("UTC"))
    }

    fn eval_monotone_bound_endpoint(
        &self,
        endpoint: &ScalarValue,
        src_field: &Field,
        config: &Arc<ConfigOptions>,
    ) -> Result<ScalarValue> {
        let dst_dt = self.target_field.data_type();
        if endpoint.is_null() {
            return ScalarValue::try_from(dst_dt);
        }
        let ret_field = Arc::new(self.target_field.as_ref().clone().with_nullable(true));
        let Ok(ColumnarValue::Scalar(out)) = self.invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(endpoint.clone())],
            arg_fields: vec![Arc::new(src_field.clone())],
            number_rows: 1,
            return_field: ret_field,
            config_options: Arc::clone(config),
        }) else {
            return ScalarValue::try_from(dst_dt);
        };
        if out.is_null() {
            ScalarValue::try_from(dst_dt)
        } else {
            Ok(out)
        }
    }
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        "spark_cast"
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
        let [source] = args.arg_fields else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.arg_fields.len(),
            ));
        };
        let sem = CastSemantics::classify(source, &self.target_field, self.parsed_tz());
        let nullable = source.is_nullable()
            || logical_values_nullable(source.data_type())
            || sem.output_nullable(self.ansi_mode, self.is_try);
        Ok(Arc::new(
            self.target_field
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_nullable(nullable),
        ))
    }

    fn is_strict(&self) -> bool {
        self.strict
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let dst_dt = self.target_field.data_type();
        let [interval] = input else {
            return Interval::make_unbounded(dst_dt);
        };
        if self.uses_query_start {
            return Interval::make_unbounded(dst_dt);
        }
        let src_dt = interval.data_type();
        let src_leaf = unwrap_dictionary_and_ree(&src_dt);
        let dst_leaf = unwrap_dictionary_and_ree(dst_dt);
        if dst_leaf != dst_dt
            || !is_monotone_spark_cast(src_leaf, dst_leaf, self.parsed_tz(), self.is_try)
        {
            return Interval::make_unbounded(dst_dt);
        }
        let src_field = Field::new("arg", src_dt, true);
        let config = Arc::new(ConfigOptions::default());
        let lo = self.eval_monotone_bound_endpoint(interval.lower(), &src_field, &config)?;
        let hi = self.eval_monotone_bound_endpoint(interval.upper(), &src_field, &config)?;
        if !lo.is_null() && !hi.is_null() && lo > hi {
            return Interval::make_unbounded(dst_dt);
        }
        Interval::try_new(lo, hi).or_else(|_| Interval::make_unbounded(dst_dt))
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        let [input] = inputs else {
            return Ok(SortProperties::Unordered);
        };
        let src_dt = input.range.data_type();
        let src_leaf = unwrap_dictionary_and_ree(&src_dt);
        let dst_leaf = unwrap_dictionary_and_ree(self.target_field.data_type());
        if is_monotone_spark_cast(src_leaf, dst_leaf, self.parsed_tz(), self.is_try) {
            Ok(input.sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let input_type = info.get_data_type(value_expr)?;
        let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), info.config_options()).ok();
        spark_cast_preimage(
            value_expr,
            &input_type,
            self.target_field.data_type(),
            lit_expr,
            spark_tz,
            self.is_try,
        )
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [source] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                args.args.len(),
            ));
        };
        let is_scalar = matches!(source, ColumnarValue::Scalar(_));
        let fallback_source_field;
        let source_field: &Field = match args.arg_fields.first() {
            Some(f) if f.data_type() == &source.data_type() => f.as_ref(),
            Some(f) => {
                fallback_source_field = reconcile_source_field(f.as_ref(), &source.data_type());
                &fallback_source_field
            }
            None => {
                fallback_source_field = Field::new("arg", source.data_type(), true);
                &fallback_source_field
            }
        };

        // Zero-copy fast path ONLY when types, nested metadata/nullability, TIME precision, and
        // interval sub-field qualifiers all match exactly.
        if source.data_type() == *self.target_field.data_type()
            && fields_match_nested_metadata_and_nullability(
                source_field,
                self.target_field.as_ref(),
            )
        {
            return Ok(source.clone());
        }

        if !is_scalar && args.number_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(
                self.target_field.data_type(),
            )));
        }

        // #C3 (`finishAnalysis.scala:397-402, 476-494`): Special datetime values ('epoch', 'now',
        // 'today', 'tomorrow', 'yesterday') are ONLY resolved on top-level foldable string casts
        // targeting Date / Timestamp, NEVER inside nested containers (`ARRAY`, `STRUCT`, `MAP`).
        let allow_special = is_scalar
            && unwrap_dictionary_and_ree(&source.data_type()).is_string()
            && matches!(
                unwrap_dictionary_and_ree(self.target_field.data_type()),
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
            );

        let array = source.to_array(if is_scalar { 1 } else { args.number_rows })?;
        let output = if array.is_empty() {
            new_empty_array(self.target_field.data_type())
        } else {
            let spark_tz = resolve_pinned_tz(self.timezone.as_ref(), &args.config_options)?;
            let now_utc_micros = if self.uses_query_start {
                effective_query_start_utc_micros(&args.config_options, None)
            } else {
                0
            };
            let current_date_days = if self.uses_query_start {
                spark_tz.current_date_days(now_utc_micros)
            } else {
                None
            };
            let ctx = SparkCastContext {
                timezone_arc: self.resolve_timezone_arc(&args.config_options),
                spark_tz,
                ansi_mode: self.ansi_mode,
                is_try: self.is_try,
                allow_special,
                now_utc_micros,
                current_date_days,
                config_options: Arc::clone(&args.config_options),
            };
            let cast_options = ctx.cast_options();
            run_spark_cast(
                &array,
                source_field,
                &self.target_field,
                None,
                &cast_options,
                &ctx,
            )?
        };
        wrap_columnar_output(output, is_scalar)
    }
}

/// Positionally casts every column of `batch` to `target_schema` using Spark semantics
/// (`SparkCast` + positional schema reconciliation).
pub fn cast_record_batch_positionally_spark(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    config_options: &Arc<ConfigOptions>,
) -> Result<RecordBatch> {
    let src_schema = batch.schema();
    if src_schema.fields().len() != target_schema.fields().len() {
        return exec_err!(
            "cannot cast RecordBatch positionally: source has {} columns, target has {}",
            src_schema.fields().len(),
            target_schema.fields().len()
        );
    }
    let num_rows = batch.num_rows();
    let mut interim_fields = Vec::with_capacity(target_schema.fields().len());
    let mut cols = Vec::with_capacity(target_schema.fields().len());
    for ((src_field, dst_field), col_arr) in src_schema
        .fields()
        .iter()
        .zip(target_schema.fields().iter())
        .zip(batch.columns().iter())
    {
        let target_field = Arc::new(
            dst_field
                .as_ref()
                .clone()
                .with_nullable(src_field.is_nullable() || dst_field.is_nullable()),
        );
        let udf = SparkCast::for_cast(
            src_field.as_ref(),
            Arc::clone(&target_field),
            None,
            timezone.clone(),
            ansi_mode,
            false,
        );
        let ret_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(src_field),
            scalar_arguments: &[None],
        })?;
        let casted = udf
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::clone(col_arr))],
                arg_fields: vec![Arc::clone(src_field)],
                number_rows: num_rows,
                return_field: Arc::clone(&ret_field),
                config_options: Arc::clone(config_options),
            })?
            .into_array(num_rows)?;
        interim_fields.push(Arc::new(
            dst_field
                .as_ref()
                .clone()
                .with_data_type(casted.data_type().clone())
                .with_nullable(ret_field.is_nullable() || casted.logical_null_count() > 0),
        ));
        cols.push(casted);
    }
    let interim_schema = Arc::new(arrow::datatypes::Schema::new_with_metadata(
        interim_fields,
        target_schema.metadata().clone(),
    ));
    let interim = if cols.is_empty() {
        RecordBatch::try_new_with_options(
            interim_schema,
            cols,
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )?
    } else {
        RecordBatch::try_new(interim_schema, cols)?
    };
    cast_record_batch_positionally(interim, Arc::clone(target_schema))
}

/// Casts a single [`ScalarValue`] from `source_field` to `target_field` using unified `SparkCast`.
pub fn cast_scalar_spark(
    value: &ScalarValue,
    source_field: &Field,
    target_field: &Field,
    timezone: Option<Arc<str>>,
    ansi_mode: bool,
    is_try: bool,
    config_options: &Arc<ConfigOptions>,
) -> Result<ScalarValue> {
    let target_ref: FieldRef = Arc::new(target_field.clone());
    let src_ref: FieldRef = Arc::new(source_field.clone());
    let udf = SparkCast::for_cast(
        source_field,
        Arc::clone(&target_ref),
        None,
        timezone,
        ansi_mode,
        is_try,
    );
    let ret_field = udf.return_field_from_args(ReturnFieldArgs {
        arg_fields: std::slice::from_ref(&src_ref),
        scalar_arguments: &[Some(value)],
    })?;
    match udf.invoke_with_args(ScalarFunctionArgs {
        args: vec![ColumnarValue::Scalar(value.clone())],
        arg_fields: vec![src_ref],
        number_rows: 1,
        return_field: ret_field,
        config_options: Arc::clone(config_options),
    })? {
        ColumnarValue::Scalar(sv) => Ok(sv),
        ColumnarValue::Array(arr) => ScalarValue::try_from_array(arr.as_ref(), 0),
    }
}
