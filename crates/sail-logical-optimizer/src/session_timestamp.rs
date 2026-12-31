// SPDX-License-Identifier: Apache-2.0

//! Spark's casts between TIMESTAMP_NTZ and TIMESTAMP, which use the session time zone.

use std::cell::OnceCell;
use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion_common::nested_struct::{
    requires_nested_struct_cast, validate_data_type_compatibility,
};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_expr::expr::{Cast, InList, TryCast};
use datafusion_expr::expr_rewriter::NamePreserver;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF, Volatility, cast, lit,
    try_cast,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{
    data_types_have_aligned_struct_names, has_unique_field_names, unwrap_dictionary_and_ree,
};
use sail_common_datafusion::metadata::TYPE_METADATA_KEYS;
use sail_common_datafusion::session::time_zone::{effective_query_start, session_time_zone};
use sail_common_datafusion::time_truncate::truncate_time_expr_if_needed;
use sail_common_datafusion::utils::datetime::arrow_timezone_label;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::convert_tz::{ConvertTz, has_timestamp_ntz};
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ltz_to_time;
use sail_function::scalar::r#struct::struct_rename::{
    StructRename, is_compatible_string_or_binary_storage, unique_struct_field_names,
    unpack_nested_encoded_structs_for_target,
};

/// Converts the casts of TIMESTAMP_NTZ to TIMESTAMP, which type coercion adds, like Spark.
///
/// A comparison with a constant uses the constant's wall-clock time in the time zone of the cast
/// when that time casts back to the constant, like Spark's `UnwrapCastInBinaryComparison`, and
/// stays a plain column comparison that Parquet can prune with. DataFusion would instead unwrap the
/// cast by reading the constant's UTC epoch as a wall-clock time.
///
/// Other casts to the session time zone convert like Spark, which moves a wall-clock time in a DST
/// gap forward and resolves one in an overlap to the earlier offset. Arrow's cast fails for them,
/// and the optimizer would unwrap it by reading the constant's UTC epoch as a wall-clock time,
/// whereas the optimizer unwraps the conversion like Spark when a comparison forms later. A fixed
/// offset converts too, since Arrow's cast panics near the ends of Chrono's range.
pub(crate) fn convert_session_timestamp_casts(
    plan: LogicalPlan,
    config: &ConfigOptions,
) -> Result<LogicalPlan> {
    let Some(timezone) = session_time_zone(config) else {
        return Ok(plan);
    };
    let session_timezone = timezone;
    let spark_tz = SparkTimeZone::parse(session_timezone)
        .map_err(|e| datafusion_common::DataFusionError::Configuration(e.to_string()))?;
    let timezone = &arrow_timezone_label(session_timezone);
    let rewriter = Rewriter {
        session_timezone,
        spark_tz,
        timezone,
        converts: !spark_tz.is_fixed_zero_offset(),
        config,
        simplifier: OnceCell::new(),
    };
    plan.transform_up_with_subqueries(|plan| {
        if !has_timestamp_cast(&plan)? {
            return Ok(Transformed::no(plan));
        }
        let schema = match &plan {
            LogicalPlan::TableScan(scan) => {
                DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?
            }
            _ => merge_schema(&plan.inputs()),
        };
        let name_preserver = NamePreserver::new(&plan);
        let rewrite = |expr: Expr| {
            let name = name_preserver.save(&expr);
            expr.transform_down(|expr| rewriter.rewrite(expr, &schema))
                .map(|expr| expr.update_data(|expr| name.restore(expr)))
        };
        plan.map_expressions(|expr| {
            // Like type coercion, preserve the names of grouping set members, not of the grouping
            // set itself, which is no longer recognized as a grouping set once aliased.
            if let Expr::GroupingSet(_) = &expr {
                expr.map_children(rewrite)
            } else {
                rewrite(expr)
            }
        })
    })
    .map(|transformed| transformed.data)
}

struct Rewriter<'a> {
    session_timezone: &'a str,
    spark_tz: SparkTimeZone,
    timezone: &'a str,
    /// Whether casts to the session time zone convert, which they need for DST gaps and overlaps,
    /// and for a fixed offset near the ends of Chrono's range, where Arrow's cast panics.
    converts: bool,
    config: &'a ConfigOptions,
    /// Built on first use, since most plans have no constant to evaluate.
    simplifier: OnceCell<ExprSimplifier>,
}

impl Rewriter<'_> {
    fn rewrite(&self, expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) if is_comparison(op) => {
                if let Some((value, wall)) = self.unwrap_pair(&left, &right, schema) {
                    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(value),
                        op,
                        Box::new(wall),
                    ))))
                } else if let Some((value, wall)) = self.unwrap_pair(&right, &left, schema) {
                    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(wall),
                        op,
                        Box::new(value),
                    ))))
                } else {
                    Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                        left,
                        op,
                        right,
                    })))
                }
            }
            // Spark rewrites a one-value IN to an equality before unwrapping the cast.
            // Longer lists of constants unwrap the same way.
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => match list
                .iter()
                .map(|value| self.unwrap_pair(&expr, value, schema))
                .collect::<Option<Vec<_>>>()
            {
                Some(pairs) if !pairs.is_empty() => {
                    let value = pairs[0].0.clone();
                    let walls = pairs.into_iter().map(|(_, wall)| wall).collect();
                    Ok(Transformed::yes(Expr::InList(InList::new(
                        Box::new(value),
                        walls,
                        negated,
                    ))))
                }
                _ => Ok(Transformed::no(Expr::InList(InList {
                    expr,
                    list,
                    negated,
                }))),
            },
            Expr::TryCast(TryCast { expr: value, field }) => {
                self.rewrite_top_cast(*value, field, schema, true)
            }
            Expr::Cast(Cast { expr: value, field }) => {
                self.rewrite_top_cast(*value, field, schema, false)
            }
            expr => Ok(Transformed::no(expr)),
        }
    }

    fn rewrite_top_cast(
        &self,
        value: Expr,
        field: FieldRef,
        schema: &DFSchema,
        is_try: bool,
    ) -> Result<Transformed<Expr>> {
        let Transformed {
            data: value,
            transformed,
            ..
        } = value.transform_down(|e| self.rewrite(e, schema))?;
        let source_field = value.to_field(schema)?.1;
        let value_type = source_field.data_type();
        let value_leaf = unwrap_dictionary_and_ree(value_type);
        let unpack_top = |value: Expr| {
            if value_type == value_leaf {
                value
            } else {
                cast(value, value_leaf.clone())
            }
        };

        // Scalar functions may acquire string casts during type coercion, after the Spark
        // resolver has handled explicit casts. Render their timestamps in the same zone.
        if field.data_type().is_string() && has_timestamp(value_type) {
            let timezone = Some(Arc::from(self.session_timezone));
            let udf = match field.data_type() {
                DataType::LargeUtf8 => ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone)),
                DataType::Utf8View => ScalarUDF::from(ToUtf8View::new().with_timezone(timezone)),
                _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
            };
            return Ok(Transformed::new(
                udf.call(vec![unpack_top(value)]),
                true,
                TreeNodeRecursion::Jump,
            ));
        }

        if matches!(field.data_type(), DataType::Date32 | DataType::Date64)
            && let DataType::Timestamp(_, Some(label)) = value_leaf
            && (self.converts || label.as_ref() != self.timezone)
        {
            let date32 = ScalarUDF::from(Date::new(is_try))
                .call(vec![unpack_top(value), lit(self.session_timezone)]);
            let out = if *field.data_type() == DataType::Date32 && field.metadata().is_empty() {
                date32
            } else {
                cast_or_try_cast_field(date32, field, is_try)
            };
            return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
        }

        if matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_))
            && matches!(value_leaf, DataType::Timestamp(_, Some(_)))
        {
            let time_expr = cast_timestamp_ltz_to_time(
                unpack_top(value),
                field.data_type().clone(),
                self.session_timezone,
                is_try,
            );
            let with_meta = if field.metadata().is_empty() {
                time_expr
            } else {
                cast_or_try_cast_field(time_expr, Arc::clone(&field), is_try)
            };
            let truncated =
                truncate_time_expr_if_needed(with_meta, Some(source_field.as_ref()), &field);
            return Ok(Transformed::new(truncated, true, TreeNodeRecursion::Jump));
        }

        if let DataType::Timestamp(unit, Some(label)) = field.data_type() {
            let unit = *unit;
            let matches_timezone = label.as_ref() == self.timezone;
            if self.converts
                && matches_timezone
                && matches!(
                    value_leaf,
                    DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64
                )
            {
                let from_date = matches!(value_leaf, DataType::Date32 | DataType::Date64);
                let instant = self.session_timestamp(
                    cast_or_try_cast(
                        unpack_top(value),
                        DataType::Timestamp(TimeUnit::Microsecond, None),
                        is_try,
                    ),
                    label,
                    is_try,
                    from_date,
                );
                let out = if unit == TimeUnit::Microsecond && field.metadata().is_empty() {
                    instant
                } else {
                    cast_or_try_cast_field(instant, field, is_try)
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
            if matches!(
                value_leaf,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ) {
                let ansi_mode = self.config.execution.enable_ansi_mode;
                let udf = ScalarUDF::from(Timestamp::try_new(
                    Some(Arc::from(self.session_timezone)),
                    ansi_mode,
                    is_try,
                )?);
                let instant = udf.call(vec![unpack_top(value)]);
                let leaf_target = if !field.is_nullable() {
                    Arc::new(field.as_ref().clone().with_nullable(true))
                } else {
                    field
                };
                let out = if unit == TimeUnit::Microsecond
                    && matches_timezone
                    && leaf_target.metadata().is_empty()
                {
                    instant
                } else {
                    cast_or_try_cast_field(instant, leaf_target, is_try)
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
        }

        if !is_try && self.converts {
            let (unpacked, unpacked_type) = unpack_nested_encoded_structs_for_target(
                unpack_top(value.clone()),
                value_leaf,
                field.data_type(),
            );
            let unique_to = unique_struct_field_names(field.data_type());
            let unique_from = unique_struct_field_names(&unpacked_type);
            let has_duplicate_names =
                unique_to != *field.data_type() || unique_from != unpacked_type;
            let cast_types = if !has_duplicate_names {
                nested_session_cast_types(&unpacked_type, field.data_type(), self.timezone)
            } else if unpacked_type.is_null()
                || data_types_have_aligned_struct_names(&unpacked_type, field.data_type())
            {
                nested_session_cast_types(&unique_from, &unique_to, self.timezone)
            } else {
                None
            };
            if let Some(types) = cast_types
                && types.converted
            {
                // The TIMESTAMP_NTZ and DATE values convert in a nested value too, and the other
                // values cast to their target type first. Untouched TIMESTAMP_NTZ leaves stay
                // TIMESTAMP_NTZ across the pre-conversion cast (satisfying Map key evolution rules)
                // and are masked as Int64 via StructRename right around ConvertTz.
                let start_type = if has_duplicate_names {
                    &unique_from
                } else {
                    &unpacked_type
                };
                let clean_start = with_nullable_null_list_elements_inner(start_type, true);
                let clean_pre_cast = with_nullable_null_list_elements_inner(&types.pre_cast, true);
                let input = if !unpacked_type.is_null() && clean_start != unpacked_type {
                    let args = if has_duplicate_names {
                        vec![unpacked, lit(true)]
                    } else {
                        vec![unpacked]
                    };
                    ScalarUDF::from(StructRename::new(clean_start)).call(args)
                } else {
                    unpacked
                };
                let pre_cast = cast(input, clean_pre_cast.clone());
                let masked = if clean_pre_cast == types.masked_ntz {
                    pre_cast
                } else {
                    let args = if tightens_nested_nullability(&clean_pre_cast, &types.masked_ntz) {
                        vec![pre_cast, lit(true)]
                    } else {
                        vec![pre_cast]
                    };
                    ScalarUDF::from(StructRename::new(types.masked_ntz)).call(args)
                };
                let instant = self.session_timestamp(
                    masked,
                    &Arc::from(self.timezone),
                    false,
                    types.has_date,
                );
                let unmasked = if types.has_int64_mask {
                    ScalarUDF::from(StructRename::new(types.unmasked_out)).call(vec![instant])
                } else {
                    instant
                };
                let is_type_only =
                    field.name().is_empty() && field.is_nullable() && field.metadata().is_empty();
                let target_meta = if is_type_only {
                    let mut meta = source_field.metadata().clone();
                    for key in TYPE_METADATA_KEYS {
                        meta.remove(key);
                    }
                    meta
                } else {
                    field.metadata().clone()
                };
                let rename_to_target = |expr: Expr| {
                    ScalarUDF::from(
                        StructRename::new(field.data_type().clone())
                            .with_target_metadata(&target_meta),
                    )
                    .call(vec![expr])
                };
                let out = if has_duplicate_names {
                    let converted = if types.timestamp_is_target {
                        unmasked
                    } else {
                        cast(unmasked, with_nullable_null_list_elements(&unique_to))
                    };
                    rename_to_target(converted)
                } else if types.timestamp_is_target {
                    if target_meta.is_empty() {
                        unmasked
                    } else {
                        rename_to_target(unmasked)
                    }
                } else {
                    let castable_to = with_nullable_null_list_elements(field.data_type());
                    if &castable_to == field.data_type() && target_meta.is_empty() {
                        cast(unmasked, castable_to)
                    } else {
                        rename_to_target(cast(unmasked, castable_to))
                    }
                };
                return Ok(Transformed::new(out, true, TreeNodeRecursion::Jump));
            }
        }

        Ok(Transformed::new(
            cast_or_try_cast_field(value, field, is_try),
            transformed,
            TreeNodeRecursion::Jump,
        ))
    }

    /// The TIMESTAMP_NTZ values, which are microseconds, as TIMESTAMP in the session time zone.
    fn session_timestamp(
        &self,
        value: Expr,
        label: &Arc<str>,
        is_try: bool,
        bijective_preimage: bool,
    ) -> Expr {
        ScalarUDF::from(
            ConvertTz::cast(is_try)
                .with_bijective_preimage(bijective_preimage)
                .with_output_timezone(Some(Arc::clone(label))),
        )
        .call(vec![lit(self.session_timezone), lit("UTC"), value])
    }

    /// Returns the TIMESTAMP_NTZ value under `cast_expr` and the wall-clock time of `constant`
    /// in the time zone of the cast, when that time casts back to the constant.
    fn unwrap_pair(
        &self,
        cast_expr: &Expr,
        constant: &Expr,
        schema: &DFSchema,
    ) -> Option<(Expr, Expr)> {
        let Expr::Cast(Cast { expr: value, field }) = cast_expr else {
            return None;
        };
        let DataType::Timestamp(unit, Some(timezone)) = field.data_type() else {
            return None;
        };
        // A constant value is converted like any other cast, and the optimizer folds the
        // comparison, like Spark's constant folding before it unwraps casts.
        if is_foldable_constant(value) {
            return None;
        }
        let DataType::Timestamp(value_unit, None) = value.get_type(schema).ok()? else {
            return None;
        };
        let utc_ticks = self.timestamp_constant_ticks(constant, *unit, schema)?;
        let cast_tz = if timezone.as_ref() == self.timezone {
            self.spark_tz
        } else {
            SparkTimeZone::parse(timezone).ok()?
        };
        let wall = cast_tz.utc_to_local_ticks(utc_ticks, *unit)?;
        if !is_in_chrono_datetime_range(wall, *unit)
            || cast_tz.local_to_utc_ticks(wall, *unit) != Some(utc_ticks)
        {
            return None;
        }
        let value = if value_unit == *unit {
            value.as_ref().clone()
        } else {
            cast(value.as_ref().clone(), DataType::Timestamp(*unit, None))
        };
        Some((value, lit(timestamp_scalar(wall, *unit))))
    }

    /// The value of a constant expression, rewriting any inner session-timezone casts first before
    /// folding like Spark's constant folding.
    fn constant_value(&self, constant: &Expr, schema: &DFSchema) -> Option<ScalarValue> {
        if !is_foldable_constant(constant) {
            return None;
        }
        let constant = match constant {
            Expr::Literal(..) => constant.clone(),
            _ => {
                let rewritten = constant
                    .clone()
                    .transform_down(|expr| self.rewrite(expr, schema))
                    .ok()?
                    .data;
                self.simplifier
                    .get_or_init(|| {
                        ExprSimplifier::new(
                            SimplifyContext::builder()
                                .with_schema(Arc::new(DFSchema::empty()))
                                .with_config_options(Arc::new(self.config.clone()))
                                .with_query_execution_start_time(
                                    effective_query_start(self.config, None).to_datetime_utc(),
                                )
                                .build(),
                        )
                    })
                    .simplify(rewritten)
                    .ok()?
            }
        };
        match constant {
            Expr::Literal(value, _) => Some(value),
            _ => None,
        }
    }

    /// The UTC ticks of a TIMESTAMP constant in `unit`, evaluating a constant expression such as
    /// `TIMESTAMP '...' - INTERVAL 1 DAY` like Spark's constant folding.
    fn timestamp_constant_ticks(
        &self,
        constant: &Expr,
        unit: TimeUnit,
        schema: &DFSchema,
    ) -> Option<i64> {
        let value = self.constant_value(constant, schema)?;
        let ticks = match (value, unit) {
            (ScalarValue::TimestampSecond(Some(v), Some(_)), TimeUnit::Second)
            | (ScalarValue::TimestampMillisecond(Some(v), Some(_)), TimeUnit::Millisecond)
            | (ScalarValue::TimestampMicrosecond(Some(v), Some(_)), TimeUnit::Microsecond)
            | (ScalarValue::TimestampNanosecond(Some(v), Some(_)), TimeUnit::Nanosecond) => v,
            _ => return None,
        };
        is_in_chrono_datetime_range(ticks, unit).then_some(ticks)
    }
}

fn is_in_chrono_datetime_range(ticks: i64, unit: TimeUnit) -> bool {
    match unit {
        TimeUnit::Second => chrono::DateTime::from_timestamp(ticks, 0).is_some(),
        TimeUnit::Millisecond => chrono::DateTime::from_timestamp_millis(ticks).is_some(),
        TimeUnit::Microsecond => chrono::DateTime::from_timestamp_micros(ticks).is_some(),
        TimeUnit::Nanosecond => true,
    }
}

/// Whether the plan node has a cast to TIMESTAMP, STRING, DATE, or TIME that may depend on the
/// session time zone.
fn has_timestamp_cast(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            found = matches!(
                expr,
                Expr::Cast(Cast { field, .. }) | Expr::TryCast(TryCast { field, .. })
                    if has_timestamp(field.data_type())
                        || field.data_type().is_string()
                        || matches!(
                            field.data_type(),
                            DataType::Date32
                                | DataType::Date64
                                | DataType::Time32(_)
                                | DataType::Time64(_)
                        )
            );
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    Ok(found)
}

/// Whether the type is or has TIMESTAMP values.
fn has_timestamp(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, Some(_)) => true,
        DataType::Dictionary(_, inner) => has_timestamp(inner),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_timestamp(field.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_timestamp(field.data_type())),
        _ => false,
    }
}

struct NestedSessionCastTypes {
    pre_cast: DataType,
    masked_ntz: DataType,
    unmasked_out: DataType,
    converted: bool,
    has_date: bool,
    has_int64_mask: bool,
    timestamp_is_target: bool,
}

/// Returns `None` when a value becomes TIMESTAMP_NTZ, which `ConvertTz` would convert, unless it is
/// an untouched TIMESTAMP_NTZ value (or NULL), which is masked as `Int64` around `ConvertTz`.
fn nested_session_cast_types(
    from: &DataType,
    to: &DataType,
    timezone: &str,
) -> Option<NestedSessionCastTypes> {
    if !to.is_nested() {
        return None;
    }
    nested_session_cast_types_inner(from, to, timezone, false)
}

fn with_field_data_type(field: &FieldRef, data_type: DataType) -> FieldRef {
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn mask_timestamp_ntz_as_int64(to: &DataType) -> Option<DataType> {
    match to {
        DataType::Timestamp(_, None) => Some(DataType::Int64),
        DataType::List(field) => Some(DataType::List(with_field_data_type(
            field,
            mask_timestamp_ntz_as_int64(field.data_type())?,
        ))),
        DataType::LargeList(field) => Some(DataType::LargeList(with_field_data_type(
            field,
            mask_timestamp_ntz_as_int64(field.data_type())?,
        ))),
        DataType::FixedSizeList(field, size) => Some(DataType::FixedSizeList(
            with_field_data_type(field, mask_timestamp_ntz_as_int64(field.data_type())?),
            *size,
        )),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return None;
            };
            let [k, v] = kv.as_ref() else {
                return None;
            };
            let kd = mask_timestamp_ntz_as_int64(k.data_type())?;
            let vd = mask_timestamp_ntz_as_int64(v.data_type())?;
            Some(DataType::Map(
                with_field_data_type(
                    entries,
                    DataType::Struct(
                        vec![with_field_data_type(k, kd), with_field_data_type(v, vd)].into(),
                    ),
                ),
                *sorted,
            ))
        }
        DataType::Struct(fields) => Some(DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    mask_timestamp_ntz_as_int64(f.data_type()).map(|dt| with_field_data_type(f, dt))
                })
                .collect::<Option<_>>()?,
        )),
        _ if has_timestamp_ntz(to) => None,
        _ => Some(to.clone()),
    }
}

fn null_target_session_cast_types(to: &DataType) -> Option<NestedSessionCastTypes> {
    let masked_ntz = mask_timestamp_ntz_as_int64(to)?;
    let has_int64_mask = masked_ntz != *to;
    Some(NestedSessionCastTypes {
        pre_cast: to.clone(),
        masked_ntz,
        unmasked_out: to.clone(),
        converted: false,
        has_date: false,
        has_int64_mask,
        timestamp_is_target: true,
    })
}

fn with_nullable_null_list_elements(data_type: &DataType) -> DataType {
    with_nullable_null_list_elements_inner(data_type, false)
}

fn with_nullable_null_list_elements_inner(
    data_type: &DataType,
    include_map_keys: bool,
) -> DataType {
    let map_list_elem = |field: &FieldRef| {
        let inner = with_nullable_null_list_elements_inner(field.data_type(), include_map_keys);
        let nullable = field.is_nullable() || inner.is_null();
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(inner)
                .with_nullable(nullable),
        )
    };
    match data_type {
        DataType::List(field) => DataType::List(map_list_elem(field)),
        DataType::LargeList(field) => DataType::LargeList(map_list_elem(field)),
        DataType::ListView(field) => DataType::ListView(map_list_elem(field)),
        DataType::LargeListView(field) => DataType::LargeListView(map_list_elem(field)),
        DataType::FixedSizeList(field, 0) => DataType::FixedSizeList(map_list_elem(field), 0),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(
            with_field_data_type(
                field,
                with_nullable_null_list_elements_inner(field.data_type(), include_map_keys),
            ),
            *size,
        ),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return data_type.clone();
            };
            let [k, v] = kv.as_ref() else {
                return data_type.clone();
            };
            let new_k = if include_map_keys {
                with_field_data_type(
                    k,
                    with_nullable_null_list_elements_inner(k.data_type(), true),
                )
            } else {
                Arc::clone(k)
            };
            DataType::Map(
                with_field_data_type(
                    entries,
                    DataType::Struct(
                        vec![
                            new_k,
                            with_field_data_type(
                                v,
                                with_nullable_null_list_elements_inner(
                                    v.data_type(),
                                    include_map_keys,
                                ),
                            ),
                        ]
                        .into(),
                    ),
                ),
                *sorted,
            )
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| {
                    with_field_data_type(
                        f,
                        with_nullable_null_list_elements_inner(f.data_type(), include_map_keys),
                    )
                })
                .collect(),
        ),
        _ => data_type.clone(),
    }
}

fn tightens_nested_nullability(source: &DataType, target: &DataType) -> bool {
    let check_field = |sf: &Field, tf: &Field| {
        (sf.is_nullable() && !tf.is_nullable())
            || tightens_nested_nullability(sf.data_type(), tf.data_type())
    };
    match (
        unwrap_dictionary_and_ree(source),
        unwrap_dictionary_and_ree(target),
    ) {
        (DataType::Struct(s), DataType::Struct(t)) => {
            s.iter().zip(t.iter()).any(|(sf, tf)| check_field(sf, tf))
        }
        (DataType::List(sf), DataType::List(tf))
        | (DataType::LargeList(sf), DataType::LargeList(tf))
        | (DataType::ListView(sf), DataType::ListView(tf))
        | (DataType::LargeListView(sf), DataType::LargeListView(tf)) => check_field(sf, tf),
        (DataType::FixedSizeList(sf, _), DataType::FixedSizeList(tf, _)) => check_field(sf, tf),
        (DataType::Map(se, _), DataType::Map(te, _)) => check_field(se, te),
        _ => false,
    }
}

fn can_struct_rename_pre_cast(
    from: &DataType,
    masked_ntz: &DataType,
    unmasked_out: &DataType,
) -> bool {
    match (from, masked_ntz, unmasked_out) {
        (DataType::Struct(sf), DataType::Struct(mf), DataType::Struct(uf)) => {
            sf.len() == mf.len()
                && mf.len() == uf.len()
                && sf.iter().zip(mf.iter()).zip(uf.iter()).all(|((s, m), u)| {
                    s.name() == m.name()
                        && !(s.data_type().is_null() && !m.is_nullable())
                        && can_struct_rename_pre_cast(s.data_type(), m.data_type(), u.data_type())
                })
        }
        (DataType::List(sf), DataType::List(mf), DataType::List(uf))
        | (DataType::LargeList(sf), DataType::LargeList(mf), DataType::LargeList(uf))
        | (DataType::ListView(sf), DataType::ListView(mf), DataType::ListView(uf))
        | (DataType::LargeListView(sf), DataType::LargeListView(mf), DataType::LargeListView(uf)) => {
            if sf.data_type().is_null() {
                !sf.is_nullable() || mf.is_nullable()
            } else {
                can_struct_rename_pre_cast(sf.data_type(), mf.data_type(), uf.data_type())
            }
        }
        (
            DataType::FixedSizeList(sf, s_sz),
            DataType::FixedSizeList(mf, m_sz),
            DataType::FixedSizeList(uf, u_sz),
        ) if s_sz == m_sz && m_sz == u_sz => {
            if sf.data_type().is_null() {
                (!sf.is_nullable() && *s_sz == 0) || mf.is_nullable()
            } else {
                can_struct_rename_pre_cast(sf.data_type(), mf.data_type(), uf.data_type())
            }
        }
        (DataType::Map(se, s_sorted), DataType::Map(me, m_sorted), DataType::Map(ue, u_sorted))
            if s_sorted == m_sorted && m_sorted == u_sorted =>
        {
            if let DataType::Struct(skv) = se.data_type()
                && let [sk, sv] = skv.as_ref()
                && sk.data_type().is_null()
                && sv.data_type().is_null()
            {
                true
            } else {
                can_struct_rename_pre_cast(se.data_type(), me.data_type(), ue.data_type())
            }
        }
        (
            DataType::Dictionary(sk, sv),
            DataType::Dictionary(mk, mv),
            DataType::Dictionary(uk, uv),
        ) if sk == mk && mk == uk => can_struct_rename_pre_cast(sv, mv, uv),
        (DataType::Dictionary(_, sv), m, u) if can_cast_types(from, sv) => {
            can_struct_rename_pre_cast(sv, m, u)
        }
        (
            DataType::RunEndEncoded(sr, sv),
            DataType::RunEndEncoded(mr, mv),
            DataType::RunEndEncoded(ur, uv),
        ) if sr.data_type() == mr.data_type()
            && mr.data_type() == ur.data_type()
            && matches!(
                sr.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) =>
        {
            can_struct_rename_pre_cast(sv.data_type(), mv.data_type(), uv.data_type())
        }
        (DataType::RunEndEncoded(sr, sv), m, u)
            if matches!(
                sr.data_type(),
                DataType::Int16 | DataType::Int32 | DataType::Int64
            ) && can_cast_types(from, sv.data_type()) =>
        {
            can_struct_rename_pre_cast(sv.data_type(), m, u)
        }
        (DataType::Null, _, _) => true,
        (DataType::Timestamp(s_unit, None), DataType::Int64, DataType::Timestamp(u_unit, None)) => {
            s_unit == u_unit
        }
        (s, m, _) => s == m || is_compatible_string_or_binary_storage(s, m),
    }
}

fn nested_session_cast_types_inner(
    from: &DataType,
    to: &DataType,
    timezone: &str,
    in_map_key: bool,
) -> Option<NestedSessionCastTypes> {
    let from_leaf = unwrap_dictionary_and_ree(from);
    let nested = |from: &FieldRef,
                  is_variable_or_empty: bool,
                  to: &FieldRef,
                  f: &dyn Fn(FieldRef) -> DataType| {
        if from.data_type().is_null() {
            if !from.is_nullable() && is_variable_or_empty {
                let target_list = f(Arc::clone(to));
                let mut null_list = null_target_session_cast_types(&target_list)?;
                // Keep a 0-element `List(non-null Null)` (`array()`) as a nullable `Null` list
                // across DataFusion's pre-conversion `Expr::Cast` (whose
                // `validate_field_compatibility` rejects `Null -> non-null T`), then retype its
                // 0-element child array via `StructRename`.
                null_list.pre_cast = f(Arc::new(Field::new(to.name(), DataType::Null, true)));
                return Some(null_list);
            }
            if !to.is_nullable() {
                return None;
            }
        }
        let types = nested_session_cast_types_inner(
            from.data_type(),
            to.data_type(),
            timezone,
            in_map_key,
        )?;
        let pre_nullable = to.is_nullable() || from.is_nullable();
        Some(NestedSessionCastTypes {
            pre_cast: f(Arc::new(
                to.as_ref()
                    .clone()
                    .with_data_type(types.pre_cast)
                    .with_nullable(pre_nullable),
            )),
            masked_ntz: f(with_field_data_type(to, types.masked_ntz)),
            unmasked_out: f(with_field_data_type(to, types.unmasked_out)),
            converted: types.converted,
            has_date: types.has_date,
            has_int64_mask: types.has_int64_mask,
            timestamp_is_target: types.timestamp_is_target,
        })
    };
    let struct_types =
        |fields: Vec<(&FieldRef, bool, NestedSessionCastTypes)>| NestedSessionCastTypes {
            pre_cast: DataType::Struct(
                fields
                    .iter()
                    .map(|(to_field, pre_nullable, types)| {
                        Arc::new(
                            to_field
                                .as_ref()
                                .clone()
                                .with_data_type(types.pre_cast.clone())
                                .with_nullable(*pre_nullable),
                        )
                    })
                    .collect(),
            ),
            masked_ntz: DataType::Struct(
                fields
                    .iter()
                    .map(|(to_field, _, types)| {
                        with_field_data_type(to_field, types.masked_ntz.clone())
                    })
                    .collect(),
            ),
            unmasked_out: DataType::Struct(
                fields
                    .iter()
                    .map(|(to_field, _, types)| {
                        with_field_data_type(to_field, types.unmasked_out.clone())
                    })
                    .collect(),
            ),
            converted: fields.iter().any(|(_, _, types)| types.converted),
            has_date: fields.iter().any(|(_, _, types)| types.has_date),
            has_int64_mask: fields.iter().any(|(_, _, types)| types.has_int64_mask),
            timestamp_is_target: fields.iter().all(|(_, _, types)| types.timestamp_is_target),
        };
    let mut types = match (from_leaf, to) {
        (
            DataType::Timestamp(_, None) | DataType::Date32 | DataType::Date64,
            DataType::Timestamp(unit, Some(label)),
        ) if label.as_ref() == timezone => Some(NestedSessionCastTypes {
            pre_cast: DataType::Timestamp(TimeUnit::Microsecond, None),
            masked_ntz: DataType::Timestamp(TimeUnit::Microsecond, None),
            unmasked_out: DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(timezone))),
            converted: true,
            has_date: matches!(from_leaf, DataType::Date32 | DataType::Date64),
            has_int64_mask: false,
            timestamp_is_target: *unit == TimeUnit::Microsecond,
        }),
        (DataType::Null, to) if has_timestamp_ntz(to) => null_target_session_cast_types(to),
        // An untouched TIMESTAMP_NTZ value stays TIMESTAMP_NTZ across the pre-conversion cast and
        // is masked as Int64 via StructRename around ConvertTz.
        (DataType::Timestamp(_, None), DataType::Timestamp(to_unit, None)) => {
            Some(NestedSessionCastTypes {
                pre_cast: DataType::Timestamp(*to_unit, None),
                masked_ntz: DataType::Int64,
                unmasked_out: DataType::Timestamp(*to_unit, None),
                converted: false,
                has_date: false,
                has_int64_mask: true,
                timestamp_is_target: true,
            })
        }
        (DataType::List(from), DataType::List(to)) => nested(from, true, to, &DataType::List),
        (DataType::LargeList(from), DataType::List(to)) => nested(from, true, to, &DataType::List),
        (DataType::FixedSizeList(from, size), DataType::List(to)) => {
            nested(from, *size == 0, to, &DataType::List)
        }
        (DataType::List(from), DataType::LargeList(to)) => {
            nested(from, true, to, &DataType::LargeList)
        }
        (DataType::LargeList(from), DataType::LargeList(to)) => {
            nested(from, true, to, &DataType::LargeList)
        }
        (DataType::FixedSizeList(from, size), DataType::LargeList(to)) => {
            nested(from, *size == 0, to, &DataType::LargeList)
        }
        (DataType::FixedSizeList(from, size), DataType::FixedSizeList(to, to_size))
            if size == to_size =>
        {
            nested(from, *size == 0, to, &|field| {
                DataType::FixedSizeList(field, *size)
            })
        }
        (DataType::Map(from, from_sorted), DataType::Map(to, sorted)) if from_sorted == sorted => {
            let (DataType::Struct(from_kv), DataType::Struct(to_kv)) =
                (from.data_type(), to.data_type())
            else {
                return None;
            };
            let ([from_k, from_v], [to_k, to_v]) = (from_kv.as_ref(), to_kv.as_ref()) else {
                return None;
            };
            let from_map = DataType::Map(Arc::clone(from), *sorted);
            let target_map = DataType::Map(Arc::clone(to), *sorted);
            if from_k.data_type().is_null() && from_v.data_type().is_null() {
                let mut null_map = null_target_session_cast_types(&target_map)?;
                // Keep empty `Map<Null, Null>` untouched across DataFusion's pre-conversion
                // `Expr::Cast` (whose `validate_map_key_data_type` rejects `Null -> K` when `V`
                // contains a Struct), then retype its 0-entry schema via `StructRename`.
                null_map.pre_cast = from_map;
                return Some(null_map);
            }
            let k_types = nested_session_cast_types_inner(
                from_k.data_type(),
                to_k.data_type(),
                timezone,
                true,
            )?;
            let v_types = nested_session_cast_types_inner(
                from_v.data_type(),
                to_v.data_type(),
                timezone,
                in_map_key,
            )?;
            let build_map =
                |kd: DataType, vd: DataType, entries_nullable: bool, val_nullable: bool| {
                    DataType::Map(
                        Arc::new(
                            to.as_ref()
                                .clone()
                                .with_data_type(DataType::Struct(
                                    vec![
                                        with_field_data_type(to_k, kd),
                                        Arc::new(
                                            to_v.as_ref()
                                                .clone()
                                                .with_data_type(vd)
                                                .with_nullable(val_nullable),
                                        ),
                                    ]
                                    .into(),
                                ))
                                .with_nullable(entries_nullable),
                        ),
                        *sorted,
                    )
                };
            let pre_cast_map = build_map(
                k_types.pre_cast,
                v_types.pre_cast,
                to.is_nullable() || from.is_nullable(),
                to_v.is_nullable() || from_v.is_nullable(),
            );
            let masked_map = build_map(
                k_types.masked_ntz,
                v_types.masked_ntz,
                to.is_nullable(),
                to_v.is_nullable(),
            );
            let unmasked_map = build_map(
                k_types.unmasked_out,
                v_types.unmasked_out,
                to.is_nullable(),
                to_v.is_nullable(),
            );
            if (requires_nested_struct_cast(&from_map, &pre_cast_map)
                && validate_data_type_compatibility("", &from_map, &pre_cast_map).is_err())
                || (!k_types.timestamp_is_target
                    && requires_nested_struct_cast(&unmasked_map, &target_map))
            {
                return None;
            }
            Some(NestedSessionCastTypes {
                pre_cast: pre_cast_map,
                masked_ntz: masked_map,
                unmasked_out: unmasked_map,
                converted: k_types.converted || v_types.converted,
                has_date: k_types.has_date || v_types.has_date,
                has_int64_mask: k_types.has_int64_mask || v_types.has_int64_mask,
                timestamp_is_target: k_types.timestamp_is_target && v_types.timestamp_is_target,
            })
        }
        (DataType::Struct(from), DataType::Struct(to)) => {
            if !has_unique_field_names(from)
                || !has_unique_field_names(to)
                || (!from.is_empty()
                    && !from
                        .iter()
                        .any(|sf| to.iter().any(|tf| sf.name() == tf.name())))
            {
                return None;
            }
            let fields = to
                .iter()
                .map(|to_field| {
                    let (from_type, pre_nullable) = if let Some(from_field) =
                        from.iter().find(|sf| sf.name() == to_field.name())
                    {
                        if from_field.data_type().is_null() && !to_field.is_nullable() {
                            return None;
                        }
                        (
                            from_field.data_type(),
                            to_field.is_nullable() || from_field.is_nullable(),
                        )
                    } else if to_field.is_nullable() {
                        (&DataType::Null, true)
                    } else {
                        return None;
                    };
                    nested_session_cast_types_inner(
                        from_type,
                        to_field.data_type(),
                        timezone,
                        in_map_key,
                    )
                    .map(|types| (to_field, pre_nullable, types))
                })
                .collect::<Option<Vec<_>>>()?;
            Some(struct_types(fields))
        }
        (_, to) if has_timestamp_ntz(to) => None,
        (_, to) => Some(NestedSessionCastTypes {
            pre_cast: to.clone(),
            masked_ntz: to.clone(),
            unmasked_out: to.clone(),
            converted: false,
            has_date: false,
            has_int64_mask: false,
            timestamp_is_target: true,
        }),
    }?;
    // DataFusion's `validate_map_key_data_type` rejects any `List`/`Map` child field name or
    // nullability change at any depth inside a `Map` key. Whenever `StructRename` can directly
    // convert `from` to `types.masked_ntz`, keep `types.pre_cast == *from` across `pre_cast` and
    // let the pre-`ConvertTz` `StructRename` rewrite the key schema directly.
    if in_map_key && can_struct_rename_pre_cast(from, &types.masked_ntz, &types.unmasked_out) {
        types.pre_cast = from.clone();
    }
    Some(types)
}

fn cast_or_try_cast(expr: Expr, data_type: DataType, is_try: bool) -> Expr {
    if is_try {
        try_cast(expr, data_type)
    } else {
        cast(expr, data_type)
    }
}

fn cast_or_try_cast_field(expr: Expr, field: FieldRef, is_try: bool) -> Expr {
    if is_try {
        Expr::TryCast(TryCast::new_from_field(Box::new(expr), field))
    } else {
        Expr::Cast(Cast::new_from_field(Box::new(expr), field))
    }
}

fn is_comparison(op: Operator) -> bool {
    matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    )
}

/// Whether the expression is a constant that the optimizer evaluates before comparing it.
fn is_foldable_constant(expr: &Expr) -> bool {
    !expr
        .exists(|expr| {
            Ok(match expr {
                Expr::Literal(..)
                | Expr::Cast(_)
                | Expr::TryCast(_)
                | Expr::BinaryExpr(_)
                | Expr::Negative(_) => false,
                // Functions without arguments, such as `current_timestamp()`, depend on the query
                // execution time.
                Expr::ScalarFunction(function) => match function.func.signature().volatility {
                    Volatility::Immutable => false,
                    Volatility::Stable => function.args.is_empty(),
                    Volatility::Volatile => true,
                },
                _ => true,
            })
        })
        .unwrap_or(true)
}

fn timestamp_scalar(value: i64, unit: TimeUnit) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(Some(value), None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(value), None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(Some(value), None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(Some(value), None),
    }
}
