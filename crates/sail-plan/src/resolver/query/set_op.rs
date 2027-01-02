// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit, UnionFields};
use datafusion::functions_window::row_number::row_number_udwf;
use datafusion::logical_expr::expr::NullTreatment;
use datafusion::optimizer::AnalyzerRule;
use datafusion_common::{Column, DFSchema, JoinType, NullEquality, ScalarValue};
use datafusion_expr::builder::project;
use datafusion_expr::expr::{
    Alias, Cast, FieldMetadata, HigherOrderFunction, Lambda, LambdaVariable, WindowFunctionParams,
};
use datafusion_expr::{
    Expr, ExprSchemable, HigherOrderUDF, LogicalPlan, LogicalPlanBuilder, ScalarUDF, Union,
    WindowFrame, WindowFunctionDefinition, cast, expr, lit, when,
};
use datafusion_functions::core::get_field;
use sail_common::spec;
use sail_common_datafusion::data_type::{
    data_types_have_aligned_struct_names, has_aligned_field_names, has_unique_field_names,
    list_element_field, logical_values_nullable, normalize_map_entries_nullability,
    unpacked_values_nullable, unwrap_dictionary_and_ree, unwrap_encoded_field,
};
use sail_common_datafusion::metadata::{
    SPARK_TIME_PRECISION_METADATA_KEY, TYPE_METADATA_KEYS, cast_output_nullable,
    cast_with_type_metadata, coerce_nested_type, coerced_type_field, data_type_contains_ree_time,
    explicit_cast_target_field, field_time_precision, fields_have_same_logical_type,
    overlay_type_metadata, sync_top_level_type_metadata,
};
use sail_common_datafusion::schema::is_opaque_storage_field;
use sail_common_datafusion::type_coercion::binary_type_coercion::set_operation_coercion;
use sail_common_datafusion::variant::{
    EXTENSION_TYPE_METADATA_KEY, is_marked_variant_storage_type,
};
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::conversion::to_string::{ToLargeUtf8, ToUtf8, ToUtf8View};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_cast::cast_timestamp_ntz_to_ltz;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_function::scalar::r#struct::struct_rename::{
    StructRename, cast_struct_positionally_to_field,
};
use sail_logical_optimizer::type_coercion::{TypeCoercion, coerce_expr_to_target_field};

use crate::error::{PlanError, PlanResult};
use crate::function::datetime_utils::{
    cast_to_common_timestamp_type_with_field, session_timestamp_targets,
};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Align nested structs (and arrays of structs) by name for `unionByName`, matching
    /// Spark's `UnionByNameTransformer`. Null parent structs and null array elements remain
    /// null rather than becoming non-null structs of null children.
    fn align_union_structs(
        &self,
        left: Expr,
        left_field: &Field,
        right: Expr,
        right_field: &Field,
        allow_missing: bool,
        list_depth: usize,
    ) -> PlanResult<(Expr, Expr)> {
        if has_aligned_union_by_name_fields(left_field, right_field) {
            return Ok((left, right));
        }

        let left_u = unwrap_encoded_field(left_field);
        let right_u = unwrap_encoded_field(right_field);
        let unpack = |expr: Expr, raw: &Field, unwrapped: &Field| {
            if raw.data_type() == unwrapped.data_type() {
                expr
            } else {
                cast(expr, unwrapped.data_type().clone())
            }
        };

        if let (Some(left_elem), Some(right_elem)) = (
            list_element_field(left_u.data_type()),
            list_element_field(right_u.data_type()),
        ) {
            let left_param = format!("__sail_union_by_name_l_{list_depth}");
            let right_param = format!("__sail_union_by_name_r_{list_depth}");
            let left_var = Expr::LambdaVariable(LambdaVariable::new(
                left_param.clone(),
                Some(Arc::clone(left_elem)),
            ));
            let right_var = Expr::LambdaVariable(LambdaVariable::new(
                right_param.clone(),
                Some(Arc::clone(right_elem)),
            ));
            let (left_body, right_body) = self.align_union_structs(
                left_var.clone(),
                left_elem.as_ref(),
                right_var.clone(),
                right_elem.as_ref(),
                allow_missing,
                list_depth + 1,
            )?;
            let wrap_list = |expr: Expr,
                             raw_field: &Field,
                             unwrapped_field: &Field,
                             elem: &FieldRef,
                             param: String,
                             body: Expr| {
                let unpacked = unpack(expr, raw_field, unwrapped_field);
                let list_input = match unwrapped_field.data_type() {
                    DataType::FixedSizeList(_, _) | DataType::ListView(_) => {
                        cast(unpacked, DataType::List(Arc::clone(elem)))
                    }
                    DataType::LargeListView(_) => {
                        cast(unpacked, DataType::LargeList(Arc::clone(elem)))
                    }
                    _ => unpacked,
                };
                Expr::HigherOrderFunction(HigherOrderFunction::new(
                    Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                    vec![list_input, Expr::Lambda(Lambda::new(vec![param], body))],
                ))
            };
            let left_out = if allow_missing && left_body != left_var {
                wrap_list(left, left_field, &left_u, left_elem, left_param, left_body)
            } else {
                left
            };
            let right_out = if right_body != right_var {
                wrap_list(
                    right,
                    right_field,
                    &right_u,
                    right_elem,
                    right_param,
                    right_body,
                )
            } else {
                right
            };
            return Ok((left_out, right_out));
        }

        let (DataType::Struct(left_fields), DataType::Struct(right_fields)) =
            (left_u.data_type(), right_u.data_type())
        else {
            return Ok((left, right));
        };

        let check_unique_fields = |fields: &Fields| -> PlanResult<()> {
            let mut seen = HashSet::with_capacity(fields.len());
            for field in fields {
                if !seen.insert(self.merge_name_key(field.name())) {
                    return Err(PlanError::analysis(format!(
                        "Ambiguous reference to duplicate struct field '{}'",
                        field.name()
                    )));
                }
            }
            Ok(())
        };
        check_unique_fields(left_fields)?;
        check_unique_fields(right_fields)?;

        let field_expr =
            |expr: &Expr, name: &str| get_field().call(vec![expr.clone(), lit(name.to_string())]);

        if !allow_missing {
            if left_fields.len() != right_fields.len() {
                return Err(PlanError::analysis(format!(
                    "Cannot resolve struct fields for unionByName: left has {} fields whereas right has {} fields",
                    left_fields.len(),
                    right_fields.len()
                )));
            }
            let right_val = unpack(right, right_field, &right_u);
            let right_nullable =
                right_field.is_nullable() || unpacked_values_nullable(right_field.data_type());
            let mut names = Vec::with_capacity(left_fields.len());
            let mut right_values = Vec::with_capacity(left_fields.len());
            for field in left_fields {
                let r = right_fields
                    .iter()
                    .find(|r| self.merge_name_key(r.name()) == self.merge_name_key(field.name()))
                    .ok_or_else(|| {
                        PlanError::analysis(format!(
                            "No such struct field '{}' in right struct for unionByName",
                            field.name()
                        ))
                    })?;
                names.push(field.name().clone());
                let (_, aligned_r) = self.align_union_structs(
                    field_expr(&left, field.name()),
                    field.as_ref(),
                    field_expr(&right_val, r.name()),
                    r.as_ref(),
                    false,
                    list_depth,
                )?;
                right_values.push(aligned_r);
            }
            let function = ScalarUDF::from(StructFromFields::new(names));
            let right_struct = if right_nullable {
                when(right_val.is_null(), lit(ScalarValue::Null))
                    .otherwise(function.call(right_values))?
            } else {
                function.call(right_values)
            };
            return Ok((left, right_struct));
        }

        let null_for_field = |field: &Field| -> PlanResult<Expr> {
            let nullable_field = field.clone().with_nullable(true);
            match ScalarValue::try_from(field.data_type()) {
                Ok(scalar) => {
                    let null_lit = lit(scalar);
                    if TYPE_METADATA_KEYS
                        .iter()
                        .any(|&key| field.metadata().contains_key(key))
                    {
                        Ok(cast_with_type_metadata(null_lit, &nullable_field))
                    } else {
                        Ok(null_lit)
                    }
                }
                Err(_) => Ok(cast_with_type_metadata(
                    lit(ScalarValue::Null),
                    &nullable_field,
                )),
            }
        };

        let left_val = unpack(left.clone(), left_field, &left_u);
        let right_val = unpack(right, right_field, &right_u);
        let left_nullable =
            left_field.is_nullable() || unpacked_values_nullable(left_field.data_type());
        let right_nullable =
            right_field.is_nullable() || unpacked_values_nullable(right_field.data_type());
        let mut names = Vec::with_capacity(left_fields.len() + right_fields.len());
        let mut left_values = Vec::with_capacity(left_fields.len() + right_fields.len());
        let mut right_values = Vec::with_capacity(left_fields.len() + right_fields.len());
        let mut left_changed = false;
        for field in left_fields {
            names.push(field.name().clone());
            let orig_l = field_expr(&left_val, field.name());
            if let Some(r) = right_fields
                .iter()
                .find(|r| self.merge_name_key(r.name()) == self.merge_name_key(field.name()))
            {
                let (l, r) = self.align_union_structs(
                    orig_l.clone(),
                    field.as_ref(),
                    field_expr(&right_val, r.name()),
                    r.as_ref(),
                    true,
                    list_depth,
                )?;
                left_changed |= l != orig_l;
                left_values.push(l);
                right_values.push(r);
            } else {
                left_values.push(orig_l);
                right_values.push(null_for_field(field.as_ref())?);
            }
        }
        for field in right_fields {
            if !left_fields
                .iter()
                .any(|l| self.merge_name_key(l.name()) == self.merge_name_key(field.name()))
            {
                left_changed = true;
                names.push(field.name().clone());
                left_values.push(null_for_field(field.as_ref())?);
                right_values.push(field_expr(&right_val, field.name()));
            }
        }
        let function = ScalarUDF::from(StructFromFields::new(names));
        let left_struct = if !left_changed {
            left
        } else if left_nullable {
            when(left_val.is_null(), lit(ScalarValue::Null))
                .otherwise(function.call(left_values))?
        } else {
            function.call(left_values)
        };
        let right_struct = if right_nullable {
            when(right_val.is_null(), lit(ScalarValue::Null))
                .otherwise(function.call(right_values))?
        } else {
            function.call(right_values)
        };
        Ok((left_struct, right_struct))
    }

    pub(super) async fn resolve_query_set_operation(
        &self,
        op: spec::SetOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::SetOpType;

        let spec::SetOperation {
            left,
            right,
            set_op_type,
            is_all,
            by_name,
            allow_missing_columns,
        } = op;
        let left = self.resolve_query_plan(*left, state).await?;
        let right = self.resolve_query_plan(*right, state).await?;
        match set_op_type {
            SetOpType::Union => {
                let (left, right) = if by_name {
                    let left_names = Self::get_field_names(left.schema(), state)?;
                    let right_names = Self::get_field_names(right.schema(), state)?;
                    let alias_aligned =
                        |expr: Expr, col: Column, field: &Field| {
                            if matches!(&expr, Expr::Column(c) if c == &col)
                                || field.metadata().is_empty()
                            {
                                expr.alias_qualified(col.relation, col.name)
                            } else {
                                Expr::Alias(Alias::new(expr, col.relation, col.name).with_metadata(
                                    Some(FieldMetadata::from(field.metadata().clone())),
                                ))
                            }
                        };
                    let (mut left_reordered_columns, mut right_reordered_columns): (
                        Vec<Expr>,
                        Vec<Expr>,
                    ) = left_names
                        .iter()
                        .enumerate()
                        .map(|(left_idx, left_name)| {
                            match right_names.iter().position(|right_name| {
                                self.merge_name_key(left_name) == self.merge_name_key(right_name)
                            }) {
                                Some(right_idx) => {
                                    let left_col =
                                        Column::from(left.schema().qualified_field(left_idx));
                                    let right_col =
                                        Column::from(right.schema().qualified_field(right_idx));
                                    let left_field = left.schema().field(left_idx);
                                    let right_field = right.schema().field(right_idx);
                                    let (left_expr, right_expr) = self.align_union_structs(
                                        Expr::Column(left_col.clone()),
                                        left_field,
                                        Expr::Column(right_col.clone()),
                                        right_field,
                                        allow_missing_columns,
                                        0,
                                    )?;
                                    Ok((
                                        alias_aligned(left_expr, left_col, left_field),
                                        alias_aligned(right_expr, right_col, right_field),
                                    ))
                                }
                                None if allow_missing_columns => Ok((
                                    Expr::Column(Column::from(
                                        left.schema().qualified_field(left_idx),
                                    )),
                                    Expr::Literal(ScalarValue::Null, None)
                                        .alias(state.register_field_name(left_name)),
                                )),
                                None => Err(PlanError::invalid(format!(
                                    "right column not found: {left_name}"
                                ))),
                            }
                        })
                        .collect::<PlanResult<Vec<(Expr, Expr)>>>()?
                        .into_iter()
                        .unzip();
                    if allow_missing_columns {
                        let (left_extra_columns, right_extra_columns): (Vec<Expr>, Vec<Expr>) =
                            right_names
                                .into_iter()
                                .enumerate()
                                .filter(|(_, right_name)| {
                                    !left_names.iter().any(|left_name| {
                                        self.merge_name_key(left_name)
                                            == self.merge_name_key(right_name)
                                    })
                                })
                                .map(|(right_idx, right_name)| {
                                    (
                                        Expr::Literal(ScalarValue::Null, None)
                                            .alias(state.register_field_name(right_name)),
                                        Expr::Column(Column::from(
                                            right.schema().qualified_field(right_idx),
                                        )),
                                    )
                                })
                                .collect::<Vec<(Expr, Expr)>>()
                                .into_iter()
                                .unzip();
                        right_reordered_columns.extend(right_extra_columns);
                        left_reordered_columns.extend(left_extra_columns);
                        (
                            project(left, left_reordered_columns)?,
                            project(right, right_reordered_columns)?,
                        )
                    } else {
                        (left, project(right, right_reordered_columns)?)
                    }
                } else {
                    let left_len = left.schema().fields().len();
                    let right_len = right.schema().fields().len();
                    if left_len != right_len {
                        return Err(PlanError::analysis(format!(
                            "Union schemas have different number of fields: query 1 has {left_len} fields whereas query 2 has {right_len} fields"
                        )));
                    }
                    (left, right)
                };
                let (left, right, union_fields) =
                    self.coerce_set_operation_inputs(left, right, true)?;
                // Spark Connect treats Union as a leaf for DataFrame plan IDs.
                // WithCTE restores separately reachable definition bindings.
                for field in left.schema().fields() {
                    state.clear_field_plan_ids(field.name())?;
                }
                let mut metadata = left.schema().metadata().clone();
                metadata.extend(right.schema().metadata().clone());
                let union_qualified_fields = union_fields
                    .into_iter()
                    .map(|field| (None, Arc::new(field)))
                    .collect();
                let union_schema = DFSchema::new_with_metadata(union_qualified_fields, metadata)?;
                let union_plan = LogicalPlan::Union(Union {
                    inputs: vec![Arc::new(left), Arc::new(right)],
                    schema: Arc::new(union_schema),
                });
                if is_all {
                    Ok(union_plan)
                } else {
                    Ok(LogicalPlanBuilder::from(union_plan).distinct()?.build()?)
                }
            }
            SetOpType::Except | SetOpType::Intersect => {
                // Set equality and multiplicity apply to coerced values. In
                // particular, distinct integers may become the same float.
                let config = self.ctx.state();
                let left = TypeCoercion::new().analyze(left, config.config_options())?;
                let right = TypeCoercion::new().analyze(right, config.config_options())?;
                let join_type = if matches!(set_op_type, SetOpType::Intersect) {
                    JoinType::LeftSemi
                } else {
                    JoinType::LeftAnti
                };
                let left_len = left.schema().fields().len();
                let right_len = right.schema().fields().len();

                if left_len != right_len {
                    return Err(PlanError::invalid(format!(
                        "`EXCEPT ALL` must have the same number of columns. Left has {left_len} columns, right has {right_len} columns."
                    )));
                }
                let (left, right, _) = self.coerce_set_operation_inputs(left, right, false)?;

                let mut join_keys = left
                    .schema()
                    .fields()
                    .iter()
                    .zip(right.schema().fields().iter())
                    .map(|(left_field, right_field)| {
                        (
                            Column::from_name(left_field.name()),
                            Column::from_name(right_field.name()),
                        )
                    })
                    .collect::<Vec<_>>();

                let plan = if is_all {
                    // The row numbers are internal and must not be referenceable by name.
                    let left_row_number_alias = state.next_field_id();
                    let right_row_number_alias = state.next_field_id();
                    let left_row_number_window =
                        Expr::WindowFunction(Box::new(expr::WindowFunction {
                            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                            params: WindowFunctionParams {
                                args: vec![],
                                partition_by: left
                                    .schema()
                                    .fields()
                                    .iter()
                                    .map(|field| Expr::Column(Column::from_name(field.name())))
                                    .collect::<Vec<_>>(),
                                order_by: vec![],
                                window_frame: WindowFrame::new(None),
                                filter: None,
                                null_treatment: Some(NullTreatment::RespectNulls),
                                distinct: false,
                            },
                        }))
                        .alias(left_row_number_alias.as_str());
                    let right_row_number_window =
                        Expr::WindowFunction(Box::new(expr::WindowFunction {
                            fun: WindowFunctionDefinition::WindowUDF(row_number_udwf()),
                            params: WindowFunctionParams {
                                args: vec![],
                                partition_by: right
                                    .schema()
                                    .fields()
                                    .iter()
                                    .map(|field| Expr::Column(Column::from_name(field.name())))
                                    .collect::<Vec<_>>(),
                                order_by: vec![],
                                window_frame: WindowFrame::new(None),
                                filter: None,
                                null_treatment: Some(NullTreatment::RespectNulls),
                                distinct: false,
                            },
                        }))
                        .alias(right_row_number_alias.as_str());
                    let left = LogicalPlanBuilder::from(left)
                        .window(vec![left_row_number_window])?
                        .build()?;
                    let right = LogicalPlanBuilder::from(right)
                        .window(vec![right_row_number_window])?
                        .build()?;
                    let left_join_columns = join_keys
                        .iter()
                        .map(|(left_col, _)| left_col.clone())
                        .collect::<Vec<_>>();
                    join_keys.push((
                        Column::from_name(left_row_number_alias),
                        Column::from_name(right_row_number_alias),
                    ));
                    LogicalPlanBuilder::from(left)
                        .join_detailed(
                            right,
                            join_type,
                            join_keys.into_iter().unzip(),
                            None,
                            NullEquality::NullEqualsNull,
                        )?
                        .project(left_join_columns)?
                        .build()
                } else {
                    LogicalPlanBuilder::from(left)
                        .distinct()?
                        .join_detailed(
                            right,
                            join_type,
                            join_keys.into_iter().unzip(),
                            None,
                            NullEquality::NullEqualsNull,
                        )?
                        .build()
                }?;
                Ok(plan)
            }
        }
    }

    fn coerce_set_operation_inputs(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        is_union: bool,
    ) -> PlanResult<(LogicalPlan, LogicalPlan, Vec<Field>)> {
        enum ColumnCoercionPlan {
            PositionalEqual(Field),
            AlignedWidening {
                ts_targets: Option<(DataType, DataType)>,
            },
        }

        let session_tz = &self.config.session_timezone;
        let timezone = self.config.session_timezone_label();

        // Classify each column BEFORE any session-timestamp alignment so structurally equal
        // UNION columns never run timestamp widening across mismatched struct positions, and
        // misaligned non-equal structs fail immediately.
        let plans: Vec<ColumnCoercionPlan> = left
            .schema()
            .fields()
            .iter()
            .zip(right.schema().fields())
            .map(|(left_field, right_field)| {
                if is_union
                    && let Some(merged_field) = merge_structurally_equal_union_field(
                        left_field,
                        right_field,
                        self.config.ansi_mode,
                        &timezone,
                    )
                {
                    let mut metadata = left_field.metadata().clone();
                    metadata.extend(right_field.metadata().clone());
                    let merged_meta =
                        sync_top_level_type_metadata(&metadata, merged_field.metadata());
                    let target = Field::new(
                        left_field.name(),
                        merged_field.data_type().clone(),
                        merged_field.is_nullable(),
                    )
                    .with_metadata(merged_meta);
                    return Ok(ColumnCoercionPlan::PositionalEqual(target));
                }
                if !data_types_have_aligned_struct_names(
                    left_field.data_type(),
                    right_field.data_type(),
                ) {
                    return Err(PlanError::analysis(format!(
                        "incompatible set operation types: {} and {}",
                        left_field.data_type(),
                        right_field.data_type()
                    )));
                }
                let ts_targets = session_timestamp_targets(
                    left_field.data_type(),
                    right_field.data_type(),
                    session_tz,
                )
                .filter(|(target_l, target_r)| {
                    set_operation_coercion(target_l, target_r, self.config.ansi_mode, &timezone)
                        .is_some()
                });
                Ok(ColumnCoercionPlan::AlignedWidening { ts_targets })
            })
            .collect::<PlanResult<Vec<_>>>()?;

        let (left, right) = if plans.iter().any(|plan| {
            matches!(
                plan,
                ColumnCoercionPlan::AlignedWidening {
                    ts_targets: Some(_)
                }
            )
        }) {
            let align_timestamps = |schema: &DFSchema, take_left: bool| {
                schema
                    .iter()
                    .zip(&plans)
                    .map(|((qualifier, field), plan)| {
                        let column = Expr::Column(Column::from((qualifier, field.as_ref())));
                        match plan {
                            ColumnCoercionPlan::AlignedWidening {
                                ts_targets: Some((target_l, target_r)),
                            } => cast_to_common_timestamp_type_with_field(
                                column,
                                field.as_ref(),
                                if take_left { target_l } else { target_r },
                                session_tz,
                            )
                            .alias_qualified(qualifier.cloned(), field.name()),
                            _ => column,
                        }
                    })
                    .collect::<Vec<_>>()
            };
            let left_expressions = align_timestamps(left.schema(), true);
            let right_expressions = align_timestamps(right.schema(), false);
            (
                project(left, left_expressions)?,
                project(right, right_expressions)?,
            )
        } else {
            (left, right)
        };

        let (fields, positional_renames): (Vec<Field>, Vec<bool>) = plans
            .into_iter()
            .zip(left.schema().fields().iter().zip(right.schema().fields()))
            .map(|(plan, (left_field, right_field))| match plan {
                ColumnCoercionPlan::PositionalEqual(target) => Ok((target, true)),
                ColumnCoercionPlan::AlignedWidening { .. } => {
                    let mut metadata = left_field.metadata().clone();
                    if is_union {
                        metadata.extend(right_field.metadata().clone());
                    }
                    let raw_data_type = set_operation_coercion(
                        left_field.data_type(),
                        right_field.data_type(),
                        self.config.ansi_mode,
                        &timezone,
                    )
                    .ok_or_else(|| {
                        PlanError::analysis(format!(
                            "incompatible set operation types: {} and {}",
                            left_field.data_type(),
                            right_field.data_type()
                        ))
                    })?;
                    let nullable = left_field.is_nullable() || right_field.is_nullable();
                    let preserved = Field::new(left_field.name(), raw_data_type.clone(), nullable)
                        .with_metadata(metadata);
                    let data_type = coerce_nested_type(
                        raw_data_type,
                        &[left_field.data_type(), right_field.data_type()],
                    )?;
                    let target = Field::new(left_field.name(), data_type, nullable);
                    let coerced =
                        coerced_type_field(&target, &[left_field.as_ref(), right_field.as_ref()])?;
                    Ok((overlay_type_metadata(&preserved, &coerced), false))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?
            .into_iter()
            .unzip();

        struct RewrittenBranchColumn {
            column: Column,
            col_field: FieldRef,
            expr: Expr,
            was_rewritten: bool,
            source_field: FieldRef,
        }

        // Phase 1: rewrite branch-specific temporal conversions (which may widen nested child
        // nullability when extracting fields from a nullable parent struct or applying fallible
        // temporal UDFs). Positional struct fallback columns have identical logical types on both
        // sides and are renamed directly in Phase 3.
        let rewrite_branch = |plan: &LogicalPlan| -> PlanResult<Vec<RewrittenBranchColumn>> {
            plan.schema()
                .columns()
                .into_iter()
                .zip(plan.schema().fields())
                .zip(fields.iter().zip(&positional_renames))
                .map(
                    |((column, col_field), (target_field, &positional_rename))| {
                        let value = Expr::Column(column.clone());
                        let rewritten = if positional_rename {
                            None
                        } else {
                            self.rewrite_set_operation_temporal_cast(
                                &value,
                                col_field.data_type(),
                                col_field.is_nullable(),
                                target_field.data_type(),
                                0,
                            )?
                        };
                        let was_rewritten = rewritten.is_some();
                        let expr = rewritten.unwrap_or(value);
                        let (_, source_field) = expr.to_field(plan.schema())?;
                        Ok(RewrittenBranchColumn {
                            column,
                            col_field: Arc::clone(col_field),
                            expr,
                            was_rewritten,
                            source_field,
                        })
                    },
                )
                .collect()
        };
        let left_rewritten = rewrite_branch(&left)?;
        let right_rewritten = rewrite_branch(&right)?;

        // Phase 2: widen target nullability across both post-rewrite branches before coercing
        // either branch so both branches converge on the exact same nested nullability.
        let fields: Vec<Field> = fields
            .into_iter()
            .zip(&positional_renames)
            .zip(left_rewritten.iter().zip(right_rewritten.iter()))
            .map(
                |((target_field, &positional_rename), (left_col, right_col))| {
                    if positional_rename {
                        target_field
                    } else {
                        let widened =
                            widen_field_nullability(&target_field, left_col.source_field.as_ref());
                        widen_field_nullability(&widened, right_col.source_field.as_ref())
                    }
                },
            )
            .collect();

        // Phase 3: coerce both branches against the widened target fields.
        let finalize_branch = |plan: LogicalPlan,
                               cols: Vec<RewrittenBranchColumn>|
         -> PlanResult<LogicalPlan> {
            let mut changed = false;
            let exprs = cols
                .into_iter()
                .zip(fields.iter().zip(&positional_renames))
                .map(|(col, (target_field, &positional_rename))| {
                    let expected_meta = sync_top_level_type_metadata(
                        col.col_field.metadata(),
                        target_field.metadata(),
                    );
                    let needs_coercion =
                        !fields_have_same_logical_type(col.source_field.as_ref(), target_field)
                            || col.source_field.metadata() != &expected_meta;
                    changed |= col.was_rewritten || needs_coercion;
                    let value = if needs_coercion {
                        let source_meta = sync_top_level_type_metadata(
                            col.col_field.metadata(),
                            col.source_field.metadata(),
                        );
                        let source_with_meta = if col.was_rewritten
                            && col.source_field.metadata() != &source_meta
                        {
                            Cow::Owned(col.source_field.as_ref().clone().with_metadata(source_meta))
                        } else {
                            Cow::Borrowed(col.source_field.as_ref())
                        };
                        if positional_rename {
                            let target = explicit_cast_target_field(
                                target_field.data_type().clone(),
                                cast_output_nullable(
                                    source_with_meta.as_ref(),
                                    target_field.data_type(),
                                ),
                                expected_meta,
                            );
                            if source_with_meta.data_type() == target_field.data_type() {
                                Expr::Cast(Cast::new_from_field(Box::new(col.expr), target))
                            } else {
                                cast_struct_positionally_to_field(
                                    col.expr,
                                    source_with_meta.data_type(),
                                    target,
                                    false,
                                )
                            }
                        } else {
                            coerce_expr_to_target_field(
                                col.expr,
                                source_with_meta.as_ref(),
                                target_field,
                                plan.schema(),
                            )?
                        }
                    } else {
                        col.expr
                    };
                    Ok(value.alias_qualified(col.column.relation, col.column.name))
                })
                .collect::<PlanResult<Vec<_>>>()?;
            if changed {
                Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
            } else {
                Ok(plan)
            }
        };
        let left = finalize_branch(left, left_rewritten)?;
        let right = finalize_branch(right, right_rewritten)?;
        let resolved_fields = fields
            .into_iter()
            .zip(left.schema().fields().iter().zip(right.schema().fields()))
            .map(|(field, (left_field, right_field))| {
                field.with_nullable(left_field.is_nullable() || right_field.is_nullable())
            })
            .collect();
        Ok((left, right, resolved_fields))
    }

    /// Rewrite only the temporal conversions that differ from Arrow's cast.
    /// Numeric widening and unchanged subtrees stay in the final generic cast.
    fn rewrite_set_operation_temporal_cast(
        &self,
        value: &Expr,
        source_type: &DataType,
        source_nullable: bool,
        target_type: &DataType,
        list_depth: usize,
    ) -> PlanResult<Option<Expr>> {
        if source_type == target_type {
            return Ok(None);
        }
        let source_leaf = unwrap_dictionary_and_ree(source_type);
        if source_leaf == target_type {
            return Ok(None);
        }
        let unpacked = || {
            if source_type == source_leaf {
                value.clone()
            } else {
                cast(value.clone(), source_leaf.clone())
            }
        };
        let source_nullable = source_nullable
            || sail_common_datafusion::data_type::unpacked_values_nullable(source_type);
        let target_leaf = unwrap_dictionary_and_ree(target_type);
        let rewritten = match (source_leaf, target_leaf) {
            (
                DataType::List(source)
                | DataType::LargeList(source)
                | DataType::FixedSizeList(source, _)
                | DataType::ListView(source)
                | DataType::LargeListView(source),
                DataType::List(target)
                | DataType::LargeList(target)
                | DataType::FixedSizeList(target, _)
                | DataType::ListView(target)
                | DataType::LargeListView(target),
            ) => {
                let parameter = format!("__sail_set_operation_element_{list_depth}");
                let variable = Expr::LambdaVariable(LambdaVariable::new(
                    parameter.clone(),
                    Some(Arc::clone(source)),
                ));
                let Some(body) = self.rewrite_set_operation_temporal_cast(
                    &variable,
                    source.data_type(),
                    source.is_nullable(),
                    target.data_type(),
                    list_depth + 1,
                )?
                else {
                    return Ok(None);
                };
                // transform accepts variable-size lists; the final cast restores
                // the common list representation and element field metadata.
                let value = match source_leaf {
                    DataType::FixedSizeList(_, _) | DataType::ListView(_) => {
                        cast(unpacked(), DataType::List(Arc::clone(source)))
                    }
                    DataType::LargeListView(_) => {
                        cast(unpacked(), DataType::LargeList(Arc::clone(source)))
                    }
                    _ => unpacked(),
                };
                Expr::HigherOrderFunction(HigherOrderFunction::new(
                    Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
                    vec![value, Expr::Lambda(Lambda::new(vec![parameter], body))],
                ))
            }
            (DataType::Map(source_entries, _), DataType::Map(target_entries, _)) => {
                let (DataType::Struct(src_kv), DataType::Struct(dst_kv)) =
                    (source_entries.data_type(), target_entries.data_type())
                else {
                    return Ok(None);
                };
                let ([src_k, src_v], [dst_k, dst_v]) = (src_kv.as_ref(), dst_kv.as_ref()) else {
                    return Ok(None);
                };
                let key_param = format!("__sail_set_operation_map_key_{list_depth}");
                let val_param = format!("__sail_set_operation_map_val_{list_depth}");
                let key_var = Expr::LambdaVariable(LambdaVariable::new(
                    key_param.clone(),
                    Some(Arc::clone(src_k)),
                ));
                let val_var = Expr::LambdaVariable(LambdaVariable::new(
                    val_param.clone(),
                    Some(Arc::clone(src_v)),
                ));
                let val_body = self.rewrite_set_operation_temporal_cast(
                    &val_var,
                    src_v.data_type(),
                    src_v.is_nullable(),
                    dst_v.data_type(),
                    list_depth + 1,
                )?;
                let key_body = self.rewrite_set_operation_temporal_cast(
                    &key_var,
                    src_k.data_type(),
                    src_k.is_nullable(),
                    dst_k.data_type(),
                    list_depth + 1,
                )?;
                if val_body.is_none() && key_body.is_none() {
                    return Ok(None);
                }
                let mut map_expr = unpacked();
                if let Some(val_body) = val_body {
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(TransformValues::new())),
                        vec![
                            map_expr,
                            Expr::Lambda(Lambda::new(
                                vec![key_param.clone(), val_param.clone()],
                                val_body,
                            )),
                        ],
                    ));
                }
                if let Some(key_body) = key_body {
                    map_expr = Expr::HigherOrderFunction(HigherOrderFunction::new(
                        Arc::new(HigherOrderUDF::new_from_impl(
                            TransformKeys::new_preserving_duplicates(),
                        )),
                        vec![
                            map_expr,
                            Expr::Lambda(Lambda::new(vec![key_param, val_param], key_body)),
                        ],
                    ));
                }
                map_expr
            }
            (DataType::Struct(source), DataType::Struct(target))
                if source.len() == target.len() =>
            {
                let unpacked_val = unpacked();
                let (extract_base, extract_names) = if has_unique_field_names(source) {
                    let names = source
                        .iter()
                        .map(|field| field.name().clone())
                        .collect::<Vec<_>>();
                    (unpacked_val.clone(), names)
                } else {
                    let unique_names = (0..source.len())
                        .map(|idx| format!("__sail_set_op_field_{list_depth}_{idx}"))
                        .collect::<Vec<_>>();
                    let unique_fields = source
                        .iter()
                        .zip(&unique_names)
                        .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                        .collect::<Vec<_>>();
                    let renamed = ScalarUDF::from(StructRename::new(DataType::Struct(
                        Fields::from(unique_fields),
                    )))
                    .call(vec![unpacked_val.clone()]);
                    (renamed, unique_names)
                };
                let mut changed = false;
                let mut children = Vec::with_capacity(source.len());
                for ((field, extract_name), target_field) in
                    source.iter().zip(&extract_names).zip(target.iter())
                {
                    let child =
                        get_field().call(vec![extract_base.clone(), lit(extract_name.clone())]);
                    let rewritten = self.rewrite_set_operation_temporal_cast(
                        &child,
                        field.data_type(),
                        field.is_nullable(),
                        target_field.data_type(),
                        list_depth,
                    )?;
                    changed |= rewritten.is_some();
                    children.push(rewritten.unwrap_or(child));
                }
                if !changed {
                    return Ok(None);
                }
                // Build all converted fields together. A chain of field updates
                // would copy the whole struct once per converted field.
                let names = source.iter().map(|field| field.name().clone()).collect();
                let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(children);
                if source_nullable {
                    when(unpacked_val.is_null(), lit(ScalarValue::Null)).otherwise(rebuilt)?
                } else {
                    rebuilt
                }
            }
            (
                DataType::Date32 | DataType::Date64,
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)),
            ) => cast_timestamp_ntz_to_ltz(unpacked(), &self.config.session_timezone, false),
            (
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
                DataType::Timestamp(TimeUnit::Microsecond, timezone),
            ) => ScalarUDF::from(Timestamp::try_new(
                timezone
                    .as_ref()
                    .map(|_| Arc::clone(&self.config.session_timezone)),
                self.config.ansi_mode,
                false,
            )?)
            .call(vec![unpacked()]),
            (
                DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View,
            ) => {
                let timezone = Some(Arc::clone(&self.config.session_timezone));
                let udf = match target_leaf {
                    DataType::LargeUtf8 => {
                        ScalarUDF::from(ToLargeUtf8::new().with_timezone(timezone))
                    }
                    DataType::Utf8View => {
                        ScalarUDF::from(ToUtf8View::new().with_timezone(timezone))
                    }
                    _ => ScalarUDF::from(ToUtf8::new().with_timezone(timezone)),
                };
                udf.call(vec![unpacked()])
            }
            _ => return Ok(None),
        };
        Ok(Some(rewritten))
    }
}

/// Returns `true` when `unionByName` requires no nested struct/array restructuring between `left`
/// and `right` (opaque storage types, non-struct/non-list pairs, or recursively name-aligned
/// structs and arrays of structs).
fn has_aligned_union_by_name_fields(left: &Field, right: &Field) -> bool {
    let left_u = unwrap_encoded_field(left);
    let right_u = unwrap_encoded_field(right);
    if is_opaque_storage_field(&left_u) || is_opaque_storage_field(&right_u) {
        return true;
    }
    match (left_u.data_type(), right_u.data_type()) {
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            has_aligned_field_names(lf, rf)
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|(l, r)| has_aligned_union_by_name_fields(l, r))
        }
        (l_dt, r_dt)
            if let (Some(l_elem), Some(r_elem)) =
                (list_element_field(l_dt), list_element_field(r_dt)) =>
        {
            has_aligned_union_by_name_fields(l_elem, r_elem)
        }
        _ => true,
    }
}

fn fields_have_identical_type_metadata(left: &Field, right: &Field) -> bool {
    field_time_precision(left) == field_time_precision(right)
        && TYPE_METADATA_KEYS
            .iter()
            .filter(|&&key| key != SPARK_TIME_PRECISION_METADATA_KEY)
            .all(|&key| {
                if key == EXTENSION_TYPE_METADATA_KEY {
                    left.metadata()
                        .get(key)
                        .map(String::as_str)
                        .filter(|v| !v.is_empty())
                        == right
                            .metadata()
                            .get(key)
                            .map(String::as_str)
                            .filter(|v| !v.is_empty())
                } else {
                    left.metadata().get(key) == right.metadata().get(key)
                }
            })
}

/// Spark's `Union` accepts structurally equal types (`DataType.equalsStructurally(l, r,
/// ignoreNullability = true)`) even when nested struct field names differ, preserving the left
/// branch's field names and merging nullability (`l.is_nullable() || r.is_nullable()`).
/// Logically equivalent Arrow physical encodings (e.g. `Dictionary`/`RunEndEncoded`,
/// `List`/`LargeList`/`ListView`/`LargeListView`, `Utf8`/`LargeUtf8`/`Utf8View`,
/// `Binary`/`LargeBinary`/`BinaryView`, and `Timestamp(u, Some(_))` with identical units)
/// are unified without widening distinct logical types.
fn merge_structurally_equal_union_field(
    left: &Field,
    right: &Field,
    ansi_mode: bool,
    timezone: &str,
) -> Option<Field> {
    let left_unwrapped = unwrap_encoded_field(left);
    let right_unwrapped = unwrap_encoded_field(right);
    if !fields_have_identical_type_metadata(&left_unwrapped, &right_unwrapped) {
        return None;
    }
    let merged_dt = merge_structurally_equal_union_type(left, right, ansi_mode, timezone)?;
    let unpacked_nullable = !matches!(
        merged_dt,
        DataType::Dictionary(..) | DataType::RunEndEncoded(..)
    ) && (unpacked_values_nullable(left.data_type())
        || unpacked_values_nullable(right.data_type()));
    let base_field = if matches!(merged_dt, DataType::RunEndEncoded(..)) {
        left.clone()
    } else {
        left_unwrapped
    };
    Some(
        base_field
            .with_data_type(merged_dt)
            .with_nullable(left.is_nullable() || right.is_nullable() || unpacked_nullable),
    )
}

fn merge_structurally_equal_union_type(
    left: &Field,
    right: &Field,
    ansi_mode: bool,
    timezone: &str,
) -> Option<DataType> {
    let left_unwrapped = unwrap_encoded_field(left);
    let right_unwrapped = unwrap_encoded_field(right);
    if !fields_have_identical_type_metadata(&left_unwrapped, &right_unwrapped) {
        return None;
    }
    if is_opaque_storage_field(&left_unwrapped) || is_opaque_storage_field(&right_unwrapped) {
        return (left_unwrapped.data_type() == right_unwrapped.data_type())
            .then(|| left_unwrapped.data_type().clone());
    }
    match (left.data_type(), right.data_type()) {
        (l, r) if l == r && !data_type_contains_ree_time(l) => Some(l.clone()),
        (DataType::Dictionary(..) | DataType::RunEndEncoded(..), _)
        | (_, DataType::Dictionary(..) | DataType::RunEndEncoded(..)) => {
            merge_structurally_equal_union_type(
                &left_unwrapped,
                &right_unwrapped,
                ansi_mode,
                timezone,
            )
        }
        (DataType::Struct(lf), DataType::Struct(rf)) if lf.len() == rf.len() => {
            let fields = lf
                .iter()
                .zip(rf.iter())
                .map(|(l, r)| {
                    merge_structurally_equal_union_field(l, r, ansi_mode, timezone).map(Arc::new)
                })
                .collect::<Option<Vec<_>>>()?;
            Some(DataType::Struct(fields.into()))
        }
        (DataType::FixedSizeList(l, l_len), DataType::FixedSizeList(r, r_len))
            if l_len == r_len =>
        {
            Some(DataType::FixedSizeList(
                Arc::new(merge_structurally_equal_union_field(
                    l, r, ansi_mode, timezone,
                )?),
                *l_len,
            ))
        }
        (DataType::ListView(l), DataType::ListView(r)) => Some(DataType::ListView(Arc::new(
            merge_structurally_equal_union_field(l, r, ansi_mode, timezone)?,
        ))),
        (DataType::LargeListView(l), DataType::LargeListView(r)) => {
            Some(DataType::LargeListView(Arc::new(
                merge_structurally_equal_union_field(l, r, ansi_mode, timezone)?,
            )))
        }
        (l_dt, r_dt)
            if let (Some(l), Some(r)) = (list_element_field(l_dt), list_element_field(r_dt)) =>
        {
            let elem = Arc::new(merge_structurally_equal_union_field(
                l, r, ansi_mode, timezone,
            )?);
            if matches!(l_dt, DataType::LargeList(_) | DataType::LargeListView(_))
                || matches!(r_dt, DataType::LargeList(_) | DataType::LargeListView(_))
            {
                Some(DataType::LargeList(elem))
            } else {
                Some(DataType::List(elem))
            }
        }
        (DataType::Map(l, l_sorted), DataType::Map(r, r_sorted)) => {
            let key_nullable = match (l.data_type(), r.data_type()) {
                (DataType::Struct(lkv), DataType::Struct(rkv))
                    if let ([lk, _], [rk, _]) = (lkv.as_ref(), rkv.as_ref()) =>
                {
                    lk.is_nullable() || rk.is_nullable()
                }
                _ => false,
            };
            let entries = normalize_map_entries_nullability(
                merge_structurally_equal_union_field(l, r, ansi_mode, timezone)?,
                key_nullable,
            );
            Some(DataType::Map(Arc::new(entries), *l_sorted && *r_sorted))
        }
        (DataType::Union(lf, lm), DataType::Union(rf, rm))
            if lm == rm
                && lf.len() == rf.len()
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|((lid, _), (rid, _))| lid == rid) =>
        {
            let mut ids = Vec::with_capacity(lf.len());
            let mut fields = Vec::with_capacity(lf.len());
            for ((lid, l), (_, r)) in lf.iter().zip(rf.iter()) {
                ids.push(lid);
                fields.push(Arc::new(merge_structurally_equal_union_field(
                    l, r, ansi_mode, timezone,
                )?));
            }
            let uf = UnionFields::try_new(ids, fields).ok()?;
            Some(DataType::Union(uf, *lm))
        }
        (
            l @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
            r @ (DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View),
        )
        | (
            l @ (DataType::Binary | DataType::LargeBinary | DataType::BinaryView),
            r @ (DataType::Binary | DataType::LargeBinary | DataType::BinaryView),
        ) => set_operation_coercion(l, r, ansi_mode, timezone),
        (DataType::Timestamp(lu, Some(_)), DataType::Timestamp(ru, Some(_))) if lu == ru => {
            set_operation_coercion(left.data_type(), right.data_type(), ansi_mode, timezone)
        }
        _ => None,
    }
}

/// Recursively widens `target` nullability wherever `source` is nullable, preserving Arrow
/// container invariants (non-null Map entries/keys and REE run_ends) and opaque storage layouts.
fn widen_field_nullability(target: &Field, source: &Field) -> Field {
    let nullable = target.is_nullable() || source.is_nullable();
    if is_opaque_storage_field(target) {
        return target.clone().with_nullable(nullable);
    }
    let data_type = widen_data_type_nullability(target.data_type(), source.data_type());
    target
        .clone()
        .with_data_type(data_type)
        .with_nullable(nullable)
}

fn widen_data_type_nullability(target: &DataType, source: &DataType) -> DataType {
    if is_marked_variant_storage_type(target) {
        return target.clone();
    }
    let source_leaf = unwrap_dictionary_and_ree(source);
    match target {
        DataType::Struct(tf) => match source_leaf {
            DataType::Struct(sf) if tf.len() == sf.len() => {
                let fields: Fields = tf
                    .iter()
                    .zip(sf.iter())
                    .map(|(t, s)| Arc::new(widen_field_nullability(t, s)))
                    .collect();
                DataType::Struct(fields)
            }
            _ => target.clone(),
        },
        DataType::List(t) => match list_element_field(source_leaf) {
            Some(s) => DataType::List(Arc::new(widen_field_nullability(t, s))),
            None => target.clone(),
        },
        DataType::LargeList(t) => match list_element_field(source_leaf) {
            Some(s) => DataType::LargeList(Arc::new(widen_field_nullability(t, s))),
            None => target.clone(),
        },
        DataType::FixedSizeList(t, n) => match list_element_field(source_leaf) {
            Some(s) => DataType::FixedSizeList(Arc::new(widen_field_nullability(t, s)), *n),
            None => target.clone(),
        },
        DataType::ListView(t) => match list_element_field(source_leaf) {
            Some(s) => DataType::ListView(Arc::new(widen_field_nullability(t, s))),
            None => target.clone(),
        },
        DataType::LargeListView(t) => match list_element_field(source_leaf) {
            Some(s) => DataType::LargeListView(Arc::new(widen_field_nullability(t, s))),
            None => target.clone(),
        },
        DataType::Map(te, sorted) => match source_leaf {
            DataType::Map(se, _) => {
                let (DataType::Struct(tkv), DataType::Struct(skv)) =
                    (te.data_type(), se.data_type())
                else {
                    return target.clone();
                };
                let ([tk, tv], [sk, sv]) = (tkv.as_ref(), skv.as_ref()) else {
                    return target.clone();
                };
                // Arrow MapArray requires entries struct and key field to stay non-nullable,
                // while nested types inside the key still widen nullability.
                let key_dt = if is_opaque_storage_field(tk) {
                    tk.data_type().clone()
                } else {
                    widen_data_type_nullability(tk.data_type(), sk.data_type())
                };
                let new_k = Arc::new(
                    tk.as_ref()
                        .clone()
                        .with_data_type(key_dt)
                        .with_nullable(false),
                );
                let new_v = Arc::new(widen_field_nullability(tv, sv));
                let entries_dt = DataType::Struct(Fields::from(vec![new_k, new_v]));
                DataType::Map(
                    Arc::new(
                        te.as_ref()
                            .clone()
                            .with_data_type(entries_dt)
                            .with_nullable(false),
                    ),
                    *sorted,
                )
            }
            _ => target.clone(),
        },
        DataType::Dictionary(tk, tv) => DataType::Dictionary(
            tk.clone(),
            Box::new(widen_data_type_nullability(tv, source)),
        ),
        DataType::RunEndEncoded(tre, tv) => {
            // Arrow RunArray requires run_ends to remain non-nullable.
            let new_tv = match source {
                DataType::RunEndEncoded(_, sv) => Arc::new(widen_field_nullability(tv, sv)),
                _ => {
                    let nullable = tv.is_nullable() || logical_values_nullable(source);
                    let dt = if is_opaque_storage_field(tv) {
                        tv.data_type().clone()
                    } else {
                        widen_data_type_nullability(tv.data_type(), source)
                    };
                    Arc::new(
                        tv.as_ref()
                            .clone()
                            .with_data_type(dt)
                            .with_nullable(nullable),
                    )
                }
            };
            DataType::RunEndEncoded(Arc::new(tre.as_ref().clone().with_nullable(false)), new_tv)
        }
        DataType::Union(tf, tm) => match source_leaf {
            DataType::Union(sf, sm)
                if sm == tm
                    && tf.len() == sf.len()
                    && tf
                        .iter()
                        .zip(sf.iter())
                        .all(|((tid, _), (sid, _))| tid == sid) =>
            {
                let mut ids = Vec::with_capacity(tf.len());
                let mut fields = Vec::with_capacity(tf.len());
                for ((tid, t_field), (_, s_field)) in tf.iter().zip(sf.iter()) {
                    ids.push(tid);
                    fields.push(Arc::new(widen_field_nullability(t_field, s_field)));
                }
                UnionFields::try_new(ids, fields)
                    .map(|uf| DataType::Union(uf, *tm))
                    .unwrap_or_else(|_| target.clone())
            }
            _ => target.clone(),
        },
        _ => target.clone(),
    }
}
