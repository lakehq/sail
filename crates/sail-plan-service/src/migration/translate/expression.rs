// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    AliasSyntax, BetweenSyntax, BinaryOperator, CallArgument, CaseExpression, CastNaming,
    ColumnReference, Deferred, Expression, ExpressionId, ExpressionKind, GroupingSetExpression,
    InListExpression, LambdaExpression, LambdaId, LambdaParameter, LikeExpression,
    MultiAliasSyntax, Relation, RelationKind, Scan, SnapshotSelector, SortOrderExpression,
    SourceSyntax, SubqueryRefKind, UnaryOperator, UnresolvedColumn, UpdateFields, WildcardOptions,
    WildcardReplaceColumn, WindowExpression, WindowFrame, WindowFrameBoundary, WindowFrameKind,
    WindowSpec,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;
use crate::migration::translate::helpers::convert_host_inline_udf;

impl SpecTranslator<'_> {
    pub(crate) fn translate_expression(
        &mut self,
        expression: &spec::Expr,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        match expression {
            spec::Expr::Literal(literal) => self.translate_literal(literal, plan_id),
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: attribute_plan_id,
                is_metadata_column,
            } => {
                let parts = name.parts();
                let Some((column_name, qualifiers)) = parts.split_last() else {
                    return Err(PlanServiceError::InvalidInput(
                        "empty unresolved attribute name".to_string(),
                    ));
                };
                let origin = self
                    .origins
                    .record(format!("Column({})", column_name.as_ref()), plan_id);
                let qualifier = qualifiers
                    .iter()
                    .map(|part| self.intern(part.as_ref()))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let name_symbol = self.intern(column_name.as_ref())?;
                self.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier,
                        name: name_symbol,
                        plan_id: *attribute_plan_id,
                        is_metadata_column: *is_metadata_column,
                        resolved_index: None,
                    })),
                    origin,
                ))
            }
            spec::Expr::UnresolvedStar {
                target,
                wildcard_options,
                ..
            } => {
                let origin = self.origins.record("Wildcard", plan_id);
                let qualifier = match target {
                    Some(t) => self.intern_object_name(t)?,
                    None => Vec::new(),
                };
                let ilike_pattern = wildcard_options
                    .ilike_pattern
                    .as_deref()
                    .map(|p| self.intern(p))
                    .transpose()?;
                let exclude_columns = wildcard_options
                    .exclude_columns
                    .as_ref()
                    .map(|cols| {
                        cols.iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let except_columns = wildcard_options
                    .except_columns
                    .as_ref()
                    .map(|cols| {
                        cols.iter()
                            .map(|c| self.intern(c.as_ref()))
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let replace_columns = wildcard_options
                    .replace_columns
                    .as_ref()
                    .map(|replaces| {
                        replaces
                            .iter()
                            .map(|r| {
                                Ok(WildcardReplaceColumn {
                                    expression: self
                                        .translate_expression(&r.expression, plan_id)?,
                                    column_name: self.intern(r.column_name.as_ref())?,
                                    as_keyword: r.as_keyword,
                                })
                            })
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let rename_columns = wildcard_options
                    .rename_columns
                    .as_ref()
                    .map(|renames| {
                        renames
                            .iter()
                            .map(|r| {
                                Ok((
                                    self.intern(r.identifier.as_ref())?,
                                    self.intern(r.alias.as_ref())?,
                                ))
                            })
                            .collect::<PlanServiceResult<Vec<_>>>()
                    })
                    .transpose()?;
                let has_options = ilike_pattern.is_some()
                    || exclude_columns.is_some()
                    || except_columns.is_some()
                    || replace_columns.is_some()
                    || rename_columns.is_some();
                let options = if has_options {
                    Some(WildcardOptions {
                        ilike_pattern,
                        exclude_columns,
                        except_columns,
                        replace_columns,
                        rename_columns,
                    })
                } else {
                    None
                };
                self.add_expression(Expression::new(
                    ExpressionKind::Wildcard { qualifier, options },
                    origin,
                ))
            }
            spec::Expr::Alias {
                expr: inner,
                name,
                metadata,
            } => {
                let inner_id = self.translate_expression(inner, plan_id)?;
                let metadata = metadata
                    .as_ref()
                    .map(|pairs| self.translate_metadata_pairs(pairs))
                    .transpose()?;
                if name.len() == 1 {
                    let alias_name = name[0].as_ref();
                    let origin = self.origins.record(format!("Alias({alias_name})"), plan_id);
                    let name_symbol = self.intern(alias_name)?;
                    self.add_expression(Expression::new(
                        ExpressionKind::Alias(AliasSyntax {
                            expression: inner_id,
                            name: name_symbol,
                            metadata,
                        }),
                        origin,
                    ))
                } else {
                    let origin = self.origins.record("MultiAlias", plan_id);
                    let names = name
                        .iter()
                        .map(|n| self.intern(n.as_ref()))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    self.add_expression(Expression::new(
                        ExpressionKind::MultiAlias(MultiAliasSyntax {
                            expression: inner_id,
                            names,
                            metadata,
                        }),
                        origin,
                    ))
                }
            }
            spec::Expr::Cast {
                expr: inner,
                cast_to_type,
                naming,
                is_try,
            } => {
                if let spec::DataType::UserDefined {
                    jvm_class,
                    python_class,
                    serialized_python_class,
                    ..
                } = cast_to_type
                {
                    let udt_meta = spec::SparkUdtMetadata {
                        jvm_class: jvm_class.clone(),
                        python_class: python_class.clone(),
                        serialized_python_class: serialized_python_class.clone(),
                    };
                    let meta_json = serde_json::to_string(&udt_meta).map_err(|e| {
                        PlanServiceError::InvalidInput(format!("invalid UDT metadata: {e}"))
                    })?;
                    let origin = self.origins.record("CastToUdt", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let meta_lit = self.translate_expression(
                        &spec::Expr::Literal(spec::Literal::Utf8 {
                            value: Some(meta_json),
                        }),
                        plan_id,
                    )?;
                    let fn_name = self.intern("spark_cast_to_udt")?;
                    return self
                        .graph
                        .add_named_call(
                            vec![fn_name],
                            vec![
                                CallArgument {
                                    name: None,
                                    expression: inner_id,
                                },
                                CallArgument {
                                    name: None,
                                    expression: meta_lit,
                                },
                            ],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if matches!(cast_to_type, spec::DataType::Variant) {
                    let origin = self.origins.record("CastToVariant", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let fn_name = self.intern("spark_cast_to_variant")?;
                    return self
                        .graph
                        .add_named_call(
                            vec![fn_name],
                            vec![CallArgument {
                                name: None,
                                expression: inner_id,
                            }],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if let spec::DataType::Interval {
                    interval_unit,
                    start_field,
                    end_field,
                } = cast_to_type
                    && let Ok(Some(meta)) = spec::SparkIntervalMetadata::try_new(
                        *interval_unit,
                        *start_field,
                        *end_field,
                    )
                    && let Ok(meta_json) = meta.to_json()
                {
                    let origin = self.origins.record("CastToInterval", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let meta_lit = self.translate_expression(
                        &spec::Expr::Literal(spec::Literal::Utf8 {
                            value: Some(meta_json),
                        }),
                        plan_id,
                    )?;
                    let fn_name_str = match (interval_unit, *is_try) {
                        (spec::IntervalUnit::DayTime, false) => "spark_cast_to_day_time_interval",
                        (spec::IntervalUnit::DayTime, true) => {
                            "spark_try_cast_to_day_time_interval"
                        }
                        (_, false) => "spark_cast_to_year_month_interval",
                        (_, true) => "spark_try_cast_to_year_month_interval",
                    };
                    let fn_name = self.intern(fn_name_str)?;
                    return self
                        .graph
                        .add_named_call(
                            vec![fn_name],
                            vec![
                                CallArgument {
                                    name: None,
                                    expression: inner_id,
                                },
                                CallArgument {
                                    name: None,
                                    expression: meta_lit,
                                },
                            ],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                if matches!(cast_to_type, spec::DataType::Uuid) {
                    let origin = self.origins.record("CastToUuid", plan_id);
                    let inner_id = self.translate_expression(inner, plan_id)?;
                    let fn_name = self.intern(if *is_try {
                        "spark_try_cast_to_uuid"
                    } else {
                        "spark_cast_to_uuid"
                    })?;
                    return self
                        .graph
                        .add_named_call(
                            vec![fn_name],
                            vec![CallArgument {
                                name: None,
                                expression: inner_id,
                            }],
                            false,
                            false,
                            Some(true),
                            None,
                            None,
                            Vec::new(),
                            origin,
                        )
                        .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
                }
                let origin = self.origins.record("Cast", plan_id);
                let inner_id = self.translate_expression(inner, plan_id)?;
                let target_type = self.translate_data_type(cast_to_type)?;
                let naming = match naming {
                    spec::CastNaming::Cast => CastNaming::Cast,
                    spec::CastNaming::SqlProjectionItem => CastNaming::SqlProjectionItem,
                    spec::CastNaming::DataFrameProjectionItem => {
                        CastNaming::DataFrameProjectionItem
                    }
                };
                self.graph
                    .add_cast(inner_id, target_type, naming, *is_try, origin)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
            }
            spec::Expr::UnresolvedRegex {
                col_name,
                plan_id: regex_pid,
            } => {
                let origin = self.origins.record("UnresolvedRegex", plan_id);
                let pattern = self.intern(col_name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::UnresolvedRegex {
                        pattern,
                        plan_id: *regex_pid,
                    },
                    origin,
                ))
            }
            spec::Expr::SortOrder(order) => {
                let origin = self.origins.record("SortOrder", plan_id);
                let sort_order = self.translate_sort_order(order, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::SortOrder(sort_order),
                    origin,
                ))
            }
            spec::Expr::LambdaFunction {
                function,
                arguments,
            } => {
                let origin = self.origins.record("Lambda", plan_id);
                let mut parameters = Vec::with_capacity(arguments.len());
                for arg in arguments {
                    let name = arg.name.parts().last().map(AsRef::as_ref).unwrap_or("_");
                    let lambda_id = LambdaId(self.next_lambda_id);
                    self.next_lambda_id += 1;
                    parameters.push(LambdaParameter {
                        name: vec![self.intern(name)?],
                        id: lambda_id,
                        field: Deferred::pending(),
                    });
                }
                let body = self.translate_expression(function, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Lambda(LambdaExpression { parameters, body }),
                    origin,
                ))
            }
            spec::Expr::UnresolvedNamedLambdaVariable(var) => {
                let origin = self.origins.record("LambdaVariable", plan_id);
                let name = var.name.parts().last().map(AsRef::as_ref).unwrap_or("_");
                let sym = self.intern(name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::LambdaVariable {
                        name: vec![sym],
                        id: None,
                    },
                    origin,
                ))
            }
            spec::Expr::Window {
                window_function,
                window,
            } => {
                let desc = match window {
                    spec::Window::Named(name) => format!("undefined window: {}", name.as_ref()),
                    spec::Window::Unnamed { .. } => "Window".to_string(),
                };
                let origin = self.origins.record(desc, plan_id);
                let function = self.translate_expression(window_function, plan_id)?;
                let spec = self.translate_window_spec(window, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Window(WindowExpression { function, spec }),
                    origin,
                ))
            }
            spec::Expr::UnresolvedExtractValue { child, extraction } => {
                let origin = self.origins.record("ExtractValue", plan_id);
                let child = self.translate_expression(child, plan_id)?;
                let extraction = self.translate_expression(extraction, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::ExtractValue { child, extraction },
                    origin,
                ))
            }
            spec::Expr::UpdateFields {
                struct_expression,
                field_name,
                value_expression,
            } => {
                let origin = self.origins.record("UpdateFields", plan_id);
                let struct_expression = self.translate_expression(struct_expression, plan_id)?;
                let field_path = self.intern_object_name(field_name)?;
                let value_expression = value_expression
                    .as_ref()
                    .map(|v| self.translate_expression(v, plan_id))
                    .transpose()?;
                self.add_expression(Expression::new(
                    ExpressionKind::UpdateFields(UpdateFields {
                        struct_expression,
                        field_path,
                        value_expression,
                    }),
                    origin,
                ))
            }
            spec::Expr::CommonInlineUserDefinedFunction(udf) => {
                let origin = self.origins.record(
                    format!("InlineUdf({})", udf.function_name.as_ref()),
                    plan_id,
                );
                let is_udaf = matches!(
                    &udf.function,
                    spec::FunctionDefinition::PythonUdf {
                        eval_type: spec::PySparkUdfType::GroupedAggPandas
                            | spec::PySparkUdfType::GroupedAggPandasIter
                            | spec::PySparkUdfType::GroupedAggArrow
                            | spec::PySparkUdfType::GroupedAggArrowIter,
                        ..
                    }
                );
                let host_udf = convert_host_inline_udf(udf, self.graph.context())?;
                let inline_handle = self.catalog_state.register_inline_udf(host_udf)?;
                let display_sym = self.intern(udf.function_name.as_ref())?;
                let arguments = udf
                    .arguments
                    .iter()
                    .map(|arg| match arg {
                        spec::Expr::NamedArgument { key, value } => Ok(CallArgument {
                            name: Some(self.intern(key)?),
                            expression: self.translate_expression(value, plan_id)?,
                        }),
                        other => Ok(CallArgument {
                            name: None,
                            expression: self.translate_expression(other, plan_id)?,
                        }),
                    })
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.graph
                    .add_inline_call(
                        display_sym,
                        inline_handle.0,
                        is_udaf,
                        arguments,
                        udf.is_distinct,
                        origin,
                    )
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
            }
            spec::Expr::CallFunction {
                function_name,
                arguments,
            } => {
                let unresolved = spec::UnresolvedFunction {
                    function_name: function_name.clone(),
                    arguments: arguments.clone(),
                    named_arguments: Vec::new(),
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                };
                self.translate_unresolved_function(&unresolved, plan_id)
            }
            spec::Expr::NamedArgument { value, .. } => self.translate_expression(value, plan_id),
            spec::Expr::DefaultColumnValue => {
                let origin = self.origins.record("DefaultColumnValue", plan_id);
                self.add_expression(Expression::new(ExpressionKind::DefaultColumnValue, origin))
            }
            spec::Expr::Placeholder(name) => {
                let origin = self.origins.record("Placeholder", plan_id);
                let sym = self.intern(name)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Placeholder { name: sym },
                    origin,
                ))
            }
            spec::Expr::Rollup(items) => {
                let origin = self.origins.record("Rollup", plan_id);
                let exprs = items
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpression::Rollup(exprs)),
                    origin,
                ))
            }
            spec::Expr::Cube(items) => {
                let origin = self.origins.record("Cube", plan_id);
                let exprs = items
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpression::Cube(exprs)),
                    origin,
                ))
            }
            spec::Expr::GroupingSets(sets) => {
                let origin = self.origins.record("GroupingSets", plan_id);
                let mut translated = Vec::with_capacity(sets.len());
                for set in sets {
                    let exprs = set
                        .iter()
                        .map(|e| self.translate_expression(e, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    translated.push(exprs);
                }
                self.add_expression(Expression::new(
                    ExpressionKind::GroupingSet(GroupingSetExpression::GroupingSets(translated)),
                    origin,
                ))
            }
            spec::Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let origin = self.origins.record("InSubquery", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: expr_id,
                        subquery: sub_id,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::ScalarSubquery { subquery } => {
                let origin = self.origins.record("ScalarSubquery", plan_id);
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery: sub_id },
                    origin,
                ))
            }
            spec::Expr::Exists { subquery, negated } => {
                let origin = self.origins.record("Exists", plan_id);
                let sub_id = self.translate_query(subquery)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Exists {
                        subquery: sub_id,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::Subquery {
                plan_id: target_pid,
                subquery_type,
                in_subquery_values,
                negated,
            } => {
                let origin = self.origins.record("SubqueryRef", plan_id);
                let kind = match subquery_type {
                    spec::SubqueryType::Scalar => SubqueryRefKind::Scalar,
                    spec::SubqueryType::Exists => SubqueryRefKind::Exists,
                    spec::SubqueryType::In => SubqueryRefKind::In,
                };
                let in_values = in_subquery_values
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::SubqueryRef {
                        plan_id: *target_pid,
                        kind,
                        in_values,
                        negated: *negated,
                    },
                    origin,
                ))
            }
            spec::Expr::InList {
                expr,
                list,
                negated,
            } => {
                let origin = self.origins.record("InList", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let list_ids = list
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                self.add_expression(Expression::new(
                    ExpressionKind::InList(InListExpression {
                        expression: expr_id,
                        list: list_ids,
                        negated: *negated,
                    }),
                    origin,
                ))
            }
            spec::Expr::IsNull(inner) => {
                self.translate_unary(UnaryOperator::IsNull, inner, "IsNull", plan_id)
            }
            spec::Expr::IsNotNull(inner) => {
                self.translate_unary(UnaryOperator::IsNotNull, inner, "IsNotNull", plan_id)
            }
            spec::Expr::IsUnknown(inner) => {
                self.translate_unary(UnaryOperator::IsUnknown, inner, "IsUnknown", plan_id)
            }
            spec::Expr::IsNotUnknown(inner) => {
                self.translate_unary(UnaryOperator::IsNotUnknown, inner, "IsNotUnknown", plan_id)
            }
            spec::Expr::IsTrue(inner) => {
                self.translate_unary(UnaryOperator::IsTrue, inner, "IsTrue", plan_id)
            }
            spec::Expr::IsNotTrue(inner) => {
                self.translate_unary(UnaryOperator::IsNotTrue, inner, "IsNotTrue", plan_id)
            }
            spec::Expr::IsFalse(inner) => {
                self.translate_unary(UnaryOperator::IsFalse, inner, "IsFalse", plan_id)
            }
            spec::Expr::IsNotFalse(inner) => {
                self.translate_unary(UnaryOperator::IsNotFalse, inner, "IsNotFalse", plan_id)
            }
            spec::Expr::IsDistinctFrom { left, right } => self.translate_binary(
                BinaryOperator::IsDistinctFrom,
                left,
                right,
                "IsDistinctFrom",
                plan_id,
            ),
            spec::Expr::IsNotDistinctFrom { left, right } => self.translate_binary(
                BinaryOperator::IsNotDistinctFrom,
                left,
                right,
                "IsNotDistinctFrom",
                plan_id,
            ),
            spec::Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let origin = self.origins.record("Between", plan_id);
                let expression_id = self.translate_expression(inner, plan_id)?;
                let low_id = self.translate_expression(low, plan_id)?;
                let high_id = self.translate_expression(high, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Between(BetweenSyntax {
                        expression: expression_id,
                        low: low_id,
                        high: high_id,
                        negated: *negated,
                    }),
                    origin,
                ))
            }
            spec::Expr::SimilarTo {
                expr,
                pattern,
                negated,
                escape_char,
                case_insensitive,
            } => {
                let origin = self.origins.record("SimilarTo", plan_id);
                let expr_id = self.translate_expression(expr, plan_id)?;
                let pattern_id = self.translate_expression(pattern, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::Like(LikeExpression {
                        expression: expr_id,
                        pattern: pattern_id,
                        negated: *negated,
                        escape_char: escape_char.map(|c| c as u32),
                        case_insensitive: *case_insensitive,
                        is_similar_to: true,
                    }),
                    origin,
                ))
            }
            spec::Expr::Table { expr } => {
                let origin = self.origins.record("TableArgument", plan_id);
                match expr.as_ref() {
                    spec::Expr::UnresolvedAttribute { name, .. } => {
                        let syms = self.intern_object_name(name)?;
                        let site = self.alloc_site()?;
                        let scan = self.add_relation(Relation::new(
                            RelationKind::Scan(Scan {
                                site,
                                source: Deferred::Pending(SourceSyntax::NamedTable {
                                    name: syms,
                                    options: Vec::new(),
                                }),
                                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                                read: Deferred::pending(),
                            }),
                            origin,
                        ))?;
                        self.add_expression(Expression::new(
                            ExpressionKind::TableArgument { relation: scan },
                            origin,
                        ))
                    }
                    spec::Expr::ScalarSubquery { subquery } => {
                        let rel = self.translate_query(subquery)?;
                        self.add_expression(Expression::new(
                            ExpressionKind::TableArgument { relation: rel },
                            origin,
                        ))
                    }
                    _ => self.translate_expression(expr, plan_id),
                }
            }
            spec::Expr::UnresolvedDate { value } => {
                let date = sail_sql_analyzer::parser::parse_date(value)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let naive: chrono::NaiveDate =
                    date.try_into()
                        .map_err(|e: sail_sql_analyzer::error::SqlError| {
                            PlanServiceError::InvalidInput(e.to_string())
                        })?;
                let literal = spec::Literal::Date32 {
                    days: Some(arrow::datatypes::Date32Type::from_naive_date(naive)),
                };
                self.translate_literal(&literal, plan_id)
            }
            spec::Expr::UnresolvedTime { value } => {
                use chrono::Timelike;
                let time = sail_sql_analyzer::parser::parse_time(value)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let naive: chrono::NaiveTime =
                    time.try_into()
                        .map_err(|e: sail_sql_analyzer::error::SqlError| {
                            PlanServiceError::InvalidInput(e.to_string())
                        })?;
                let microseconds = (naive.num_seconds_from_midnight() as i64) * 1_000_000
                    + (naive.nanosecond() as i64) / 1_000;
                let literal = spec::Literal::Time64Microsecond {
                    microseconds: Some(microseconds),
                };
                self.translate_literal(&literal, plan_id)
            }
            spec::Expr::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => {
                use sail_common_datafusion::utils::datetime::{SparkZone, localize_with_fallback};
                let (datetime, tz_str) = sail_sql_analyzer::parser::parse_timestamp(value)
                    .and_then(|x| x.into_naive())
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                let localize = |zone: SparkZone| -> PlanServiceResult<_> {
                    match zone {
                        SparkZone::Fixed(offset) => localize_with_fallback(&offset, &datetime)
                            .map_err(|e| PlanServiceError::InvalidInput(e.to_string())),
                        SparkZone::Named(tz) => localize_with_fallback(&tz, &datetime)
                            .map_err(|e| PlanServiceError::InvalidInput(e.to_string())),
                    }
                };
                let parsed_tz = (!tz_str.is_empty())
                    .then(|| {
                        SparkZone::parse(tz_str)
                            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))
                    })
                    .transpose()?;
                let default_ntz = self.graph.context().semantic.default_timestamp_type_ntz;
                let session_tz = self.graph.context().semantic.session_timezone.clone();
                let (resolved_dt, resolved_type) = match (timestamp_type, parsed_tz, default_ntz) {
                    (spec::TimestampType::Configured, None, false)
                    | (spec::TimestampType::WithLocalTimeZone, None, _) => {
                        let zone = SparkZone::parse(&session_tz)
                            .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                        (localize(zone)?, spec::TimestampType::WithLocalTimeZone)
                    }
                    (spec::TimestampType::Configured, Some(tz), _)
                    | (spec::TimestampType::WithLocalTimeZone, Some(tz), _) => {
                        (localize(tz)?, spec::TimestampType::WithLocalTimeZone)
                    }
                    (spec::TimestampType::Configured, None, true)
                    | (spec::TimestampType::WithoutTimeZone, _, _) => {
                        (datetime.and_utc(), spec::TimestampType::WithoutTimeZone)
                    }
                };
                let literal = spec::Literal::TimestampMicrosecond {
                    microseconds: Some(resolved_dt.timestamp_micros()),
                    timestamp_type: resolved_type,
                };
                self.translate_literal(&literal, plan_id)
            }
            spec::Expr::IdentifierClause { expr } => {
                let origin = self.origins.record("IdentifierClause", plan_id);
                let child = self.translate_expression(expr, plan_id)?;
                self.add_expression(Expression::new(
                    ExpressionKind::IdentifierClause { expression: child },
                    origin,
                ))
            }
            spec::Expr::UnresolvedFunction(function) => {
                self.translate_unresolved_function(function, plan_id)
            }
        }
    }

    pub(crate) fn translate_sort_order(
        &mut self,
        order: &spec::SortOrder,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<SortOrderExpression> {
        let expression = self.translate_expression(&order.child, plan_id)?;
        let (ascending, explicit_direction) = match order.direction {
            spec::SortDirection::Ascending => (true, true),
            spec::SortDirection::Descending => (false, true),
            spec::SortDirection::Unspecified => (true, false),
        };
        let (nulls_first, explicit_nulls) = match order.null_ordering {
            spec::NullOrdering::NullsFirst => (true, true),
            spec::NullOrdering::NullsLast => (false, true),
            spec::NullOrdering::Unspecified => (ascending, false),
        };
        Ok(SortOrderExpression {
            expression,
            ascending,
            nulls_first,
            explicit_direction,
            explicit_nulls,
        })
    }

    pub(crate) fn translate_window_spec(
        &mut self,
        window: &spec::Window,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<WindowSpec> {
        match window {
            spec::Window::Named(name) => Ok(WindowSpec::Named(self.intern(name.as_ref())?)),
            spec::Window::Unnamed {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                let cluster_by = cluster_by
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let partition_by = partition_by
                    .iter()
                    .map(|e| self.translate_expression(e, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let order_by = order_by
                    .iter()
                    .map(|o| self.translate_sort_order(o, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?;
                let frame = frame
                    .as_ref()
                    .map(|f| {
                        let kind = match f.frame_type {
                            spec::WindowFrameType::Row => WindowFrameKind::Rows,
                            spec::WindowFrameType::Range => WindowFrameKind::Range,
                        };
                        let lower = self.translate_window_boundary(&f.lower, plan_id)?;
                        let upper = self.translate_window_boundary(&f.upper, plan_id)?;
                        Ok::<_, PlanServiceError>(WindowFrame { kind, lower, upper })
                    })
                    .transpose()?;
                Ok(WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                })
            }
        }
    }

    fn translate_window_boundary(
        &mut self,
        boundary: &spec::WindowFrameBoundary,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<WindowFrameBoundary> {
        match boundary {
            spec::WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
            spec::WindowFrameBoundary::UnboundedPreceding => {
                Ok(WindowFrameBoundary::UnboundedPreceding)
            }
            spec::WindowFrameBoundary::UnboundedFollowing => {
                Ok(WindowFrameBoundary::UnboundedFollowing)
            }
            spec::WindowFrameBoundary::Preceding(e) => Ok(WindowFrameBoundary::Preceding(
                self.translate_expression(e, plan_id)?,
            )),
            spec::WindowFrameBoundary::Following(e) => Ok(WindowFrameBoundary::Following(
                self.translate_expression(e, plan_id)?,
            )),
            spec::WindowFrameBoundary::Value(e) => Ok(WindowFrameBoundary::Value(
                self.translate_expression(e, plan_id)?,
            )),
        }
    }

    fn translate_unary(
        &mut self,
        operator: UnaryOperator,
        inner: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let child = self.translate_expression(inner, plan_id)?;
        self.add_expression(Expression::new(
            ExpressionKind::Unary {
                operator,
                expression: child,
            },
            origin,
        ))
    }

    fn translate_binary(
        &mut self,
        operator: BinaryOperator,
        left: &spec::Expr,
        right: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let left = self.translate_expression(left, plan_id)?;
        let right = self.translate_expression(right, plan_id)?;
        self.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator,
                left,
                right,
            },
            origin,
        ))
    }

    fn translate_unresolved_function(
        &mut self,
        function: &spec::UnresolvedFunction,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        // Map Spark and SQL operator function names directly to core operators and CASE/LIKE.
        if !function.is_distinct
            && function.filter.is_none()
            && function.order_by.is_none()
            && function.ignore_nulls.is_none()
            && function.named_arguments.is_empty()
            && function.function_name.parts().len() == 1
        {
            let raw_name = function.function_name.parts()[0].as_ref();
            let normalized_name = raw_name.to_ascii_lowercase();
            match (normalized_name.as_str(), function.arguments.as_slice()) {
                ("not" | "!", [argument]) => {
                    return self.translate_unary(UnaryOperator::Not, argument, "Not", plan_id);
                }
                ("-", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::Negate,
                        argument,
                        "Negate",
                        plan_id,
                    );
                }
                ("~", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::BitwiseNot,
                        argument,
                        "BitwiseNot",
                        plan_id,
                    );
                }
                ("+", [argument]) => {
                    return self.translate_expression(argument, plan_id);
                }
                ("isnull", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::IsNull,
                        argument,
                        "IsNull",
                        plan_id,
                    );
                }
                ("isnotnull", [argument]) => {
                    return self.translate_unary(
                        UnaryOperator::IsNotNull,
                        argument,
                        "IsNotNull",
                        plan_id,
                    );
                }
                ("=" | "==", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::Equal,
                        left,
                        right,
                        "Equal",
                        plan_id,
                    );
                }
                ("!=" | "<>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::NotEqual,
                        left,
                        right,
                        "NotEqual",
                        plan_id,
                    );
                }
                ("<", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::LessThan,
                        left,
                        right,
                        "LessThan",
                        plan_id,
                    );
                }
                ("<=", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::LessThanOrEqual,
                        left,
                        right,
                        "LessThanOrEqual",
                        plan_id,
                    );
                }
                (">", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::GreaterThan,
                        left,
                        right,
                        "GreaterThan",
                        plan_id,
                    );
                }
                (">=", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::GreaterThanOrEqual,
                        left,
                        right,
                        "GreaterThanOrEqual",
                        plan_id,
                    );
                }
                ("<=>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::IsNotDistinctFrom,
                        left,
                        right,
                        "IsNotDistinctFrom",
                        plan_id,
                    );
                }
                ("and" | "&&", [left, right]) => {
                    return self.translate_binary(BinaryOperator::And, left, right, "And", plan_id);
                }
                ("or", [left, right]) => {
                    return self.translate_binary(BinaryOperator::Or, left, right, "Or", plan_id);
                }
                ("&", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseAnd,
                        left,
                        right,
                        "BitwiseAnd",
                        plan_id,
                    );
                }
                ("|", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseOr,
                        left,
                        right,
                        "BitwiseOr",
                        plan_id,
                    );
                }
                ("^", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseXor,
                        left,
                        right,
                        "BitwiseXor",
                        plan_id,
                    );
                }
                ("<<", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseShiftLeft,
                        left,
                        right,
                        "BitwiseShiftLeft",
                        plan_id,
                    );
                }
                (">>", [left, right]) => {
                    return self.translate_binary(
                        BinaryOperator::BitwiseShiftRight,
                        left,
                        right,
                        "BitwiseShiftRight",
                        plan_id,
                    );
                }
                ("like", [expr, pattern]) => {
                    let origin = self.origins.record("Like", plan_id);
                    let e = self.translate_expression(expr, plan_id)?;
                    let p = self.translate_expression(pattern, plan_id)?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::Like(LikeExpression {
                            expression: e,
                            pattern: p,
                            negated: false,
                            escape_char: None,
                            case_insensitive: false,
                            is_similar_to: false,
                        }),
                        origin,
                    ));
                }
                ("ilike", [expr, pattern]) => {
                    let origin = self.origins.record("ILike", plan_id);
                    let e = self.translate_expression(expr, plan_id)?;
                    let p = self.translate_expression(pattern, plan_id)?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::Like(LikeExpression {
                            expression: e,
                            pattern: p,
                            negated: false,
                            escape_char: None,
                            case_insensitive: true,
                            is_similar_to: false,
                        }),
                        origin,
                    ));
                }
                ("when", args) if args.len() >= 2 => {
                    let origin = self.origins.record("Case", plan_id);
                    let mut when_then = Vec::new();
                    let mut i = 0;
                    while i + 1 < args.len() {
                        let w = self.translate_expression(&args[i], plan_id)?;
                        let t = self.translate_expression(&args[i + 1], plan_id)?;
                        when_then.push((w, t));
                        i += 2;
                    }
                    let else_expression = if i < args.len() {
                        Some(self.translate_expression(&args[i], plan_id)?)
                    } else {
                        None
                    };
                    return self.add_expression(Expression::new(
                        ExpressionKind::Case(CaseExpression {
                            operand: None,
                            when_then,
                            else_expression,
                        }),
                        origin,
                    ));
                }
                ("in", args) if !args.is_empty() => {
                    let origin = self.origins.record("InList", plan_id);
                    let expr = self.translate_expression(&args[0], plan_id)?;
                    let list = args[1..]
                        .iter()
                        .map(|e| self.translate_expression(e, plan_id))
                        .collect::<PlanServiceResult<Vec<_>>>()?;
                    return self.add_expression(Expression::new(
                        ExpressionKind::InList(InListExpression {
                            expression: expr,
                            list,
                            negated: false,
                        }),
                        origin,
                    ));
                }
                _ => {}
            }
        }

        let function_label = function
            .function_name
            .parts()
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>()
            .join(".");
        let origin = self
            .origins
            .record(format!("Function({function_label})"), plan_id);
        let name = self.intern_object_name(&function.function_name)?;
        let is_mode_within_group = function.order_by.is_some()
            && function.function_name.parts().len() == 1
            && function.function_name.parts()[0]
                .as_ref()
                .trim()
                .eq_ignore_ascii_case("mode");
        let (mode_args_override, mode_clears_order_by) = if is_mode_within_group {
            if !function.arguments.is_empty() {
                return Err(PlanServiceError::InvalidInput(
                    "mode() with WITHIN GROUP does not take arguments".to_string(),
                ));
            }
            let sorts = function.order_by.as_deref().unwrap_or(&[]);
            if sorts.len() != 1 {
                return Err(PlanServiceError::InvalidInput(
                    "mode() with WITHIN GROUP requires a single ORDER BY expression".to_string(),
                ));
            }
            let sort = &sorts[0];
            let tie_break = match sort.direction {
                spec::SortDirection::Descending => "highest",
                spec::SortDirection::Ascending | spec::SortDirection::Unspecified => "lowest",
            };
            (
                Some(vec![
                    (*sort.child).clone(),
                    spec::Expr::Literal(spec::Literal::Utf8 {
                        value: Some(tie_break.to_string()),
                    }),
                ]),
                true,
            )
        } else {
            (None, false)
        };
        let raw_arguments: &[spec::Expr] = mode_args_override
            .as_deref()
            .unwrap_or(function.arguments.as_slice());

        let is_date_part_fn = raw_arguments.len() >= 3
            && function.function_name.parts().len() == 1
            && matches!(
                function.function_name.parts()[0]
                    .as_ref()
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "date_add"
                    | "dateadd"
                    | "datediff"
                    | "date_diff"
                    | "timestampadd"
                    | "timestamp_add"
                    | "timestampdiff"
                    | "timestamp_diff"
            );
        let mut arguments =
            Vec::with_capacity(raw_arguments.len() + function.named_arguments.len());
        for (idx, argument) in raw_arguments.iter().enumerate() {
            let expression = if idx == 0
                && is_date_part_fn
                && let spec::Expr::UnresolvedAttribute { name, .. } = argument
                && name.parts().len() == 1
            {
                let unit = name.parts()[0].as_ref().to_string();
                let lit_expr = spec::Expr::Literal(spec::Literal::Utf8 { value: Some(unit) });
                self.translate_expression(&lit_expr, plan_id)?
            } else {
                self.translate_expression(argument, plan_id)?
            };
            arguments.push(CallArgument {
                name: None,
                expression,
            });
        }
        for (arg_name, arg_expr) in &function.named_arguments {
            let expression = self.translate_expression(arg_expr, plan_id)?;
            arguments.push(CallArgument {
                name: Some(self.intern(arg_name.as_ref())?),
                expression,
            });
        }
        let filter = function
            .filter
            .as_ref()
            .map(|f| self.translate_expression(f, plan_id))
            .transpose()?;
        let order_by = if mode_clears_order_by {
            Vec::new()
        } else {
            match &function.order_by {
                Some(orders) => orders
                    .iter()
                    .map(|o| self.translate_sort_order(o, plan_id))
                    .collect::<PlanServiceResult<Vec<_>>>()?,
                None => Vec::new(),
            }
        };
        self.graph
            .add_named_call(
                name,
                arguments,
                function.is_distinct,
                function.is_user_defined_function,
                function.is_internal,
                function.ignore_nulls,
                filter,
                order_by,
                origin,
            )
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))
    }
}
