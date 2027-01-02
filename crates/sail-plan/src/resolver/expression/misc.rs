// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{Column, DFSchemaRef, ScalarValue, plan_datafusion_err};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, expr, lit, when};
use datafusion_functions::core::expr_ext::FieldAccessor;
use datafusion_functions::expr_fn as datafusion_fn;
use datafusion_functions_nested::expr_fn::array_length;
use datafusion_functions_nested::extract::ArrayElement;
use sail_common::spec::{self, DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::metadata::{
    TYPE_METADATA_KEYS, cast_with_type_metadata, field_with_type_metadata,
};
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::collection::element::{CollectionElement, array_element, map_element};
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;
use sail_function::scalar::r#struct::drop_struct_field::DropStructField;
use sail_function::scalar::r#struct::update_struct_field::UpdateStructField;
use sail_function::scalar::table_input::TableInput;

use crate::error::{PlanError, PlanResult};
use crate::function::datetime_utils::coerce_map_lookup_key;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::attribute::find_struct_field;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_alias(
        &self,
        expr: spec::Expr,
        name: Vec<spec::Identifier>,
        metadata: Option<Vec<(String, String)>>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let name = name.into_iter().map(|x| x.into()).collect::<Vec<String>>();
        let named_expr = self.resolve_named_expression(expr, schema, state).await?;
        let NamedExpr {
            name: inner_name,
            expr,
            metadata: inner_metadata,
        } = named_expr;
        if name.is_empty() {
            return Ok(
                NamedExpr::new(inner_name, expr).with_metadata(metadata.unwrap_or(inner_metadata))
            );
        }
        let metadata = metadata.unwrap_or(inner_metadata);
        let expr = if let [n] = name.as_slice() {
            if !metadata.is_empty() {
                let metadata_map: HashMap<String, String> = metadata.into_iter().collect();
                let field_metadata = Some(FieldMetadata::from(metadata_map));
                expr.alias_with_metadata(n, field_metadata)
            } else {
                expr.alias(n)
            }
        } else {
            expr
        };
        Ok(NamedExpr::new(name, expr))
    }

    pub(super) async fn resolve_expression_placeholder(
        &self,
        placeholder: String,
        state: &PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let name = placeholder.clone();
        let field = state.placeholder_value(&placeholder).map(|param| {
            let field = Field::new("", param.value.data_type(), true);
            Arc::new(match &param.metadata {
                Some(meta) => field.with_metadata(meta.to_hashmap()),
                None => field,
            })
        });
        let expr = expr::Expr::Placeholder(expr::Placeholder::new_with_field(placeholder, field));
        Ok(NamedExpr::new(vec![name], expr))
    }

    pub(super) fn resolve_expression_default_column_value(&self) -> PlanResult<NamedExpr> {
        let expr = expr::Expr::Placeholder(expr::Placeholder::new_with_field(
            DEFAULT_COLUMN_VALUE_PLACEHOLDER_ID.to_string(),
            None,
        ));
        Ok(NamedExpr::new(vec!["DEFAULT".to_string()], expr))
    }

    pub(super) async fn resolve_expression_identifier_clause(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let object_name = self.resolve_identifier_name(expr, schema, state).await?;
        self.resolve_expression_attribute(object_name, None, false, schema, state)
    }

    pub(in crate::resolver) async fn resolve_identifier_name(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<spec::ObjectName> {
        let resolved = self.resolve_expression(expr, schema, state).await?;
        let name = self.evaluate_identifier_expr(resolved, state)?;
        Ok(sail_sql_analyzer::expression::from_ast_object_name(
            sail_sql_analyzer::parser::parse_object_name(&name)?,
        )?)
    }

    /// Evaluates a resolved DataFusion expression as an identifier string.
    ///
    /// Named parameter placeholders (e.g. `:col`) are substituted from the
    /// current parameter scope in `state` before constant-folding, which
    /// allows expressions like `IDENTIFIER(:col)` or
    /// `IDENTIFIER(:tab || '.' || :col)` to work inside parameterized SQL.
    pub(in super::super) fn evaluate_identifier_expr(
        &self,
        expr: expr::Expr,
        state: &PlanResolverState,
    ) -> PlanResult<String> {
        let expr = state.bind_query_parameters(expr)?;
        let evaluator = LiteralEvaluator::new();
        // Any placeholder that was not substituted above (e.g. because it had no
        // matching parameter) will cause the evaluation to fail here, since the
        // LiteralEvaluator cannot constant-fold an unresolved placeholder expression.
        let scalar = evaluator.evaluate(&expr).map_err(|e| {
            PlanError::invalid(format!("IDENTIFIER expression must be a constant: {e}"))
        })?;
        match scalar {
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => Ok(s),
            _ => Err(PlanError::invalid(
                "IDENTIFIER expression must evaluate to a string",
            )),
        }
    }

    pub(super) async fn resolve_expression_table(
        &self,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let query = match expr {
            spec::Expr::ScalarSubquery { subquery } => *subquery,
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: None,
                is_metadata_column: false,
            } => spec::QueryPlan::new(spec::QueryNode::Read {
                read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                    name,
                    temporal: None,
                    sample: None,
                    options: vec![],
                })),
                is_streaming: false,
            }),
            _ => {
                return Err(PlanError::invalid(
                    "expected a query or a table reference for table input",
                ));
            }
        };
        let plan = self.resolve_query_plan(query, state).await?;
        Ok(NamedExpr::new(
            vec!["table".to_string()],
            ScalarUDF::from(TableInput::new(Arc::new(plan))).call(vec![]),
        ))
    }

    pub(super) async fn resolve_expression_regex(
        &self,
        col_name: String,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        use regex::Regex;
        use sail_function::scalar::multi_expr::MultiExpr;

        let schema = &Self::local_schema(schema, state);

        // Spark expands a quoted regex over the current output without the
        // originating DataFrame's plan ID (SparkConnectPlanner.transformUnresolvedRegex).
        let quoted_pattern = col_name
            .strip_circumfix('`', '`')
            .filter(|name| !name.is_empty());
        let pattern_str = quoted_pattern.unwrap_or_else(|| col_name.trim_matches('`'));
        let plan_id = if quoted_pattern.is_some() {
            None
        } else {
            plan_id
        };

        // Add anchors to match the entire column name (like Spark does)
        let anchored_pattern = format!("^{}$", pattern_str);

        // Compile the regex pattern
        let pattern = Regex::new(&anchored_pattern).map_err(|e| {
            PlanError::invalid(format!("invalid regex pattern '{}': {}", pattern_str, e))
        })?;

        // Collect all matching columns
        let mut matching_columns = Vec::new();
        let mut matching_names = Vec::new();

        for (qualifier, field) in schema.iter() {
            // Get field info
            let Ok(info) = state.get_field_info(field.name()) else {
                continue;
            };

            // Skip hidden fields
            if info.is_hidden() {
                continue;
            }

            // Check if the field name matches the pattern and plan_id
            let field_name = info.name();
            if pattern.is_match(field_name) && info.matches(field_name, plan_id) {
                matching_columns.push(expr::Expr::Column(Column::new(
                    qualifier.cloned(),
                    field.name(),
                )));
                matching_names.push(field_name.to_string());
            }
        }

        // If no columns match, return empty MultiExpr (like Spark does)
        if matching_columns.is_empty() {
            let multi_expr = ScalarUDF::from(MultiExpr::new()).call(matching_columns);
            return Ok(NamedExpr::new(matching_names, multi_expr));
        }

        // If only one column matches, return it directly
        if matching_columns.len() == 1 {
            return Ok(NamedExpr::new(matching_names, matching_columns.one()?));
        }

        // If multiple columns match, wrap them in a MultiExpr
        let multi_expr = ScalarUDF::from(MultiExpr::new()).call(matching_columns);
        Ok(NamedExpr::new(matching_names, multi_expr))
    }

    pub(super) async fn resolve_expression_extract_value(
        &self,
        child: spec::Expr,
        extraction: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        fn is_attribute_path(expr: &spec::Expr) -> bool {
            match expr {
                spec::Expr::UnresolvedAttribute { .. } => true,
                spec::Expr::UnresolvedExtractValue { child, .. } => is_attribute_path(child),
                spec::Expr::Alias { expr, .. } => is_attribute_path(expr),
                _ => false,
            }
        }

        fn discard_failed_missing_input(
            expr: &expr::Expr,
            child_is_attribute_path: bool,
            schema: &DFSchemaRef,
            state: &mut PlanResolverState,
        ) {
            let Some(input) = state.missing_input_mut(schema) else {
                return;
            };
            let Some(index) = expr
                .column_refs()
                .into_iter()
                .filter_map(|column| {
                    input
                        .schemas()
                        .iter()
                        .position(|schema| schema.has_column(column))
                })
                .max()
            else {
                return;
            };
            if child_is_attribute_path {
                // Spark discards tentative descendant bindings when extracting a
                // struct field fails, then retries deeper outputs and outer references.
                input.discard(index);
            } else {
                // Spark binds the arguments of a function before resolving the function, so it
                // keeps those bindings and fails. Retry only earlier outputs and outer references,
                // which cannot bind a deeper column in place of the failed one.
                // TODO: Keep the bindings as Spark does once name resolution is staged. Spark
                //   discards the bindings of SQL `CASE`, which Sail cannot tell from `when`.
                // TODO: Preserve analyzer staging for native `UpdateFields`: unlike an
                //   unresolved function, it can fail and discard bindings in this pass.
                input.discard_from(index);
            }
        }

        let child_is_attribute_path = is_attribute_path(&child);
        let NamedExpr { name, expr, .. } =
            self.resolve_named_expression(child, schema, state).await?;
        let data_type = expr.get_type(schema)?;

        // Spark reads a string literal on an array of structs as a field of every element, even
        // if the string looks like a number. A column never selects a field, even if it is named
        // like one, so this must run before attribute selectors are turned into literals below.
        if let spec::Expr::Literal(spec::Literal::Utf8 { value: Some(field) }) = &extraction
            && matches!(
                &data_type,
                DataType::List(item)
                    | DataType::LargeList(item)
                    | DataType::ListView(item)
                    | DataType::LargeListView(item)
                    | DataType::FixedSizeList(item, _)
                    if matches!(item.data_type(), DataType::Struct(_))
            )
        {
            let Ok(Some(values)) = self.resolve_potentially_nested_field(
                expr.clone(),
                &data_type,
                std::slice::from_ref(field),
            ) else {
                discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                return Err(PlanError::AnalysisError(format!(
                    "missing or ambiguous field: {field}"
                )));
            };
            let name = format!("{}.{field}", name.one()?);
            return Ok(NamedExpr::new(vec![name], values));
        }

        // For Maps, we support non-literal expressions as keys
        if matches!(data_type, DataType::Map(_, _)) {
            let NamedExpr {
                name: extraction_name,
                expr: extraction_expr,
                ..
            } = self
                .resolve_named_expression(extraction, schema, state)
                .await?;

            let key_display = extraction_name.one()?;
            let result_name = format!("{}[{}]", name.one()?, key_display);
            let service = self.ctx.extension::<PlanService>()?;
            let extraction_expr = coerce_map_lookup_key(
                &data_type,
                extraction_expr,
                &result_name,
                &key_display,
                schema,
                &self.config,
                service.plan_formatter(),
            )?;
            let result_expr = map_element(expr, extraction_expr);
            return Ok(NamedExpr::new(vec![result_name], result_expr));
        }

        // For other types (List, Struct), extraction must be a literal.
        // SQL dot selectors are represented as literals; an attribute selector
        // is a column expression and cannot select a struct field.
        let extraction = match extraction {
            spec::Expr::Literal(lit) => lit,
            spec::Expr::UnresolvedAttribute { name, .. } => {
                if matches!(data_type, DataType::Struct(_)) {
                    // A column cannot select a struct field, even if it is named like one.
                    discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                    return Err(PlanError::AnalysisError(
                        "extraction must be a literal".to_string(),
                    ));
                }
                let name: Vec<String> = name.into();
                spec::Literal::Utf8 {
                    value: Some(name.one()?),
                }
            }
            _ => {
                // Array-index validation preserves the resolved array binding in Spark.
                if !matches!(
                    data_type,
                    DataType::List(_)
                        | DataType::LargeList(_)
                        | DataType::FixedSizeList(_, _)
                        | DataType::ListView(_)
                        | DataType::LargeListView(_)
                ) {
                    discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                }
                return Err(PlanError::invalid("extraction must be a literal"));
            }
        };
        let extraction = self.resolve_literal(extraction, state)?;
        let service = self.ctx.extension::<PlanService>()?;
        let extraction_name = service
            .plan_formatter()
            .literal_to_string(&extraction, &self.config.session_timezone)?;
        let name = match data_type {
            DataType::Struct(_) => {
                format!("{}.{}", name.one()?, extraction_name)
            }
            _ => {
                format!("{}[{}]", name.one()?, extraction_name)
            }
        };
        let expr = match data_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => {
                let ScalarValue::Int64(index) = extraction.cast_to(&DataType::Int64)? else {
                    return Err(PlanError::AnalysisError(format!(
                        "invalid extraction value for array: {extraction}"
                    )));
                };
                let index_expr = lit(ScalarValue::Int64(index));
                let element = array_element(
                    expr.clone(),
                    lit(ScalarValue::Int64(index.map(|x| x.saturating_add(1)))),
                );
                if self.config.ansi_mode {
                    let length = cast(array_length(expr.clone()), DataType::Int64);
                    let message = datafusion_fn::concat(vec![
                        lit("[INVALID_ARRAY_INDEX] The index "),
                        cast(index_expr, DataType::Utf8),
                        lit(" is out of bounds. The array has "),
                        cast(length.clone(), DataType::Utf8),
                        lit(
                            " elements. Use the SQL function `get()` to tolerate accessing element at invalid index and return NULL instead.",
                        ),
                    ]);
                    let target_field = field_with_type_metadata("cast", field.as_ref(), true);
                    let has_top_level_meta = TYPE_METADATA_KEYS
                        .iter()
                        .any(|&key| target_field.metadata().contains_key(key));
                    let raise_expr = ScalarUDF::from(RaiseError::new()).call(vec![message]);
                    let error = if has_top_level_meta {
                        cast_with_type_metadata(raise_expr, &target_field)
                    } else {
                        cast(raise_expr, field.data_type().clone())
                    };
                    let out_of_bounds = match index {
                        Some(index) if index < 0 => expr.is_not_null(),
                        Some(index) => expr.is_not_null().and(length.lt_eq(lit(index))),
                        None => lit(false),
                    };
                    let case_expr = when(out_of_bounds, error).otherwise(element)?;
                    if has_top_level_meta {
                        cast_with_type_metadata(case_expr, &target_field)
                    } else {
                        case_expr
                    }
                } else {
                    element
                }
            }
            DataType::Struct(fields) => {
                let ScalarValue::Utf8(Some(name)) = extraction else {
                    discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                    return Err(PlanError::AnalysisError(format!(
                        "invalid extraction value for struct: {extraction}"
                    )));
                };
                let Ok(Some(field)) = find_struct_field(&fields, &name, self.config.case_sensitive)
                else {
                    discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                    return Err(PlanError::AnalysisError(format!(
                        "missing or ambiguous field: {name}"
                    )));
                };
                // Delta CHECK constraints allow indexing but reject projections
                // over every array element. Preserve the original access for validation.
                if state.config().validate_scalar_function.is_none()
                    && let Some(projected) =
                        project_indexed_field(&expr, field, child_is_attribute_path)?
                {
                    projected
                } else {
                    expr.field(field.name().to_string())
                }
            }
            _ => {
                discard_failed_missing_input(&expr, child_is_attribute_path, schema, state);
                return Err(PlanError::AnalysisError(format!(
                    "cannot extract value from data type: {data_type}"
                )));
            }
        };
        Ok(NamedExpr::new(vec![name], expr))
    }

    pub(super) async fn resolve_expression_update_fields(
        &self,
        struct_expression: spec::Expr,
        field_name: spec::ObjectName,
        value_expression: Option<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let field_name: Vec<String> = field_name.into();
        let NamedExpr { name, expr, .. } = self
            .resolve_named_expression(struct_expression, schema, state)
            .await?;
        let name = if name.len() == 1 {
            name.one()?
        } else {
            let names = format!("({})", name.join(", "));
            return Err(PlanError::invalid(format!(
                "one name expected for expression, got: {names}"
            )));
        };

        // Spark names the column after the `UpdateFields` expression tree, where
        // each operation is rendered as `WithField(<value name>)` (the value
        // expression's display name, not the target field name) or `dropfield()`.
        let (op, new_expr) = if let Some(value_expression) = value_expression {
            let NamedExpr {
                name: value_name,
                expr: value_expr,
                ..
            } = self
                .resolve_named_expression(value_expression, schema, state)
                .await?;
            (
                format!("WithField({})", value_name.one()?),
                ScalarUDF::from(UpdateStructField::new(field_name)).call(vec![expr, value_expr]),
            )
        } else {
            (
                "dropfield()".to_string(),
                ScalarUDF::from(DropStructField::new(field_name)).call(vec![expr]),
            )
        };
        // Spark collapses chained `withField`/`dropFields` into a single
        // `update_fields(x, op1, op2, ...)`, so splice the new operation into an
        // existing `update_fields(...)` name rather than nesting.
        let result_name = match name.strip_suffix(')') {
            Some(prefix) if prefix.starts_with("update_fields(") => format!("{prefix}, {op})"),
            _ => format!("update_fields({name}, {op})"),
        };
        Ok(NamedExpr::new(vec![result_name], new_expr))
    }

    /// Rewrites the resolved expression to refer to columns in an external schema.
    /// The external schema has user-facing field names instead of internal names
    /// derived from field IDs in the resolver state.
    pub(in super::super) fn rewrite_expression_for_external_schema(
        &self,
        expr: expr::Expr,
        state: &PlanResolverState,
    ) -> PlanResult<expr::Expr> {
        let rewrite = |e: expr::Expr| -> datafusion_common::Result<Transformed<expr::Expr>> {
            if let expr::Expr::Column(Column {
                name,
                relation,
                spans,
            }) = e
            {
                let info = state
                    .get_field_info(&name)
                    .map_err(|_| plan_datafusion_err!("column {name} not found"))?;
                Ok(Transformed::yes(expr::Expr::Column(Column {
                    name: info.name().to_string(),
                    relation,
                    spans,
                })))
            } else {
                Ok(Transformed::no(e))
            }
        };
        Ok(expr.transform(rewrite).data()?)
    }
}

/// Move a field selection through an array subscript so the scan can project
/// the field independently of the (possibly fallible) index operation.
fn project_indexed_field(
    expr: &expr::Expr,
    field: &Field,
    attribute_path: bool,
) -> PlanResult<Option<expr::Expr>> {
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_expr::ExpressionPlacement;
    use expr::Expr;

    // A CASE over scalar elements can lose type metadata that the original
    // struct child carries (for example, the qualifier of INTERVAL YEAR).
    if TYPE_METADATA_KEYS
        .iter()
        .any(|key| field.metadata().contains_key(key))
    {
        return Ok(None);
    }
    // Only look through the bounds check generated for an attribute path,
    // never through a user-supplied CASE expression.
    let (lookup, bounds) = match expr {
        Expr::Case(case) if attribute_path => {
            let ([(condition, error)], Some(lookup)) =
                (case.when_then_expr.as_slice(), case.else_expr.as_deref())
            else {
                return Ok(None);
            };
            let Expr::Cast(error) = error.as_ref() else {
                return Ok(None);
            };
            (lookup, Some((condition, &error.expr)))
        }
        _ => (expr, None),
    };
    let Expr::ScalarFunction(function) = lookup else {
        return Ok(None);
    };
    let udf = function.func.inner();
    if !(udf.is::<ArrayElement>()
        || udf
            .downcast_ref::<CollectionElement>()
            .is_some_and(|f| !f.is_map()))
    {
        return Ok(None);
    }
    let [array, index] = function.args.as_slice() else {
        return Ok(None);
    };
    if !matches!(
        array.placement(),
        ExpressionPlacement::Column | ExpressionPlacement::MoveTowardsLeafNodes
    ) {
        return Ok(None);
    }
    let projected = ScalarUDF::from(ArrayStructField::new())
        .call(vec![array.clone(), lit(field.name().clone())]);
    let element = function.func.call(vec![projected.clone(), index.clone()]);
    let Some((condition, error)) = bounds else {
        return Ok(Some(element));
    };
    // Projection preserves array lengths and validity. Leaving even one reference
    // to the original array here would require reading every sibling field.
    let replace = |expr: &Expr| {
        expr.clone()
            .transform_down(|e| {
                Ok(if &e == array {
                    Transformed::new(projected.clone(), true, TreeNodeRecursion::Jump)
                } else {
                    Transformed::no(e)
                })
            })
            .data()
    };
    let error = cast(replace(error)?, field.data_type().clone());
    Ok(Some(when(replace(condition)?, error).otherwise(element)?))
}
