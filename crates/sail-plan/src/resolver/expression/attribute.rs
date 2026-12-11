// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{Column, DFSchema, DFSchemaRef, ScalarValue, TableReference};
use datafusion_expr::expr::{LambdaVariable, ScalarFunction};
use datafusion_expr::{ExprSchemable, ScalarUDF, cast, col, expr, lit, try_cast};
use datafusion_functions::core::get_field;
use datafusion_functions_nested::expr_fn::{array_element, map_extract};
use sail_common::spec;
use sail_function::scalar::conversion::cast_string_to_int32::parse_spark_legacy_string_to_i64;
use sail_function::scalar::datetime::date::Date;
use sail_function::scalar::r#struct::array_struct_field::ArrayStructField;

use crate::error::{PlanError, PlanResult};
use crate::function::common::{FunctionContextInput, ScalarFunctionInput};
use crate::function::get_built_in_function;
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::{FieldInfo, PlanResolverState};

/// Distinguish an absent root from a matching root whose extraction is not yet
/// supported. The latter must still shadow deeper attributes.
enum FieldResolution {
    Resolved(String, expr::Expr),
    Missing,
    Unsupported,
}

impl PlanResolver<'_> {
    pub(super) fn resolve_expression_attribute(
        &self,
        name: spec::ObjectName,
        plan_id: Option<i64>,
        is_metadata_column: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        if is_metadata_column {
            return match self.resolve_metadata_field(&name, plan_id, schema, state)? {
                Some((name, expr)) => Ok(NamedExpr::new(vec![name], expr)),
                None => Err(PlanError::AnalysisError(format!(
                    "attribute {name:?} is missing from the schema: cannot resolve metadata column"
                ))),
            };
        }
        // Lambda parameters shadow columns inside a lambda function body. SQL lambda
        // bodies reference parameters as plain attributes, so the lambda scope stack
        // is consulted first. A `plan_id` indicates an explicit DataFrame column
        // reference, which never refers to a lambda parameter.
        if plan_id.is_none()
            && let [first, rest @ ..] = name.parts()
            && let Some((declared, field)) = state
                .resolve_lambda_parameter(first.as_ref())
                .map(|(param, field)| (param.to_string(), field.cloned()))
        {
            let display = rest
                .last()
                .map(|x| x.as_ref())
                .unwrap_or(declared.as_str())
                .to_string();
            let mut expr = expr::Expr::LambdaVariable(LambdaVariable::new(declared, field));
            for part in rest {
                expr = expr::Expr::ScalarFunction(ScalarFunction::new_udf(
                    get_field(),
                    vec![expr, lit(part.as_ref().to_string())],
                ));
            }
            return Ok(NamedExpr::new(vec![display], expr));
        }
        if let Some((name, expr)) =
            self.resolve_grouping_field(&name, state.get_grouping_for_having())?
        {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        if let Some((name, expr)) =
            self.resolve_aggregate_field(&name, state.get_projections_for_having())?
        {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        if let Some(plan_id) = plan_id
            && state.missing_input(schema).is_some()
        {
            self.verify_plan_attribute_root(&name, plan_id, state)?;
        }
        // Sort resolution can discard even the operator's own output when a
        // nested field or root is invalid. Filters and repartitions reject that
        // error. Keep wildcard/ordinal expansion on the original local schema.
        let local_schema = &state.missing_input(schema).map_or_else(
            || Arc::clone(schema),
            |input| {
                input
                    .schemas()
                    .first()
                    .cloned()
                    .unwrap_or_else(|| Arc::new(DFSchema::empty()))
            },
        );
        let local = self
            .resolve_field_or_nested_field(&name, plan_id, local_schema, state)
            .map_err(|error| Self::discard_failed_output(&name, schema, 0, error, state))?;
        if let FieldResolution::Resolved(name, expr) = local {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        if plan_id.is_none()
            && matches!(local, FieldResolution::Missing)
            && let [root, inner @ ..] = name.parts()
            && let Some((_, expr)) = self.resolve_aggregate_field(
                &spec::ObjectName::from(vec![root.clone()]),
                state.get_lateral_projections(),
            )?
        {
            let data_type = expr.get_type(schema)?;
            let expr = self
                .resolve_potentially_nested_field(expr, &data_type, inner)?
                .ok_or_else(|| {
                    PlanError::analysis(format!("cannot resolve lateral alias: {name:?}"))
                })?;
            let display = inner.last().unwrap_or(root).as_ref().to_string();
            return Ok(NamedExpr::new(vec![display], expr));
        }
        if self.config.group_by_aliases
            && let Some((name, expr)) =
                self.resolve_aggregate_field(&name, state.get_projections_for_grouping())?
        {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        if let Some((name, expr)) = self
            .resolve_hidden_field(&name, plan_id, local_schema, state)
            .map_err(|error| Self::discard_failed_output(&name, schema, 0, error, state))?
        {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        // Hidden metadata columns (e.g. `_metadata`) are resolved only if no data column matches.
        if let Some((name, expr)) = self
            .resolve_metadata_field(&name, plan_id, local_schema, state)
            .map_err(|error| Self::discard_failed_output(&name, schema, 0, error, state))?
        {
            return Ok(NamedExpr::new(vec![name], expr));
        }
        // Spark resolves literal function names (e.g. `current_date`) that the output does
        // not have to the functions, before missing attributes and outer references.
        if plan_id.is_none() && Self::is_literal_function_name(&name) {
            let function_name = name.parts()[0].as_ref().to_ascii_lowercase();
            if function_name == "grouping__id" {
                // TODO: Resolve the Hive grouping ID name to Spark's grouping aggregate.
                return Err(PlanError::analysis(format!(
                    "attribute {name:?} is missing from the schema: cannot resolve attribute"
                )));
            }
            let function_name = match function_name.as_str() {
                "user" | "session_user" => "current_user",
                name => name,
            };
            let expr = get_built_in_function(function_name)?(ScalarFunctionInput {
                arguments: vec![],
                function_context: FunctionContextInput {
                    argument_display_names: &[],
                    plan_config: &self.config,
                    session_context: self.ctx,
                    schema,
                },
            })?;
            let name = match function_name {
                "current_time" => "current_time(6)".to_string(),
                name => format!("{name}()"),
            };
            return Ok(NamedExpr::new(vec![name], expr));
        }
        let missing_input_schemas = state
            .missing_input(schema)
            .map(|input| input.schemas())
            .unwrap_or_default();
        // A projected struct with an invalid nested path shadows any older struct
        // of the same name. Only an absent root can be recovered from a descendant.
        if !missing_input_schemas.is_empty() && matches!(local, FieldResolution::Unsupported) {
            return Err(PlanError::analysis(format!(
                "attribute {name:?} is missing from the schema: cannot resolve attribute"
            )));
        }
        // Spark discards all tentative bindings to a descendant output where resolution
        // fails and continues with deeper outputs, then outer references.
        // TODO: Spark resolves again in later analyzer iterations, so a name bound only by
        // a discarded output can still bind there once the failing name resolves deeper.
        // DataFrame column references (plan IDs) are never discarded in Spark either.
        for (index, input_schema) in missing_input_schemas.iter().enumerate().skip(1) {
            match self.resolve_field_or_nested_field(&name, plan_id, input_schema, state) {
                Ok(FieldResolution::Resolved(name, expr)) => {
                    return Ok(NamedExpr::new(vec![name], expr));
                }
                Ok(FieldResolution::Missing) => {}
                Ok(FieldResolution::Unsupported) => {
                    // Spark binds the name to this output even if it cannot extract the value,
                    // so do not fall back to an older attribute.
                    return Err(PlanError::analysis(format!(
                        "attribute {name:?} is missing from the schema: cannot resolve attribute"
                    )));
                }
                Err(error) => {
                    return Err(Self::discard_failed_output(
                        &name, schema, index, error, state,
                    ));
                }
            }
            match self.resolve_hidden_field(&name, plan_id, input_schema, state) {
                Ok(Some((name, expr))) => return Ok(NamedExpr::new(vec![name], expr)),
                Ok(None) => {}
                Err(error) => {
                    return Err(Self::discard_failed_output(
                        &name, schema, index, error, state,
                    ));
                }
            }
            match self.resolve_metadata_field(&name, plan_id, input_schema, state) {
                Ok(Some((name, expr))) => return Ok(NamedExpr::new(vec![name], expr)),
                Ok(None) => {}
                Err(error) => {
                    return Err(Self::discard_failed_output(
                        &name, schema, index, error, state,
                    ));
                }
            }
        }
        let Some(outer_schema) = state.get_outer_query_schema().cloned() else {
            return Err(PlanError::AnalysisError(format!(
                // Spark tests expect the error message to start with: "attribute {name:?} is missing"
                "attribute {name:?} is missing from the schema: cannot resolve attribute"
            )));
        };
        match self.resolve_outer_field(&name, &outer_schema, state)? {
            Some((name, expr)) => Ok(NamedExpr::new(vec![name], expr)),
            None => Err(PlanError::AnalysisError(format!(
                // Spark tests expect the error message to start with: "attribute {name:?} is missing"
                "attribute {name:?} is missing from the schema: cannot resolve attribute or outer attribute"
            ))),
        }
    }

    /// Spark ignores a failed resolution against an output that the operator can discard,
    /// and reports the attribute as unresolved if no other output binds it.
    fn discard_failed_output(
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        index: usize,
        error: PlanError,
        state: &mut PlanResolverState,
    ) -> PlanError {
        if state
            .missing_input_mut(schema)
            .is_some_and(|input| input.discard(index))
        {
            PlanError::analysis(format!(
                "attribute {name:?} is missing from the schema: cannot resolve attribute"
            ))
        } else {
            error
        }
    }

    /// Returns whether Spark fails to extract the nested field from a value of the data type.
    /// Map values and array items resolve before coercion, but extracting a later
    /// field can still fail for the resulting type.
    // TODO: Spark 4.2 propagates NullType through extraction via `applyOrNull`.
    // Support that behavior without changing Spark 3.5–4.1 missing-input recovery.
    fn nested_field_extraction_fails<T: AsRef<str>>(
        &self,
        data_type: &DataType,
        inner: &[T],
    ) -> bool {
        let [name, remaining @ ..] = inner else {
            return false;
        };
        match data_type {
            DataType::Struct(fields) => {
                match find_struct_field(fields, name.as_ref(), self.config.case_sensitive) {
                    Ok(Some(field)) => {
                        self.nested_field_extraction_fails(field.data_type(), remaining)
                    }
                    _ => true,
                }
            }
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => match field.data_type() {
                DataType::Struct(fields) => {
                    match find_struct_field(fields, name.as_ref(), self.config.case_sensitive) {
                        Ok(Some(child)) => {
                            let item = Field::new_list_field(child.data_type().clone(), true);
                            self.nested_field_extraction_fails(
                                &DataType::List(Arc::new(item)),
                                remaining,
                            )
                        }
                        _ => true,
                    }
                }
                _ => self.nested_field_extraction_fails(field.data_type(), remaining),
            },
            DataType::Map(field, _) => {
                if let DataType::Struct(fields) = field.data_type()
                    && let Some(value) = fields.get(1)
                {
                    self.nested_field_extraction_fails(value.data_type(), remaining)
                } else {
                    false
                }
            }
            _ => true,
        }
    }

    fn is_literal_function_name(name: &spec::ObjectName) -> bool {
        // The names in Spark's `LiteralFunctionResolution`.
        const LITERAL_FUNCTION_NAMES: [&str; 8] = [
            "current_date",
            "current_timestamp",
            "current_time",
            "localtime",
            "current_user",
            "user",
            "session_user",
            "grouping__id",
        ];
        matches!(name.parts(), [part] if LITERAL_FUNCTION_NAMES
            .iter()
            .any(|x| part.as_ref().eq_ignore_ascii_case(x)))
    }

    /// Spark checks a bound reference against the original DataFrame output
    /// before filtering it to surviving attributes. A later projection cannot
    /// make an originally ambiguous unqualified root unambiguous.
    fn verify_plan_attribute_root(
        &self,
        name: &spec::ObjectName,
        plan_id: i64,
        state: &PlanResolverState,
    ) -> PlanResult<()> {
        let Some(schema) = state.get_plan_schema(plan_id) else {
            return Ok(());
        };
        for (qualifier, root, _) in
            Self::generate_qualified_nested_field_candidates(name.parts()).rev()
        {
            let mut origins = self
                .matching_root_fields(schema, qualifier.as_ref(), root.as_ref(), None, state)
                .map(|(_, _, info)| info.origin());
            let Some(first) = origins.next() else {
                continue;
            };
            if origins.any(|origin| origin != first) {
                return Err(PlanError::analysis(format!(
                    "ambiguous attribute: {name:?}"
                )));
            }
            break;
        }
        Ok(())
    }

    /// Returns the visible fields of the schema that match the qualifier and root name,
    /// along with their field information.
    fn matching_root_fields<'a>(
        &'a self,
        schema: &'a DFSchema,
        qualifier: Option<&'a Vec<String>>,
        root: &'a str,
        plan_id: Option<i64>,
        state: &'a PlanResolverState,
    ) -> impl Iterator<Item = (Option<&'a TableReference>, &'a FieldRef, &'a FieldInfo)> {
        schema.iter().filter_map(move |(field_qualifier, field)| {
            if !qualifier_matches(
                qualifier,
                field_qualifier,
                self.config.case_sensitive,
                state,
            ) {
                return None;
            }
            let info = state.get_field_info(field.name()).ok()?;
            ((!info.is_hidden() || qualifier.is_some())
                && info.matches(root, plan_id)
                && (!self.config.case_sensitive || info.name() == root))
                .then_some((field_qualifier, field, info))
        })
    }

    fn resolve_field_or_nested_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<FieldResolution> {
        let candidates = Self::generate_qualified_nested_field_candidates(name.parts());
        // Spark chooses the most-qualified matching root before extracting nested
        // fields, using its configured resolver for both the qualifier and root name.
        // A missing field in that root cannot select a less-qualified root.
        for (q, root, inner) in candidates.rev() {
            // Reuse the matching fields for extraction rather than scanning the
            // schema again after choosing a qualifier. Stop even if extraction is
            // unsupported: a matching root still shadows less-qualified roots.
            let mut fields =
                self.matching_root_fields(schema, q.as_ref(), root.as_ref(), plan_id, state);
            let Some((qualifier, field, info)) = fields.next() else {
                continue;
            };
            // Spark checks root ambiguity before extracting fields. An unsupported
            // extraction must not hide a second root and bind the first one instead.
            // Spark deduplicates matches of the same attribute (e.g. `SELECT a, a`).
            if fields.any(|(other_qualifier, _, other)| {
                other_qualifier != qualifier || other.origin() != info.origin()
            }) {
                return Err(PlanError::AnalysisError(format!(
                    "ambiguous attribute: {name:?}"
                )));
            }
            return match self.resolve_potentially_nested_field(
                col((qualifier, field)),
                field.data_type(),
                inner,
            )? {
                Some(expr) => {
                    let name = inner.last().unwrap_or(root).as_ref().to_string();
                    Ok(FieldResolution::Resolved(name, expr))
                }
                None if self.nested_field_extraction_fails(field.data_type(), inner) => {
                    Err(PlanError::analysis(format!(
                        "attribute {name:?} is missing from the schema: cannot resolve attribute"
                    )))
                }
                None => Ok(FieldResolution::Unsupported),
            };
        }
        Ok(FieldResolution::Missing)
    }

    /// A cast keeps the name of its column, so `GROUP BY k, cast(k AS bigint)` has two grouping
    /// expressions named `k`. As in Spark, the name refers to the column itself.
    fn resolve_grouping_field(
        &self,
        name: &spec::ObjectName,
        grouping: &[NamedExpr],
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        let select = |keep: fn(&expr::Expr) -> bool| {
            grouping
                .iter()
                .filter(|x| keep(&x.expr))
                .cloned()
                .collect::<Vec<_>>()
        };
        let columns = select(|x| matches!(x, expr::Expr::Column(_)));
        if let Some(field) = self.resolve_aggregate_field(name, &columns)? {
            return Ok(Some(field));
        }
        let keys = select(|x| !matches!(x, expr::Expr::GroupingSet(_)));
        self.resolve_aggregate_field(name, &keys)
    }

    fn resolve_aggregate_field(
        &self,
        name: &spec::ObjectName,
        expressions: &[NamedExpr],
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        let [name] = name.parts() else {
            return Ok(None);
        };
        let mut candidates = expressions
            .iter()
            .filter_map(|expr| {
                let NamedExpr {
                    name: agg, expr, ..
                } = expr;
                match agg.as_slice() {
                    [agg] if self.merge_name_key(agg) == self.merge_name_key(name.as_ref()) => {
                        Some((name.as_ref().to_string(), expr.clone()))
                    }
                    _ => None,
                }
            })
            .collect::<Vec<_>>();
        if candidates.len() > 1 {
            return Err(PlanError::AnalysisError(format!(
                "ambiguous aggregate expression: {name:?}"
            )));
        }
        Ok(candidates.pop())
    }

    fn resolve_hidden_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        let [name] = name.parts() else {
            return Ok(None);
        };
        let mut candidates = schema
            .iter()
            .filter_map(|(qualifier, field)| {
                if qualifier.is_some() && plan_id.is_none() {
                    return None;
                }
                let Ok(info) = state.get_field_info(field.name()) else {
                    return None;
                };
                if !info.is_hidden() {
                    return None;
                }
                if info.matches(name.as_ref(), plan_id)
                    && (!self.config.case_sensitive || info.name() == name.as_ref())
                {
                    Some((
                        name.as_ref().to_string(),
                        expr::Expr::Column(Column::new(qualifier.cloned(), field.name())),
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        if candidates.len() > 1 {
            return Err(PlanError::AnalysisError(format!(
                "ambiguous attribute: {name:?}"
            )));
        }
        Ok(candidates.pop())
    }

    /// Resolves a reference to a field of a hidden metadata column (e.g. `_metadata.file_name`,
    /// `t._metadata.file_name`) of the schema. Callers invoke this only if ordinary
    /// resolution fails, so a data column of the same name takes precedence.
    fn resolve_metadata_field(
        &self,
        name: &spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        if !state.has_metadata_fields() {
            return Ok(None);
        }
        for (q, root, inner) in Self::generate_qualified_nested_field_candidates(name.parts()).rev()
        {
            let mut fields = schema.iter().filter_map(|(qualifier, field)| {
                if !qualifier_matches(q.as_ref(), qualifier, self.config.case_sensitive, state) {
                    return None;
                }
                let info = state.get_field_info(field.name()).ok()?;
                (info.is_metadata()
                    && info.matches(root.as_ref(), plan_id)
                    && (!self.config.case_sensitive || info.name() == root.as_ref()))
                .then_some((qualifier, field, info))
            });
            let Some((qualifier, field, info)) = fields.next() else {
                continue;
            };
            if fields.any(|(other_qualifier, _, other)| {
                other_qualifier != qualifier || other.origin() != info.origin()
            }) {
                return Err(PlanError::AnalysisError(format!(
                    "[AMBIGUOUS_REFERENCE] ambiguous attribute: {name:?}"
                )));
            }
            return Ok(self
                .resolve_potentially_nested_field(
                    col((qualifier, field)),
                    field.data_type(),
                    inner,
                )?
                .map(|expr| (inner.last().unwrap_or(root).as_ref().to_string(), expr)));
        }
        Ok(None)
    }

    fn resolve_outer_field(
        &self,
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Option<(String, expr::Expr)>> {
        for (q, root, inner) in Self::generate_qualified_nested_field_candidates(name.parts()).rev()
        {
            let mut fields =
                self.matching_root_fields(schema, q.as_ref(), root.as_ref(), None, state);
            let Some((qualifier, field, info)) = fields.next() else {
                continue;
            };
            if fields.any(|(other_qualifier, _, other)| {
                other_qualifier != qualifier || other.origin() != info.origin()
            }) {
                return Err(PlanError::analysis(format!(
                    "ambiguous outer attribute: {name:?}"
                )));
            }
            let outer = expr::Expr::OuterReferenceColumn(
                field.clone(),
                Column::new(qualifier.cloned(), field.name()),
            );
            return self
                .resolve_potentially_nested_field(outer, field.data_type(), inner)
                .map(|expr| {
                    expr.map(|expr| (inner.last().unwrap_or(root).as_ref().to_string(), expr))
                });
        }
        Ok(None)
    }

    pub(super) fn resolve_potentially_nested_field<T: AsRef<str>>(
        &self,
        expr: expr::Expr,
        data_type: &DataType,
        inner: &[T],
    ) -> PlanResult<Option<expr::Expr>> {
        match inner {
            [] => Ok(Some(expr)),
            [name, remaining @ ..] => match data_type {
                DataType::Struct(fields) => {
                    let Some(field) =
                        find_struct_field(fields, name.as_ref(), self.config.case_sensitive)?
                    else {
                        return Ok(None);
                    };
                    let args = vec![expr, lit(field.name().to_string())];
                    let expr =
                        expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args));
                    self.resolve_potentially_nested_field(expr, field.data_type(), remaining)
                }
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::ListView(field)
                | DataType::LargeListView(field)
                | DataType::FixedSizeList(field, _) => {
                    let DataType::Struct(fields) = field.data_type() else {
                        return Ok(None);
                    };
                    let Some(child) =
                        find_struct_field(fields, name.as_ref(), self.config.case_sensitive)?
                    else {
                        return Ok(None);
                    };
                    let expr = ScalarUDF::from(ArrayStructField::new())
                        .call(vec![expr, lit(child.name().to_string())]);
                    let item = Arc::new(Field::new_list_field(
                        child.data_type().clone(),
                        field.is_nullable() || child.is_nullable(),
                    ));
                    let data_type = match data_type {
                        DataType::List(_) => DataType::List(item),
                        DataType::LargeList(_) => DataType::LargeList(item),
                        DataType::ListView(_) => DataType::ListView(item),
                        DataType::LargeListView(_) => DataType::LargeListView(item),
                        DataType::FixedSizeList(_, size) => DataType::FixedSizeList(item, *size),
                        _ => unreachable!("list data type matched above"),
                    };
                    self.resolve_potentially_nested_field(expr, &data_type, remaining)
                }
                DataType::Map(field, _) => {
                    let DataType::Struct(fields) = field.data_type() else {
                        return Ok(None);
                    };
                    let (Some(key), Some(value)) = (fields.first(), fields.get(1)) else {
                        return Ok(None);
                    };
                    let Some(key) = self.map_key_from_name(name.as_ref(), key.data_type()) else {
                        return Ok(None);
                    };
                    let expr = array_element(map_extract(expr, key), lit(1));
                    self.resolve_potentially_nested_field(expr, value.data_type(), remaining)
                }
                _ => Ok(None),
            },
        }
    }

    /// Casts a name to the map key type, as Spark does for a string literal.
    // TODO: Support other key types that Spark casts a string to (timestamp, binary and boolean).
    fn map_key_from_name(&self, name: &str, key_type: &DataType) -> Option<expr::Expr> {
        if matches!(
            key_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Some(lit(name.to_string()));
        }
        // Trim whitespace and control characters before casting a string to a number or date.
        let name = name.trim_matches(|c: char| c <= ' ' || c == '\u{7f}');
        let key = lit(name.to_string());
        let ansi_mode = self.config.ansi_mode;
        match key_type {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 if !ansi_mode => {
                legacy_integer_key(name, key_type).map(lit)
            }
            DataType::Date32 => {
                Some(ScalarUDF::new_from_impl(Date::new(!ansi_mode)).call(vec![key]))
            }
            key_type if key_type.is_numeric() && ansi_mode => Some(cast(key, key_type.clone())),
            key_type if key_type.is_numeric() => Some(try_cast(key, key_type.clone())),
            _ => None,
        }
    }

    fn generate_qualified_nested_field_candidates<T: AsRef<str>>(
        name: &[T],
    ) -> impl DoubleEndedIterator<Item = (Option<Vec<String>>, &T, &[T])> {
        (0..name.len()).map(|index| {
            let qualifier = (index > 0).then(|| {
                name[..index]
                    .iter()
                    .map(|part| part.as_ref().to_string())
                    .collect()
            });
            (qualifier, &name[index], &name[index + 1..])
        })
    }
}

/// Spark's non-ANSI string cast of a name to an integer key.
fn legacy_integer_key(name: &str, key_type: &DataType) -> Option<ScalarValue> {
    let value = parse_spark_legacy_string_to_i64(name);
    let key = match key_type {
        DataType::Int8 => ScalarValue::Int8(value.and_then(|x| i8::try_from(x).ok())),
        DataType::Int16 => ScalarValue::Int16(value.and_then(|x| i16::try_from(x).ok())),
        DataType::Int32 => ScalarValue::Int32(value.and_then(|x| i32::try_from(x).ok())),
        DataType::Int64 => ScalarValue::Int64(value),
        _ => return None,
    };
    Some(key)
}

/// A qualifier matches a suffix of the relation name, including multipart namespaces.
pub(in crate::resolver) fn qualifier_matches(
    qualifier: Option<&Vec<String>>,
    target: Option<&TableReference>,
    case_sensitive: bool,
    state: &PlanResolverState,
) -> bool {
    let Some(qualifier) = qualifier else {
        return true;
    };
    let Some(target) = target else {
        return false;
    };
    let target = state.relation_name(target);
    qualifier.len() <= target.len()
        && qualifier
            .iter()
            .rev()
            .zip(target.iter().rev())
            .all(|(left, right)| {
                if case_sensitive {
                    left == right
                } else {
                    left.eq_ignore_ascii_case(right)
                }
            })
}

/// Returns the struct field selected by Spark's configured name resolver.
/// More than one match is an ambiguous reference.
pub(super) fn find_struct_field<'a>(
    fields: &'a Fields,
    name: &str,
    case_sensitive: bool,
) -> PlanResult<Option<&'a FieldRef>> {
    let mut matches = fields.iter().filter(|x| {
        if case_sensitive {
            x.name() == name
        } else {
            x.name().eq_ignore_ascii_case(name)
        }
    });
    let field = matches.next();
    if matches.next().is_some() {
        return Err(PlanError::AnalysisError(format!(
            "ambiguous reference to the field: {name}"
        )));
    }
    Ok(field)
}
