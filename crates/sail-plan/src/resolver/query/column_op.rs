// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::compute::can_cast_types;
use arrow::datatypes::Field;
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::expr::{Cast, FieldMetadata};
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, Projection, ScalarUDF, UNNAMED_TABLE, col,
};
use indexmap::IndexMap;
use sail_common::spec;
use sail_common_datafusion::array::container_walk::StructMatchMode;
use sail_common_datafusion::metadata::{
    cast_output_nullable, explicit_cast_target_field, field_has_type_metadata,
    field_with_type_metadata, fields_have_same_logical_type,
};
use sail_common_datafusion::string_to_time::string_to_time_expr_and_field;
use sail_common_datafusion::time_truncate::{
    field_needs_time_truncation_by_name, truncate_time_expr_by_name_if_needed,
    truncate_time_expr_if_needed,
};
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::r#struct::struct_rename::{
    StructRename, unpack_nested_encoded_structs_for_target,
};

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::attribute::FieldResolution;
use crate::resolver::state::PlanResolverState;
use crate::resolver::tree::explode::ExplodeRewriter;
use crate::resolver::tree::monotonic_id::MonotonicIdRewriter;
use crate::resolver::tree::seeded_random::{SeededRandomRewriter, contains_generator};
use crate::resolver::tree::spark_partition_id::SparkPartitionIdRewriter;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_to_df(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let input = self.remove_hidden_fields(input, state, true)?;
        Self::rename_query_output(input, columns, true, state)
    }

    pub(super) async fn resolve_query_to_schema(
        &self,
        input: spec::QueryPlan,
        schema: spec::Schema,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let target_schema = self.resolve_schema(schema, state)?;
        let input_names = Self::get_field_names(input.schema(), state)?;
        let mut projected_exprs = Vec::new();
        for target_field in target_schema.fields() {
            let target_name = target_field.name();
            let Some(input_idx) = input_names
                .iter()
                .position(|input_name| input_name.eq_ignore_ascii_case(target_name))
            else {
                // As in Spark, a missing column is filled with nulls if the field is nullable.
                if !target_field.is_nullable() {
                    return Err(PlanError::analysis(format!(
                        "[UNRESOLVED_COLUMN] A column, variable, or function parameter with name `{target_name}` cannot be resolved."
                    )));
                }
                let scalar = ScalarValue::try_from(target_field.data_type())?;
                let field_id = state.register_field_name(target_name);
                let metadata = (!target_field.metadata().is_empty())
                    .then(|| FieldMetadata::from(target_field.metadata()));
                let expr = Expr::Literal(scalar, metadata).alias(field_id);
                projected_exprs.push(expr);
                continue;
            };
            let (input_qualifier, input_field) = input.schema().qualified_field(input_idx);
            let expr = Expr::Column(Column::from((input_qualifier, input_field)));
            let needs_truncation = field_needs_time_truncation_by_name(
                Some(input_field.as_ref()),
                target_field.as_ref(),
            );
            let expr = if input_field.data_type() == target_field.data_type()
                && input_field.metadata() == target_field.metadata()
                && !needs_truncation
            {
                expr
            } else if input_field.data_type() == target_field.data_type() && !needs_truncation {
                ScalarUDF::from(
                    StructRename::new(target_field.data_type().clone())
                        .with_target_metadata(target_field.metadata()),
                )
                .call(vec![expr])
                .alias_qualified(input_qualifier.cloned(), input_field.name())
            } else {
                let out_nullable =
                    cast_output_nullable(input_field.as_ref(), target_field.data_type());
                let cast_field = explicit_cast_target_field(
                    target_field.data_type().clone(),
                    out_nullable,
                    target_field.metadata().clone(),
                );
                let (expr, unpacked_input_type) = unpack_nested_encoded_structs_for_target(
                    expr,
                    input_field.data_type(),
                    target_field.data_type(),
                );
                let unpacked_input_field = input_field
                    .as_ref()
                    .clone()
                    .with_data_type(unpacked_input_type.clone());
                let (expr, stt_field) = string_to_time_expr_and_field(
                    expr,
                    &unpacked_input_field,
                    target_field.as_ref(),
                    !self.config.ansi_mode,
                    StructMatchMode::ByNameCaseInsensitive,
                );
                let (current_input_field, current_input_type) = match stt_field {
                    Some(f) => {
                        let dt = f.data_type().clone();
                        (f, dt)
                    }
                    None => (unpacked_input_field, unpacked_input_type),
                };
                let casted = if &current_input_type == target_field.data_type()
                    && current_input_field.metadata() == target_field.metadata()
                {
                    expr
                } else if &current_input_type != target_field.data_type()
                    && !can_cast_types(&current_input_type, target_field.data_type())
                {
                    expr.cast_to(target_field.data_type(), &input.schema())?
                } else {
                    Expr::Cast(Cast::new_from_field(
                        Box::new(expr),
                        Arc::clone(&cast_field),
                    ))
                };
                let truncated = truncate_time_expr_by_name_if_needed(
                    casted,
                    Some(&current_input_field),
                    target_field.as_ref(),
                );
                let (_, out_field) = truncated.to_field(&input.schema())?;
                if out_field.data_type() != target_field.data_type() {
                    let sync_field = Arc::new(
                        cast_field
                            .as_ref()
                            .clone()
                            .with_nullable(out_field.is_nullable()),
                    );
                    Expr::Cast(Cast::new_from_field(Box::new(truncated), sync_field))
                        .alias_qualified(input_qualifier.cloned(), input_field.name())
                } else if out_field.metadata() != target_field.metadata() {
                    ScalarUDF::from(
                        StructRename::new(target_field.data_type().clone())
                            .with_target_metadata(target_field.metadata()),
                    )
                    .call(vec![truncated])
                    .alias_qualified(input_qualifier.cloned(), input_field.name())
                } else {
                    truncated.alias_qualified(input_qualifier.cloned(), input_field.name())
                }
            };
            projected_exprs.push(expr);
        }
        let projected_plan =
            LogicalPlan::Projection(Projection::try_new(projected_exprs, Arc::new(input))?);
        Ok(projected_plan)
    }

    pub(super) async fn resolve_query_with_columns_renamed(
        &self,
        input: spec::QueryPlan,
        rename_columns_map: Vec<(spec::Identifier, spec::Identifier)>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let input = self.remove_hidden_fields(input, state, true)?;

        let schema = input.schema();
        let expr = schema
            .columns()
            .into_iter()
            .map(|column| {
                let info = state.get_field_info(column.name())?;
                if info.is_metadata() {
                    return Ok(Expr::Column(column));
                }
                let name = info.name().to_string();
                // Spark aliases each renamed column, even to its own name, so only
                // the columns that are not renamed remain the same attributes.
                let mut renamed = name.clone();
                let mut changed = false;
                for (from, to) in &rename_columns_map {
                    if self.merge_name_key(&renamed) == self.merge_name_key(from.as_ref()) {
                        renamed = to.as_ref().to_string();
                        changed = true;
                    }
                }
                // A column that is not renamed is passed on with its qualifier too, so a
                // reference through the DataFrame alias still resolves after the rename.
                // DataFusion's placeholder for unnamed sources is not a Spark qualifier.
                if changed {
                    Ok(Expr::Column(column).alias(state.register_field_name(renamed)))
                } else {
                    let field_id = state.register_identity_field(name, column.name())?;
                    let qualifier = column
                        .relation
                        .clone()
                        .filter(|relation| relation.table() != UNNAMED_TABLE);
                    Ok(Expr::Column(column).alias_qualified(qualifier, field_id))
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        Self::projection_reusing_input_fields(expr, input)
    }

    pub(super) async fn resolve_query_drop(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Expr>,
        column_names: Vec<spec::Identifier>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let input = self.remove_hidden_fields(input, state, true)?;
        let schema = input.schema();
        let excluded = columns
            .into_iter()
            .filter_map(|col| {
                let spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id,
                    is_metadata_column: false,
                } = col
                else {
                    return Some(Err(PlanError::invalid("expecting column to drop")));
                };
                let [part] = name.parts() else {
                    // A multipart name is resolved as a column reference, so its leading
                    // parts can be a qualifier. Spark drops the column only when the name
                    // resolves to an output attribute, so a nested field is ignored, but
                    // an ambiguous name or a missing struct field is an error.
                    return match self
                        .resolve_field_or_nested_field(&name, plan_id, schema, state, false)
                    {
                        Ok(FieldResolution::Resolved(_, Expr::Column(column))) => Some(Ok(column)),
                        Ok(_) => None,
                        Err(e) => Some(Err(e)),
                    };
                };
                // An error is returned when there are ambiguous columns.
                self.resolve_optional_column(schema, part.as_ref(), plan_id, state)
                    .transpose()
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let excluded = excluded
            .into_iter()
            .chain(column_names.into_iter().flat_map(|name| {
                let name: String = name.into();
                // The excluded column names are allow to refer to ambiguous columns,
                // so we just check the column name here.
                self.resolve_column_candidates(schema, &name, None, state)
                    .into_iter()
            }))
            .collect::<Vec<_>>();
        let expr: Vec<Expr> = schema
            .columns()
            .into_iter()
            .filter(|column| !excluded.contains(column))
            .map(Expr::Column)
            .collect();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(input),
        )?))
    }

    pub(super) async fn resolve_query_with_columns(
        &self,
        input: spec::QueryPlan,
        aliases: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        // `AliasEntry` is `(resolved_expr, seen, explicit_metadata)` where `explicit_metadata` is
        // `Some(meta)` when the user explicitly provided metadata via `withMetadata` (even empty),
        // and `None` when no metadata was specified on the alias.
        type AliasEntry = (Expr, bool, Option<Vec<(String, String)>>);

        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let input = self.remove_hidden_fields(input, state, true)?;
        let schema = Arc::clone(input.schema());
        if aliases
            .iter()
            .any(|alias| !matches!(alias, spec::Expr::Alias { .. }))
        {
            return Err(PlanError::invalid("alias expression expected for column"));
        }
        let (input, resolved) = self.resolve_projection_list(input, aliases, state).await?;
        let mut aliases: IndexMap<String, AliasEntry> = resolved
            .into_iter()
            .map(|named| {
                let name = named
                    .name
                    .one()
                    .map_err(|_| PlanError::invalid("multi-alias for column"))?;
                let expr = if matches!(named.expr, Expr::Column(_)) {
                    named.expr.alias(&name)
                } else {
                    named.expr
                };
                Ok((name, (expr, false, Some(named.metadata))))
            })
            .collect::<PlanResult<_>>()?;
        // Index replacements once instead of scanning them for every input column.
        let mut alias_indices = HashMap::with_capacity(aliases.len());
        for (index, name) in aliases.keys().enumerate() {
            alias_indices
                .entry(self.merge_name_key(name))
                .or_insert(index);
        }
        // A metadata column is a valid input to a new expression, but is
        // neither an existing output to replace nor an implicit star member.
        let mut metadata = Vec::new();
        let mut visible = Vec::new();
        for column in schema.columns() {
            let info = state.get_field_info(column.name())?;
            if info.is_metadata() {
                metadata.push(Expr::Column(column));
            } else if !info.is_hidden() {
                visible.push(column);
            }
        }
        let mut expr = visible
            .into_iter()
            .map(|column| {
                let name = state.get_field_info(column.name())?.name();
                // Spark replaces a column whose name matches a new column (case-insensitively
                // by default), and the replacement takes the name of the new column.
                match alias_indices
                    .get(&self.merge_name_key(name))
                    .and_then(|index| aliases.get_index_mut(*index))
                {
                    Some((name, (e, exists, metadata))) => {
                        *exists = true;
                        match metadata {
                            Some(m) if !m.is_empty() => {
                                Ok(NamedExpr::new(vec![name.to_string()], e.clone())
                                    .with_metadata(m.clone()))
                            }
                            _ => Ok(NamedExpr::new(vec![name.to_string()], e.clone())),
                        }
                    }
                    None => Ok(NamedExpr::new(vec![name.to_string()], Expr::Column(column))),
                }
            })
            .collect::<PlanResult<Vec<_>>>()?;
        for (name, (e, exists, metadata)) in &aliases {
            if !exists {
                match metadata {
                    Some(m) if !m.is_empty() => {
                        expr.push(
                            NamedExpr::new(vec![name.clone()], e.clone()).with_metadata(m.clone()),
                        );
                    }
                    _ => {
                        expr.push(NamedExpr::new(vec![name.clone()], e.clone()));
                    }
                }
            }
        }
        let (input, expr) = self.rewrite_projection::<MonotonicIdRewriter>(input, expr, state)?;
        let (input, expr) =
            self.rewrite_projection::<SparkPartitionIdRewriter>(input, expr, state)?;
        // Generator arguments consume random values over the input rows; sibling
        // expressions consume them over the expanded output, as in a Project.
        let (input, expr) = if expr.iter().any(|e| contains_generator(&e.expr)) {
            self.rewrite_generator_projection::<SeededRandomRewriter>(input, expr, state)?
        } else {
            self.rewrite_projection::<SeededRandomRewriter>(input, expr, state)?
        };
        let (input, expr) = self.rewrite_projection::<ExplodeRewriter>(input, expr, state)?;
        let (input, expr) = self.rewrite_window_projection(input, expr, state)?;
        // The expressions around the window functions can be evaluated as a whole now.
        let (input, expr) = self.rewrite_projection::<SeededRandomRewriter>(input, expr, state)?;
        let expr = self.rewrite_multi_expr(expr)?;
        let mut expr = self.rewrite_named_expressions(expr, state)?;
        // Spark preserves qualifiers only on untouched columns. Keep them on the
        // projection expressions so missing-input recovery can cross this project.
        // DataFusion's placeholder for unnamed sources is not a Spark qualifier.
        for expr in &mut expr {
            if let Expr::Alias(alias) = expr
                && !aliases.contains_key(state.get_field_info(&alias.name)?.name())
                && let Expr::Column(column) = alias.expr.as_ref()
                && column
                    .relation
                    .as_ref()
                    .is_some_and(|relation| relation.table() != UNNAMED_TABLE)
            {
                alias.relation = column.relation.clone();
            }
        }
        expr.extend(metadata);
        Self::projection_reusing_input_fields(expr, input)
    }

    pub(super) async fn resolve_query_replace(
        &self,
        input: spec::QueryPlan,
        columns: Vec<spec::Identifier>,
        replacements: Vec<spec::Replacement>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self.resolve_query_plan(input, state).await?;
        let schema = input.schema();
        let cols_to_change: Vec<String> = columns
            .into_iter()
            .map(|ident| ident.as_ref().to_ascii_lowercase())
            .collect();
        let replacements: Vec<(Expr, Expr)> = replacements
            .into_iter()
            .map(|r| {
                Ok((
                    self.resolve_expression_literal(r.old_value, state)?.expr,
                    self.resolve_expression_literal(r.new_value, state)?.expr,
                ))
            })
            .collect::<PlanResult<_>>()?;

        let existing_cols_info = schema
            .iter()
            .map(|(qualifier, field)| {
                let field_info = state.get_field_info(field.name())?;
                Ok::<_, PlanError>((
                    col((qualifier, field)),
                    Arc::clone(field),
                    field_info.name().to_ascii_lowercase(),
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let existing_cols_set: HashSet<_> =
            existing_cols_info.iter().map(|(_, _, name)| name).collect();

        if let Some(missing_colname) = cols_to_change
            .iter()
            .find(|col| !existing_cols_set.contains(*col))
        {
            let existing_cols = existing_cols_info
                .iter()
                .map(|(_, _, name)| name.as_str())
                .collect::<Vec<_>>()
                .join(", ");

            return Err(PlanError::AnalysisError(format!(
                "Cannot resolve column name \"{}\" among ({})",
                missing_colname, existing_cols
            )));
        }

        let cols_to_change_set: HashSet<_> = cols_to_change.iter().collect();

        let replace_exprs = existing_cols_info
            .into_iter()
            .map(|(column_expr, column_field, column_name)| {
                let column_type = column_field.data_type();
                let expr = if cols_to_change.is_empty() || cols_to_change_set.contains(&column_name)
                {
                    let when_then_expr = replacements
                        .iter()
                        .filter(|(old, _new)| {
                            old.to_field(schema).is_ok_and(|(_, old_field)| {
                                let old_type = old_field.data_type();
                                old_type.is_null()
                                    || (old_type.is_numeric() && column_type.is_numeric())
                                    || fields_have_same_logical_type(
                                        old_field.as_ref(),
                                        column_field.as_ref(),
                                    )
                            })
                        })
                        .map(|(old, new)| {
                            let cast_to_column = |e: Expr, src: Option<&Field>| -> Expr {
                                let nullable = column_field.is_nullable()
                                    || src.is_some_and(Field::is_nullable);
                                let target = Arc::new(field_with_type_metadata(
                                    "cast",
                                    column_field.as_ref(),
                                    nullable,
                                ));
                                truncate_time_expr_if_needed(
                                    Expr::Cast(Cast::new_from_field(Box::new(e), target)),
                                    src,
                                    column_field.as_ref(),
                                )
                            };
                            let old_src = old.to_field(schema).ok().map(|(_, f)| f);
                            let new_src = new.to_field(schema).ok().map(|(_, f)| f);
                            let old = cast_to_column(old.clone(), old_src.as_deref());
                            let new = cast_to_column(new.clone(), new_src.as_deref());
                            (Box::new(column_expr.clone().eq(old)), Box::new(new))
                        })
                        .collect::<Vec<_>>();

                    if when_then_expr.is_empty() {
                        column_expr
                    } else {
                        let case_expr = Expr::Case(datafusion_expr::Case {
                            expr: None,
                            when_then_expr,
                            else_expr: Some(Box::new(column_expr)),
                        });
                        if field_has_type_metadata(column_field.as_ref()) {
                            let nullable =
                                column_field.is_nullable() || case_expr.nullable(schema)?;
                            let target = Arc::new(field_with_type_metadata(
                                "cast",
                                column_field.as_ref(),
                                nullable,
                            ));
                            Expr::Cast(Cast::new_from_field(Box::new(case_expr), target))
                        } else {
                            case_expr
                        }
                    }
                } else {
                    column_expr
                };
                Ok(NamedExpr::new(vec![column_name], expr))
            })
            .collect::<PlanResult<Vec<_>>>()?;

        Ok(LogicalPlan::Projection(Projection::try_new(
            self.rewrite_named_expressions(replace_exprs, state)?,
            Arc::new(input),
        )?))
    }
}
