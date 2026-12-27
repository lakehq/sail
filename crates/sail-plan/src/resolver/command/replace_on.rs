// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_common::arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, DFSchemaRef, TableReference};
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::metadata::fields_have_same_logical_type;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;

use super::write::{ReplaceOn, TableInfo, WriteColumnMatch, WriteMode};
use crate::error::{PlanError, PlanResult};
use crate::function::common::normalize_range_floats;
use crate::resolver::PlanResolver;
use crate::resolver::data_type::is_orderable_field;
use crate::resolver::expression::attribute::FieldResolution;
use crate::resolver::expression::is_comparison;
use crate::resolver::query::visit_expression_in_scope;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolve against the original inputs. In particular, insertInto matches
    /// by source name even though the eventual assignment is positional.
    pub(super) async fn resolve_replace_on(
        &self,
        mode: &mut WriteMode,
        mut input: LogicalPlan,
        column_match: &WriteColumnMatch,
        target: &TableInfo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let WriteMode::ReplaceOn(on) = mode else {
            return Ok(input);
        };
        let ReplaceOn::Unresolved {
            condition,
            target_alias,
        } = on
        else {
            return Ok(input);
        };
        if !target.format.eq_ignore_ascii_case("delta") {
            return Err(PlanError::unsupported("REPLACE ON requires a Delta table"));
        }
        // Expanding DEFAULT rebuilds VALUES and its projections and can change
        // their types. Resolve the predicate on that input, before assignment.
        if Self::plan_has_default_column_value(&input)? {
            let provided = Self::classify_input_to_table_columns(&input, column_match, target)?;
            let defaults = self
                .resolve_default_input_expressions(target, state)
                .await?;
            input = self.rewrite_default_column_values_in_input(input, &provided, &defaults)?;
        }
        // Positional inserts keep the query's field IDs until the target is known.
        // Names may repeat in the query, but only references to them are ambiguous.
        let positional = if matches!(column_match, WriteColumnMatch::ByPosition) {
            let schema = Arc::clone(input.schema());
            let mut names = Self::get_field_names(&schema, state)?;
            for (name, column) in names.iter_mut().zip(&target.columns) {
                name.clone_from(&column.name);
            }
            input = rename_logical_plan(input, &names)?;
            Some(schema)
        } else {
            None
        };
        let source = input.schema();
        let mut fields = Vec::new();
        let mut bindings = HashMap::new();
        let target_alias = target_alias
            .as_ref()
            .map(|alias| TableReference::bare(alias.clone()));
        for column in &target.columns {
            let field = column.field();
            let id = state.register_field_name(field.name());
            bindings.insert(
                id.clone(),
                Column::new(Some(TableReference::bare("target")), field.name()),
            );
            fields.push((target_alias.clone(), Arc::new(field.with_name(id))));
        }
        let target_schema = Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?);
        let mut fields = Vec::new();
        let mut originals = Vec::new();
        for (index, (qualifier, field)) in source.iter().enumerate() {
            let assigned = match column_match {
                WriteColumnMatch::ByPosition => target.columns.get(index),
                // Spark resolves references against original names, but Delta
                // assigns by name case-insensitively even in case-sensitive sessions.
                _ => target
                    .columns
                    .iter()
                    .find(|col| spark_case_insensitive_name_eq(&col.name, field.name())),
            };
            let id = match &positional {
                Some(schema) => schema.field(index).name().clone(),
                None => state.register_field(field),
            };
            // Match on original values, even when assignment truncates a
            // decimal, parses a string, narrows time precision, or renames nested fields by position.
            let name = if assigned
                .is_some_and(|col| !fields_have_same_logical_type(&col.field(), field.as_ref()))
            {
                let mut name = format!("__sail_replace_source_{index}");
                while source.has_column_with_unqualified_name(&name)
                    || target
                        .columns
                        .iter()
                        .any(|c| spark_case_insensitive_name_eq(&c.name, &name))
                {
                    name.push('_');
                }
                originals.push((Column::new(qualifier.cloned(), field.name()), name.clone()));
                name
            } else {
                assigned.map_or(field.name(), |col| &col.name).clone()
            };
            bindings.insert(
                id.clone(),
                Column::new(Some(TableReference::bare("source")), name),
            );
            fields.push((
                qualifier.cloned(),
                Arc::new(field.as_ref().clone().with_name(id)),
            ));
        }
        let source_schema = Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?);
        // Delta validates references before Spark can turn a bare name such as
        // `user` into a literal function. Ambiguity takes priority over missing names.
        let mut validation = Ok(());
        let mut missing = None;
        visit_expression_in_scope(&condition.expr, &mut |expr| {
            if validation.is_ok()
                && let spec::Expr::UnresolvedAttribute { name, .. } = expr
            {
                let resolve =
                    |schema| self.resolve_field_or_nested_field(name, None, schema, state, false);
                validation = match (resolve(&target_schema), resolve(&source_schema)) {
                    (Err(error), _) | (_, Err(error)) => Err(error),
                    (Ok(FieldResolution::Missing), Ok(FieldResolution::Missing)) => {
                        missing.get_or_insert_with(|| name.clone());
                        Ok(())
                    }
                    (Ok(FieldResolution::Missing), _) | (_, Ok(FieldResolution::Missing)) => Ok(()),
                    // A matching root still counts when Sail cannot extract the value.
                    _ => Err(PlanError::analysis(format!(
                        "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
                    ))),
                };
            }
        });
        validation?;
        if let Some(name) = missing {
            return Err(PlanError::analysis(format!(
                "[DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION] cannot resolve attribute {name:?}"
            )));
        }
        // Spark resolves the predicate in EXISTS (SELECT 1 FROM source WHERE ...).
        // In particular, lambda captures look in the source before the outer target.
        let expr = {
            let mut scope = state.enter_query_scope(Arc::clone(&target_schema));
            self.resolve_expression(condition.expr.clone(), &source_schema, scope.state())
                .await?
        };
        #[expect(deprecated)]
        if expr.exists(|node| Ok(matches!(node, Expr::Wildcard { .. })))? {
            return Err(PlanError::analysis(
                "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition",
            ));
        }
        if expr.is_volatile() {
            return Err(PlanError::analysis(
                "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] REPLACE ON requires a deterministic condition",
            ));
        }
        if expr.exists(|node| {
            Ok(matches!(
                node,
                Expr::AggregateFunction(_)
                    | Expr::WindowFunction(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
                    | Expr::ScalarSubquery(_)
            ))
        })? {
            return Err(PlanError::analysis(
                "REPLACE ON does not support aggregates, windows or subqueries in its condition",
            ));
        }
        let mut invalid_ordering = false;
        let expr = expr
            .transform_up(|node| {
                if !matches!(&node, Expr::BinaryExpr(binary) if is_comparison(binary.op))
                    && !matches!(node, Expr::InList(_) | Expr::Between(_))
                {
                    return Ok(Transformed::no(node));
                }
                node.map_children(|operand| {
                    let (_, field) = operand.to_field(&source_schema)?;
                    invalid_ordering |= !is_orderable_field(&field);
                    // Normalize computed operands such as sqrt(-1), whose NaN
                    // sign bit would otherwise sort it before finite numbers.
                    Ok(Transformed::yes(normalize_range_floats(
                        operand,
                        field.data_type(),
                    )))
                })
            })?
            .data;
        if invalid_ordering {
            return Err(PlanError::analysis(
                "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE ON cannot compare non-orderable values",
            ));
        }
        if expr.get_type(&source_schema)? != DataType::Boolean {
            return Err(PlanError::analysis(
                "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] REPLACE ON requires a boolean condition",
            ));
        }
        let expr = expr
            .transform_up(|expr| match expr {
                Expr::Column(ref col) | Expr::OuterReferenceColumn(_, ref col)
                    if let Some(bound) = bindings.get(&col.name) =>
                {
                    Ok(Transformed::yes(Expr::Column(bound.clone())))
                }
                _ => Ok(Transformed::no(expr)),
            })?
            .data;
        let mut seen_bound = std::collections::HashSet::new();
        let mut joined_fields = Vec::new();
        for (_, field) in target_schema.iter().chain(source_schema.iter()) {
            if let Some(bound) = bindings.get(field.name())
                && seen_bound.insert((bound.relation.clone(), bound.name.clone()))
            {
                joined_fields.push((
                    bound.relation.clone(),
                    Arc::new(field.as_ref().clone().with_name(bound.name.clone())),
                ));
            }
        }
        let joined_schema = Arc::new(DFSchema::new_with_metadata(joined_fields, HashMap::new())?);
        let expr = self.analyze_command_predicate(expr, &joined_schema)?;
        let refs = expr.column_refs();
        originals.retain(|(_, name)| {
            refs.contains(&Column::new(Some(TableReference::bare("source")), name))
        });
        *on = ReplaceOn::Resolved {
            condition: Box::new(ExprWithSource::new(expr, condition.source.clone())),
            source: Arc::clone(source),
            originals,
        };
        Ok(input)
    }
}

/// Carry referenced pre-cast columns through the write projections and
/// constraint filters. Both consumers still read a single source evaluation.
pub(super) fn preserve_replace_on_columns(
    input: &LogicalPlan,
    source: &DFSchemaRef,
    originals: &[(Column, String)],
) -> PlanResult<LogicalPlan> {
    if input.schema() == source {
        let mut exprs = source
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        exprs.extend(
            originals
                .iter()
                .map(|(column, name)| Expr::Column(column.clone()).alias(name)),
        );
        return Ok(LogicalPlanBuilder::new(input.clone())
            .project(exprs)?
            .build()?);
    }
    let children = input.inputs();
    let [child] = children.as_slice() else {
        return Err(PlanError::internal(
            "missing REPLACE ON source before assignment",
        ));
    };
    let child = preserve_replace_on_columns(child, source, originals)?;
    let mut exprs = input.expressions();
    if matches!(input, LogicalPlan::Projection(_)) {
        exprs.extend(
            originals
                .iter()
                .map(|(_, name)| Expr::Column(Column::from_name(name))),
        );
    }
    Ok(input.with_new_exprs(exprs, vec![child])?)
}
