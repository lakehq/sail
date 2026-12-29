// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DFSchema, DataFusionError, TableReference};
use datafusion_expr::{Expr, ExprSchemable, Operator};
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::datasource::SinkMode;
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_plan_analyzer::analysis::{
    ExternalInsertMode, InsertOptionPolicyContext, NormalizedInsertPolicy, WriteOptionPolicyError,
    combine_relation_schemas, normalize_insert_option_policy,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_backend::kernel::build_datafusion_expression_for_schema;
use sail_plan_core::graph::{
    ColumnReference, DataType, Expression, ExpressionFragment, ExpressionId, ExpressionKind,
    Insert, Origin, PlanContext, PlanGraph, RelationSchema, SymbolTable, TypedValue,
    UnresolvedColumn, Value,
};

use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::partition::ResolvedInsertPartitions;
use crate::services::command::write::{
    PreAnalyzedReplaceOn, PreAnalyzedWriteMetadata, is_expression_volatile,
};

pub(crate) fn find_option_ci<'a>(
    options: &'a [(String, String)],
    keys: &[&str],
) -> Option<&'a str> {
    options
        .iter()
        .rev()
        .find(|(k, _)| keys.iter().any(|key| k.eq_ignore_ascii_case(key)))
        .map(|(_, v)| v.as_str())
}

pub(crate) fn has_replace_matching_options(options: &[(String, String)]) -> bool {
    find_option_ci(options, &["replaceUsing", "replace_using"]).is_some()
        || find_option_ci(options, &["replaceOn", "replace_on"]).is_some()
}

pub(crate) fn parse_replace_using_columns(
    op: &mut PlanningOperation,
    value: &str,
) -> PlanServiceResult<Vec<String>> {
    let mut columns = Vec::new();
    for name in value.split(',').map(str::trim) {
        if name.is_empty() {
            return Err(PlanServiceError::InvalidInput(
                "[DELTA_ILLEGAL_OPTION.NO_EMPTY_COLUMN_NAMES] replaceUsing requires non-empty column names"
                    .to_string(),
            ));
        }
        for part in name.split('.') {
            let digit_identifier_ok = if !part.starts_with(|c: char| c.is_ascii_digit()) {
                true
            } else if let Some(frontend) = op.sql_frontend.as_ref() {
                let mut dummy_catalog = op.catalog_state.clone();
                match frontend.translate_sql_expr(part, op.plan_context(), &mut dummy_catalog) {
                    Ok(frag) => frag
                        .roots
                        .first()
                        .and_then(|root| frag.expressions.get(root.0 as usize))
                        .is_some_and(|expr| {
                            matches!(
                                expr.kind,
                                ExpressionKind::Column(ColumnReference::Unresolved(_))
                            )
                        }),
                    Err(_) => false,
                }
            } else {
                false
            };
            if part.is_empty()
                || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || !digit_identifier_ok
            {
                return Err(PlanServiceError::InvalidInput(format!(
                    "[INVALID_IDENTIFIER] Invalid replaceUsing column `{name}`"
                )));
            }
        }
        if !columns.iter().any(|c| c == name) {
            columns.push(name.to_string());
        }
    }
    Ok(columns)
}

pub(crate) fn parse_replace_on_expression(
    op: &mut PlanningOperation,
    value: &str,
) -> PlanServiceResult<ExpressionFragment> {
    let frontend = op.require_sql_frontend()?;
    let mut child_catalog = op.catalog_state.clone();
    frontend
        .translate_replace_on_expr(value, op.plan_context(), &mut child_catalog)
        .map_err(|e| {
            PlanServiceError::InvalidInput(format!("invalid replaceOn expression: {value} ({e})"))
        })
}

pub(crate) struct NormalizedInsertOptions {
    pub insert_mode_override: Option<ExternalInsertMode>,
    pub target_alias: Option<String>,
    pub normalized_overwrite_mode: Option<SinkMode>,
    pub replace_using_columns: Option<Vec<String>>,
}

/// Normalizes option-derived write modes (`replaceWhere`, `replaceOn`, `replaceUsing`,
/// `partitionOverwriteMode`, `overwrite-mode`, `overwriteSchema`, `dataChange`) during scheduled
/// planning before expression analysis so downstream stages consume only typed semantic policies.
pub(crate) fn normalize_insert_options(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    cmd: &Insert,
    is_overwrite: bool,
    honor_replace_where: bool,
    has_existing_target: bool,
    supports_replace_on: bool,
    symbols: &mut SymbolTable,
) -> PlanServiceResult<NormalizedInsertOptions> {
    let policy = normalize_insert_option_policy(
        graph.symbols(),
        cmd,
        InsertOptionPolicyContext {
            is_overwrite,
            honor_replace_where,
            has_existing_target,
            supports_replace_on,
            default_dynamic_partition_overwrite: op.config.dynamic_partition_overwrite,
        },
    )
    .map_err(|err| match err {
        WriteOptionPolicyError::OverwriteByFilterIncompatibleReplaceOnOrUsing => {
            PlanServiceError::InvalidInput(
                "[DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine overwrite by filter and replaceUsing or replaceOn"
                    .to_string(),
            )
        }
        WriteOptionPolicyError::DynamicPartitionOverwriteIncompatibleReplaceOnOrUsing => {
            PlanServiceError::InvalidInput(
                "[DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING] Cannot combine dynamic partition overwrite and replaceUsing or replaceOn"
                    .to_string(),
            )
        }
        WriteOptionPolicyError::IncompatibleReplaceOnUsingOrOverwriteSchema => {
            PlanServiceError::InvalidInput(
                "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing, replaceOn or overwriteSchema"
                    .to_string(),
            )
        }
        WriteOptionPolicyError::IncompatibleDataChangeFalse => PlanServiceError::InvalidInput(
            "[DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS] Cannot combine replaceUsing or replaceOn with dataChange=false"
                .to_string(),
        ),
        WriteOptionPolicyError::ReplaceOnRequiresExistingTarget => {
            PlanServiceError::InvalidInput("REPLACE ON requires an existing Delta table".to_string())
        }
        WriteOptionPolicyError::InvalidPartitionOverwriteMode(sym) => {
            let other = graph.symbols().get(sym).unwrap_or("");
            PlanServiceError::InvalidInput(format!("Invalid partitionOverwriteMode: {other}"))
        }
    })?;

    match policy {
        NormalizedInsertPolicy::KeepMode => Ok(NormalizedInsertOptions {
            insert_mode_override: None,
            target_alias: None,
            normalized_overwrite_mode: None,
            replace_using_columns: None,
        }),
        NormalizedInsertPolicy::DynamicPartitionOverwrite => Ok(NormalizedInsertOptions {
            insert_mode_override: None,
            target_alias: None,
            normalized_overwrite_mode: Some(SinkMode::OverwritePartitions),
            replace_using_columns: None,
        }),
        NormalizedInsertPolicy::ReplaceUsingText {
            raw_columns,
            apply_override,
        } => {
            let raw_cols = graph.symbols().get(raw_columns).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing replaceUsing symbol".to_string())
            })?;
            let cols = parse_replace_using_columns(op, raw_cols)?;
            if apply_override {
                let mut col_syms = Vec::with_capacity(cols.len());
                for c in &cols {
                    col_syms.push(symbols.intern(c).map_err(PlanBackendError::from)?);
                }
                Ok(NormalizedInsertOptions {
                    insert_mode_override: Some(ExternalInsertMode::ReplaceUsing {
                        columns: col_syms,
                    }),
                    target_alias: None,
                    normalized_overwrite_mode: None,
                    replace_using_columns: Some(cols),
                })
            } else {
                Ok(NormalizedInsertOptions {
                    insert_mode_override: None,
                    target_alias: None,
                    normalized_overwrite_mode: None,
                    replace_using_columns: None,
                })
            }
        }
        NormalizedInsertPolicy::ReplaceOnText {
            raw_condition,
            target_alias,
            apply_override,
        } => {
            let raw_cond = graph.symbols().get(raw_condition).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing replaceOn symbol".to_string())
            })?;
            let cond_frag = parse_replace_on_expression(op, raw_cond)?;
            if apply_override {
                let alias_str = target_alias
                    .and_then(|s| graph.symbols().get(s))
                    .map(str::to_string);
                let src_sym = symbols.intern(raw_cond).map_err(PlanBackendError::from)?;
                let alias_sym = alias_str
                    .as_deref()
                    .map(|a| symbols.intern(a).map_err(PlanBackendError::from))
                    .transpose()?;
                Ok(NormalizedInsertOptions {
                    insert_mode_override: Some(ExternalInsertMode::ReplaceOn {
                        condition: cond_frag,
                        condition_source: Some(src_sym),
                        target_alias: alias_sym,
                    }),
                    target_alias: alias_str,
                    normalized_overwrite_mode: None,
                    replace_using_columns: None,
                })
            } else {
                Ok(NormalizedInsertOptions {
                    insert_mode_override: None,
                    target_alias: None,
                    normalized_overwrite_mode: None,
                    replace_using_columns: None,
                })
            }
        }
        NormalizedInsertPolicy::ReplaceWhereText {
            raw_condition,
            target_alias,
        } => {
            let raw = graph.symbols().get(raw_condition).ok_or_else(|| {
                PlanServiceError::InvalidInput("missing replaceWhere symbol".to_string())
            })?;
            let frontend = op.require_sql_frontend()?;
            let mut child_catalog = op.catalog_state.clone();
            let frag = frontend
                .translate_sql_expr(raw, op.plan_context(), &mut child_catalog)
                .map_err(|e| {
                    PlanServiceError::InvalidInput(format!("invalid replaceWhere: {e}"))
                })?;
            let alias_str = target_alias
                .and_then(|s| graph.symbols().get(s))
                .map(str::to_string);
            let src_sym = symbols.intern(raw).map_err(PlanBackendError::from)?;
            Ok(NormalizedInsertOptions {
                insert_mode_override: Some(ExternalInsertMode::ReplaceWhere {
                    condition: frag,
                    condition_source: Some(src_sym),
                }),
                target_alias: alias_str,
                normalized_overwrite_mode: None,
                replace_using_columns: None,
            })
        }
    }
}

fn is_orderable_arrow_field(field: &arrow_schema::Field) -> bool {
    if is_variant_storage_field(field) {
        return false;
    }
    is_orderable_arrow_type(field.data_type())
}

fn is_orderable_arrow_type(data_type: &arrow_schema::DataType) -> bool {
    match data_type {
        arrow_schema::DataType::Map(_, _)
        | arrow_schema::DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => false,
        arrow_schema::DataType::List(field)
        | arrow_schema::DataType::LargeList(field)
        | arrow_schema::DataType::FixedSizeList(field, _)
        | arrow_schema::DataType::ListView(field)
        | arrow_schema::DataType::LargeListView(field) => is_orderable_arrow_field(field),
        arrow_schema::DataType::Struct(fields) => {
            fields.iter().all(|field| is_orderable_arrow_field(field))
        }
        arrow_schema::DataType::Dictionary(_, value) => is_orderable_arrow_type(value),
        _ => true,
    }
}

fn are_replace_on_names_equal(left: &str, right: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        left == right
    } else {
        spark_case_insensitive_name_eq(left, right)
    }
}

fn validate_nested_field_access(
    field: &arrow_schema::Field,
    rest: &[&str],
    case_sensitive: bool,
    full_name: &[String],
) -> PlanServiceResult<()> {
    if rest.is_empty() {
        return Ok(());
    }
    match field.data_type() {
        arrow_schema::DataType::Struct(children) => {
            let mut matches = children
                .iter()
                .filter(|child| are_replace_on_names_equal(child.name(), rest[0], case_sensitive));
            let Some(child) = matches.next() else {
                return Err(PlanServiceError::InvalidInput(format!(
                    "cannot resolve attribute {full_name:?}"
                )));
            };
            if matches.next().is_some() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "ambiguous attribute: {full_name:?}"
                )));
            }
            validate_nested_field_access(child.as_ref(), &rest[1..], case_sensitive, full_name)
        }
        arrow_schema::DataType::List(elem)
        | arrow_schema::DataType::LargeList(elem)
        | arrow_schema::DataType::FixedSizeList(elem, _)
        | arrow_schema::DataType::ListView(elem)
        | arrow_schema::DataType::LargeListView(elem) => {
            if matches!(elem.data_type(), arrow_schema::DataType::Struct(_)) {
                validate_nested_field_access(elem.as_ref(), rest, case_sensitive, full_name)
            } else {
                Ok(())
            }
        }
        arrow_schema::DataType::Map(_, _) => Ok(()),
        _ => Err(PlanServiceError::InvalidInput(format!(
            "cannot resolve attribute {full_name:?}"
        ))),
    }
}

#[derive(Clone)]
struct ReplaceOnScope<'a> {
    target_schema: &'a arrow_schema::Schema,
    raw_input_schema: &'a arrow_schema::Schema,
    target_alias: Option<&'a str>,
    source_alias: Option<&'a str>,
    case_sensitive: bool,
}

struct SideColumnMatch {
    slot_index: usize,
    column_name: String,
    nested_fields: Vec<String>,
}

enum SideMatch {
    Missing,
    Matched(SideColumnMatch),
}

impl ReplaceOnScope<'_> {
    fn resolve_target(&self, name: &[String]) -> PlanServiceResult<SideMatch> {
        let parts: Vec<&str> = name.iter().map(String::as_str).collect();
        let mut candidates: Vec<SideColumnMatch> = Vec::new();
        if parts.len() >= 2
            && self
                .target_alias
                .is_some_and(|a| are_replace_on_names_equal(parts[0], a, self.case_sensitive))
        {
            let mut matched_fields =
                self.target_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| {
                        are_replace_on_names_equal(f.name(), parts[1], self.case_sensitive)
                    });
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[2..],
                    self.case_sensitive,
                    name,
                )?;
                candidates.push(SideColumnMatch {
                    slot_index: idx,
                    column_name: field.name().clone(),
                    nested_fields: parts[2..].iter().map(|s| (*s).to_string()).collect(),
                });
            }
        }
        if !parts.is_empty() {
            let mut matched_fields =
                self.target_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| {
                        are_replace_on_names_equal(f.name(), parts[0], self.case_sensitive)
                    });
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[1..],
                    self.case_sensitive,
                    name,
                )?;
                candidates.push(SideColumnMatch {
                    slot_index: idx,
                    column_name: field.name().clone(),
                    nested_fields: parts[1..].iter().map(|s| (*s).to_string()).collect(),
                });
            }
        }
        match candidates.len() {
            0 => Ok(SideMatch::Missing),
            1 => Ok(SideMatch::Matched(candidates.remove(0))),
            _ => Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
            ))),
        }
    }

    fn resolve_source(&self, name: &[String]) -> PlanServiceResult<SideMatch> {
        let parts: Vec<&str> = name.iter().map(String::as_str).collect();
        let target_len = self.target_schema.fields().len();
        let mut candidates: Vec<SideColumnMatch> = Vec::new();
        if parts.len() >= 2
            && self
                .source_alias
                .is_some_and(|a| are_replace_on_names_equal(parts[0], a, self.case_sensitive))
        {
            let mut matched_fields =
                self.raw_input_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| {
                        are_replace_on_names_equal(f.name(), parts[1], self.case_sensitive)
                    });
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[2..],
                    self.case_sensitive,
                    name,
                )?;
                candidates.push(SideColumnMatch {
                    slot_index: target_len + idx,
                    column_name: field.name().clone(),
                    nested_fields: parts[2..].iter().map(|s| (*s).to_string()).collect(),
                });
            }
        }
        if !parts.is_empty() {
            let mut matched_fields =
                self.raw_input_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| {
                        are_replace_on_names_equal(f.name(), parts[0], self.case_sensitive)
                    });
            if let Some((idx, field)) = matched_fields.next() {
                if matched_fields.next().is_some() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "ambiguous attribute: {name:?}"
                    )));
                }
                validate_nested_field_access(
                    field.as_ref(),
                    &parts[1..],
                    self.case_sensitive,
                    name,
                )?;
                candidates.push(SideColumnMatch {
                    slot_index: target_len + idx,
                    column_name: field.name().clone(),
                    nested_fields: parts[1..].iter().map(|s| (*s).to_string()).collect(),
                });
            }
        }
        match candidates.len() {
            0 => Ok(SideMatch::Missing),
            1 => Ok(SideMatch::Matched(candidates.remove(0))),
            _ => Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {name:?}"
            ))),
        }
    }
}

fn disambiguate_replace_on_expr(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    scope: &ReplaceOnScope<'_>,
    lambda_vars: &[String],
    missing: &mut Option<Vec<String>>,
) -> PlanServiceResult<ExpressionId> {
    let expr = graph
        .expression(expr_id)
        .ok_or_else(|| PlanServiceError::InvalidInput("missing REPLACE ON expression node".into()))?
        .clone();
    let origin = expr.origin;
    match &expr.kind {
        ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. } => {
            return Err(PlanServiceError::InvalidInput(
                "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition"
                    .to_string(),
            ));
        }
        ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::SubqueryRef { .. }
        | ExpressionKind::Window(_) => {
            return Err(PlanServiceError::InvalidInput(
                "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                    .to_string(),
            ));
        }
        ExpressionKind::Column(ColumnReference::Unresolved(col)) => {
            let mut parts = col
                .qualifier
                .iter()
                .map(|&s| {
                    graph
                        .symbols()
                        .get(s)
                        .map(ToString::to_string)
                        .ok_or_else(|| PlanServiceError::InvalidInput("missing symbol".into()))
                })
                .collect::<PlanServiceResult<Vec<_>>>()?;
            let col_name = graph
                .symbols()
                .get(col.name)
                .map(ToString::to_string)
                .ok_or_else(|| PlanServiceError::InvalidInput("missing symbol".into()))?;
            parts.push(col_name);
            if let Some(first) = parts.first()
                && lambda_vars
                    .iter()
                    .any(|v| are_replace_on_names_equal(v, first.as_str(), scope.case_sensitive))
            {
                return Ok(expr_id);
            }
            let matched = match (scope.resolve_target(&parts)?, scope.resolve_source(&parts)?) {
                (SideMatch::Missing, SideMatch::Missing) => {
                    missing.get_or_insert(parts);
                    return Ok(expr_id);
                }
                (SideMatch::Matched(m), SideMatch::Missing)
                | (SideMatch::Missing, SideMatch::Matched(m)) => m,
                (SideMatch::Matched(_), SideMatch::Matched(src_match)) => {
                    if !lambda_vars.is_empty() {
                        src_match
                    } else {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "[DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION] ambiguous attribute: {parts:?}"
                        )));
                    }
                }
            };
            let col_sym = graph
                .intern_symbol(&matched.column_name)
                .map_err(PlanBackendError::from)?;
            let mut cur = graph
                .add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                        qualifier: Vec::new(),
                        name: col_sym,
                        plan_id: None,
                        is_metadata_column: col.is_metadata_column,
                        resolved_index: Some(matched.slot_index),
                    })),
                    origin,
                ))
                .map_err(PlanBackendError::from)?;
            if !matched.nested_fields.is_empty() {
                let utf8_dt = graph
                    .add_data_type(DataType::Utf8)
                    .map_err(PlanBackendError::from)?;
                for field_name in &matched.nested_fields {
                    let sym = graph
                        .intern_symbol(field_name)
                        .map_err(PlanBackendError::from)?;
                    let val_id = graph
                        .add_value(Value::Utf8(sym))
                        .map_err(PlanBackendError::from)?;
                    let ext_expr = graph
                        .add_expression(Expression::new(
                            ExpressionKind::Literal(TypedValue {
                                data_type: utf8_dt,
                                value: Some(val_id),
                            }),
                            origin,
                        ))
                        .map_err(PlanBackendError::from)?;
                    cur = graph
                        .add_expression(Expression::new(
                            ExpressionKind::ExtractValue {
                                child: cur,
                                extraction: ext_expr,
                            },
                            origin,
                        ))
                        .map_err(PlanBackendError::from)?;
                }
            }
            return Ok(cur);
        }
        ExpressionKind::Lambda(lambda) => {
            let mut next_vars = lambda_vars.to_vec();
            for param in &lambda.parameters {
                if let Some(&last_sym) = param.name.last()
                    && let Some(name) = graph.symbols().get(last_sym)
                {
                    next_vars.push(name.to_string());
                }
            }
            let old_body = lambda.body;
            let new_body =
                disambiguate_replace_on_expr(graph, old_body, scope, &next_vars, missing)?;
            if new_body == old_body {
                return Ok(expr_id);
            }
            let mut new_expr = expr;
            new_expr.remap_children_from_pairs(&[(old_body, new_body)]);
            return Ok(graph
                .add_expression(new_expr)
                .map_err(PlanBackendError::from)?);
        }
        _ => {}
    }

    let mut children = Vec::new();
    expr.push_children(&mut children);
    if children.is_empty() {
        return Ok(expr_id);
    }
    let mut remapped = Vec::new();
    let mut changed = false;
    for child in children {
        let next_child = disambiguate_replace_on_expr(graph, child, scope, lambda_vars, missing)?;
        if next_child != child {
            changed = true;
            remapped.push((child, next_child));
        }
    }
    if !changed {
        return Ok(expr_id);
    }
    let mut new_expr = expr;
    new_expr.remap_children_from_pairs(&remapped);
    Ok(graph
        .add_expression(new_expr)
        .map_err(PlanBackendError::from)?)
}

/// Disambiguates column references in a `REPLACE ON` predicate by attaching exact `resolved_index`
/// slots against `[target_schema..., raw_input_schema...]` so the authoritative `PlanGraph`
/// resolves the predicate directly through `ExpressionScope::schema_and_relation`.
pub(crate) fn disambiguate_replace_on_condition(
    plan_context: PlanContext,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    target_schema: &arrow_schema::Schema,
    raw_input_schema: &arrow_schema::Schema,
    target_alias: Option<&str>,
    source_alias: Option<&str>,
    case_sensitive: bool,
) -> PlanServiceResult<ExpressionFragment> {
    let raw_fragment = graph
        .extract_expression_fragment(&[expr_id], None, Vec::new())
        .map_err(PlanBackendError::from)?;
    let mut scratch = PlanGraph::from_empty(plan_context, false, Origin::none());
    let roots = scratch
        .import_expression_fragment(&raw_fragment, &[], None)
        .map_err(PlanBackendError::from)?;
    let Some(&root) = roots.first() else {
        return Err(PlanServiceError::InvalidInput(
            "empty REPLACE ON condition expression".to_string(),
        ));
    };
    let scope = ReplaceOnScope {
        target_schema,
        raw_input_schema,
        target_alias,
        source_alias,
        case_sensitive,
    };
    let mut missing = None;
    let rewritten = disambiguate_replace_on_expr(&mut scratch, root, &scope, &[], &mut missing)?;
    if let Some(name) = missing {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION] cannot resolve attribute {name:?}"
        )));
    }
    Ok(scratch
        .extract_expression_fragment(&[rewritten], None, Vec::new())
        .map_err(PlanBackendError::from)?)
}

/// Builds and validates the DataFusion `REPLACE ON` predicate from the already-analyzed
/// `InsertMode::ReplaceOn` condition inside the authoritative `PlanGraph`.
#[expect(
    clippy::too_many_arguments,
    reason = "building analyzed REPLACE ON requires target, input, and binding contexts"
)]
pub(crate) fn build_analyzed_replace_on(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    cond_source: Option<String>,
    target_rel_schema: &RelationSchema,
    target_schema: &Arc<arrow_schema::Schema>,
    input_rel_schema: &RelationSchema,
    raw_input_schema: &Arc<arrow_schema::Schema>,
    by_name: bool,
) -> PlanServiceResult<PreAnalyzedReplaceOn> {
    if is_expression_volatile(graph, expr_id) {
        return Err(PlanServiceError::InvalidInput(
            "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] REPLACE ON requires a deterministic condition"
                .to_string(),
        ));
    }

    let mut unique_source_fields: Vec<Arc<arrow_schema::Field>> =
        Vec::with_capacity(raw_input_schema.fields().len());
    let mut source_aliases: Vec<String> = Vec::with_capacity(raw_input_schema.fields().len());
    let mut source_target_names: Vec<String> = Vec::with_capacity(raw_input_schema.fields().len());
    let mut originals: Vec<(usize, String)> = Vec::new();
    for (idx, field) in raw_input_schema.fields().iter().enumerate() {
        let synthetic = format!("__sail_replace_src_{idx}");
        unique_source_fields.push(Arc::new(field.as_ref().clone().with_name(&synthetic)));
        source_aliases.push(synthetic);
        let assigned = if by_name {
            target_schema
                .fields()
                .iter()
                .find(|tf| spark_case_insensitive_name_eq(tf.name(), field.name()))
                .map(|f| f.as_ref())
        } else {
            target_schema.fields().get(idx).map(|f| f.as_ref())
        };
        if assigned.is_some_and(|tf| tf.data_type() != field.data_type()) {
            let mut orig_name = format!("__sail_replace_source_{idx}");
            while raw_input_schema
                .fields()
                .iter()
                .any(|f| spark_case_insensitive_name_eq(f.name(), &orig_name))
                || target_schema
                    .fields()
                    .iter()
                    .any(|f| spark_case_insensitive_name_eq(f.name(), &orig_name))
            {
                orig_name.push('_');
            }
            originals.push((idx, orig_name.clone()));
            source_target_names.push(orig_name);
        } else {
            let assigned_name = assigned
                .map(|tf| tf.name().clone())
                .unwrap_or_else(|| field.name().clone());
            source_target_names.push(assigned_name);
        }
    }

    let combined_rel_schema = combine_relation_schemas(target_rel_schema, input_rel_schema);
    let mut combined_arrow_fields: Vec<Arc<arrow_schema::Field>> =
        Vec::with_capacity(target_schema.fields().len() + unique_source_fields.len());
    combined_arrow_fields.extend(target_schema.fields().iter().cloned());
    combined_arrow_fields.extend(unique_source_fields.iter().cloned());
    let combined_arrow = Arc::new(arrow_schema::Schema::new(combined_arrow_fields));

    let resolved = build_datafusion_expression_for_schema(
        graph,
        expr_id,
        &combined_arrow,
        Some(&combined_rel_schema),
        op.kernels.as_ref(),
        &op.registry,
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported("failed to build analyzed REPLACE ON expression".to_string())
    })?;

    #[expect(
        deprecated,
        reason = "Expr::Wildcard is deprecated in DataFusion but must still be rejected"
    )]
    if resolved
        .exists(|node| Ok(matches!(node, Expr::Wildcard { .. })))
        .map_err(|e| PlanServiceError::Backend(PlanBackendError::DataFusion(e)))?
    {
        return Err(PlanServiceError::InvalidInput(
            "[INVALID_USAGE_OF_STAR_OR_REGEX] Invalid wildcard in REPLACE ON condition".to_string(),
        ));
    }
    if resolved.is_volatile() {
        return Err(PlanServiceError::InvalidInput(
            "[INVALID_NON_DETERMINISTIC_EXPRESSIONS] REPLACE ON requires a deterministic condition"
                .to_string(),
        ));
    }
    if resolved
        .exists(|node| {
            Ok(matches!(
                node,
                Expr::AggregateFunction(_)
                    | Expr::WindowFunction(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
                    | Expr::ScalarSubquery(_)
            ))
        })
        .map_err(|e| PlanServiceError::Backend(PlanBackendError::DataFusion(e)))?
    {
        return Err(PlanServiceError::InvalidInput(
            "REPLACE ON does not support aggregates, windows or subqueries in its condition"
                .to_string(),
        ));
    }

    let mut combined_df_fields = Vec::with_capacity(combined_arrow.fields().len());
    for f in combined_arrow.fields() {
        combined_df_fields.push((None, Arc::clone(f)));
    }
    let combined_df_schema =
        DFSchema::new_with_metadata(combined_df_fields, std::collections::HashMap::new())
            .map_err(|e| PlanServiceError::Backend(PlanBackendError::DataFusion(e)))?;
    let mut invalid_ordering = false;
    let is_cmp_op = |op: Operator| {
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
    };
    let resolved = resolved
        .transform_up(|node| {
            let is_cmp = matches!(&node, Expr::BinaryExpr(b) if is_cmp_op(b.op))
                || matches!(node, Expr::InList(_) | Expr::Between(_));
            if !is_cmp {
                return Ok(Transformed::no(node));
            }
            node.map_children(|operand| {
                if let Ok((_, field)) = operand.to_field(&combined_df_schema)
                    && !is_orderable_arrow_field(field.as_ref())
                {
                    invalid_ordering = true;
                }
                Ok(Transformed::no(operand))
            })
        })
        .map_err(|e| PlanServiceError::Backend(PlanBackendError::DataFusion(e)))?
        .data;
    if invalid_ordering {
        return Err(PlanServiceError::InvalidInput(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] REPLACE ON cannot compare non-orderable values"
                .to_string(),
        ));
    }
    if let Ok(dt) = resolved.get_type(&combined_df_schema)
        && dt != arrow_schema::DataType::Boolean
    {
        return Err(PlanServiceError::InvalidInput(
            "[DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN] REPLACE ON requires a boolean condition"
                .to_string(),
        ));
    }

    let rewritten = resolved
        .transform_up(|node| match node {
            Expr::Column(col) => {
                if let Some(idx) = source_aliases.iter().position(|alias| alias == &col.name) {
                    Ok(Transformed::yes(Expr::Column(Column::new(
                        Some(TableReference::bare("source")),
                        source_target_names[idx].clone(),
                    ))))
                } else {
                    Ok(Transformed::yes(Expr::Column(Column::new(
                        Some(TableReference::bare("target")),
                        col.name,
                    ))))
                }
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|e| PlanServiceError::Backend(PlanBackendError::DataFusion(e)))?
        .data;

    let refs = rewritten.column_refs();
    originals.retain(|(_, name)| {
        refs.contains(&Column::new(
            Some(TableReference::bare("source")),
            name.as_str(),
        ))
    });

    Ok(PreAnalyzedReplaceOn {
        expr: rewritten,
        source: cond_source,
        originals,
    })
}

/// Builds and validates an already-analyzed `REPLACE WHERE` / conditional `OVERWRITE` predicate
/// from the authoritative `PlanGraph`.
pub(crate) fn build_analyzed_replace_where(
    op: &PlanningOperation,
    graph: &PlanGraph,
    expr_id: ExpressionId,
    target_rel_schema: &RelationSchema,
    target_arrow: &Arc<arrow_schema::Schema>,
    label: &str,
) -> PlanServiceResult<datafusion_expr::Expr> {
    if is_expression_volatile(graph, expr_id) {
        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
            DataFusionError::Plan(format!(
                "Non-deterministic expressions are not allowed in {label} conditions"
            )),
        )));
    }
    let built = build_datafusion_expression_for_schema(
        graph,
        expr_id,
        target_arrow,
        Some(target_rel_schema),
        op.kernels.as_ref(),
        &op.registry,
    )?
    .ok_or_else(|| {
        PlanServiceError::Unsupported(format!("failed to build analyzed {label} condition"))
    })?;
    if built.is_volatile() {
        return Err(PlanServiceError::Backend(PlanBackendError::DataFusion(
            DataFusionError::Plan(format!(
                "Non-deterministic expressions are not allowed in {label} conditions"
            )),
        )));
    }
    Ok(built)
}

pub(crate) fn capture_replace_using_source_keys(
    columns: &[String],
    raw_input_schema: &arrow_schema::Schema,
    case_sensitive: bool,
) -> Vec<Arc<arrow_schema::Field>> {
    let mut keys = Vec::new();
    for col in columns {
        if let Some(field) = raw_input_schema.fields().iter().find(|f| {
            if case_sensitive {
                f.name() == col
            } else {
                spark_case_insensitive_name_eq(f.name(), col)
            }
        }) {
            keys.push(Arc::clone(field));
        }
    }
    keys
}

/// Resolves the effective `SinkMode` for DataFrame writes purely from pre-analyzed planning
/// results, with zero option re-parsing and zero nested expression compilation.
pub(crate) fn resolve_dataframe_sink_mode(
    base_mode: SinkMode,
    pre_analyzed: &PreAnalyzedWriteMetadata,
    raw_input_schema: &arrow_schema::Schema,
    by_name: bool,
    case_sensitive: bool,
) -> (SinkMode, Vec<(usize, String)>) {
    if let Some(ro) = &pre_analyzed.replace_on {
        return (
            SinkMode::OverwriteOn {
                condition: Box::new(ExprWithSource::new(ro.expr.clone(), ro.source.clone())),
                case_sensitive,
                predicate_columns: ro.originals.len(),
            },
            ro.originals.clone(),
        );
    }
    if let Some(cols) = &pre_analyzed.replace_using {
        let source_keys = if by_name {
            capture_replace_using_source_keys(cols, raw_input_schema, case_sensitive)
        } else {
            Vec::new()
        };
        return (
            SinkMode::OverwriteUsing {
                columns: cols.clone(),
                case_sensitive,
                source_keys,
            },
            Vec::new(),
        );
    }
    if let Some((rw_expr, rw_src)) = &pre_analyzed.replace_where {
        return (
            SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(rw_expr.clone(), rw_src.clone())),
            },
            Vec::new(),
        );
    }
    if let Some(mode) = &pre_analyzed.normalized_overwrite_mode {
        return (mode.clone(), Vec::new());
    }
    (base_mode, Vec::new())
}

/// Resolves the effective `SinkMode` for SQL `INSERT` purely from pre-analyzed planning results.
pub(crate) fn resolve_insert_overwrite_mode_from_analyzed(
    config: &ServicePlanConfig,
    overwrite: bool,
    replace_where: Option<&(datafusion_expr::Expr, Option<String>)>,
    resolved_partitions: &ResolvedInsertPartitions,
) -> SinkMode {
    if let Some((expr, src)) = replace_where {
        return SinkMode::OverwriteIf {
            condition: Box::new(ExprWithSource::new(expr.clone(), src.clone())),
        };
    }
    if !overwrite {
        return SinkMode::Append;
    }
    if config.dynamic_partition_overwrite {
        return SinkMode::OverwritePartitions;
    }
    if !resolved_partitions.static_values.is_empty() {
        let mut pred: Option<datafusion_expr::Expr> = None;
        for (_, col_name, scalar) in &resolved_partitions.static_values {
            let col_expr = datafusion_expr::col(datafusion_common::Column::from_name(col_name));
            let eq = if scalar.is_null() {
                col_expr.is_null()
            } else {
                col_expr.eq(datafusion_expr::lit(scalar.clone()))
            };
            pred = Some(match pred {
                None => eq,
                Some(acc) => acc.and(eq),
            });
        }
        if let Some(cond_expr) = pred {
            return SinkMode::OverwriteIf {
                condition: Box::new(ExprWithSource::new(cond_expr, None)),
            };
        }
    }
    SinkMode::Overwrite
}
