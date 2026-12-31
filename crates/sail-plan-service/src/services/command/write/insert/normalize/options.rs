// SPDX-License-Identifier: Apache-2.0

use sail_common_datafusion::datasource::SinkMode;
use sail_plan_analyzer::analysis::{
    ExternalInsertMode, InsertOptionPolicyContext, NormalizedInsertPolicy, WriteOptionPolicyError,
    normalize_insert_option_policy,
};
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnReference, ExpressionFragment, ExpressionKind, Insert, PlanGraph, SymbolTable,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;

pub(crate) struct NormalizedInsertOptions {
    pub insert_mode_override: Option<ExternalInsertMode>,
    pub target_alias: Option<String>,
    pub normalized_overwrite_mode: Option<SinkMode>,
    pub replace_using_columns: Option<Vec<String>>,
}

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
