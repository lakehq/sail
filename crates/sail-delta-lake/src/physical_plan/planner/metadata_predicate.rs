// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{
    Column as LogicalColumn, DataFusionError, Result, ScalarValue, ToDFSchema,
};
use datafusion::functions::core::expr_fn::nullif;
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::functions::expr_fn::isnan;
use datafusion::logical_expr::expr::{Between, BinaryExpr, Cast, InList};
use datafusion::logical_expr::utils::{conjunction, disjunction, split_conjunction};
use datafusion::logical_expr::{Expr, Operator, lit, when};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;

use crate::conversion::scalar::{
    CANONICAL_F16_NAN_BITS, CANONICAL_F32_NAN_BITS, CANONICAL_F64_NAN_BITS, F16,
};
use crate::datasource::pruning::{
    canonicalize_float_scalar, canonicalize_physical_predicate_floats,
};
use crate::datasource::{predicate_uses_struct_value, simplify_expr};
use crate::physical_plan::DeltaMetadataStatsExec;
use crate::schema::{
    delta_col_eq, delta_col_key, logical_to_physical_arrow_paths, make_physical_arrow_schema,
};
use crate::spec::fields::{
    FIELD_NAME_STATS_PARSED, STATS_FIELD_MAX_VALUES, STATS_FIELD_MIN_VALUES,
    STATS_FIELD_NULL_COUNT, STATS_FIELD_NUM_RECORDS,
};
use crate::spec::statistics::is_binary_like_arrow_type;
use crate::spec::{ColumnMappingMode, StructType, all_columns_stats_schema};
use crate::table::DeltaSnapshot;

pub(crate) fn predicate_requires_stats(expr: &Expr, partition_columns: &[String]) -> bool {
    expr.column_refs().iter().any(|col| {
        !partition_columns
            .iter()
            .any(|part| delta_col_eq(part, &col.name))
    })
}

pub(crate) fn build_metadata_filter(
    session: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    snapshot: &DeltaSnapshot,
    logical_schema: &ArrowSchema,
    predicate: Expr,
) -> Result<Arc<dyn ExecutionPlan>> {
    let partition_columns = snapshot.metadata().partition_columns().clone();
    let predicate = if snapshot.effective_column_mapping_mode() == ColumnMappingMode::None {
        predicate
    } else {
        // File statistics of column-mapped tables use physical struct field names, so a
        // conjunct using a whole struct value cannot be evaluated against them. Dropping a
        // top-level conjunct only keeps more files, and the rows are filtered after the scan.
        let df_schema = logical_schema.clone().to_dfschema()?;
        conjunction(
            split_conjunction(&predicate)
                .into_iter()
                .filter(|conjunct| !predicate_uses_struct_value(conjunct, &df_schema))
                .cloned(),
        )
        .unwrap_or_else(|| lit(true))
    };
    let needs_stats = predicate_requires_stats(&predicate, &partition_columns);
    let stats_paths = logical_to_physical_arrow_paths(
        snapshot.schema(),
        snapshot.effective_column_mapping_mode(),
    );
    let (input, predicate) = if needs_stats {
        let stats_schema = build_metadata_stats_schema(snapshot, &predicate)?;
        let predicate = rewrite_predicate_for_metadata_with_logical_schema(
            predicate,
            &partition_columns,
            &stats_paths,
            &stats_schema,
            logical_schema,
        );
        if predicate
            .column_refs()
            .iter()
            .any(|column| column.name == FIELD_NAME_STATS_PARSED)
        {
            (
                Arc::new(DeltaMetadataStatsExec::new(input, stats_schema))
                    as Arc<dyn ExecutionPlan>,
                predicate,
            )
        } else {
            (input, predicate)
        }
    } else {
        (input, predicate)
    };
    let predicate = type_partition_columns(predicate, &partition_columns, logical_schema)?;
    let df_schema = input.schema().to_dfschema()?;
    let physical_expr = simplify_expr(session, &df_schema, predicate)?;
    let physical_expr = canonicalize_physical_predicate_floats(physical_expr)?;
    Ok(Arc::new(FilterExec::try_new(physical_expr, input)?))
}

fn type_partition_columns(
    predicate: Expr,
    partition_columns: &[String],
    logical_schema: &ArrowSchema,
) -> Result<Expr> {
    // Replay carries raw strings for Add decoding; only predicate inputs use logical types.
    predicate
        .transform_up(|expr| {
            let Expr::Column(column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            if !partition_columns
                .iter()
                .any(|part| delta_col_eq(part, &column.name))
            {
                return Ok(Transformed::no(expr));
            }
            let field =
                crate::schema::find_arrow_field_ignore_case(logical_schema.fields(), &column.name)
                    .map(|(_, f)| f.as_ref())
                    .ok_or_else(|| -> DataFusionError {
                        datafusion::arrow::error::ArrowError::SchemaError(format!(
                            "Unable to get field named \"{}\"",
                            column.name
                        ))
                        .into()
                    })?;
            let data_type = field.data_type().clone();
            let col_expr = if field.name() == &column.name {
                expr
            } else {
                column_expr(field.name())
            };
            let value = nullif(col_expr, lit(""));
            let cast_expr = Expr::Cast(Cast::new(Box::new(value), data_type.clone()));
            let canonical =
                wrap_canonical_float_expr(cast_expr.clone(), &data_type).unwrap_or(cast_expr);
            Ok(Transformed::yes(canonical))
        })
        .map(|transformed| transformed.data)
}

pub(crate) fn build_metadata_stats_schema(
    snapshot: &DeltaSnapshot,
    predicate: &Expr,
) -> Result<SchemaRef> {
    let partition_cols = snapshot.metadata().partition_columns();
    let mode = snapshot.effective_column_mapping_mode();
    let referenced_lower = predicate
        .column_refs()
        .iter()
        .filter_map(|column| {
            let col_lower = delta_col_key(&column.name);
            if snapshot
                .schema()
                .fields()
                .iter()
                .any(|f| delta_col_key(f.name()) == col_lower)
            {
                Some(col_lower)
            } else {
                let root_lower = delta_col_key(column.name.split('.').next()?);
                snapshot
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| delta_col_key(f.name()) == root_lower)
                    .then_some(root_lower)
            }
        })
        .collect::<HashSet<_>>();
    let non_partition_fields = snapshot
        .schema()
        .fields()
        .iter()
        .filter(|field| {
            !partition_cols
                .iter()
                .any(|part| delta_col_eq(part, field.name()))
        })
        .filter(|field| referenced_lower.contains(&delta_col_key(field.name())))
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    let logical_non_partition = ArrowSchema::new(non_partition_fields);
    let physical_arrow = make_physical_arrow_schema(&logical_non_partition, mode);
    let physical_kernel = StructType::try_from(&physical_arrow)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let stats_schema = all_columns_stats_schema(&physical_kernel, ColumnMappingMode::None)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(Arc::new(
        ArrowSchema::try_from(&stats_schema).map_err(|e| DataFusionError::External(Box::new(e)))?,
    ))
}

fn rewrite_predicate_for_metadata_with_logical_schema(
    expr: Expr,
    partition_columns: &[String],
    stats_paths: &HashMap<Vec<String>, Vec<String>>,
    stats_schema: &ArrowSchema,
    logical_schema: &ArrowSchema,
) -> Expr {
    let ci_stats_paths = stats_paths
        .iter()
        .map(|(k, v)| {
            (
                k.iter().map(|s| delta_col_key(s)).collect::<Vec<_>>(),
                v.clone(),
            )
        })
        .collect::<HashMap<_, _>>();
    MetadataPredicateRewriter {
        partition_columns,
        stats_paths,
        ci_stats_paths,
        stats_schema,
        logical_schema,
    }
    .rewrite(expr)
}

#[cfg(test)]
fn rewrite_predicate_for_metadata(
    expr: Expr,
    partition_columns: &[String],
    stats_paths: &HashMap<Vec<String>, Vec<String>>,
    stats_schema: &ArrowSchema,
) -> Expr {
    rewrite_predicate_for_metadata_with_logical_schema(
        expr,
        partition_columns,
        stats_paths,
        stats_schema,
        stats_schema,
    )
}

struct MetadataPredicateRewriter<'a> {
    partition_columns: &'a [String],
    stats_paths: &'a HashMap<Vec<String>, Vec<String>>,
    ci_stats_paths: HashMap<Vec<String>, Vec<String>>,
    stats_schema: &'a ArrowSchema,
    logical_schema: &'a ArrowSchema,
}

#[derive(Clone)]
struct ExprTemplate {
    logical_path: Vec<String>,
    cast_type: Option<ArrowDataType>,
}

impl MetadataPredicateRewriter<'_> {
    fn rewrite(&self, expr: Expr) -> Expr {
        if expr.column_refs().iter().all(|column| {
            self.partition_columns
                .iter()
                .any(|part| delta_col_eq(part, &column.name))
        }) {
            return expr;
        }
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And | Operator::Or => Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(self.rewrite(*left)),
                    op,
                    Box::new(self.rewrite(*right)),
                )),
                Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq => self
                    .rewrite_comparison(*left, op, *right)
                    .unwrap_or_else(literal_true),
                _ => literal_true(),
            },
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => self
                .rewrite_between(*expr, negated, *low, *high)
                .unwrap_or_else(literal_true),
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => self
                .rewrite_in_list(*expr, list, negated)
                .unwrap_or_else(literal_true),
            Expr::IsNull(expr) => self
                .rewrite_null_check(*expr, false)
                .unwrap_or_else(literal_true),
            Expr::IsNotNull(expr) => self
                .rewrite_null_check(*expr, true)
                .unwrap_or_else(literal_true),
            Expr::Not(expr) => match *expr {
                Expr::IsNull(expr) => self
                    .rewrite_null_check(*expr, true)
                    .unwrap_or_else(literal_true),
                Expr::IsNotNull(expr) => self
                    .rewrite_null_check(*expr, false)
                    .unwrap_or_else(literal_true),
                // Any other NOT is not safe to negate over rewritten stats bounds –
                // fall back to keeping all files (literal_true = no pruning).
                _ => literal_true(),
            },
            Expr::Alias(alias) => self.rewrite(*alias.expr),
            Expr::Literal(..) => expr,
            _ => literal_true(),
        }
    }

    fn rewrite_comparison(&self, left: Expr, op: Operator, right: Expr) -> Option<Expr> {
        if left.column_refs().is_empty() && right.column_refs().is_empty() {
            return Some(binary(left, op, right));
        }

        if let Some(template) = Self::extract_template(&left) {
            if !right.column_refs().is_empty() {
                return None;
            }
            return self.rewrite_template_comparison(template, op, right);
        }

        if let Some(template) = Self::extract_template(&right) {
            if !left.column_refs().is_empty() {
                return None;
            }
            return self.rewrite_template_comparison(template, reverse_comparison(op)?, left);
        }

        None
    }

    fn rewrite_between(&self, expr: Expr, negated: bool, low: Expr, high: Expr) -> Option<Expr> {
        if !low.column_refs().is_empty() || !high.column_refs().is_empty() {
            return None;
        }
        let template = Self::extract_template(&expr)?;
        if self.is_partition_column(&template) {
            return Some(Expr::Between(Between::new(
                Box::new(expr),
                negated,
                Box::new(low),
                Box::new(high),
            )));
        }
        if template.cast_type.is_some() {
            return None;
        }

        let (min_raw, leaf_type) = self.stats_bound_expr_with_type(&template.logical_path, true)?;
        let (max_raw, _) = self.stats_bound_expr_with_type(&template.logical_path, false)?;
        let min_expr = template.apply(min_raw);
        let max_expr = template.apply(max_raw);
        let low = canonicalize_float_operand_expr(low, &leaf_type)?;
        let high = canonicalize_float_operand_expr(high, &leaf_type)?;
        let missing = any_null([min_expr.clone(), max_expr.clone()]);
        let actual = if negated {
            disjunction(vec![
                binary(min_expr, Operator::Lt, low),
                binary(max_expr, Operator::Gt, high),
            ])
            .unwrap_or_else(literal_true)
        } else {
            conjunction(vec![
                binary(max_expr, Operator::GtEq, low),
                binary(min_expr, Operator::LtEq, high),
            ])
            .unwrap_or_else(literal_true)
        };
        Some(or(missing, actual))
    }

    fn rewrite_in_list(&self, expr: Expr, list: Vec<Expr>, negated: bool) -> Option<Expr> {
        let template = Self::extract_template(&expr)?;
        if list.iter().any(|expr| !expr.column_refs().is_empty()) {
            return None;
        }
        if self.is_partition_column(&template) {
            return Some(Expr::InList(InList::new(Box::new(expr), list, negated)));
        }
        if template.cast_type.is_some() {
            return None;
        }
        let mut rewritten = Vec::with_capacity(list.len());
        for value in list {
            let op = if negated {
                Operator::NotEq
            } else {
                Operator::Eq
            };
            rewritten.push(self.rewrite_template_comparison(template.clone(), op, value)?);
        }
        if negated {
            Some(conjunction(rewritten).unwrap_or_else(literal_true))
        } else {
            Some(disjunction(rewritten).unwrap_or_else(literal_true))
        }
    }

    fn rewrite_null_check(&self, expr: Expr, is_not_null: bool) -> Option<Expr> {
        let template = Self::extract_template(&expr)?;
        if self.is_partition_column(&template) {
            return Some(if is_not_null {
                Expr::IsNotNull(Box::new(expr))
            } else {
                Expr::IsNull(Box::new(expr))
            });
        }
        if template.cast_type.is_some() {
            return None;
        }

        let null_count = template.apply(self.stats_null_count_expr(&template.logical_path)?);
        if is_not_null {
            let num_records = self.stats_num_records_expr();
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    num_records.clone().is_null(),
                    binary(null_count, Operator::Lt, num_records),
                ])
                .unwrap_or_else(literal_true),
            )
        } else {
            Some(
                disjunction(vec![
                    null_count.clone().is_null(),
                    binary(null_count, Operator::Gt, literal_i64(0)),
                ])
                .unwrap_or_else(literal_true),
            )
        }
    }

    fn rewrite_template_comparison(
        &self,
        template: ExprTemplate,
        op: Operator,
        value: Expr,
    ) -> Option<Expr> {
        if self.is_partition_column(&template) {
            return Some(binary(
                template.apply(column_expr(template.root_name())),
                op,
                value,
            ));
        }
        // File bounds can only be pushed through a proven order-preserving cast. Keep the file
        // when cast monotonicity is unknown rather than risking false pruning.
        if template.cast_type.is_some() {
            return None;
        }

        let (min_raw, leaf_type) = self.stats_bound_expr_with_type(&template.logical_path, true)?;
        let (max_raw, _) = self.stats_bound_expr_with_type(&template.logical_path, false)?;
        let min_expr = template.apply(min_raw);
        let max_expr = template.apply(max_raw);
        let value = canonicalize_float_operand_expr(value, &leaf_type)?;
        Some(match op {
            Operator::Eq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                and(
                    binary(min_expr, Operator::LtEq, value.clone()),
                    binary(max_expr, Operator::GtEq, value),
                ),
            ),
            Operator::NotEq => or(
                any_null([min_expr.clone(), max_expr.clone()]),
                disjunction(vec![
                    binary(min_expr, Operator::Lt, value.clone()),
                    binary(max_expr, Operator::Gt, value),
                ])
                .unwrap_or_else(literal_true),
            ),
            Operator::Lt => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::Lt, value),
            ),
            Operator::LtEq => or(
                min_expr.clone().is_null(),
                binary(min_expr, Operator::LtEq, value),
            ),
            Operator::Gt => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::Gt, value),
            ),
            Operator::GtEq => or(
                max_expr.clone().is_null(),
                binary(max_expr, Operator::GtEq, value),
            ),
            _ => return None,
        })
    }

    fn is_partition_column(&self, template: &ExprTemplate) -> bool {
        template.logical_path.len() == 1
            && self
                .partition_columns
                .iter()
                .any(|part| delta_col_eq(part, template.root_name()))
    }

    fn stats_num_records_expr(&self) -> Expr {
        get_field(
            column_expr(FIELD_NAME_STATS_PARSED),
            STATS_FIELD_NUM_RECORDS,
        )
    }

    fn stats_null_count_expr(&self, logical_path: &[String]) -> Option<Expr> {
        self.stats_nested_expr(STATS_FIELD_NULL_COUNT, logical_path)
            .map(|(expr, _)| expr)
    }

    fn stats_bound_expr_with_type(
        &self,
        logical_path: &[String],
        is_min: bool,
    ) -> Option<(Expr, ArrowDataType)> {
        let (mut bound_expr, stats_leaf_dt) = self.stats_nested_expr(
            if is_min {
                STATS_FIELD_MIN_VALUES
            } else {
                STATS_FIELD_MAX_VALUES
            },
            logical_path,
        )?;
        if is_binary_like_arrow_type(&stats_leaf_dt) {
            return None;
        }
        let leaf_type = if let Some(logical_leaf_dt) = self.logical_leaf_type(logical_path) {
            if is_binary_like_arrow_type(logical_leaf_dt) {
                return None;
            }
            if logical_leaf_dt != &stats_leaf_dt {
                bound_expr = Expr::Cast(Cast::new(Box::new(bound_expr), logical_leaf_dt.clone()));
            }
            logical_leaf_dt.clone()
        } else {
            stats_leaf_dt
        };
        let bound_expr = wrap_canonical_float_expr(bound_expr, &leaf_type)?;
        Some((bound_expr, leaf_type))
    }

    fn logical_leaf_type(&self, logical_path: &[String]) -> Option<&ArrowDataType> {
        let (root, rest) = logical_path.split_first()?;
        let root_lower = delta_col_key(root);
        let mut current_type = self
            .logical_schema
            .field_with_name(root)
            .ok()
            .or_else(|| {
                self.logical_schema
                    .fields()
                    .iter()
                    .find(|f| delta_col_key(f.name()) == root_lower)
                    .map(AsRef::as_ref)
            })?
            .data_type();
        for segment in rest {
            let ArrowDataType::Struct(fields) = current_type else {
                return None;
            };
            let seg_lower = delta_col_key(segment);
            let field = fields
                .find(segment)
                .map(|(_, f)| f)
                .or_else(|| fields.iter().find(|f| delta_col_key(f.name()) == seg_lower))?;
            current_type = field.data_type();
        }
        (!matches!(current_type, ArrowDataType::Struct(_))).then_some(current_type)
    }

    fn stats_nested_expr(
        &self,
        root: &str,
        logical_path: &[String],
    ) -> Option<(Expr, ArrowDataType)> {
        let mut current_type = self.stats_schema.field_with_name(root).ok()?.data_type();
        let mut expr = get_field(column_expr(FIELD_NAME_STATS_PARSED), root);
        let path = self
            .stats_paths
            .get(logical_path)
            .cloned()
            .or_else(|| {
                let lower = logical_path
                    .iter()
                    .map(|s| delta_col_key(s))
                    .collect::<Vec<_>>();
                self.ci_stats_paths.get(&lower).cloned()
            })
            .unwrap_or_else(|| logical_path.to_vec());
        for segment in path {
            let ArrowDataType::Struct(fields) = current_type else {
                return None;
            };
            let seg_lower = delta_col_key(&segment);
            let matched_field = fields
                .find(&segment)
                .map(|(_, f)| f)
                .or_else(|| fields.iter().find(|f| delta_col_key(f.name()) == seg_lower))?;
            current_type = matched_field.data_type();
            expr = get_field(expr, matched_field.name());
        }
        (!matches!(current_type, ArrowDataType::Struct(_))).then(|| (expr, current_type.clone()))
    }

    fn extract_template(expr: &Expr) -> Option<ExprTemplate> {
        match expr {
            Expr::Cast(Cast { expr, field }) => Some(ExprTemplate {
                logical_path: extract_column_path(expr)?,
                cast_type: Some(field.data_type().clone()),
            }),
            _ => Some(ExprTemplate {
                logical_path: extract_column_path(expr)?,
                cast_type: None,
            }),
        }
    }
}

impl ExprTemplate {
    fn root_name(&self) -> &str {
        self.logical_path.first().map_or("", String::as_str)
    }

    fn apply(&self, expr: Expr) -> Expr {
        if let Some(data_type) = &self.cast_type {
            Expr::Cast(Cast::new(Box::new(expr), data_type.clone()))
        } else {
            expr
        }
    }
}

fn float_nan_and_zero_literals(leaf_type: &ArrowDataType) -> Option<(Expr, Expr)> {
    match leaf_type {
        ArrowDataType::Float16 => Some((
            Expr::Literal(
                ScalarValue::Float16(Some(F16::from_bits(CANONICAL_F16_NAN_BITS))),
                None,
            ),
            Expr::Literal(ScalarValue::Float16(Some(F16::ZERO)), None),
        )),
        ArrowDataType::Float32 => Some((
            Expr::Literal(
                ScalarValue::Float32(Some(f32::from_bits(CANONICAL_F32_NAN_BITS))),
                None,
            ),
            Expr::Literal(ScalarValue::Float32(Some(0.0_f32)), None),
        )),
        ArrowDataType::Float64 => Some((
            Expr::Literal(
                ScalarValue::Float64(Some(f64::from_bits(CANONICAL_F64_NAN_BITS))),
                None,
            ),
            Expr::Literal(ScalarValue::Float64(Some(0.0_f64)), None),
        )),
        _ => None,
    }
}

fn wrap_canonical_float_expr(expr: Expr, leaf_type: &ArrowDataType) -> Option<Expr> {
    let Some((nan_lit, zero_lit)) = float_nan_and_zero_literals(leaf_type) else {
        return Some(expr);
    };
    let check_expr = if matches!(leaf_type, ArrowDataType::Float16) {
        Expr::Cast(Cast::new(Box::new(expr.clone()), ArrowDataType::Float32))
    } else {
        expr.clone()
    };
    when(isnan(check_expr), nan_lit)
        .otherwise(binary(expr, Operator::Plus, zero_lit))
        .ok()
}

fn canonicalize_float_operand_expr(expr: Expr, leaf_type: &ArrowDataType) -> Option<Expr> {
    if !matches!(
        leaf_type,
        ArrowDataType::Float16 | ArrowDataType::Float32 | ArrowDataType::Float64
    ) {
        return Some(expr);
    }
    match expr {
        Expr::Literal(scalar, metadata) => {
            Some(Expr::Literal(canonicalize_float_scalar(scalar), metadata))
        }
        other => {
            let typed = Expr::Cast(Cast::new(Box::new(other), leaf_type.clone()));
            wrap_canonical_float_expr(typed, leaf_type)
        }
    }
}

fn extract_column_path(expr: &Expr) -> Option<Vec<String>> {
    match expr {
        Expr::Column(column) => Some(vec![column.name.clone()]),
        Expr::ScalarFunction(function) if function.func.inner().is::<GetFieldFunc>() => {
            let [base, field] = function.args.as_slice() else {
                return None;
            };
            let field = match field {
                Expr::Literal(ScalarValue::Utf8(Some(field)), _)
                | Expr::Literal(ScalarValue::LargeUtf8(Some(field)), _)
                | Expr::Literal(ScalarValue::Utf8View(Some(field)), _) => field,
                _ => return None,
            };
            let mut path = extract_column_path(base)?;
            path.push(field.clone());
            Some(path)
        }
        _ => None,
    }
}

fn reverse_comparison(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Eq => Operator::Eq,
        Operator::NotEq => Operator::NotEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        _ => return None,
    })
}

fn column_expr(name: &str) -> Expr {
    Expr::Column(LogicalColumn::new_unqualified(name))
}

fn get_field(struct_expr: Expr, field_name: &str) -> Expr {
    Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(
        datafusion::functions::core::get_field(),
        vec![
            struct_expr,
            Expr::Literal(ScalarValue::Utf8(Some(field_name.to_string())), None),
        ],
    ))
}

fn literal_true() -> Expr {
    Expr::Literal(ScalarValue::Boolean(Some(true)), None)
}

fn literal_i64(value: i64) -> Expr {
    Expr::Literal(ScalarValue::Int64(Some(value)), None)
}

fn binary(left: Expr, op: Operator, right: Expr) -> Expr {
    Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)))
}

fn and(left: Expr, right: Expr) -> Expr {
    binary(left, Operator::And, right)
}

fn or(left: Expr, right: Expr) -> Expr {
    binary(left, Operator::Or, right)
}

fn any_null(exprs: impl IntoIterator<Item = Expr>) -> Expr {
    let checks = exprs
        .into_iter()
        .map(|expr| expr.is_null())
        .collect::<Vec<_>>();
    disjunction(checks).unwrap_or_else(literal_true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray, StructArray};
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ToDFSchema;
    use datafusion::logical_expr::Expr;
    use datafusion::prelude::SessionContext;

    use super::*;

    fn metadata_batch() -> Result<(SchemaRef, ArrowSchema, RecordBatch)> {
        let stats = StructArray::from(vec![
            (
                Arc::new(Field::new(
                    STATS_FIELD_NUM_RECORDS,
                    ArrowDataType::Int64,
                    true,
                )),
                Arc::new(Int64Array::from(vec![Some(3), Some(1), Some(1)])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_MIN_VALUES,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int32, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int32, true)),
                    Arc::new(Int32Array::from(vec![Some(1), Some(4), None])) as Arc<_>,
                )])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_MAX_VALUES,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int32, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int32, true)),
                    Arc::new(Int32Array::from(vec![Some(3), Some(4), None])) as Arc<_>,
                )])) as Arc<_>,
            ),
            (
                Arc::new(Field::new(
                    STATS_FIELD_NULL_COUNT,
                    ArrowDataType::Struct(
                        vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
                    ),
                    true,
                )),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("value", ArrowDataType::Int64, true)),
                    Arc::new(Int64Array::from(vec![Some(0), Some(0), Some(1)])) as Arc<_>,
                )])) as Arc<_>,
            ),
        ]);
        let stats_schema = ArrowSchema::new(stats.fields().clone());
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("p", ArrowDataType::Utf8, true),
            Field::new(FIELD_NAME_STATS_PARSED, stats.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
                Arc::new(stats),
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
        Ok((schema, stats_schema, batch))
    }

    #[test]
    fn rewrites_partition_predicates_to_metadata_columns() {
        let expr = binary(
            Expr::Column(LogicalColumn::new_unqualified("p")),
            Operator::Eq,
            Expr::Literal(ScalarValue::Utf8(Some("b".to_string())), None),
        );
        let rewritten = rewrite_predicate_for_metadata(
            expr.clone(),
            &["p".to_string()],
            &HashMap::new(),
            &ArrowSchema::empty(),
        );
        assert_eq!(rewritten, expr);
    }

    #[test]
    fn replay_partition_comparisons_use_logical_types_and_nulls() -> Result<()> {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "p",
                Arc::new(StringArray::from(vec![
                    Some("10"),
                    Some("2"),
                    Some(""),
                    None,
                ])) as Arc<_>,
            ),
            (
                "q",
                Arc::new(StringArray::from(vec!["2", "10", "2", "2"])) as Arc<_>,
            ),
        ])?;
        let ctx = SessionContext::new();
        let partition_columns = vec!["p".to_string(), "q".to_string()];
        for (data_type, expected) in [
            (
                ArrowDataType::Int32,
                vec![Some(true), Some(false), None, None],
            ),
            (
                ArrowDataType::Decimal128(10, 2),
                vec![Some(true), Some(false), None, None],
            ),
            (
                ArrowDataType::Utf8,
                vec![Some(false), Some(true), None, None],
            ),
        ] {
            let logical_schema = ArrowSchema::new(vec![
                Field::new("p", data_type.clone(), true),
                Field::new("q", data_type, true),
            ]);
            let predicate = Expr::Column(LogicalColumn::new_unqualified("p"))
                .gt(Expr::Column(LogicalColumn::new_unqualified("q")));
            let predicate = type_partition_columns(predicate, &partition_columns, &logical_schema)?;
            let physical = simplify_expr(&ctx.state(), &batch.schema().to_dfschema()?, predicate)?;
            let actual = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
            assert_eq!(
                actual.as_ref(),
                &datafusion::arrow::array::BooleanArray::from(expected)
            );
        }
        Ok(())
    }

    #[test]
    fn mixed_metadata_predicates_preserve_exact_partition_subexpressions() {
        let p = Expr::Column(LogicalColumn::new_unqualified("p"));
        let q = Expr::Column(LogicalColumn::new_unqualified("q"));
        let value = Expr::Column(LogicalColumn::new_unqualified("value"));
        let exact = p.gt(q);
        // A data-column comparison has no usable bounds; its OR must retain every file.
        let unsupported = value.clone().gt(value);
        for op in [Operator::And, Operator::Or] {
            let actual = rewrite_predicate_for_metadata(
                binary(exact.clone(), op, unsupported.clone()),
                &["p".to_string(), "q".to_string()],
                &HashMap::new(),
                &ArrowSchema::empty(),
            );
            assert_eq!(actual, binary(exact.clone(), op, literal_true()));
        }
    }

    #[test]
    fn rewritten_stats_predicate_filters_against_bounds() -> Result<()> {
        let (schema, stats_schema, batch) = metadata_batch()?;
        let expr = binary(
            Expr::Column(LogicalColumn::new_unqualified("value")),
            Operator::Gt,
            literal_i64(3),
        );
        let rewritten = rewrite_predicate_for_metadata(
            expr,
            &["p".to_string()],
            &HashMap::new(),
            &stats_schema,
        );
        let ctx = SessionContext::new();
        let physical = simplify_expr(&ctx.state(), &schema.to_dfschema()?, rewritten)?;
        let values = physical.evaluate(&batch)?.into_array(batch.num_rows())?;
        let values = values
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .ok_or_else(|| {
                DataFusionError::Internal("expected boolean predicate output".to_string())
            })?;

        assert!(!values.value(0));
        assert!(values.value(1));
        assert!(values.value(2));
        Ok(())
    }
}
