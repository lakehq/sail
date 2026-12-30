// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::expr_fn::{character_length, left, rpad, rtrim};
use datafusion::functions_nested::expr_fn::{map_keys, map_values};
use datafusion_common::{Column, DFSchema, ScalarValue};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{Expr, HigherOrderUDF, LogicalPlan, Projection, ScalarUDF, cast, lit, when};
use sail_catalog::data_type::hive::CHAR_VARCHAR_TYPE_STRING;
use sail_common::spec::{self, Utf8Type};
use sail_common_datafusion::session::plan::PlanFormatter;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::map::map_from::MapFromArrays;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;
use sail_sql_analyzer::data_type::parse_data_type;

use crate::config::MapKeyDedupPolicy;
use crate::error::{PlanError, PlanResult};
use crate::formatter::SparkPlanFormatter;
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    Read,
    Write,
}

impl Operation {
    fn applies(self, ty: &spec::DataType) -> bool {
        match ty {
            spec::DataType::ConfiguredUtf8 { utf8_type } => match utf8_type {
                Utf8Type::Char { .. } => true,
                Utf8Type::VarChar { .. } => self == Self::Write,
                Utf8Type::Configured => false,
            },
            spec::DataType::Struct { fields } => fields.iter().any(|f| self.applies(&f.data_type)),
            spec::DataType::List { data_type, .. } => self.applies(data_type),
            spec::DataType::Map {
                key_type,
                value_type,
                ..
            } => self.applies(key_type) || self.applies(value_type),
            _ => false,
        }
    }
}

fn map_fields(entries: &Field) -> PlanResult<(&FieldRef, &FieldRef)> {
    if let DataType::Struct(fields) = entries.data_type()
        && let [key, value] = fields.as_ref()
    {
        return Ok((key, value));
    }
    Err(PlanError::invalid("expected map key and value"))
}

/// Spark attaches the full declared type, including nested widths, to the
/// top-level field. All CHAR/VARCHAR leaves have ordinary Arrow string storage.
fn declared_type_string(ty: &spec::DataType, field: &Field) -> PlanResult<String> {
    match (ty, field.data_type()) {
        (spec::DataType::ConfiguredUtf8 { utf8_type }, _) => {
            let (name, length) = match utf8_type {
                Utf8Type::Char { length } => ("char", *length),
                Utf8Type::VarChar { length } => ("varchar", *length),
                Utf8Type::Configured => return Ok("string".to_owned()),
            };
            if length == 0 || length > i32::MAX as u32 {
                return Err(PlanError::analysis(format!(
                    "Invalid length for {name}: {length}"
                )));
            }
            Ok(format!("{name}({length})"))
        }
        (
            spec::DataType::List { data_type, .. },
            DataType::List(item) | DataType::LargeList(item),
        ) => Ok(format!("array<{}>", declared_type_string(data_type, item)?)),
        (spec::DataType::Struct { fields }, DataType::Struct(children)) => {
            let fields = fields
                .iter()
                .zip(children)
                .map(|(f, child)| {
                    let name = if f
                        .name
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_')
                    {
                        f.name.clone()
                    } else {
                        format!("`{}`", f.name.replace('`', "``"))
                    };
                    Ok(format!(
                        "{name}:{}",
                        declared_type_string(&f.data_type, child)?
                    ))
                })
                .collect::<PlanResult<Vec<_>>>()?;
            Ok(format!("struct<{}>", fields.join(",")))
        }
        (
            spec::DataType::Map {
                key_type,
                value_type,
                ..
            },
            DataType::Map(entries, _),
        ) => {
            let (key, value) = map_fields(entries)?;
            Ok(format!(
                "map<{},{}>",
                declared_type_string(key_type, key)?,
                declared_type_string(value_type, value)?
            ))
        }
        _ => Ok(SparkPlanFormatter.field_to_simple_string(field)?),
    }
}

fn declared_type(field: &Field) -> PlanResult<Option<spec::DataType>> {
    field
        .metadata()
        .get(CHAR_VARCHAR_TYPE_STRING)
        .map(|raw| {
            parse_data_type(raw).map_err(|e| {
                PlanError::invalid(format!(
                    "Invalid CHAR/VARCHAR type for {}: {e}",
                    field.name()
                ))
            })
        })
        .transpose()
}

/// Spark permits removing excess trailing ASCII spaces on assignment, but
/// retains any spaces within the declared width. A read never truncates.
fn normalize_string(expr: Expr, length: u32, pad: bool, op: Operation) -> PlanResult<Expr> {
    let width = lit(i64::from(length));
    if op == Operation::Read {
        return Ok(when(
            character_length(expr.clone()).lt(width.clone()),
            rpad(vec![expr.clone(), width]),
        )
        .otherwise(expr)?);
    }
    let trimmed = rtrim(vec![expr.clone(), lit(" ")]);
    let normalized = if pad {
        rpad(vec![expr, width.clone()])
    } else {
        left(expr, width.clone())
    };
    let error = ScalarUDF::from(RaiseError::new()).call(vec![lit(format!(
        "[EXCEED_LIMIT_LENGTH] Exceeds char/varchar type length limitation: {length}"
    ))]);
    Ok(when(character_length(trimmed).gt(width), error).otherwise(normalized)?)
}

fn char_width(expr: &Expr, schema: &DFSchema) -> PlanResult<Option<i64>> {
    let field = match expr {
        Expr::Column(column) => schema.qualified_field_from_column(column)?.1,
        Expr::OuterReferenceColumn(field, _) => field,
        _ => return Ok(None),
    };
    if field.data_type().is_string()
        && let Some(spec::DataType::ConfiguredUtf8 {
            utf8_type: Utf8Type::Char { length },
        }) = declared_type(field)?
    {
        return Ok(Some(i64::from(length)));
    }
    Ok(None)
}

/// Spark treats a string literal as CHAR when compared with a CHAR column.
/// Plain STRING and VARCHAR columns retain their normal comparison semantics.
pub(super) fn pad_char_comparison(
    column: &mut Expr,
    others: &mut [Expr],
    schema: &DFSchema,
) -> PlanResult<()> {
    let Some(width) = char_width(column, schema)? else {
        return Ok(());
    };
    let literals = others.iter().all(|expr| matches!(expr, Expr::Literal(..)));
    let mut target = width;
    let mut widths = Vec::with_capacity(others.len());
    for value in others.iter() {
        let length = if literals {
            let Some(Some(text)) = value.as_literal().and_then(ScalarValue::try_as_str) else {
                return Ok(());
            };
            text.chars().count() as i64
        } else if let Some(length) = char_width(value, schema)? {
            length
        } else {
            return Ok(());
        };
        target = target.max(length);
        widths.push(length);
    }
    if width < target {
        *column = rpad(vec![column.clone(), lit(target)]);
    }
    for (value, length) in others.iter_mut().zip(widths) {
        if length < target {
            *value = rpad(vec![value.clone(), lit(target)]);
        }
    }
    Ok(())
}

impl PlanResolver<'_> {
    /// Only table declarations carry width constraints. A cast to CHAR or VARCHAR
    /// in a query still resolves to an ordinary string.
    pub(super) fn resolve_table_field(
        &self,
        column: &spec::Field,
        state: &mut PlanResolverState,
    ) -> PlanResult<Field> {
        let mut field = self.resolve_field(column, state)?;
        if Operation::Write.applies(&column.data_type) {
            let raw = declared_type_string(&column.data_type, &field)?;
            // Spark Connect stores its metadata dictionary in a single Arrow
            // field key. Catalogs and Delta also use the individual key.
            let mut metadata = field
                .metadata()
                .get(spec::SPARK_METADATA_JSON_KEY)
                .map(|json| {
                    serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(json)
                })
                .transpose()
                .map_err(|e| PlanError::invalid(format!("Invalid Spark column metadata: {e}")))?
                .unwrap_or_default();
            metadata.insert(CHAR_VARCHAR_TYPE_STRING.to_owned(), raw.clone().into());
            field.metadata_mut().insert(
                spec::SPARK_METADATA_JSON_KEY,
                serde_json::Value::Object(metadata).to_string(),
            );
            field.metadata_mut().insert(CHAR_VARCHAR_TYPE_STRING, raw);
        }
        Ok(field)
    }

    fn normalize_array(
        &self,
        expr: Expr,
        ty: &spec::DataType,
        item: &FieldRef,
        op: Operation,
    ) -> PlanResult<Expr> {
        if !op.applies(ty) {
            return Ok(expr);
        }
        let parameter = "__sail_char_value".to_owned();
        let element = Expr::LambdaVariable(LambdaVariable::new(
            parameter.clone(),
            Some(Arc::clone(item)),
        ));
        let body = self.normalize_char_varchar(element, ty, item, op)?;
        Ok(Expr::HigherOrderFunction(HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(ArrayTransform::new())),
            vec![expr, Expr::Lambda(Lambda::new(vec![parameter], body))],
        )))
    }

    fn normalize_char_varchar(
        &self,
        expr: Expr,
        ty: &spec::DataType,
        field: &Field,
        op: Operation,
    ) -> PlanResult<Expr> {
        if !op.applies(ty) {
            return Ok(expr);
        }
        let normalized = match (ty, field.data_type()) {
            (
                spec::DataType::ConfiguredUtf8 {
                    utf8_type: Utf8Type::Char { length },
                },
                dt,
            ) if dt.is_string() => normalize_string(expr, *length, true, op)?,
            (
                spec::DataType::ConfiguredUtf8 {
                    utf8_type: Utf8Type::VarChar { length },
                },
                dt,
            ) if dt.is_string() => normalize_string(expr, *length, false, op)?,
            (
                spec::DataType::List { data_type, .. },
                DataType::List(item) | DataType::LargeList(item),
            ) => self.normalize_array(expr, data_type, item, op)?,
            (spec::DataType::Struct { fields }, DataType::Struct(children))
                if fields.len() == children.len() =>
            {
                let values = fields
                    .iter()
                    .zip(children)
                    .map(|(declared, child)| {
                        self.normalize_char_varchar(
                            expr.clone().field(child.name().clone()),
                            &declared.data_type,
                            child,
                            op,
                        )
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                let names = children.iter().map(|child| child.name().clone()).collect();
                let rebuilt = ScalarUDF::from(StructFromFields::new(names)).call(values);
                when(
                    expr.is_null(),
                    lit(ScalarValue::try_new_null(field.data_type())?),
                )
                .otherwise(cast(rebuilt, field.data_type().clone()))?
            }
            (
                spec::DataType::Map {
                    key_type,
                    value_type,
                    ..
                },
                DataType::Map(entries, _),
            ) => {
                let (key, value) = map_fields(entries)?;
                let keys = self.normalize_array(map_keys(expr.clone()), key_type, key, op)?;
                let values = self.normalize_array(map_values(expr), value_type, value, op)?;
                let last_win = self.config.map_key_dedup_policy == MapKeyDedupPolicy::LastWin;
                ScalarUDF::from(MapFromArrays::new(last_win)).call(vec![keys, values])
            }
            _ => {
                return Err(PlanError::invalid(format!(
                    "CHAR/VARCHAR metadata does not match field {}",
                    field.name()
                )));
            }
        };
        Ok(cast(normalized, field.data_type().clone()))
    }

    pub(super) fn apply_char_varchar_write(&self, expr: Expr, field: &Field) -> PlanResult<Expr> {
        if !self.config.legacy_char_varchar_as_string
            && let Some(ty) = declared_type(field)?
        {
            self.normalize_char_varchar(expr, &ty, field, Operation::Write)
        } else {
            Ok(expr)
        }
    }

    /// Files written outside Spark's table assignment path (including Delta
    /// files) can contain unpadded CHAR values.
    pub(super) fn pad_char_columns(&self, plan: LogicalPlan) -> PlanResult<LogicalPlan> {
        if self.config.legacy_char_varchar_as_string {
            return Ok(plan);
        }
        let mut expressions = None;
        for (index, (qualifier, field)) in plan.schema().iter().enumerate() {
            if let Some(ty) = declared_type(field)?
                && Operation::Read.applies(&ty)
            {
                let expressions = expressions.get_or_insert_with(|| {
                    plan.schema()
                        .columns()
                        .into_iter()
                        .map(Expr::Column)
                        .collect::<Vec<_>>()
                });
                let column = Expr::Column(Column::from((qualifier, field)));
                expressions[index] = self
                    .normalize_char_varchar(column, &ty, field, Operation::Read)?
                    .alias_qualified_with_metadata(
                        qualifier.cloned(),
                        field.name().clone(),
                        Some(field.metadata().into()),
                    );
            }
        }
        let Some(expressions) = expressions else {
            return Ok(plan);
        };
        let schema = Arc::clone(plan.schema());
        Ok(LogicalPlan::Projection(Projection::try_new_with_schema(
            expressions,
            Arc::new(plan),
            schema,
        )?))
    }
}
