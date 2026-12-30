// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;

use arrow::datatypes::DataType;
use datafusion_common::{DFSchema, DFSchemaRef};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::sql::{Ident, ObjectName, ObjectNamePart};
use datafusion_expr::utils::expand_wildcard;
use datafusion_expr::{EmptyRelation, LogicalPlan, ScalarUDF, col, expr, lit};
use datafusion_functions::core::get_field;
use sail_common::spec;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::multi_expr::MultiExpr;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::expression::attribute::qualifier_matches;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_expression_wildcard(
        &self,
        target: Option<spec::ObjectName>,
        plan_id: Option<i64>,
        wildcard_options: spec::WildcardOptions,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let schema = &Self::local_schema(schema, state);
        if plan_id.is_some() {
            return Err(PlanError::todo("wildcard with plan ID"));
        }
        if let Some(name) = &target {
            let parts: Vec<String> = name
                .parts()
                .iter()
                .map(|p| p.as_ref().to_string())
                .collect();
            // Match the whole suffix in the nearest scope before expanding. A single
            // DataFusion TableReference cannot represent multipart namespaces.
            let matches = |schema: &DFSchemaRef| {
                schema
                    .iter()
                    .filter(|(q, _)| {
                        qualifier_matches(Some(&parts), *q, self.config.case_sensitive, state)
                    })
                    .map(|(q, f)| (q.cloned(), f.clone()))
                    .collect::<Vec<_>>()
            };
            let mut fields = matches(schema);
            let outer = fields.is_empty();
            if outer && let Some(parent) = state.get_outer_query_schema() {
                fields = matches(parent);
            }
            if fields
                .iter()
                .any(|(q, _)| q.as_ref().is_some_and(|q| state.is_multipart_relation(q)))
            {
                let matched = DFSchemaRef::new(DFSchema::new_with_metadata(
                    fields,
                    schema.metadata().clone(),
                )?);
                let options = self
                    .resolve_wildcard_options(wildcard_options, &matched, state)
                    .await?;
                let plan = LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: false,
                    schema: matched.clone(),
                });
                let mut names = vec![];
                let mut expressions = vec![];
                for expanded in expand_wildcard(&matched, &plan, Some(&options))? {
                    let expr::Expr::Column(column) = expanded else {
                        return Err(PlanError::internal("expected column in wildcard expansion"));
                    };
                    let info = state.get_field_info(column.name())?;
                    if info.is_metadata() || (outer && info.is_hidden()) {
                        continue;
                    }
                    names.push(info.name().to_string());
                    expressions.push(if outer {
                        let (_, field) = matched.qualified_field_from_column(&column)?;
                        expr::Expr::OuterReferenceColumn(field.clone(), column)
                    } else {
                        expr::Expr::Column(column)
                    });
                }
                return Ok(NamedExpr::new(
                    names,
                    ScalarUDF::from(MultiExpr::new()).call(expressions),
                ));
            }
        }
        match target {
            Some(target) if wildcard_options == Default::default() => {
                self.resolve_wildcard_or_nested_field_wildcard(&target, schema, state)
            }
            _ => {
                let qualifier = target
                    .map(|x| self.resolve_table_reference(&x))
                    .transpose()?;
                let options = self
                    .resolve_wildcard_options(wildcard_options, schema, state)
                    .await?;
                Ok(NamedExpr::new(
                    vec!["*".to_string()],
                    #[expect(deprecated)]
                    expr::Expr::Wildcard {
                        qualifier,
                        options: Box::new(options),
                    },
                ))
            }
        }
    }

    fn resolve_wildcard_or_nested_field_wildcard(
        &self,
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        for (q, remaining) in Self::generate_qualified_wildcard_candidates(name.parts()) {
            if remaining.is_empty() {
                let in_input = schema.iter().any(|(qualifier, _)| {
                    qualifier_matches(q.as_ref(), qualifier, self.config.case_sensitive, state)
                });
                let in_outer = state.get_outer_query_schema().is_some_and(|outer_schema| {
                    outer_schema.iter().any(|(qualifier, _)| {
                        qualifier_matches(q.as_ref(), qualifier, self.config.case_sensitive, state)
                    })
                });
                if in_input || in_outer {
                    return Ok(NamedExpr::new(
                        vec!["*".to_string()],
                        #[expect(deprecated)]
                        expr::Expr::Wildcard {
                            qualifier: Some(self.resolve_table_reference(name)?),
                            options: Default::default(),
                        },
                    ));
                }
            }
        }

        let candidates = Self::generate_qualified_wildcard_candidates(name.parts())
            .into_iter()
            .flat_map(|(q, name)| match name {
                [] => vec![],
                [column, inner @ ..] => schema
                    .iter()
                    .filter_map(|(qualifier, field)| {
                        let Ok(info) = state.get_field_info(field.name()) else {
                            return None;
                        };
                        if qualifier_matches(
                            q.as_ref(),
                            qualifier,
                            self.config.case_sensitive,
                            state,
                        ) && !info.is_metadata()
                            && info.matches(column.as_ref(), None)
                        {
                            Self::resolve_nested_field_wildcard(
                                col((qualifier, field)),
                                field.data_type(),
                                inner,
                            )
                        } else {
                            None
                        }
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        candidates
            .one()
            .map_err(|_| PlanError::AnalysisError(format!("cannot resolve wildcard: {name:?}")))
    }

    fn resolve_nested_field_wildcard<T: AsRef<str>>(
        expr: expr::Expr,
        data_type: &DataType,
        inner: &[T],
    ) -> Option<NamedExpr> {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        match inner {
            [] => {
                let (names, exprs) = fields
                    .iter()
                    .map(|field| {
                        let name = field.name().to_string();
                        let args = vec![expr.clone(), lit(name.clone())];
                        (
                            name,
                            expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args)),
                        )
                    })
                    .unzip();
                Some(NamedExpr::new(
                    names,
                    ScalarUDF::from(MultiExpr::new()).call(exprs),
                ))
            }
            [name, remaining @ ..] => fields
                .iter()
                .find(|x| x.name().eq_ignore_ascii_case(name.as_ref()))
                .and_then(|field| {
                    let args = vec![expr, lit(field.name().to_string())];
                    let expr =
                        expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args));
                    Self::resolve_nested_field_wildcard(expr, field.data_type(), remaining)
                }),
        }
    }

    async fn resolve_wildcard_options(
        &self,
        wildcard_options: spec::WildcardOptions,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<expr::WildcardOptions> {
        fn make_ident(value: impl Into<String>) -> Ident {
            Ident {
                value: value.into(),
                quote_style: None,
                span: String::new(),
            }
        }

        fn make_object_name(value: impl Into<String>) -> ObjectName {
            ObjectName(vec![ObjectNamePart::Identifier(make_ident(value))])
        }

        let ilike = wildcard_options
            .ilike_pattern
            .map(|x| expr::IlikeSelectItem { pattern: x });
        let exclude = wildcard_options
            .exclude_columns
            .map(|x| {
                let exclude = if x.len() > 1 {
                    expr::ExcludeSelectItem::Multiple(x.into_iter().map(make_object_name).collect())
                } else if let Some(x) = x.into_iter().next() {
                    expr::ExcludeSelectItem::Single(make_object_name(x))
                } else {
                    return Err(PlanError::invalid(
                        "exclude columns must have at least one column",
                    ));
                };
                Ok(exclude)
            })
            .transpose()?;
        let except = wildcard_options
            .except_columns
            .map(|names| {
                let x = names
                    .into_iter()
                    .map(|name| {
                        self.resolve_one_column(schema, name.as_ref(), state)
                            .map(|column| column.name)
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                let except = if x.len() > 1 {
                    let mut deque = VecDeque::from(x);
                    let first_element = deque.pop_front().ok_or_else(|| {
                        PlanError::invalid("except columns must have at least one column")
                    })?;
                    let additional_elements = deque.into_iter().map(make_ident).collect();
                    expr::ExceptSelectItem {
                        first_element: make_ident(first_element),
                        additional_elements,
                    }
                } else if let Some(x) = x.into_iter().next() {
                    expr::ExceptSelectItem {
                        first_element: make_ident(x),
                        additional_elements: vec![],
                    }
                } else {
                    return Err(PlanError::invalid(
                        "except columns must have at least one column",
                    ));
                };
                Ok(except)
            })
            .transpose()?;
        let replace = match wildcard_options.replace_columns {
            Some(x) => {
                let mut items = Vec::with_capacity(x.len());
                let mut planned_expressions = Vec::with_capacity(x.len());
                for elem in x.into_iter() {
                    let expression = self
                        .resolve_expression(*elem.expression, schema, state)
                        .await?;
                    let item = expr::ReplaceSelectElement {
                        expr: expression.to_string(),
                        column_name: make_ident(elem.column_name),
                        as_keyword: elem.as_keyword,
                    };
                    items.push(item);
                    planned_expressions.push(expression);
                }
                Some(expr::PlannedReplaceSelectItem {
                    items,
                    planned_expressions,
                })
            }
            None => None,
        };
        let rename = wildcard_options
            .rename_columns
            .map(|x| {
                let rename = if x.len() > 1 {
                    expr::RenameSelectItem::Multiple(
                        x.into_iter()
                            .map(|x| {
                                format!(
                                    "{} AS {}",
                                    String::from(x.identifier),
                                    String::from(x.alias)
                                )
                            })
                            .collect(),
                    )
                } else if let Some(x) = x.into_iter().next() {
                    expr::RenameSelectItem::Single(format!(
                        "{} AS {}",
                        String::from(x.identifier),
                        String::from(x.alias)
                    ))
                } else {
                    return Err(PlanError::invalid(
                        "exclude columns must have at least one column",
                    ));
                };
                Ok(rename)
            })
            .transpose()?;
        Ok(expr::WildcardOptions {
            ilike,
            exclude,
            except,
            replace,
            rename,
        })
    }

    fn generate_qualified_wildcard_candidates<T: AsRef<str>>(
        name: &[T],
    ) -> Vec<(Option<Vec<String>>, &[T])> {
        (0..=name.len())
            .map(|index| {
                let qualifier = (index > 0).then(|| {
                    name[..index]
                        .iter()
                        .map(|part| part.as_ref().to_string())
                        .collect()
                });
                (qualifier, &name[index..])
            })
            .collect()
    }
}
