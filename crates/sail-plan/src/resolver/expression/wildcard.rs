// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashSet, VecDeque};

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

use super::struct_comparison::struct_field_names_equal;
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
        mut wildcard_options: spec::WildcardOptions,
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
            let except = wildcard_options.except_columns.take();
            let mut fields = matches(schema);
            let outer = fields.is_empty();
            if outer {
                // Spark tries the outer query if the local star cannot expand. A local
                // struct can supply the star, but a same-named scalar cannot.
                if let Some(columns) = self.resolve_struct_wildcard(name, schema, state)? {
                    return self.expand_qualified_columns(columns, except);
                }
                if let Some(parent) = state.get_outer_query_schema() {
                    fields = matches(parent);
                }
                if fields.is_empty() {
                    return Err(PlanError::analysis(format!(
                        "cannot resolve wildcard: {name:?}"
                    )));
                }
            }
            if except.is_some()
                || fields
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
                let mut columns = vec![];
                for expanded in expand_wildcard(&matched, &plan, Some(&options))? {
                    let expr::Expr::Column(column) = expanded else {
                        return Err(PlanError::internal("expected column in wildcard expansion"));
                    };
                    let info = state.get_field_info(column.name())?;
                    if !info.visible_in_wildcard(true) {
                        continue;
                    }
                    let expr = if outer {
                        let (_, field) = matched.qualified_field_from_column(&column)?;
                        expr::Expr::OuterReferenceColumn(field.clone(), column)
                    } else {
                        expr::Expr::Column(column)
                    };
                    columns.push((info.name().to_string(), expr));
                }
                return self.expand_qualified_columns(columns, except);
            }
        }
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

    // EXCEPT resolves against the expanded star, including qualified USING keys.
    fn expand_qualified_columns(
        &self,
        columns: Vec<(String, expr::Expr)>,
        except: Option<Vec<spec::Identifier>>,
    ) -> PlanResult<NamedExpr> {
        let mut excluded = HashSet::new();
        for name in except.into_iter().flatten() {
            let name = name.as_ref();
            let mut matches = columns.iter().enumerate().filter(|(_, (candidate, _))| {
                struct_field_names_equal(candidate, name, self.config.case_sensitive)
            });
            let Some((index, _)) = matches.next() else {
                return Err(PlanError::analysis(format!(
                    "[UNRESOLVED_COLUMN] Cannot find column {name}"
                )));
            };
            if matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "[AMBIGUOUS_REFERENCE] Reference {name} is ambiguous"
                )));
            }
            if !excluded.insert(index) {
                return Err(PlanError::analysis(format!(
                    "[EXCEPT_OVERLAPPING_COLUMNS] Duplicate column {name}"
                )));
            }
        }
        let (names, expressions) = columns
            .into_iter()
            .enumerate()
            .filter_map(|(index, column)| (!excluded.contains(&index)).then_some(column))
            .unzip();
        Ok(NamedExpr::new(
            names,
            ScalarUDF::from(MultiExpr::new()).call(expressions),
        ))
    }

    fn resolve_struct_wildcard(
        &self,
        name: &spec::ObjectName,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Option<Vec<(String, expr::Expr)>>> {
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
                        ) && info.visible_in_wildcard(true)
                            && struct_field_names_equal(
                                info.name(),
                                column.as_ref(),
                                self.config.case_sensitive,
                            )
                        {
                            self.resolve_nested_field_wildcard(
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
        if candidates.is_empty() {
            return Ok(None);
        }
        candidates
            .one()
            .map(Some)
            .map_err(|_| PlanError::AnalysisError(format!("cannot resolve wildcard: {name:?}")))
    }

    fn resolve_nested_field_wildcard<T: AsRef<str>>(
        &self,
        expr: expr::Expr,
        data_type: &DataType,
        inner: &[T],
    ) -> Option<Vec<(String, expr::Expr)>> {
        let DataType::Struct(fields) = data_type else {
            return None;
        };
        match inner {
            [] => Some(
                fields
                    .iter()
                    .map(|field| {
                        let name = field.name().to_string();
                        let args = vec![expr.clone(), lit(name.clone())];
                        (
                            name,
                            expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args)),
                        )
                    })
                    .collect(),
            ),
            [name, remaining @ ..] => fields
                .iter()
                .find(|x| {
                    struct_field_names_equal(x.name(), name.as_ref(), self.config.case_sensitive)
                })
                .and_then(|field| {
                    let args = vec![expr, lit(field.name().to_string())];
                    let expr =
                        expr::Expr::ScalarFunction(ScalarFunction::new_udf(get_field(), args));
                    self.resolve_nested_field_wildcard(expr, field.data_type(), remaining)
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
