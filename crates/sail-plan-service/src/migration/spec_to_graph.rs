// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::context::PlanContext;
use sail_plan_core::graph::data_type::{DataType, Field, IntervalUnit, TimeUnit, TimestampZone};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{
    AliasSyntax, BetweenSyntax, BinaryOperator, CallArgument, CastExpression, CastNaming,
    ColumnReference, Expression, ExpressionKind, FunctionCall, FunctionSyntax, SelectItem,
    UnaryOperator, UnresolvedColumn,
};
use sail_plan_core::graph::id::{DataTypeId, ExpressionId, RelationId, SymbolId};
use sail_plan_core::graph::metadata::{Metadata, MetadataEntry};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{
    Empty, Filter, Project, Relation, RelationKind, Scan, SnapshotSelector, SourceOption,
    SourceSyntax, SubqueryAlias,
};
use sail_plan_core::graph::value::{TypedValue, Value};

use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};

/// Lowers a `sail_common::spec::Plan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn spec_plan_to_graph(
    plan: &spec::Plan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    match plan {
        spec::Plan::Query(query) => spec_query_to_graph(query, context),
        spec::Plan::Command(command) => Err(PlanServiceError::Unsupported(format!(
            "command node {:?} is not yet supported",
            std::mem::discriminant(&command.node)
        ))),
    }
}

/// Lowers a `sail_common::spec::QueryPlan` into a raw `PlanGraph` and diagnostic `OriginMap`.
pub fn spec_query_to_graph(
    query: &spec::QueryPlan,
    context: PlanContext,
) -> PlanServiceResult<(PlanGraph, OriginMap)> {
    let mut lowerer = SpecLowerer {
        graph: PlanGraph::from_empty(context, false, Origin::none()),
        origins: OriginMap::new(),
    };
    let root = lowerer.lower_query(query)?;
    lowerer
        .graph
        .select_relation_root(root)
        .map_err(|error| PlanServiceError::from_plan_error(error, &lowerer.origins))?;
    Ok((lowerer.graph, lowerer.origins))
}

struct SpecLowerer {
    graph: PlanGraph,
    origins: OriginMap,
}

impl SpecLowerer {
    fn intern(&mut self, value: &str) -> PlanServiceResult<SymbolId> {
        self.graph
            .intern_symbol(value)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn add_type(&mut self, data_type: DataType) -> PlanServiceResult<DataTypeId> {
        self.graph
            .add_data_type(data_type)
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn lower_query(&mut self, query: &spec::QueryPlan) -> PlanServiceResult<RelationId> {
        let plan_id = query.plan_id;
        match &query.node {
            spec::QueryNode::Read {
                read_type,
                is_streaming,
            } => {
                if *is_streaming {
                    return Err(PlanServiceError::Unsupported(
                        "streaming reads are not yet supported".to_string(),
                    ));
                }
                let origin = self.origins.record("Read", plan_id);
                let (syntax, selector) = match read_type {
                    spec::ReadType::NamedTable(table) => {
                        if table.sample.is_some() {
                            return Err(PlanServiceError::Unsupported(
                                "table sampling is not yet supported".to_string(),
                            ));
                        }
                        if table.temporal.is_some() {
                            return Err(PlanServiceError::Unsupported(
                                "time travel queries are not yet supported".to_string(),
                            ));
                        }
                        let mut name = Vec::with_capacity(table.name.parts().len());
                        for part in table.name.parts() {
                            name.push(self.intern(part.as_ref())?);
                        }
                        let mut options = Vec::with_capacity(table.options.len());
                        for (key, value) in &table.options {
                            options.push(SourceOption {
                                key: self.intern(key)?,
                                value: self.intern(value)?,
                            });
                        }
                        (
                            SourceSyntax::NamedTable { name, options },
                            SnapshotSelector::Latest,
                        )
                    }
                    spec::ReadType::DataSource(source) => {
                        if source.schema.is_some() {
                            return Err(PlanServiceError::Unsupported(
                                "explicit user-supplied data source schema is not yet supported"
                                    .to_string(),
                            ));
                        }
                        if !source.predicates.is_empty() {
                            return Err(PlanServiceError::Unsupported(
                                "data source predicates are not yet supported".to_string(),
                            ));
                        }
                        let format = match &source.format {
                            Some(format) => Some(self.intern(format)?),
                            None => None,
                        };
                        let mut paths = Vec::with_capacity(source.paths.len());
                        for path in &source.paths {
                            paths.push(self.intern(path)?);
                        }
                        let mut options = Vec::with_capacity(source.options.len());
                        for (key, value) in &source.options {
                            options.push(SourceOption {
                                key: self.intern(key)?,
                                value: self.intern(value)?,
                            });
                        }
                        (
                            SourceSyntax::DataSource {
                                format,
                                paths,
                                options,
                            },
                            SnapshotSelector::Latest,
                        )
                    }
                    spec::ReadType::Udtf(_) => {
                        return Err(PlanServiceError::Unsupported(
                            "table functions (UDTF) are not yet supported".to_string(),
                        ));
                    }
                    spec::ReadType::DynamicTable(_) => {
                        return Err(PlanServiceError::Unsupported(
                            "dynamic table identifiers are not yet supported".to_string(),
                        ));
                    }
                };
                let site = self
                    .graph
                    .allocate_site_id()
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))?;
                let relation = Relation::new(
                    RelationKind::Scan(Scan {
                        site,
                        source: Deferred::Pending(syntax),
                        snapshot: Deferred::Pending(selector),
                        read: Deferred::pending(),
                    }),
                    origin,
                );
                self.graph
                    .append_relation_detached(relation)
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::Project { input, expressions } => {
                let origin = self.origins.record("Project", plan_id);
                let input_id = match input {
                    Some(child) => self.lower_query(child)?,
                    None => {
                        let empty_origin = self.origins.record("OneRowEmpty", plan_id);
                        self.graph
                            .append_relation_detached(Relation::new(
                                RelationKind::Empty(Empty {
                                    produce_one_row: true,
                                }),
                                empty_origin,
                            ))
                            .map_err(|error| {
                                PlanServiceError::from_plan_error(error, &self.origins)
                            })?
                    }
                };
                let mut items = Vec::with_capacity(expressions.len());
                for expression in expressions {
                    items.push(self.lower_select_item(expression, plan_id)?);
                }
                self.graph
                    .append_relation_detached(Relation::new(
                        RelationKind::Project(Project {
                            input: input_id,
                            items,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::Filter { input, condition } => {
                let origin = self.origins.record("Filter", plan_id);
                let input_id = self.lower_query(input)?;
                let predicate = self.lower_expression(condition, plan_id)?;
                self.graph
                    .append_relation_detached(Relation::new(
                        RelationKind::Filter(Filter {
                            input: input_id,
                            predicate,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::SubqueryAlias {
                input,
                alias,
                qualifier,
            } => {
                if !qualifier.is_empty() {
                    return Err(PlanServiceError::Unsupported(
                        "multi-part subquery alias qualifiers are not yet supported".to_string(),
                    ));
                }
                let origin = self
                    .origins
                    .record(format!("SubqueryAlias({})", alias.as_ref()), plan_id);
                let input_id = self.lower_query(input)?;
                let alias_symbol = self.intern(alias.as_ref())?;
                self.graph
                    .append_relation_detached(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: input_id,
                            alias: alias_symbol,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::TableAlias {
                input,
                name,
                columns,
            } => {
                if !columns.is_empty() {
                    return Err(PlanServiceError::Unsupported(
                        "table alias column list is not yet supported".to_string(),
                    ));
                }
                let origin = self
                    .origins
                    .record(format!("TableAlias({})", name.as_ref()), plan_id);
                let input_id = self.lower_query(input)?;
                let alias_symbol = self.intern(name.as_ref())?;
                self.graph
                    .append_relation_detached(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: input_id,
                            alias: alias_symbol,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::Empty { produce_one_row } => {
                let origin = self.origins.record("Empty", plan_id);
                self.graph
                    .append_relation_detached(Relation::new(
                        RelationKind::Empty(Empty {
                            produce_one_row: *produce_one_row,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::QueryNode::WithRelations { root, references } if references.is_empty() => {
                self.lower_query(root)
            }
            spec::QueryNode::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } if positional_arguments.is_empty() && named_arguments.is_empty() => {
                self.lower_query(input)
            }
            other => Err(PlanServiceError::Unsupported(format!(
                "query node {:?} is not yet supported",
                std::mem::discriminant(other)
            ))),
        }
    }

    fn lower_select_item(
        &mut self,
        expression: &spec::Expr,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<SelectItem> {
        match expression {
            spec::Expr::UnresolvedStar {
                target,
                plan_id: star_plan_id,
                wildcard_options,
            } => {
                if star_plan_id.is_some()
                    || wildcard_options.ilike_pattern.is_some()
                    || wildcard_options.exclude_columns.is_some()
                    || wildcard_options.except_columns.is_some()
                    || wildcard_options.replace_columns.is_some()
                    || wildcard_options.rename_columns.is_some()
                {
                    return Err(PlanServiceError::Unsupported(
                        "wildcard options or plan_id star are not yet supported".to_string(),
                    ));
                }
                let mut qualifier = Vec::new();
                if let Some(target) = target {
                    for part in target.parts() {
                        qualifier.push(self.intern(part.as_ref())?);
                    }
                }
                Ok(SelectItem::Wildcard { qualifier })
            }
            other => {
                let expression_id = self.lower_expression(other, plan_id)?;
                Ok(SelectItem::Expression {
                    expr: expression_id,
                    alias: None,
                    metadata: None,
                })
            }
        }
    }

    fn lower_expression(
        &mut self,
        expression: &spec::Expr,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        match expression {
            spec::Expr::Literal(literal) => self.lower_literal(literal, plan_id),
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: attribute_plan_id,
                is_metadata_column,
            } => {
                let parts = name.parts();
                let Some((column_name, qualifiers)) = parts.split_last() else {
                    return Err(PlanServiceError::InvalidInput(
                        "empty unresolved attribute name".to_string(),
                    ));
                };
                let origin = self
                    .origins
                    .record(format!("Column({})", column_name.as_ref()), plan_id);
                let mut qualifier = Vec::with_capacity(qualifiers.len());
                for part in qualifiers {
                    qualifier.push(self.intern(part.as_ref())?);
                }
                let name_symbol = self.intern(column_name.as_ref())?;
                self.graph
                    .append_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier,
                            name: name_symbol,
                            plan_id: *attribute_plan_id,
                            is_metadata_column: *is_metadata_column,
                        })),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::Expr::Alias {
                expr: inner,
                name,
                metadata,
            } => {
                if name.len() != 1 {
                    return Err(PlanServiceError::Unsupported(
                        "multi-alias expressions are not yet supported".to_string(),
                    ));
                }
                let alias_name = name[0].as_ref();
                let origin = self.origins.record(format!("Alias({alias_name})"), plan_id);
                let inner_id = self.lower_expression(inner, plan_id)?;
                let name_symbol = self.intern(alias_name)?;
                let metadata = match metadata {
                    Some(pairs) => {
                        let mut entries = Vec::with_capacity(pairs.len());
                        for (key, value) in pairs {
                            entries.push(MetadataEntry {
                                key: self.intern(key)?,
                                value: self.intern(value)?,
                            });
                        }
                        Some(Metadata { entries })
                    }
                    None => None,
                };
                self.graph
                    .append_expression(Expression::new(
                        ExpressionKind::Alias(AliasSyntax {
                            expr: inner_id,
                            name: name_symbol,
                            metadata,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::Expr::Cast {
                expr: inner,
                cast_to_type,
                naming,
                is_try,
            } => {
                let origin = self.origins.record("Cast", plan_id);
                let inner_id = self.lower_expression(inner, plan_id)?;
                let target_type = self.lower_data_type(cast_to_type)?;
                let naming = match naming {
                    spec::CastNaming::Cast => CastNaming::Cast,
                    spec::CastNaming::SqlProjectionItem => CastNaming::SqlProjectionItem,
                    spec::CastNaming::DataFrameProjectionItem => {
                        CastNaming::DataFrameProjectionItem
                    }
                };
                self.graph
                    .append_expression(Expression::new(
                        ExpressionKind::Cast(CastExpression {
                            expr: inner_id,
                            target_type,
                            naming,
                            is_try: *is_try,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::Expr::IsNull(inner) | spec::Expr::IsUnknown(inner) => {
                self.lower_unary(UnaryOperator::IsNull, inner, "IsNull", plan_id)
            }
            spec::Expr::IsNotNull(inner) | spec::Expr::IsNotUnknown(inner) => {
                self.lower_unary(UnaryOperator::IsNotNull, inner, "IsNotNull", plan_id)
            }
            spec::Expr::IsTrue(inner) => {
                self.lower_unary(UnaryOperator::IsTrue, inner, "IsTrue", plan_id)
            }
            spec::Expr::IsNotTrue(inner) => {
                self.lower_unary(UnaryOperator::IsNotTrue, inner, "IsNotTrue", plan_id)
            }
            spec::Expr::IsFalse(inner) => {
                self.lower_unary(UnaryOperator::IsFalse, inner, "IsFalse", plan_id)
            }
            spec::Expr::IsNotFalse(inner) => {
                self.lower_unary(UnaryOperator::IsNotFalse, inner, "IsNotFalse", plan_id)
            }
            spec::Expr::IsDistinctFrom { left, right } => self.lower_binary(
                BinaryOperator::IsDistinctFrom,
                left,
                right,
                "IsDistinctFrom",
                plan_id,
            ),
            spec::Expr::IsNotDistinctFrom { left, right } => self.lower_binary(
                BinaryOperator::IsNotDistinctFrom,
                left,
                right,
                "IsNotDistinctFrom",
                plan_id,
            ),
            spec::Expr::Between {
                expr: inner,
                negated,
                low,
                high,
            } => {
                let origin = self.origins.record("Between", plan_id);
                let expression_id = self.lower_expression(inner, plan_id)?;
                let low_id = self.lower_expression(low, plan_id)?;
                let high_id = self.lower_expression(high, plan_id)?;
                self.graph
                    .append_expression(Expression::new(
                        ExpressionKind::Between(BetweenSyntax {
                            expr: expression_id,
                            low: low_id,
                            high: high_id,
                            negated: *negated,
                        }),
                        origin,
                    ))
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            }
            spec::Expr::UnresolvedFunction(function) => {
                self.lower_unresolved_function(function, plan_id)
            }
            other => Err(PlanServiceError::Unsupported(format!(
                "expression {:?} is not yet supported",
                std::mem::discriminant(other)
            ))),
        }
    }

    fn lower_unary(
        &mut self,
        operator: UnaryOperator,
        inner: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let child = self.lower_expression(inner, plan_id)?;
        self.graph
            .append_expression(Expression::new(
                ExpressionKind::Unary {
                    op: operator,
                    expr: child,
                },
                origin,
            ))
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn lower_binary(
        &mut self,
        operator: BinaryOperator,
        left: &spec::Expr,
        right: &spec::Expr,
        label: &str,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record(label, plan_id);
        let left = self.lower_expression(left, plan_id)?;
        let right = self.lower_expression(right, plan_id)?;
        self.graph
            .append_expression(Expression::new(
                ExpressionKind::Binary {
                    op: operator,
                    left,
                    right,
                },
                origin,
            ))
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn lower_unresolved_function(
        &mut self,
        function: &spec::UnresolvedFunction,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        if function.filter.is_some()
            || function.order_by.is_some()
            || function.ignore_nulls.is_some()
            || !function.named_arguments.is_empty()
        {
            return Err(PlanServiceError::Unsupported(
                "function filter/order/ignore_nulls/named_arguments are not yet supported"
                    .to_string(),
            ));
        }

        // Map Spark/SQL operator function names directly to core unary/binary operators.
        if !function.is_distinct && function.function_name.parts().len() == 1 {
            let raw_name = function.function_name.parts()[0].as_ref();
            let lower_name = raw_name.to_ascii_lowercase();
            match (lower_name.as_str(), function.arguments.as_slice()) {
                ("not" | "!", [argument]) => {
                    return self.lower_unary(UnaryOperator::Not, argument, "Not", plan_id);
                }
                ("-", [argument]) => {
                    return self.lower_unary(UnaryOperator::Negate, argument, "Negate", plan_id);
                }
                ("+", [argument]) => {
                    return self.lower_expression(argument, plan_id);
                }
                ("isnull", [argument]) => {
                    return self.lower_unary(UnaryOperator::IsNull, argument, "IsNull", plan_id);
                }
                ("isnotnull", [argument]) => {
                    return self.lower_unary(
                        UnaryOperator::IsNotNull,
                        argument,
                        "IsNotNull",
                        plan_id,
                    );
                }
                ("=" | "==", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Eq, lhs, rhs, "Eq", plan_id);
                }
                ("!=" | "<>", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::NotEq, lhs, rhs, "NotEq", plan_id);
                }
                ("<", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Lt, lhs, rhs, "Lt", plan_id);
                }
                ("<=", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::LtEq, lhs, rhs, "LtEq", plan_id);
                }
                (">", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Gt, lhs, rhs, "Gt", plan_id);
                }
                (">=", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::GtEq, lhs, rhs, "GtEq", plan_id);
                }
                ("<=>", [lhs, rhs]) => {
                    return self.lower_binary(
                        BinaryOperator::IsNotDistinctFrom,
                        lhs,
                        rhs,
                        "IsNotDistinctFrom",
                        plan_id,
                    );
                }
                ("and" | "&&", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::And, lhs, rhs, "And", plan_id);
                }
                ("or" | "||", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Or, lhs, rhs, "Or", plan_id);
                }
                ("+", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Add, lhs, rhs, "Add", plan_id);
                }
                ("-", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Sub, lhs, rhs, "Sub", plan_id);
                }
                ("*", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Mul, lhs, rhs, "Mul", plan_id);
                }
                ("/", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Div, lhs, rhs, "Div", plan_id);
                }
                ("%" | "mod", [lhs, rhs]) => {
                    return self.lower_binary(BinaryOperator::Mod, lhs, rhs, "Mod", plan_id);
                }
                _ => {}
            }
        }

        let function_label = function
            .function_name
            .parts()
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>()
            .join(".");
        let origin = self
            .origins
            .record(format!("Function({function_label})"), plan_id);
        let mut name = Vec::with_capacity(function.function_name.parts().len());
        for part in function.function_name.parts() {
            name.push(self.intern(part.as_ref())?);
        }
        let mut arguments = Vec::with_capacity(function.arguments.len());
        for argument in &function.arguments {
            let expression_id = self.lower_expression(argument, plan_id)?;
            arguments.push(CallArgument {
                name: None,
                expr: expression_id,
            });
        }
        let site = self
            .graph
            .allocate_site_id()
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))?;
        self.graph
            .append_expression(Expression::new(
                ExpressionKind::FunctionCall(FunctionCall {
                    site,
                    function: Deferred::Pending(FunctionSyntax {
                        name,
                        is_distinct: function.is_distinct,
                    }),
                    arguments,
                }),
                origin,
            ))
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn lower_literal(
        &mut self,
        literal: &spec::Literal,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record("Literal", plan_id);
        let (data_type, value): (DataType, Option<Value>) = match literal {
            spec::Literal::Null => (DataType::Null, None),
            spec::Literal::Boolean { value } => (DataType::Boolean, value.map(Value::Boolean)),
            spec::Literal::Int8 { value } => (DataType::Int8, value.map(Value::Int8)),
            spec::Literal::Int16 { value } => (DataType::Int16, value.map(Value::Int16)),
            spec::Literal::Int32 { value } => (DataType::Int32, value.map(Value::Int32)),
            spec::Literal::Int64 { value } => (DataType::Int64, value.map(Value::Int64)),
            spec::Literal::UInt8 { value } => (DataType::UInt8, value.map(Value::UInt8)),
            spec::Literal::UInt16 { value } => (DataType::UInt16, value.map(Value::UInt16)),
            spec::Literal::UInt32 { value } => (DataType::UInt32, value.map(Value::UInt32)),
            spec::Literal::UInt64 { value } => (DataType::UInt64, value.map(Value::UInt64)),
            spec::Literal::Float16 { value } => (
                DataType::Float16,
                value.map(|number| Value::Float16Bits(number.to_bits())),
            ),
            spec::Literal::Float32 { value } => (
                DataType::Float32,
                value.map(|number| Value::Float32Bits(number.to_bits())),
            ),
            spec::Literal::Float64 { value } => (
                DataType::Float64,
                value.map(|number| Value::Float64Bits(number.to_bits())),
            ),
            spec::Literal::Decimal128 {
                precision,
                scale,
                value,
            } => (
                DataType::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                },
                value.map(Value::Decimal128),
            ),
            spec::Literal::Utf8 { value } => {
                let value = match value {
                    Some(text) => Some(Value::Utf8(self.intern(text)?)),
                    None => None,
                };
                (DataType::Utf8, value)
            }
            spec::Literal::LargeUtf8 { value } => {
                let value = match value {
                    Some(text) => Some(Value::Utf8(self.intern(text)?)),
                    None => None,
                };
                (DataType::LargeUtf8, value)
            }
            spec::Literal::Utf8View { value } => {
                let value = match value {
                    Some(text) => Some(Value::Utf8(self.intern(text)?)),
                    None => None,
                };
                (DataType::Utf8View, value)
            }
            spec::Literal::Binary { value } => (DataType::Binary, value.clone().map(Value::Binary)),
            spec::Literal::LargeBinary { value } => {
                (DataType::LargeBinary, value.clone().map(Value::Binary))
            }
            spec::Literal::BinaryView { value } => {
                (DataType::BinaryView, value.clone().map(Value::Binary))
            }
            spec::Literal::Date32 { days } => (DataType::Date32, days.map(Value::Date32)),
            spec::Literal::Date64 { milliseconds } => {
                (DataType::Date64, milliseconds.map(Value::Date64))
            }
            spec::Literal::TimestampSecond {
                seconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Second,
                    zone: map_timestamp_type(timestamp_type),
                },
                seconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMillisecond {
                milliseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Millisecond,
                    zone: map_timestamp_type(timestamp_type),
                },
                milliseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMicrosecond {
                microseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: map_timestamp_type(timestamp_type),
                },
                microseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampNanosecond {
                nanoseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Nanosecond,
                    zone: map_timestamp_type(timestamp_type),
                },
                nanoseconds.map(Value::Timestamp),
            ),
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "literal {other:?} is not yet supported"
                )));
            }
        };
        let data_type = self.add_type(data_type)?;
        let value = match value {
            Some(value) => Some(
                self.graph
                    .add_value(value)
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))?,
            ),
            None => None,
        };
        self.graph
            .append_expression(Expression::new(
                ExpressionKind::Literal(TypedValue { data_type, value }),
                origin,
            ))
            .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
    }

    fn lower_data_type(&mut self, data_type: &spec::DataType) -> PlanServiceResult<DataTypeId> {
        let data_type = match data_type {
            spec::DataType::Null => DataType::Null,
            spec::DataType::Boolean => DataType::Boolean,
            spec::DataType::Int8 => DataType::Int8,
            spec::DataType::Int16 => DataType::Int16,
            spec::DataType::Int32 => DataType::Int32,
            spec::DataType::Int64 => DataType::Int64,
            spec::DataType::UInt8 => DataType::UInt8,
            spec::DataType::UInt16 => DataType::UInt16,
            spec::DataType::UInt32 => DataType::UInt32,
            spec::DataType::UInt64 => DataType::UInt64,
            spec::DataType::Float16 => DataType::Float16,
            spec::DataType::Float32 => DataType::Float32,
            spec::DataType::Float64 => DataType::Float64,
            spec::DataType::Decimal128 { precision, scale } => DataType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            spec::DataType::Decimal256 { precision, scale } => DataType::Decimal256 {
                precision: *precision,
                scale: *scale,
            },
            spec::DataType::Utf8 => DataType::Utf8,
            spec::DataType::LargeUtf8 => DataType::LargeUtf8,
            spec::DataType::Utf8View => DataType::Utf8View,
            spec::DataType::Binary => DataType::Binary,
            spec::DataType::LargeBinary => DataType::LargeBinary,
            spec::DataType::BinaryView => DataType::BinaryView,
            spec::DataType::FixedSizeBinary { size } => DataType::FixedSizeBinary { size: *size },
            spec::DataType::Date32 => DataType::Date32,
            spec::DataType::Date64 => DataType::Date64,
            spec::DataType::Time32 { time_unit } => DataType::Time32 {
                unit: map_time_unit(*time_unit),
            },
            spec::DataType::Time64 { time_unit } => DataType::Time64 {
                unit: map_time_unit(*time_unit),
            },
            spec::DataType::Timestamp {
                time_unit,
                timestamp_type,
            } => DataType::Timestamp {
                unit: map_time_unit(*time_unit),
                zone: map_timestamp_type(timestamp_type),
            },
            spec::DataType::Duration { time_unit } => DataType::Duration {
                unit: map_time_unit(*time_unit),
            },
            spec::DataType::Interval { interval_unit, .. } => DataType::Interval {
                unit: match interval_unit {
                    spec::IntervalUnit::YearMonth => IntervalUnit::YearMonth,
                    spec::IntervalUnit::DayTime => IntervalUnit::DayTime,
                    spec::IntervalUnit::MonthDayNano => IntervalUnit::MonthDayNano,
                },
            },
            spec::DataType::List {
                data_type,
                nullable,
            } => {
                let item_name = self.intern(spec::SAIL_LIST_FIELD_NAME)?;
                let item_type = self.lower_data_type(data_type)?;
                DataType::List {
                    item: Field::new(item_name, item_type, *nullable),
                }
            }
            spec::DataType::Struct { fields } => {
                let mut converted_fields = Vec::with_capacity(fields.len());
                for field in fields.iter() {
                    let field_name = self.intern(&field.name)?;
                    let field_type = self.lower_data_type(&field.data_type)?;
                    let mut entries = Vec::with_capacity(field.metadata.len());
                    for (key, value) in &field.metadata {
                        entries.push(MetadataEntry {
                            key: self.intern(key)?,
                            value: self.intern(value)?,
                        });
                    }
                    converted_fields.push(
                        Field::new(field_name, field_type, field.nullable)
                            .with_metadata(Metadata { entries }),
                    );
                }
                DataType::Struct {
                    fields: converted_fields,
                }
            }
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "data type {other:?} is not yet supported"
                )));
            }
        };
        self.add_type(data_type)
    }
}

fn map_time_unit(unit: spec::TimeUnit) -> TimeUnit {
    match unit {
        spec::TimeUnit::Second => TimeUnit::Second,
        spec::TimeUnit::Millisecond => TimeUnit::Millisecond,
        spec::TimeUnit::Microsecond => TimeUnit::Microsecond,
        spec::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}

fn map_timestamp_type(timestamp_type: &spec::TimestampType) -> TimestampZone {
    match timestamp_type {
        spec::TimestampType::Configured | spec::TimestampType::WithLocalTimeZone => {
            TimestampZone::Local
        }
        spec::TimestampType::WithoutTimeZone => TimestampZone::None,
    }
}
