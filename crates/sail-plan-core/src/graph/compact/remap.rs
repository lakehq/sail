// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CaseExpression, CastExpression, Expression, ExpressionKind,
    FunctionCall, FunctionSyntax, GetStructField, GroupingSetExpression, InListExpression,
    LambdaExpression, LikeExpression, MultiAliasSyntax, SelectItem, SortOrderExpression,
    UpdateFields, WildcardOptions, WildcardReplaceColumn, WindowExpression, WindowFrame,
    WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::{ExpressionId, RelationId, SnapshotId, SourceId, SymbolId};
use crate::graph::origin::Origin;
use crate::graph::relation::{
    Aggregate, AggregateSlotMapping, Distinct, ExchangeDistribution, ExchangeRead, ExchangeWrite,
    Filter, Generate, Hint, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, LateralJoin,
    Limit, MonotonicId, NamedWindows, PivotSyntax, PivotValueSyntax, PlanIdScope, Project,
    PushedFilter, Relation, RelationExtension, RelationKind, Repartition, RepartitionKind, Sample,
    Scan, ScanRead, SchemaPivot, SeededRandom, SetOperation, SnapshotSelector, Sort, SourceSyntax,
    SparkPartitionId, SubqueryAlias, SurfaceRelationOp, TableSampleMethod, Tail, UnpivotSyntax,
    UnpivotValueSyntax, Values, WindowItem, WindowRelation, WithCtes, WithParameters,
    WithRelations,
};
use crate::rewrite::{remap_call_arguments, require_mapped_expression, require_mapped_relation};

#[derive(Clone, Copy)]
pub(crate) struct CompactRemapContext<'a> {
    pub(crate) expression_map: &'a [Option<ExpressionId>],
    pub(crate) relation_map: &'a [Option<RelationId>],
}

impl<'a> CompactRemapContext<'a> {
    pub(crate) fn remap_expression(self, expression: &Expression) -> PlanResult<Expression> {
        let origin = Origin::none();
        let kind = match &expression.kind {
            ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(*typed_value),
            ExpressionKind::Column(column) => ExpressionKind::Column(column.clone()),
            ExpressionKind::OuterReference { attribute } => ExpressionKind::OuterReference {
                attribute: *attribute,
            },
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => ExpressionKind::Unary {
                operator: *operator,
                expression: self.require_expression(*child, origin)?,
            },
            ExpressionKind::Binary {
                operator,
                left,
                right,
            } => ExpressionKind::Binary {
                operator: *operator,
                left: self.require_expression(*left, origin)?,
                right: self.require_expression(*right, origin)?,
            },
            ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
                expression: self.require_expression(cast.expression, origin)?,
                target_type: cast.target_type,
                naming: cast.naming,
                is_try: cast.is_try,
            }),
            ExpressionKind::Case(case) => ExpressionKind::Case(CaseExpression {
                operand: self.remap_optional_expression(case.operand)?,
                when_then: self.remap_case_branches(case.when_then.as_slice())?,
                else_expression: self.remap_optional_expression(case.else_expression)?,
            }),
            ExpressionKind::InList(in_list) => ExpressionKind::InList(InListExpression {
                expression: self.require_expression(in_list.expression, origin)?,
                list: self.remap_expression_list(in_list.list.as_slice())?,
                negated: in_list.negated,
            }),
            ExpressionKind::Like(like) => ExpressionKind::Like(LikeExpression {
                expression: self.require_expression(like.expression, origin)?,
                pattern: self.require_expression(like.pattern, origin)?,
                negated: like.negated,
                escape_char: like.escape_char,
                case_insensitive: like.case_insensitive,
                is_similar_to: like.is_similar_to,
            }),
            ExpressionKind::GetStructField(get) => ExpressionKind::GetStructField(GetStructField {
                expression: self.require_expression(get.expression, origin)?,
                field_index: get.field_index,
                field_name: get.field_name,
            }),
            ExpressionKind::ExtractValue { child, extraction } => ExpressionKind::ExtractValue {
                child: self.require_expression(*child, origin)?,
                extraction: self.require_expression(*extraction, origin)?,
            },
            ExpressionKind::UpdateFields(update) => ExpressionKind::UpdateFields(UpdateFields {
                struct_expression: self.require_expression(update.struct_expression, origin)?,
                field_path: update.field_path.clone(),
                value_expression: self.remap_optional_expression(update.value_expression)?,
            }),
            ExpressionKind::FunctionCall(call) => {
                let function = match &call.function {
                    Deferred::Ready(id) => Deferred::Ready(*id),
                    Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                        name: syntax.name.clone(),
                        inline_id: syntax.inline_id,
                        inline_is_aggregate: syntax.inline_is_aggregate,
                        is_distinct: syntax.is_distinct,
                        is_user_defined: syntax.is_user_defined,
                        is_internal: syntax.is_internal,
                        ignore_nulls: syntax.ignore_nulls,
                        filter: self.remap_optional_expression(syntax.filter)?,
                        order_by: self.remap_sort_orders(syntax.order_by.as_slice())?,
                        capabilities: syntax.capabilities,
                    }),
                };
                let arguments =
                    remap_call_arguments(call.arguments.as_slice(), self.expression_map, origin)?;
                ExpressionKind::FunctionCall(FunctionCall {
                    site: call.site,
                    function,
                    arguments,
                    argument_constants: call.argument_constants.clone(),
                    is_distinct: call.is_distinct,
                    ignore_nulls: call.ignore_nulls,
                    filter: self.remap_optional_expression(call.filter)?,
                    order_by: self.remap_sort_orders(call.order_by.as_slice())?,
                })
            }
            ExpressionKind::Window(window) => ExpressionKind::Window(WindowExpression {
                function: self.require_expression(window.function, origin)?,
                spec: self.remap_window_spec(&window.spec)?,
            }),
            ExpressionKind::Lambda(lambda) => ExpressionKind::Lambda(LambdaExpression {
                parameters: lambda.parameters.clone(),
                body: self.require_expression(lambda.body, origin)?,
            }),
            ExpressionKind::LambdaVariable { name, id } => ExpressionKind::LambdaVariable {
                name: name.clone(),
                id: *id,
            },
            ExpressionKind::GroupingSet(grouping) => {
                let remapped = match grouping {
                    GroupingSetExpression::Rollup(items) => {
                        GroupingSetExpression::Rollup(self.remap_expression_list(items.as_slice())?)
                    }
                    GroupingSetExpression::Cube(items) => {
                        GroupingSetExpression::Cube(self.remap_expression_list(items.as_slice())?)
                    }
                    GroupingSetExpression::GroupingSets(sets) => {
                        GroupingSetExpression::GroupingSets(
                            self.remap_grouping_sets(sets.as_slice())?,
                        )
                    }
                };
                ExpressionKind::GroupingSet(remapped)
            }
            ExpressionKind::ScalarSubquery { subquery } => ExpressionKind::ScalarSubquery {
                subquery: self.require_relation(*subquery, origin)?,
            },
            ExpressionKind::Exists { subquery, negated } => ExpressionKind::Exists {
                subquery: self.require_relation(*subquery, origin)?,
                negated: *negated,
            },
            ExpressionKind::InSubquery {
                expression: child,
                subquery,
                negated,
            } => ExpressionKind::InSubquery {
                expression: self.require_expression(*child, origin)?,
                subquery: self.require_relation(*subquery, origin)?,
                negated: *negated,
            },
            ExpressionKind::Wildcard { qualifier } => ExpressionKind::Wildcard {
                qualifier: qualifier.clone(),
            },
            ExpressionKind::TableArgument { relation } => ExpressionKind::TableArgument {
                relation: self.require_relation(*relation, origin)?,
            },
            ExpressionKind::ArgumentSlot(index) => ExpressionKind::ArgumentSlot(*index),
            ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
                expression: self.require_expression(alias.expression, origin)?,
                name: alias.name,
                metadata: alias.metadata.clone(),
            }),
            ExpressionKind::MultiAlias(alias) => ExpressionKind::MultiAlias(MultiAliasSyntax {
                expression: self.require_expression(alias.expression, origin)?,
                names: alias.names.clone(),
                metadata: alias.metadata.clone(),
            }),
            ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
                expression: self.require_expression(between.expression, origin)?,
                low: self.require_expression(between.low, origin)?,
                high: self.require_expression(between.high, origin)?,
                negated: between.negated,
            }),
            ExpressionKind::SubqueryRef {
                plan_id,
                kind,
                in_values,
                negated,
            } => ExpressionKind::SubqueryRef {
                plan_id: *plan_id,
                kind: *kind,
                in_values: self.remap_expression_list(in_values.as_slice())?,
                negated: *negated,
            },
            ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
                ExpressionKind::UnresolvedRegex {
                    pattern: *pattern,
                    plan_id: *plan_id,
                }
            }
            ExpressionKind::Placeholder { name } => ExpressionKind::Placeholder { name: *name },
            ExpressionKind::DefaultColumnValue => ExpressionKind::DefaultColumnValue,
            ExpressionKind::IdentifierClause { expression: child } => {
                ExpressionKind::IdentifierClause {
                    expression: self.require_expression(*child, origin)?,
                }
            }
            ExpressionKind::UnresolvedTemporal { kind, value } => {
                ExpressionKind::UnresolvedTemporal {
                    kind: *kind,
                    value: *value,
                }
            }
            ExpressionKind::SortOrder(order) => ExpressionKind::SortOrder(SortOrderExpression {
                expression: self.require_expression(order.expression, origin)?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            }),
        };
        Ok(Expression {
            kind,
            field: expression.field.clone(),
            properties: expression.properties,
            origin: expression.origin,
        })
    }

    pub(crate) fn remap_relation(self, relation: &Relation) -> PlanResult<Relation> {
        let kind = self.remap_relation_kind(&relation.kind)?;
        Ok(Relation {
            kind,
            schema: relation.schema.clone(),
            origin: relation.origin,
        })
    }

    fn require_expression(self, id: ExpressionId, origin: Origin) -> PlanResult<ExpressionId> {
        require_mapped_expression(self.expression_map, id, origin)
    }

    fn require_relation(self, id: RelationId, origin: Origin) -> PlanResult<RelationId> {
        require_mapped_relation(self.relation_map, id, origin)
    }

    fn remap_case_branches(
        self,
        branches: &[(ExpressionId, ExpressionId)],
    ) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
        let mut remapped = Vec::with_capacity(branches.len());
        for &(when_expression, then_expression) in branches {
            remapped.push((
                self.require_expression(when_expression, Origin::none())?,
                self.require_expression(then_expression, Origin::none())?,
            ));
        }
        Ok(remapped)
    }

    fn remap_grouping_sets(self, sets: &[Vec<ExpressionId>]) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut remapped = Vec::with_capacity(sets.len());
        for set in sets {
            remapped.push(self.remap_expression_list(set.as_slice())?);
        }
        Ok(remapped)
    }

    fn remap_wildcard_replaces(
        self,
        replaces: &[WildcardReplaceColumn],
    ) -> PlanResult<Vec<WildcardReplaceColumn>> {
        let mut remapped = Vec::with_capacity(replaces.len());
        for replace in replaces {
            remapped.push(WildcardReplaceColumn {
                expression: self.require_expression(replace.expression, Origin::none())?,
                column_name: replace.column_name,
                as_keyword: replace.as_keyword,
            });
        }
        Ok(remapped)
    }

    fn remap_pivot_values(self, values: &[PivotValueSyntax]) -> PlanResult<Vec<PivotValueSyntax>> {
        let mut remapped = Vec::with_capacity(values.len());
        for value in values {
            remapped.push(PivotValueSyntax {
                values: self.remap_expression_list(value.values.as_slice())?,
                alias: value.alias,
            });
        }
        Ok(remapped)
    }

    fn remap_unpivot_values(
        self,
        values: &[UnpivotValueSyntax],
    ) -> PlanResult<Vec<UnpivotValueSyntax>> {
        let mut remapped = Vec::with_capacity(values.len());
        for value in values {
            remapped.push(UnpivotValueSyntax {
                columns: self.remap_expression_list(value.columns.as_slice())?,
                alias: value.alias,
            });
        }
        Ok(remapped)
    }

    fn remap_join_keys(self, keys: &[JoinKeyPair]) -> PlanResult<Vec<JoinKeyPair>> {
        let mut remapped = Vec::with_capacity(keys.len());
        for pair in keys {
            remapped.push(JoinKeyPair {
                left: self.require_expression(pair.left, Origin::none())?,
                right: self.require_expression(pair.right, Origin::none())?,
                null_safe: pair.null_safe,
            });
        }
        Ok(remapped)
    }

    fn remap_window_items(self, items: &[WindowItem]) -> PlanResult<Vec<WindowItem>> {
        let mut remapped = Vec::with_capacity(items.len());
        for item in items {
            remapped.push(WindowItem {
                expression: self.require_expression(item.expression, Origin::none())?,
                alias: item.alias,
            });
        }
        Ok(remapped)
    }

    fn remap_value_rows(self, rows: &[Vec<ExpressionId>]) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut remapped = Vec::with_capacity(rows.len());
        for row in rows {
            remapped.push(self.remap_expression_list(row.as_slice())?);
        }
        Ok(remapped)
    }

    fn remap_cte_entries(
        self,
        ctes: &[(SymbolId, RelationId)],
    ) -> PlanResult<Vec<(SymbolId, RelationId)>> {
        let mut remapped = Vec::with_capacity(ctes.len());
        for &(name, relation) in ctes {
            remapped.push((name, self.require_relation(relation, Origin::none())?));
        }
        Ok(remapped)
    }

    fn remap_with_relation_entries(
        self,
        references: &[(Option<i64>, RelationId)],
    ) -> PlanResult<Vec<(Option<i64>, RelationId)>> {
        let mut remapped = Vec::with_capacity(references.len());
        for &(plan_id, relation) in references {
            remapped.push((plan_id, self.require_relation(relation, Origin::none())?));
        }
        Ok(remapped)
    }

    fn remap_named_parameter_entries(
        self,
        named: &[(SymbolId, ExpressionId)],
    ) -> PlanResult<Vec<(SymbolId, ExpressionId)>> {
        let mut remapped = Vec::with_capacity(named.len());
        for &(name, expression) in named {
            remapped.push((name, self.require_expression(expression, Origin::none())?));
        }
        Ok(remapped)
    }

    fn remap_named_window_entries(
        self,
        windows: &[(SymbolId, WindowSpec)],
    ) -> PlanResult<Vec<(SymbolId, WindowSpec)>> {
        let mut remapped = Vec::with_capacity(windows.len());
        for (name, spec) in windows {
            remapped.push((*name, self.remap_window_spec(spec)?));
        }
        Ok(remapped)
    }

    fn remap_optional_expression(
        self,
        expression: Option<ExpressionId>,
    ) -> PlanResult<Option<ExpressionId>> {
        match expression {
            Some(id) => Ok(Some(self.require_expression(id, Origin::none())?)),
            None => Ok(None),
        }
    }

    fn remap_aggregate_slot_mapping(
        self,
        mapping: &Option<AggregateSlotMapping>,
    ) -> PlanResult<Option<AggregateSlotMapping>> {
        match mapping {
            Some(mapping) => Ok(Some(AggregateSlotMapping {
                flat_group_expressions: self
                    .remap_expression_list(mapping.flat_group_expressions.as_slice())?,
                grouping_set_masks: mapping.grouping_set_masks.clone(),
                has_grouping_sets: mapping.has_grouping_sets,
                grouping_function_argument_slots: mapping.grouping_function_argument_slots.clone(),
                output_slots: mapping.output_slots.clone(),
            })),
            None => Ok(None),
        }
    }

    fn remap_expression_list(self, keys: &[ExpressionId]) -> PlanResult<Vec<ExpressionId>> {
        let mut remapped = Vec::with_capacity(keys.len());
        for &key in keys {
            remapped.push(self.require_expression(key, Origin::none())?);
        }
        Ok(remapped)
    }

    fn remap_relation_list(self, ids: &[RelationId]) -> PlanResult<Vec<RelationId>> {
        let mut remapped = Vec::with_capacity(ids.len());
        for &id in ids {
            remapped.push(self.require_relation(id, Origin::none())?);
        }
        Ok(remapped)
    }

    fn remap_sort_orders(
        self,
        orders: &[SortOrderExpression],
    ) -> PlanResult<Vec<SortOrderExpression>> {
        let mut remapped = Vec::with_capacity(orders.len());
        for order in orders {
            remapped.push(SortOrderExpression {
                expression: self.require_expression(order.expression, Origin::none())?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        }
        Ok(remapped)
    }

    fn remap_window_boundary(
        self,
        boundary: WindowFrameBoundary,
    ) -> PlanResult<WindowFrameBoundary> {
        match boundary {
            WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
            WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
            WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
            WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(
                self.require_expression(id, Origin::none())?,
            )),
            WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(
                self.require_expression(id, Origin::none())?,
            )),
            WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(
                self.require_expression(id, Origin::none())?,
            )),
        }
    }

    fn remap_window_spec(self, spec: &WindowSpec) -> PlanResult<WindowSpec> {
        match spec {
            WindowSpec::Named(symbol) => Ok(WindowSpec::Named(*symbol)),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                let frame = match frame {
                    Some(frame) => Some(WindowFrame {
                        kind: frame.kind,
                        lower: self.remap_window_boundary(frame.lower)?,
                        upper: self.remap_window_boundary(frame.upper)?,
                    }),
                    None => None,
                };
                Ok(WindowSpec::Inline {
                    cluster_by: self.remap_expression_list(cluster_by.as_slice())?,
                    partition_by: self.remap_expression_list(partition_by.as_slice())?,
                    order_by: self.remap_sort_orders(order_by.as_slice())?,
                    frame,
                })
            }
        }
    }

    fn remap_pushed_filters(self, filters: &[PushedFilter]) -> PlanResult<Vec<PushedFilter>> {
        let mut pushed = Vec::with_capacity(filters.len());
        for filter in filters {
            let mapped = self.require_expression(filter.expression, Origin::none())?;
            pushed.push(PushedFilter {
                expression: mapped,
                exact: filter.exact,
            });
        }
        Ok(pushed)
    }

    fn remap_wildcard_options(self, options: &WildcardOptions) -> PlanResult<WildcardOptions> {
        let replace_columns = match &options.replace_columns {
            Some(replaces) => Some(self.remap_wildcard_replaces(replaces.as_slice())?),
            None => None,
        };
        Ok(WildcardOptions {
            ilike_pattern: options.ilike_pattern,
            exclude_columns: options.exclude_columns.clone(),
            except_columns: options.except_columns.clone(),
            replace_columns,
            rename_columns: options.rename_columns.clone(),
        })
    }

    fn remap_select_item(self, item: &SelectItem) -> PlanResult<SelectItem> {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let mapped = self.require_expression(*expression, Origin::none())?;
                Ok(SelectItem::Expression {
                    expression: mapped,
                    alias: *alias,
                    metadata: metadata.clone(),
                })
            }
            SelectItem::Wildcard {
                qualifier,
                plan_id,
                options,
            } => Ok(SelectItem::Wildcard {
                qualifier: qualifier.clone(),
                plan_id: *plan_id,
                options: self.remap_wildcard_options(options)?,
            }),
            SelectItem::Regex { pattern, plan_id } => Ok(SelectItem::Regex {
                pattern: *pattern,
                plan_id: *plan_id,
            }),
        }
    }

    fn remap_select_items(self, items: &[SelectItem]) -> PlanResult<Vec<SelectItem>> {
        let mut remapped = Vec::with_capacity(items.len());
        for item in items {
            remapped.push(self.remap_select_item(item)?);
        }
        Ok(remapped)
    }

    fn remap_source_syntax(self, syntax: &SourceSyntax) -> PlanResult<SourceSyntax> {
        match syntax {
            SourceSyntax::NamedTable { name, options } => Ok(SourceSyntax::NamedTable {
                name: name.clone(),
                options: options.clone(),
            }),
            SourceSyntax::DataSource {
                format,
                schema,
                paths,
                options,
                predicates,
                is_streaming,
            } => Ok(SourceSyntax::DataSource {
                format: *format,
                schema: schema.clone(),
                paths: paths.clone(),
                options: options.clone(),
                predicates: self.remap_expression_list(predicates.as_slice())?,
                is_streaming: *is_streaming,
            }),
            SourceSyntax::TableFunction {
                name,
                arguments,
                options,
            } => Ok(SourceSyntax::TableFunction {
                name: name.clone(),
                arguments: remap_call_arguments(
                    arguments.as_slice(),
                    self.expression_map,
                    Origin::none(),
                )?,
                options: options.clone(),
            }),
            SourceSyntax::DynamicTable {
                name_expression,
                options,
            } => Ok(SourceSyntax::DynamicTable {
                name_expression: self.require_expression(*name_expression, Origin::none())?,
                options: options.clone(),
            }),
        }
    }

    fn remap_snapshot_selector(self, selector: &SnapshotSelector) -> PlanResult<SnapshotSelector> {
        match selector {
            SnapshotSelector::Latest => Ok(SnapshotSelector::Latest),
            SnapshotSelector::Version(version) => Ok(SnapshotSelector::Version(*version)),
            SnapshotSelector::VersionExpression(id) => Ok(SnapshotSelector::VersionExpression(
                self.require_expression(*id, Origin::none())?,
            )),
            SnapshotSelector::TimestampMicroseconds(timestamp) => {
                Ok(SnapshotSelector::TimestampMicroseconds(*timestamp))
            }
            SnapshotSelector::TimestampExpression(id) => Ok(SnapshotSelector::TimestampExpression(
                self.require_expression(*id, Origin::none())?,
            )),
            SnapshotSelector::BranchOrTag(symbol) => Ok(SnapshotSelector::BranchOrTag(*symbol)),
        }
    }

    fn remap_surface_op(self, op: &SurfaceRelationOp) -> PlanResult<SurfaceRelationOp> {
        let origin = Origin::none();
        match op {
            SurfaceRelationOp::ToDf {
                input,
                column_names,
            } => Ok(SurfaceRelationOp::ToDf {
                input: self.require_relation(*input, origin)?,
                column_names: column_names.clone(),
            }),
            SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
                Ok(SurfaceRelationOp::WithColumnsRenamed {
                    input: self.require_relation(*input, origin)?,
                    renames: renames.clone(),
                })
            }
            SurfaceRelationOp::Drop {
                input,
                columns,
                column_names,
            } => Ok(SurfaceRelationOp::Drop {
                input: self.require_relation(*input, origin)?,
                columns: self.remap_expression_list(columns.as_slice())?,
                column_names: column_names.clone(),
            }),
            SurfaceRelationOp::WithColumns { input, aliases } => {
                Ok(SurfaceRelationOp::WithColumns {
                    input: self.require_relation(*input, origin)?,
                    aliases: self.remap_expression_list(aliases.as_slice())?,
                })
            }
            SurfaceRelationOp::ToSchema {
                input,
                target_schema,
            } => Ok(SurfaceRelationOp::ToSchema {
                input: self.require_relation(*input, origin)?,
                target_schema: target_schema.clone(),
            }),
            SurfaceRelationOp::FillNa {
                input,
                columns,
                values,
            } => Ok(SurfaceRelationOp::FillNa {
                input: self.require_relation(*input, origin)?,
                columns: columns.clone(),
                values: self.remap_expression_list(values.as_slice())?,
            }),
            SurfaceRelationOp::DropNa {
                input,
                columns,
                min_non_nulls,
            } => Ok(SurfaceRelationOp::DropNa {
                input: self.require_relation(*input, origin)?,
                columns: columns.clone(),
                min_non_nulls: *min_non_nulls,
            }),
            SurfaceRelationOp::Replace {
                input,
                columns,
                replacements,
            } => Ok(SurfaceRelationOp::Replace {
                input: self.require_relation(*input, origin)?,
                columns: columns.clone(),
                replacements: replacements.clone(),
            }),
            SurfaceRelationOp::Pivot(pivot) => {
                let grouping = match &pivot.grouping {
                    Some(grouping) => Some(self.remap_expression_list(grouping.as_slice())?),
                    None => None,
                };
                Ok(SurfaceRelationOp::Pivot(PivotSyntax {
                    site: pivot.site,
                    input: self.require_relation(pivot.input, origin)?,
                    grouping,
                    aggregate: self.remap_expression_list(pivot.aggregate.as_slice())?,
                    columns: self.remap_expression_list(pivot.columns.as_slice())?,
                    values: self.remap_pivot_values(pivot.values.as_slice())?,
                    resolved: pivot.resolved.clone(),
                }))
            }
            SurfaceRelationOp::Unpivot(unpivot) => {
                let ids = match &unpivot.ids {
                    Some(ids) => Some(self.remap_expression_list(ids.as_slice())?),
                    None => None,
                };
                let values = match &unpivot.values {
                    Some(values) => Some(self.remap_unpivot_values(values.as_slice())?),
                    None => None,
                };
                Ok(SurfaceRelationOp::Unpivot(UnpivotSyntax {
                    input: self.require_relation(unpivot.input, origin)?,
                    ids,
                    values,
                    variable_column_name: unpivot.variable_column_name,
                    value_column_names: unpivot.value_column_names.clone(),
                    include_nulls: unpivot.include_nulls,
                }))
            }
            SurfaceRelationOp::TableSample {
                input,
                method,
                seed,
            } => {
                let method = match method {
                    TableSampleMethod::Percent(id) => {
                        TableSampleMethod::Percent(self.require_expression(*id, origin)?)
                    }
                    TableSampleMethod::Rows(id) => {
                        TableSampleMethod::Rows(self.require_expression(*id, origin)?)
                    }
                    TableSampleMethod::Bucket {
                        numerator,
                        denominator,
                    } => TableSampleMethod::Bucket {
                        numerator: *numerator,
                        denominator: *denominator,
                    },
                };
                Ok(SurfaceRelationOp::TableSample {
                    input: self.require_relation(*input, origin)?,
                    method,
                    seed: *seed,
                })
            }
            SurfaceRelationOp::StatSummary { input, statistics } => {
                Ok(SurfaceRelationOp::StatSummary {
                    input: self.require_relation(*input, origin)?,
                    statistics: statistics.clone(),
                })
            }
            SurfaceRelationOp::StatDescribe { input, columns } => {
                Ok(SurfaceRelationOp::StatDescribe {
                    input: self.require_relation(*input, origin)?,
                    columns: columns.clone(),
                })
            }
            SurfaceRelationOp::StatCrosstab {
                input,
                left_column,
                right_column,
            } => Ok(SurfaceRelationOp::StatCrosstab {
                input: self.require_relation(*input, origin)?,
                left_column: *left_column,
                right_column: *right_column,
            }),
            SurfaceRelationOp::StatCov {
                input,
                left_column,
                right_column,
            } => Ok(SurfaceRelationOp::StatCov {
                input: self.require_relation(*input, origin)?,
                left_column: *left_column,
                right_column: *right_column,
            }),
            SurfaceRelationOp::StatCorr {
                input,
                left_column,
                right_column,
                method,
            } => Ok(SurfaceRelationOp::StatCorr {
                input: self.require_relation(*input, origin)?,
                left_column: *left_column,
                right_column: *right_column,
                method: *method,
            }),
            SurfaceRelationOp::StatSampleBy {
                input,
                column,
                fractions,
                seed,
            } => Ok(SurfaceRelationOp::StatSampleBy {
                input: self.require_relation(*input, origin)?,
                column: self.require_expression(*column, origin)?,
                fractions: fractions.clone(),
                seed: *seed,
            }),
            SurfaceRelationOp::LateralView {
                input,
                function,
                arguments,
                table_alias,
                column_aliases,
                outer,
            } => {
                let input = match input {
                    Some(id) => Some(self.require_relation(*id, origin)?),
                    None => None,
                };
                Ok(SurfaceRelationOp::LateralView {
                    input,
                    function: function.clone(),
                    arguments: remap_call_arguments(
                        arguments.as_slice(),
                        self.expression_map,
                        origin,
                    )?,
                    table_alias: table_alias.clone(),
                    column_aliases: column_aliases.clone(),
                    outer: *outer,
                })
            }
            SurfaceRelationOp::Deduplicate {
                input,
                column_names,
                all_columns_as_keys,
                within_watermark,
            } => Ok(SurfaceRelationOp::Deduplicate {
                input: self.require_relation(*input, origin)?,
                column_names: column_names.clone(),
                all_columns_as_keys: *all_columns_as_keys,
                within_watermark: *within_watermark,
            }),
        }
    }

    fn remap_scan_source(
        self,
        source: &Deferred<SourceId, SourceSyntax>,
    ) -> PlanResult<Deferred<SourceId, SourceSyntax>> {
        match source {
            Deferred::Ready(id) => Ok(Deferred::Ready(*id)),
            Deferred::Pending(syntax) => Ok(Deferred::Pending(self.remap_source_syntax(syntax)?)),
        }
    }

    fn remap_scan_snapshot(
        self,
        snapshot: &Deferred<Option<SnapshotId>, SnapshotSelector>,
    ) -> PlanResult<Deferred<Option<SnapshotId>, SnapshotSelector>> {
        match snapshot {
            Deferred::Ready(id) => Ok(Deferred::Ready(*id)),
            Deferred::Pending(selector) => {
                Ok(Deferred::Pending(self.remap_snapshot_selector(selector)?))
            }
        }
    }

    fn remap_scan_read(self, read: &Deferred<ScanRead>) -> PlanResult<Deferred<ScanRead>> {
        match read {
            Deferred::Pending(_) => Ok(Deferred::pending()),
            Deferred::Ready(read) => {
                let pushed_filters = self.remap_pushed_filters(read.pushed_filters.as_slice())?;
                Ok(Deferred::Ready(ScanRead {
                    projection: read.projection.clone(),
                    pushed_filters,
                    partition_count: read.partition_count,
                }))
            }
        }
    }

    fn remap_join_condition(
        self,
        condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
        origin: Origin,
    ) -> PlanResult<Deferred<JoinCondition, JoinCriteriaSyntax>> {
        match condition {
            Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                Ok(Deferred::Pending(JoinCriteriaSyntax::Natural))
            }
            Deferred::Pending(JoinCriteriaSyntax::None) => {
                Ok(Deferred::Pending(JoinCriteriaSyntax::None))
            }
            Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                Ok(Deferred::Pending(JoinCriteriaSyntax::Using(names.clone())))
            }
            Deferred::Pending(JoinCriteriaSyntax::On(expression)) => Ok(Deferred::Pending(
                JoinCriteriaSyntax::On(self.require_expression(*expression, origin)?),
            )),
            Deferred::Ready(condition) => Ok(Deferred::Ready(JoinCondition {
                equi_keys: self.remap_join_keys(condition.equi_keys.as_slice())?,
                filter: self.remap_optional_expression(condition.filter)?,
                null_aware: condition.null_aware,
            })),
        }
    }

    fn remap_optional_expression_list(
        self,
        expressions: &Option<Vec<ExpressionId>>,
    ) -> PlanResult<Option<Vec<ExpressionId>>> {
        match expressions {
            Some(expressions) => Ok(Some(self.remap_expression_list(expressions.as_slice())?)),
            None => Ok(None),
        }
    }

    fn remap_repartition_kind(self, kind: &RepartitionKind) -> PlanResult<RepartitionKind> {
        match kind {
            RepartitionKind::RoundRobin => Ok(RepartitionKind::RoundRobin),
            RepartitionKind::Coalesce => Ok(RepartitionKind::Coalesce),
            RepartitionKind::Hash(expressions) => Ok(RepartitionKind::Hash(
                self.remap_expression_list(expressions.as_slice())?,
            )),
        }
    }

    fn remap_exchange_distribution(
        self,
        distribution: &ExchangeDistribution,
    ) -> PlanResult<ExchangeDistribution> {
        match distribution {
            ExchangeDistribution::Single => Ok(ExchangeDistribution::Single),
            ExchangeDistribution::RoundRobin { partitions } => {
                Ok(ExchangeDistribution::RoundRobin {
                    partitions: *partitions,
                })
            }
            ExchangeDistribution::Hash { keys, partitions } => {
                let keys = self.remap_expression_list(keys.as_slice())?;
                Ok(ExchangeDistribution::Hash {
                    keys,
                    partitions: *partitions,
                })
            }
        }
    }

    fn remap_relation_kind(self, kind: &RelationKind) -> PlanResult<RelationKind> {
        let origin = Origin::none();
        match kind {
            RelationKind::Scan(scan) => Ok(RelationKind::Scan(Scan {
                site: scan.site,
                source: self.remap_scan_source(&scan.source)?,
                snapshot: self.remap_scan_snapshot(&scan.snapshot)?,
                read: self.remap_scan_read(&scan.read)?,
            })),
            RelationKind::Project(project) => Ok(RelationKind::Project(Project {
                input: self.require_relation(project.input, origin)?,
                items: self.remap_select_items(project.items.as_slice())?,
            })),
            RelationKind::Filter(filter) => Ok(RelationKind::Filter(Filter {
                input: self.require_relation(filter.input, origin)?,
                predicate: self.require_expression(filter.predicate, origin)?,
            })),
            RelationKind::Join(join) => Ok(RelationKind::Join(Join {
                left: self.require_relation(join.left, origin)?,
                right: self.require_relation(join.right, origin)?,
                kind: join.kind,
                condition: self.remap_join_condition(&join.condition, origin)?,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            })),
            RelationKind::Aggregate(aggregate) => Ok(RelationKind::Aggregate(Aggregate {
                input: self.require_relation(aggregate.input, origin)?,
                grouping: self.remap_expression_list(aggregate.grouping.as_slice())?,
                aggregates: self.remap_expression_list(aggregate.aggregates.as_slice())?,
                aggregate_aliases: aggregate.aggregate_aliases.clone(),
                having: self.remap_optional_expression(aggregate.having)?,
                with_grouping_expressions: aggregate.with_grouping_expressions,
                mode: aggregate.mode,
                slot_mapping: self.remap_aggregate_slot_mapping(&aggregate.slot_mapping)?,
            })),
            RelationKind::Window(window) => Ok(RelationKind::Window(WindowRelation {
                input: self.require_relation(window.input, origin)?,
                items: self.remap_window_items(window.items.as_slice())?,
            })),
            RelationKind::Sort(sort) => Ok(RelationKind::Sort(Sort {
                input: self.require_relation(sort.input, origin)?,
                order: self.remap_sort_orders(sort.order.as_slice())?,
                is_global: sort.is_global,
                fetch: sort.fetch,
            })),
            RelationKind::Limit(limit) => Ok(RelationKind::Limit(Limit {
                input: self.require_relation(limit.input, origin)?,
                skip: self.remap_optional_expression(limit.skip)?,
                fetch: self.remap_optional_expression(limit.fetch)?,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            })),
            RelationKind::Distinct(distinct) => Ok(RelationKind::Distinct(Distinct {
                input: self.require_relation(distinct.input, origin)?,
                on_expressions: self.remap_optional_expression_list(&distinct.on_expressions)?,
            })),
            RelationKind::SetOperation(op) => Ok(RelationKind::SetOperation(SetOperation {
                left: self.require_relation(op.left, origin)?,
                right: self.require_relation(op.right, origin)?,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            })),
            RelationKind::Values(values) => Ok(RelationKind::Values(Values {
                rows: self.remap_value_rows(values.rows.as_slice())?,
            })),
            RelationKind::Range(range) => Ok(RelationKind::Range(*range)),
            RelationKind::LocalRelation(local) => Ok(RelationKind::LocalRelation(*local)),
            RelationKind::Empty(empty) => Ok(RelationKind::Empty(*empty)),
            RelationKind::Generate(generate) => Ok(RelationKind::Generate(Generate {
                input: self.require_relation(generate.input, origin)?,
                generator: self.require_expression(generate.generator, origin)?,
                outer: generate.outer,
                qualifier: generate.qualifier,
                column_names: generate.column_names.clone(),
            })),
            RelationKind::LateralJoin(join) => Ok(RelationKind::LateralJoin(LateralJoin {
                left: self.require_relation(join.left, origin)?,
                right: self.require_relation(join.right, origin)?,
                kind: join.kind,
                condition: self.remap_optional_expression(join.condition)?,
            })),
            RelationKind::Repartition(repartition) => Ok(RelationKind::Repartition(Repartition {
                input: self.require_relation(repartition.input, origin)?,
                kind: self.remap_repartition_kind(&repartition.kind)?,
                num_partitions: repartition.num_partitions,
            })),
            RelationKind::Sample(sample) => Ok(RelationKind::Sample(Sample {
                input: self.require_relation(sample.input, origin)?,
                lower_bound_bits: sample.lower_bound_bits,
                upper_bound_bits: sample.upper_bound_bits,
                with_replacement: sample.with_replacement,
                seed: sample.seed,
                deterministic_order: sample.deterministic_order,
            })),
            RelationKind::Tail(tail) => Ok(RelationKind::Tail(Tail {
                input: self.require_relation(tail.input, origin)?,
                limit: self.require_expression(tail.limit, origin)?,
                resolved_limit: tail.resolved_limit,
            })),
            RelationKind::MonotonicId(node) => Ok(RelationKind::MonotonicId(MonotonicId {
                input: self.require_relation(node.input, origin)?,
                column_name: node.column_name,
            })),
            RelationKind::SparkPartitionId(node) => {
                Ok(RelationKind::SparkPartitionId(SparkPartitionId {
                    input: self.require_relation(node.input, origin)?,
                    column_name: node.column_name,
                }))
            }
            RelationKind::SeededRandom(node) => Ok(RelationKind::SeededRandom(SeededRandom {
                input: self.require_relation(node.input, origin)?,
                column_name: node.column_name,
                seed: node.seed,
            })),
            RelationKind::SchemaPivot(node) => Ok(RelationKind::SchemaPivot(SchemaPivot {
                input: self.require_relation(node.input, origin)?,
                names: node.names.clone(),
                values: node.values.clone(),
            })),
            RelationKind::Extension(extension) => Ok(RelationKind::Extension(RelationExtension {
                site: extension.site,
                kind: extension.kind,
                payload_id: extension.payload_id,
                inputs: self.remap_relation_list(extension.inputs.as_slice())?,
                effect: extension.effect,
            })),
            RelationKind::ExchangeWrite(write) => Ok(RelationKind::ExchangeWrite(ExchangeWrite {
                input: self.require_relation(write.input, origin)?,
                distribution: self.remap_exchange_distribution(&write.distribution)?,
                mode: write.mode,
                placement: write.placement,
            })),
            RelationKind::ExchangeRead(read) => Ok(RelationKind::ExchangeRead(ExchangeRead {
                producer: self.require_relation(read.producer, origin)?,
                mode: read.mode,
            })),
            RelationKind::FragmentInput(input_id) => Ok(RelationKind::FragmentInput(*input_id)),
            RelationKind::SubqueryAlias(alias) => Ok(RelationKind::SubqueryAlias(SubqueryAlias {
                input: self.require_relation(alias.input, origin)?,
                alias: alias.alias,
                qualifier: alias.qualifier.clone(),
                columns: alias.columns.clone(),
            })),
            RelationKind::WithCtes(with_ctes) => Ok(RelationKind::WithCtes(WithCtes {
                input: self.require_relation(with_ctes.input, origin)?,
                recursive: with_ctes.recursive,
                ctes: self.remap_cte_entries(with_ctes.ctes.as_slice())?,
            })),
            RelationKind::WithRelations(with_relations) => {
                Ok(RelationKind::WithRelations(WithRelations {
                    root: self.require_relation(with_relations.root, origin)?,
                    references: self
                        .remap_with_relation_entries(with_relations.references.as_slice())?,
                }))
            }
            RelationKind::WithParameters(parameters) => {
                Ok(RelationKind::WithParameters(WithParameters {
                    input: self.require_relation(parameters.input, origin)?,
                    positional: self.remap_expression_list(parameters.positional.as_slice())?,
                    named: self.remap_named_parameter_entries(parameters.named.as_slice())?,
                }))
            }
            RelationKind::NamedWindows(windows) => Ok(RelationKind::NamedWindows(NamedWindows {
                input: self.require_relation(windows.input, origin)?,
                windows: self.remap_named_window_entries(windows.windows.as_slice())?,
            })),
            RelationKind::PlanIdScope(scope) => Ok(RelationKind::PlanIdScope(PlanIdScope {
                input: self.require_relation(scope.input, origin)?,
                plan_id: scope.plan_id,
            })),
            RelationKind::Hint(hint) => Ok(RelationKind::Hint(Hint {
                input: self.require_relation(hint.input, origin)?,
                name: hint.name,
                parameters: self.remap_expression_list(hint.parameters.as_slice())?,
            })),
            RelationKind::SurfaceOp(op) => Ok(RelationKind::SurfaceOp(self.remap_surface_op(op)?)),
        }
    }
}
