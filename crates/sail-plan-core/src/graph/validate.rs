// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::command::{
    Command, CommandKind, DmlAssignment, DmlCommand, MergeActionKind, MergeClause, ScopedDmlExpr,
};
use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, Schema, TimestampZone, UnionField,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    CallArgument, ColumnReference, Expression, ExpressionKind, GroupingSetExpr, LambdaParam,
    SelectItem, SortOrderExpr, WildcardOptions, WildcardReplaceColumn, WindowFrame,
    WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::{AttributeId, ExpressionId, RelationId, SymbolId, ValueId};
use crate::graph::metadata::Metadata;
use crate::graph::relation::{
    JoinCriteriaSyntax, PivotValueSyntax, PushedFilter, Relation, RelationKind, SampleFraction,
    SnapshotSelector, SourceOption, SourceSyntax, SurfaceRelationOp, TableSampleMethod,
    UnpivotValueSyntax, ValueReplacement, WindowItem,
};
use crate::graph::resources::{FunctionDefinition, SnapshotDefinition, SourceDefinition};
use crate::graph::value::{TypedValue, Value};
use crate::graph::{PlanGraph, PlanRoot};

impl PlanGraph {
    /// Checks storage invariants: root, representation bounds, checked indices, and strict topological rank.
    pub fn is_valid_storage(&self) -> bool {
        let limit = u32::MAX as usize;
        if self.data_types.len() > limit
            || self.values.len() > limit
            || self.expressions.len() > limit
            || self.relations.len() > limit
            || self.commands.len() > limit
        {
            return false;
        }
        if !self.is_valid_root() {
            return false;
        }
        self.are_all_data_types_valid()
            && self.are_all_values_valid()
            && self.are_all_sources_valid()
            && self.are_all_snapshots_valid()
            && self.are_all_functions_valid()
            && self.are_all_expressions_valid()
            && self.are_all_relations_valid()
            && self.are_all_commands_valid()
    }

    pub fn is_valid_metadata(&self, metadata: &Metadata) -> bool {
        for entry in &metadata.entries {
            if !self.symbols.contains(entry.key) || !self.symbols.contains(entry.value) {
                return false;
            }
        }
        true
    }

    pub fn is_valid_field(&self, field: &Field, max_type_rank: usize) -> bool {
        self.symbols.contains(field.name)
            && (field.data_type.0 as usize) < max_type_rank
            && self.is_valid_metadata(&field.metadata)
    }

    pub fn is_valid_schema(&self, schema: &Schema) -> bool {
        self.is_valid_metadata(&schema.metadata)
            && self.are_fields_valid(schema.fields.as_slice(), self.data_types.len())
    }

    pub fn is_valid_relation_schema(&self, schema: &RelationSchema) -> bool {
        if !self.is_valid_metadata(&schema.metadata) {
            return false;
        }
        let attributes = schema.attributes.as_slice();
        for (i, attribute) in attributes.iter().enumerate() {
            if !self.is_valid_field(&attribute.field, self.data_types.len())
                || !Self::is_attribute_id_unique_after(attributes, i + 1, attribute.id)
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_data_type_edges_valid(&self, data_type: &DataType, max_rank: usize) -> bool {
        match data_type {
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128 { .. }
            | DataType::Decimal256 { .. }
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary { .. }
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32 { .. }
            | DataType::Time64 { .. }
            | DataType::Duration { .. }
            | DataType::Interval { .. } => true,
            DataType::Timestamp { zone, .. } => match zone {
                TimestampZone::None | TimestampZone::Local => true,
                TimestampZone::Named(symbol) => self.symbols.contains(*symbol),
            },
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => self.is_valid_field(item, max_rank),
            DataType::Struct { fields } => self.are_fields_valid(fields.as_slice(), max_rank),
            DataType::Map {
                entry_name,
                key,
                value,
                ..
            } => {
                self.symbols.contains(*entry_name)
                    && self.is_valid_field(key, max_rank)
                    && self.is_valid_field(value, max_rank)
            }
            DataType::Union { fields, .. } => {
                self.are_union_fields_valid(fields.as_slice(), max_rank)
            }
            DataType::Dictionary { key, value } => {
                (key.0 as usize) < max_rank && (value.0 as usize) < max_rank
            }
        }
    }

    pub(crate) fn are_value_edges_valid(&self, value: &Value, max_rank: usize) -> bool {
        match value {
            Value::Boolean(_)
            | Value::Int8(_)
            | Value::Int16(_)
            | Value::Int32(_)
            | Value::Int64(_)
            | Value::UInt8(_)
            | Value::UInt16(_)
            | Value::UInt32(_)
            | Value::UInt64(_)
            | Value::Float16Bits(_)
            | Value::Float32Bits(_)
            | Value::Float64Bits(_)
            | Value::Decimal128(_)
            | Value::Decimal256(_)
            | Value::Binary(_)
            | Value::Date32(_)
            | Value::Date64(_)
            | Value::Time32(_)
            | Value::Time64(_)
            | Value::Timestamp(_)
            | Value::Duration(_)
            | Value::IntervalYearMonth(_)
            | Value::IntervalDayTime { .. }
            | Value::IntervalMonthDayNano { .. } => true,
            Value::Utf8(symbol) => self.symbols.contains(*symbol),
            Value::List(items) | Value::Struct(items) => {
                self.are_value_children_valid(items.as_slice(), max_rank)
            }
            Value::Map { keys, values } => {
                keys.len() == values.len()
                    && self.are_value_children_valid(keys.as_slice(), max_rank)
                    && self.are_value_children_valid(values.as_slice(), max_rank)
            }
        }
    }

    fn is_optional_typed_value_valid(&self, opt: &Option<TypedValue>) -> bool {
        match opt {
            Some(tv) => self.is_valid_typed_value(tv),
            None => true,
        }
    }

    pub(crate) fn are_optional_typed_values_valid(&self, values: &[Option<TypedValue>]) -> bool {
        let mut i = 0usize;
        while i < values.len() {
            if !self.is_optional_typed_value_valid(&values[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    pub(crate) fn are_expression_edges_valid(
        &self,
        expression: &Expression,
        max_expression_rank: usize,
    ) -> bool {
        if let Deferred::Ready(field) = &expression.field
            && !self.is_valid_field(field, self.data_types.len())
        {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Literal(typed_value) => self.is_valid_typed_value(typed_value),
            ExpressionKind::Column(column) => match column {
                ColumnReference::Unresolved(unresolved) => {
                    self.symbols.contains(unresolved.name)
                        && self.are_symbols_valid(unresolved.qualifier.as_slice())
                }
                ColumnReference::Resolved(_) | ColumnReference::Bound { .. } => true,
            },
            ExpressionKind::OuterReference { .. }
            | ExpressionKind::ArgumentSlot(_)
            | ExpressionKind::DefaultColumnValue => true,
            ExpressionKind::Unary {
                expression: child, ..
            } => (child.0 as usize) < max_expression_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expression_rank && (right.0 as usize) < max_expression_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expression.0 as usize) < max_expression_rank
                    && (cast.target_type.0 as usize) < self.data_types.len()
            }
            ExpressionKind::Case(case) => {
                let operand_valid = match case.operand {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                let else_valid = match case.else_expr {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                operand_valid
                    && else_valid
                    && self.are_case_branches_valid(case.when_then.as_slice(), max_expression_rank)
            }
            ExpressionKind::InList(in_list) => {
                (in_list.expression.0 as usize) < max_expression_rank
                    && self.are_expressions_below(in_list.list.as_slice(), max_expression_rank)
            }
            ExpressionKind::Like(like) => {
                (like.expression.0 as usize) < max_expression_rank
                    && (like.pattern.0 as usize) < max_expression_rank
            }
            ExpressionKind::GetStructField(get) => {
                (get.expression.0 as usize) < max_expression_rank
                    && self.symbols.contains(get.field_name)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                (child.0 as usize) < max_expression_rank
                    && (extraction.0 as usize) < max_expression_rank
            }
            ExpressionKind::UpdateFields(update) => {
                let value_valid = match update.value_expr {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                (update.struct_expr.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(update.field_path.as_slice())
                    && value_valid
            }
            ExpressionKind::FunctionCall(call) => {
                let function_valid = match &call.function {
                    Deferred::Ready(function_id) => self.resources.function(*function_id).is_some(),
                    Deferred::Pending(syntax) => {
                        let filter_valid = match syntax.filter {
                            Some(id) => (id.0 as usize) < max_expression_rank,
                            None => true,
                        };
                        self.are_symbols_valid(syntax.name.as_slice())
                            && filter_valid
                            && self.are_sort_orders_below(
                                syntax.order_by.as_slice(),
                                max_expression_rank,
                            )
                    }
                };
                let filter_valid = match call.filter {
                    Some(id) => (id.0 as usize) < max_expression_rank,
                    None => true,
                };
                function_valid
                    && filter_valid
                    && self.are_sort_orders_below(call.order_by.as_slice(), max_expression_rank)
                    && self.are_call_arguments_valid(call.arguments.as_slice(), max_expression_rank)
                    && self.are_optional_typed_values_valid(call.argument_constants.as_slice())
            }
            ExpressionKind::Window(window) => {
                (window.function.0 as usize) < max_expression_rank
                    && self.is_valid_window_spec(&window.spec, max_expression_rank)
            }
            ExpressionKind::Lambda(lambda) => {
                self.are_lambda_params_valid(lambda.parameters.as_slice())
                    && (lambda.body.0 as usize) < max_expression_rank
            }
            ExpressionKind::LambdaVariable { name, .. } => self.are_symbols_valid(name.as_slice()),
            ExpressionKind::GroupingSet(grouping) => match grouping {
                GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
                    self.are_expressions_below(items.as_slice(), max_expression_rank)
                }
                GroupingSetExpr::GroupingSets(sets) => {
                    self.are_grouping_sets_below(sets.as_slice(), max_expression_rank)
                }
            },
            ExpressionKind::ScalarSubquery { subquery }
            | ExpressionKind::Exists { subquery, .. } => {
                (subquery.0 as usize) < self.relations.len()
            }
            ExpressionKind::InSubquery {
                expression: child,
                subquery,
                ..
            } => {
                (child.0 as usize) < max_expression_rank
                    && (subquery.0 as usize) < self.relations.len()
            }
            ExpressionKind::Wildcard { qualifier } => self.are_symbols_valid(qualifier.as_slice()),
            ExpressionKind::TableArgument { relation } => {
                (relation.0 as usize) < self.relations.len()
            }
            ExpressionKind::Alias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                (alias.expression.0 as usize) < max_expression_rank
                    && self.symbols.contains(alias.name)
                    && metadata_valid
            }
            ExpressionKind::MultiAlias(alias) => {
                let metadata_valid = match &alias.metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                (alias.expression.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(alias.names.as_slice())
                    && metadata_valid
            }
            ExpressionKind::Between(between) => {
                (between.expression.0 as usize) < max_expression_rank
                    && (between.low.0 as usize) < max_expression_rank
                    && (between.high.0 as usize) < max_expression_rank
            }
            ExpressionKind::SubqueryRef { in_values, .. } => {
                self.are_expressions_below(in_values.as_slice(), max_expression_rank)
            }
            ExpressionKind::UnresolvedRegex { pattern, .. } => self.symbols.contains(*pattern),
            ExpressionKind::Placeholder { name } => self.symbols.contains(*name),
            ExpressionKind::IdentifierClause { expression: child } => {
                (child.0 as usize) < max_expression_rank
            }
            ExpressionKind::UnresolvedTemporal { value, .. } => self.symbols.contains(*value),
            ExpressionKind::SortOrder(order) => (order.expression.0 as usize) < max_expression_rank,
        }
    }

    pub(crate) fn are_relation_edges_valid(
        &self,
        relation: &Relation,
        max_relation_rank: usize,
    ) -> bool {
        if let Deferred::Ready(schema) = &relation.schema
            && !self.is_valid_relation_schema(schema)
        {
            return false;
        }
        let mut inputs = Vec::new();
        relation.kind.push_inputs(&mut inputs);
        if !Self::are_relations_below(inputs.as_slice(), max_relation_rank) {
            return false;
        }
        let mut root_expressions = Vec::new();
        relation.kind.push_root_expressions(&mut root_expressions);
        if !self.are_expression_ids_in_bounds(root_expressions.as_slice()) {
            return false;
        }
        match &relation.kind {
            RelationKind::Scan(scan) => {
                let source_id = match &scan.source {
                    Deferred::Ready(source_id) => {
                        if self.resources.source(*source_id).is_none() {
                            return false;
                        }
                        Some(*source_id)
                    }
                    Deferred::Pending(syntax) => {
                        if !self.is_valid_source_syntax(syntax) {
                            return false;
                        }
                        None
                    }
                };
                let snapshot_valid = match &scan.snapshot {
                    Deferred::Ready(Some(snapshot_id)) => match source_id {
                        Some(source_id) => {
                            self.resources.snapshot(source_id, *snapshot_id).is_some()
                        }
                        None => false,
                    },
                    Deferred::Ready(None) => true,
                    Deferred::Pending(SnapshotSelector::BranchOrTag(symbol)) => {
                        self.symbols.contains(*symbol)
                    }
                    Deferred::Pending(SnapshotSelector::VersionExpression(id))
                    | Deferred::Pending(SnapshotSelector::TimestampExpression(id)) => {
                        (id.0 as usize) < self.expressions.len()
                    }
                    Deferred::Pending(_) => true,
                };
                let read_valid = match &scan.read {
                    Deferred::Ready(read) => {
                        self.are_pushed_filters_in_bounds(read.pushed_filters.as_slice())
                    }
                    Deferred::Pending(_) => true,
                };
                snapshot_valid && read_valid
            }
            RelationKind::Project(project) => self.are_select_items_valid(project.items.as_slice()),
            RelationKind::Join(join) => match &join.condition {
                Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                    self.are_symbols_valid(names.as_slice())
                }
                _ => true,
            },
            RelationKind::Window(window) => self.are_window_items_valid(window.items.as_slice()),
            RelationKind::LocalRelation(local) => self.symbols.contains(local.binding_id),
            RelationKind::Generate(generate) => {
                let qualifier_valid = match generate.qualifier {
                    Some(symbol) => self.symbols.contains(symbol),
                    None => true,
                };
                qualifier_valid && self.are_symbols_valid(generate.column_names.as_slice())
            }
            RelationKind::MonotonicId(node) => self.symbols.contains(node.column_name),
            RelationKind::SparkPartitionId(node) => self.symbols.contains(node.column_name),
            RelationKind::SeededRandom(node) => self.symbols.contains(node.column_name),
            RelationKind::SchemaPivot(node) => {
                self.are_symbols_valid(node.names.as_slice())
                    && self.are_symbols_valid(node.values.as_slice())
            }
            RelationKind::Extension(ext) => self.symbols.contains(ext.kind),
            RelationKind::SubqueryAlias(alias) => {
                self.symbols.contains(alias.alias)
                    && self.are_symbols_valid(alias.qualifier.as_slice())
                    && self.are_symbols_valid(alias.columns.as_slice())
            }
            RelationKind::WithCtes(with_ctes) => {
                self.are_cte_names_valid(with_ctes.ctes.as_slice())
            }
            RelationKind::WithParameters(params) => {
                self.are_named_param_names_valid(params.named.as_slice())
            }
            RelationKind::NamedWindows(windows) => {
                self.are_named_windows_valid(windows.windows.as_slice())
            }
            RelationKind::Hint(hint) => self.symbols.contains(hint.name),
            RelationKind::SurfaceOp(op) => self.is_valid_surface_op(op),
            RelationKind::Aggregate(agg) => {
                self.are_optional_symbols_valid(agg.aggregate_aliases.as_slice())
                    && self.is_valid_aggregate_slot_mapping(agg)
            }
            RelationKind::Filter(_)
            | RelationKind::Sort(_)
            | RelationKind::Limit(_)
            | RelationKind::Distinct(_)
            | RelationKind::SetOperation(_)
            | RelationKind::Values(_)
            | RelationKind::Range(_)
            | RelationKind::Empty(_)
            | RelationKind::LateralJoin(_)
            | RelationKind::Repartition(_)
            | RelationKind::Sample(_)
            | RelationKind::Tail(_)
            | RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_)
            | RelationKind::WithRelations(_)
            | RelationKind::PlanIdScope(_) => true,
        }
    }

    fn is_valid_aggregate_slot_mapping(&self, agg: &crate::graph::Aggregate) -> bool {
        let Some(mapping) = &agg.slot_mapping else {
            return true;
        };
        if mapping.grouping_fn_arg_slots.len() != agg.aggregates.len() {
            return false;
        }
        let num_groups = mapping.flat_group_exprs.len();
        are_grouping_masks_valid(mapping.grouping_set_masks.as_slice(), num_groups)
            && are_grouping_fn_slots_valid(mapping.grouping_fn_arg_slots.as_slice(), num_groups)
    }

    pub(crate) fn are_command_edges_valid(
        &self,
        command: &Command,
        max_command_rank: usize,
    ) -> bool {
        if let Deferred::Ready(schema) = &command.schema
            && !self.is_valid_schema(schema)
        {
            return false;
        }
        match &command.kind {
            CommandKind::Noop => true,
            CommandKind::Explain { target } => match *target {
                PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < self.relations.len(),
                PlanRoot::Command(command_id) => (command_id.0 as usize) < max_command_rank,
            },
            CommandKind::ShowString { input, .. } | CommandKind::HtmlString { input, .. } => {
                (input.0 as usize) < self.relations.len()
            }
            CommandKind::Action { kind, inputs, .. } => {
                self.symbols.contains(*kind)
                    && Self::are_relations_below(inputs.as_slice(), self.relations.len())
            }
            CommandKind::Dml(dml) => self.is_valid_dml_command(dml),
        }
    }

    fn is_opt_expression_in_bounds(&self, expr: Option<ExpressionId>) -> bool {
        match expr {
            Some(id) => (id.0 as usize) < self.expressions.len(),
            None => true,
        }
    }

    fn is_valid_dml_command(&self, dml: &DmlCommand) -> bool {
        match dml {
            DmlCommand::Delete {
                target, condition, ..
            } => {
                (target.0 as usize) < self.relations.len()
                    && self.is_opt_expression_in_bounds(*condition)
            }
            DmlCommand::Update {
                target,
                condition,
                assignments,
                ..
            } => {
                (target.0 as usize) < self.relations.len()
                    && self.is_opt_expression_in_bounds(*condition)
                    && self.are_dml_assignments_valid(assignments.as_slice())
            }
            DmlCommand::Merge {
                target,
                source,
                match_condition,
                clauses,
                ..
            } => {
                (target.0 as usize) < self.relations.len()
                    && (source.0 as usize) < self.relations.len()
                    && (match_condition.0 as usize) < self.expressions.len()
                    && self.are_merge_clauses_valid(clauses.as_slice())
            }
            DmlCommand::ScopedExpressions {
                target,
                source,
                items,
            } => {
                let source_valid = match source {
                    Some(src) => (src.0 as usize) < self.relations.len(),
                    None => true,
                };
                (target.0 as usize) < self.relations.len()
                    && source_valid
                    && self.are_scoped_dml_exprs_valid(items.as_slice())
            }
        }
    }

    fn are_dml_assignments_valid(&self, assignments: &[DmlAssignment]) -> bool {
        for assignment in assignments {
            if assignment.target_column.is_empty()
                || !self.are_symbols_valid(assignment.target_column.as_slice())
                || (assignment.value.0 as usize) >= self.expressions.len()
            {
                return false;
            }
        }
        true
    }

    fn are_merge_clauses_valid(&self, clauses: &[MergeClause]) -> bool {
        for clause in clauses {
            if !self.is_opt_expression_in_bounds(clause.condition)
                || !self.is_merge_action_valid(&clause.action)
            {
                return false;
            }
        }
        true
    }

    fn is_merge_action_valid(&self, action: &MergeActionKind) -> bool {
        match action {
            MergeActionKind::Delete | MergeActionKind::UpdateAll | MergeActionKind::InsertAll => {
                true
            }
            MergeActionKind::UpdateSet(assignments) => {
                self.are_dml_assignments_valid(assignments.as_slice())
            }
            MergeActionKind::InsertColumns { columns, values } => {
                self.are_symbol_paths_valid(columns.as_slice())
                    && self.are_expression_ids_in_bounds(values.as_slice())
            }
        }
    }

    fn are_symbol_paths_valid(&self, paths: &[Vec<SymbolId>]) -> bool {
        for path in paths {
            if path.is_empty() || !self.are_symbols_valid(path.as_slice()) {
                return false;
            }
        }
        true
    }

    fn are_scoped_dml_exprs_valid(&self, items: &[ScopedDmlExpr]) -> bool {
        for item in items {
            if (item.expression.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_typed_value(&self, typed_value: &TypedValue) -> bool {
        let type_valid = (typed_value.data_type.0 as usize) < self.data_types.len();
        let value_valid = match typed_value.value {
            Some(value_id) => self.values.contains(value_id),
            None => true,
        };
        type_valid && value_valid
    }

    fn are_case_branches_valid(
        &self,
        branches: &[(ExpressionId, ExpressionId)],
        max_expression_rank: usize,
    ) -> bool {
        for &(when_expr, then_expr) in branches {
            if (when_expr.0 as usize) >= max_expression_rank
                || (then_expr.0 as usize) >= max_expression_rank
            {
                return false;
            }
        }
        true
    }

    fn are_expressions_below(
        &self,
        expressions: &[ExpressionId],
        max_expression_rank: usize,
    ) -> bool {
        for &id in expressions {
            if (id.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn are_sort_orders_below(&self, orders: &[SortOrderExpr], max_expression_rank: usize) -> bool {
        for order in orders {
            if (order.expression.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn is_valid_window_spec(&self, spec: &WindowSpec, max_expression_rank: usize) -> bool {
        match spec {
            WindowSpec::Named(symbol) => self.symbols.contains(*symbol),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                self.are_expressions_below(cluster_by.as_slice(), max_expression_rank)
                    && self.are_expressions_below(partition_by.as_slice(), max_expression_rank)
                    && self.are_sort_orders_below(order_by.as_slice(), max_expression_rank)
                    && self.is_valid_optional_window_frame(frame.as_ref(), max_expression_rank)
            }
        }
    }

    fn is_valid_optional_window_frame(
        &self,
        frame: Option<&WindowFrame>,
        max_expression_rank: usize,
    ) -> bool {
        match frame {
            Some(frame) => {
                self.is_valid_window_boundary(frame.lower, max_expression_rank)
                    && self.is_valid_window_boundary(frame.upper, max_expression_rank)
            }
            None => true,
        }
    }

    fn are_relations_below(relations: &[RelationId], max_relation_rank: usize) -> bool {
        for &id in relations {
            if (id.0 as usize) >= max_relation_rank {
                return false;
            }
        }
        true
    }

    fn are_lambda_params_valid(&self, params: &[LambdaParam]) -> bool {
        for param in params {
            if !self.are_symbols_valid(param.name.as_slice()) {
                return false;
            }
            if let Deferred::Ready(field) = &param.field
                && !self.is_valid_field(field, self.data_types.len())
            {
                return false;
            }
        }
        true
    }

    fn are_grouping_sets_below(
        &self,
        sets: &[Vec<ExpressionId>],
        max_expression_rank: usize,
    ) -> bool {
        for set in sets {
            if !self.are_expressions_below(set.as_slice(), max_expression_rank) {
                return false;
            }
        }
        true
    }

    fn are_window_items_valid(&self, items: &[WindowItem]) -> bool {
        for item in items {
            if !self.symbols.contains(item.alias) {
                return false;
            }
        }
        true
    }

    fn are_cte_names_valid(&self, ctes: &[(SymbolId, RelationId)]) -> bool {
        for &(name, _) in ctes {
            if !self.symbols.contains(name) {
                return false;
            }
        }
        true
    }

    fn are_named_param_names_valid(&self, named: &[(SymbolId, ExpressionId)]) -> bool {
        for &(name, _) in named {
            if !self.symbols.contains(name) {
                return false;
            }
        }
        true
    }

    fn are_named_windows_valid(&self, windows: &[(SymbolId, WindowSpec)]) -> bool {
        for (name, spec) in windows {
            if !self.symbols.contains(*name)
                || !self.is_valid_window_spec(spec, self.expressions.len())
            {
                return false;
            }
        }
        true
    }

    fn are_symbol_pairs_valid(&self, pairs: &[(SymbolId, SymbolId)]) -> bool {
        for &(a, b) in pairs {
            if !self.symbols.contains(a) || !self.symbols.contains(b) {
                return false;
            }
        }
        true
    }

    fn are_replacements_valid(&self, replacements: &[ValueReplacement]) -> bool {
        for replacement in replacements {
            if !self.is_valid_typed_value(&replacement.old_value)
                || !self.is_valid_typed_value(&replacement.new_value)
            {
                return false;
            }
        }
        true
    }

    fn are_pivot_values_valid(&self, values: &[PivotValueSyntax]) -> bool {
        for value in values {
            if let Some(alias) = value.alias
                && !self.symbols.contains(alias)
            {
                return false;
            }
        }
        true
    }

    fn are_typed_values_valid(&self, values: &[TypedValue]) -> bool {
        for tv in values {
            if !self.is_valid_typed_value(tv) {
                return false;
            }
        }
        true
    }

    fn is_valid_resolved_pivot_values(
        &self,
        values: &[crate::graph::relation::ResolvedPivotValue],
    ) -> bool {
        for value in values {
            if !self.symbols.contains(value.alias)
                || !self.are_typed_values_valid(value.values.as_slice())
            {
                return false;
            }
        }
        true
    }

    fn are_data_type_ids_valid(&self, types: &[crate::graph::id::DataTypeId]) -> bool {
        for &dt in types {
            if (dt.0 as usize) >= self.data_types.len() {
                return false;
            }
        }
        true
    }

    fn are_symbol_ids_valid(&self, symbols: &[SymbolId]) -> bool {
        for &name in symbols {
            if !self.symbols.contains(name) {
                return false;
            }
        }
        true
    }

    fn is_valid_resolved_pivot_data(
        &self,
        data: &crate::graph::relation::ResolvedPivotData,
    ) -> bool {
        self.are_data_type_ids_valid(data.pivot_col_types.as_slice())
            && self.are_symbol_ids_valid(data.agg_names.as_slice())
            && self.is_valid_resolved_pivot_values(data.values.as_slice())
    }

    fn are_unpivot_values_valid(&self, values: &[UnpivotValueSyntax]) -> bool {
        for value in values {
            if let Some(alias) = value.alias
                && !self.symbols.contains(alias)
            {
                return false;
            }
        }
        true
    }

    fn are_sample_fractions_valid(&self, fractions: &[SampleFraction]) -> bool {
        for fraction in fractions {
            if !self.is_valid_typed_value(&fraction.stratum) {
                return false;
            }
        }
        true
    }

    fn are_wildcard_replaces_valid(&self, replaces: &[WildcardReplaceColumn]) -> bool {
        for replace in replaces {
            if !self.symbols.contains(replace.column_name)
                || (replace.expression.0 as usize) >= self.expressions.len()
            {
                return false;
            }
        }
        true
    }

    fn is_valid_window_boundary(
        &self,
        boundary: WindowFrameBoundary,
        max_expression_rank: usize,
    ) -> bool {
        match boundary {
            WindowFrameBoundary::Preceding(id)
            | WindowFrameBoundary::Following(id)
            | WindowFrameBoundary::Value(id) => (id.0 as usize) < max_expression_rank,
            WindowFrameBoundary::UnboundedPreceding
            | WindowFrameBoundary::CurrentRow
            | WindowFrameBoundary::UnboundedFollowing => true,
        }
    }

    fn is_valid_surface_op(&self, op: &SurfaceRelationOp) -> bool {
        match op {
            SurfaceRelationOp::ToDf { column_names, .. }
            | SurfaceRelationOp::FillNa {
                columns: column_names,
                ..
            }
            | SurfaceRelationOp::DropNa {
                columns: column_names,
                ..
            }
            | SurfaceRelationOp::StatSummary {
                statistics: column_names,
                ..
            }
            | SurfaceRelationOp::StatDescribe {
                columns: column_names,
                ..
            }
            | SurfaceRelationOp::Deduplicate { column_names, .. } => {
                self.are_symbols_valid(column_names.as_slice())
            }
            SurfaceRelationOp::WithColumnsRenamed { renames, .. } => {
                self.are_symbol_pairs_valid(renames.as_slice())
            }
            SurfaceRelationOp::Drop { column_names, .. } => {
                self.are_symbols_valid(column_names.as_slice())
            }
            SurfaceRelationOp::ToSchema { target_schema, .. } => {
                self.is_valid_schema(target_schema)
            }
            SurfaceRelationOp::Replace {
                columns,
                replacements,
                ..
            } => {
                self.are_symbols_valid(columns.as_slice())
                    && self.are_replacements_valid(replacements.as_slice())
            }
            SurfaceRelationOp::Pivot(pivot) => {
                if !self.are_pivot_values_valid(pivot.values.as_slice()) {
                    return false;
                }
                match &pivot.resolved {
                    Deferred::Pending(_) => true,
                    Deferred::Ready(data) => self.is_valid_resolved_pivot_data(data),
                }
            }
            SurfaceRelationOp::Unpivot(unpivot) => {
                let values_valid = match &unpivot.values {
                    Some(values) => self.are_unpivot_values_valid(values.as_slice()),
                    None => true,
                };
                self.symbols.contains(unpivot.variable_column_name)
                    && self.are_symbols_valid(unpivot.value_column_names.as_slice())
                    && values_valid
            }
            SurfaceRelationOp::StatCrosstab {
                left_column,
                right_column,
                ..
            }
            | SurfaceRelationOp::StatCov {
                left_column,
                right_column,
                ..
            } => self.symbols.contains(*left_column) && self.symbols.contains(*right_column),
            SurfaceRelationOp::StatCorr {
                left_column,
                right_column,
                method,
                ..
            } => {
                self.symbols.contains(*left_column)
                    && self.symbols.contains(*right_column)
                    && self.symbols.contains(*method)
            }
            SurfaceRelationOp::StatSampleBy { fractions, .. } => {
                self.are_sample_fractions_valid(fractions.as_slice())
            }
            SurfaceRelationOp::LateralView {
                function,
                arguments,
                table_alias,
                column_aliases,
                ..
            } => {
                let cols_valid = match column_aliases {
                    Some(cols) => self.are_symbols_valid(cols.as_slice()),
                    None => true,
                };
                self.are_symbols_valid(function.as_slice())
                    && self.are_call_arguments_valid(arguments.as_slice(), self.expressions.len())
                    && self.are_symbols_valid(table_alias.as_slice())
                    && cols_valid
            }
            SurfaceRelationOp::WithColumns { .. }
            | SurfaceRelationOp::TableSample {
                method: TableSampleMethod::Bucket { .. },
                ..
            }
            | SurfaceRelationOp::TableSample { .. } => true,
        }
    }

    fn are_fields_valid(&self, fields: &[Field], max_type_rank: usize) -> bool {
        for field in fields {
            if !self.is_valid_field(field, max_type_rank) {
                return false;
            }
        }
        true
    }

    fn are_union_fields_valid(&self, fields: &[UnionField], max_type_rank: usize) -> bool {
        for union_field in fields {
            if !self.is_valid_field(&union_field.field, max_type_rank) {
                return false;
            }
        }
        true
    }

    fn is_attribute_id_unique_after(
        attributes: &[Attribute],
        start: usize,
        target: AttributeId,
    ) -> bool {
        for attribute in &attributes[start..] {
            if attribute.id == target {
                return false;
            }
        }
        true
    }

    fn are_symbols_valid(&self, symbols: &[SymbolId]) -> bool {
        for &symbol in symbols {
            if !self.symbols.contains(symbol) {
                return false;
            }
        }
        true
    }

    fn are_optional_symbols_valid(&self, symbols: &[Option<SymbolId>]) -> bool {
        for &symbol in symbols {
            if let Some(sym) = symbol
                && !self.symbols.contains(sym)
            {
                return false;
            }
        }
        true
    }

    fn are_value_children_valid(&self, items: &[Option<ValueId>], max_rank: usize) -> bool {
        for &item in items {
            if let Some(child) = item
                && (child.0 as usize) >= max_rank
            {
                return false;
            }
        }
        true
    }

    fn are_call_arguments_valid(
        &self,
        arguments: &[CallArgument],
        max_expression_rank: usize,
    ) -> bool {
        for argument in arguments {
            let name_valid = match argument.name {
                Some(name) => self.symbols.contains(name),
                None => true,
            };
            if !name_valid || (argument.expression.0 as usize) >= max_expression_rank {
                return false;
            }
        }
        true
    }

    fn are_pushed_filters_in_bounds(&self, filters: &[PushedFilter]) -> bool {
        for filter in filters {
            if (filter.expression.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_wildcard_options(&self, options: &WildcardOptions) -> bool {
        let ilike_valid = match options.ilike_pattern {
            Some(pattern) => self.symbols.contains(pattern),
            None => true,
        };
        let exclude_valid = match &options.exclude_columns {
            Some(cols) => self.are_symbols_valid(cols.as_slice()),
            None => true,
        };
        let except_valid = match &options.except_columns {
            Some(cols) => self.are_symbols_valid(cols.as_slice()),
            None => true,
        };
        let replace_valid = match &options.replace_columns {
            Some(replaces) => self.are_wildcard_replaces_valid(replaces.as_slice()),
            None => true,
        };
        let rename_valid = match &options.rename_columns {
            Some(renames) => self.are_symbol_pairs_valid(renames.as_slice()),
            None => true,
        };
        ilike_valid && exclude_valid && except_valid && replace_valid && rename_valid
    }

    fn is_valid_select_item(&self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let expression_valid = (expression.0 as usize) < self.expressions.len();
                let alias_valid = match alias {
                    Some(alias) => self.symbols.contains(*alias),
                    None => true,
                };
                let metadata_valid = match metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                expression_valid && alias_valid && metadata_valid
            }
            SelectItem::Wildcard {
                qualifier, options, ..
            } => {
                self.are_symbols_valid(qualifier.as_slice())
                    && self.is_valid_wildcard_options(options)
            }
            SelectItem::Regex { pattern, .. } => self.symbols.contains(*pattern),
        }
    }

    fn are_select_items_valid(&self, items: &[SelectItem]) -> bool {
        for item in items {
            if !self.is_valid_select_item(item) {
                return false;
            }
        }
        true
    }

    fn are_expression_ids_in_bounds(&self, expressions: &[ExpressionId]) -> bool {
        for &expression_id in expressions {
            if (expression_id.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_source_syntax(&self, syntax: &SourceSyntax) -> bool {
        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                !name.is_empty()
                    && self.are_symbols_valid(name.as_slice())
                    && self.are_source_options_valid(options.as_slice())
            }
            SourceSyntax::DataSource {
                format,
                schema,
                paths,
                options,
                predicates,
                ..
            } => {
                let format_valid = match format {
                    Some(format) => self.symbols.contains(*format),
                    None => true,
                };
                let schema_valid = match schema {
                    Some(schema) => self.is_valid_schema(schema),
                    None => true,
                };
                format_valid
                    && schema_valid
                    && self.are_symbols_valid(paths.as_slice())
                    && self.are_source_options_valid(options.as_slice())
                    && self.are_expression_ids_in_bounds(predicates.as_slice())
            }
            SourceSyntax::TableFunction {
                name,
                arguments,
                options,
                ..
            } => {
                !name.is_empty()
                    && self.are_symbols_valid(name.as_slice())
                    && self.are_call_arguments_valid(arguments.as_slice(), self.expressions.len())
                    && self.are_source_options_valid(options.as_slice())
            }
            SourceSyntax::DynamicTable {
                name_expression,
                options,
            } => {
                (name_expression.0 as usize) < self.expressions.len()
                    && self.are_source_options_valid(options.as_slice())
            }
        }
    }

    fn are_source_options_valid(&self, options: &[SourceOption]) -> bool {
        for option in options {
            if !self.symbols.contains(option.key) || !self.symbols.contains(option.value) {
                return false;
            }
        }
        true
    }

    fn are_all_data_types_valid(&self) -> bool {
        for (i, data_type) in self.data_types.iter().enumerate() {
            if !self.are_data_type_edges_valid(data_type, i) {
                return false;
            }
        }
        true
    }

    fn are_all_values_valid(&self) -> bool {
        for i in 0..self.values.len() {
            let Some(value) = self.values.get(ValueId(i as u32)) else {
                return false;
            };
            if !self.are_value_edges_valid(value, i) {
                return false;
            }
        }
        true
    }

    fn is_valid_source_definition(&self, source: &SourceDefinition) -> bool {
        self.symbols.contains(source.key.format)
            && self.symbols.contains(source.key.identifier)
            && self.is_valid_schema(&source.schema)
    }

    fn are_all_sources_valid(&self) -> bool {
        for source in &self.resources.sources {
            if !self.is_valid_source_definition(source) {
                return false;
            }
        }
        true
    }

    fn is_valid_snapshot_definition(&self, snapshot: &SnapshotDefinition) -> bool {
        self.resources.source(snapshot.source).is_some()
            && self.symbols.contains(snapshot.key.version)
    }

    fn are_all_snapshots_valid(&self) -> bool {
        for snapshot in &self.resources.snapshots {
            if !self.is_valid_snapshot_definition(snapshot) {
                return false;
            }
        }
        true
    }

    fn is_valid_function_definition(&self, function: &FunctionDefinition) -> bool {
        self.symbols.contains(function.key.name) && self.symbols.contains(function.primitive.name)
    }

    fn are_all_functions_valid(&self) -> bool {
        for function in &self.resources.functions {
            if !self.is_valid_function_definition(function) {
                return false;
            }
        }
        true
    }

    fn are_all_expressions_valid(&self) -> bool {
        for (i, expression) in self.expressions.iter().enumerate() {
            if !self.are_expression_edges_valid(expression, i) {
                return false;
            }
        }
        true
    }

    fn are_all_relations_valid(&self) -> bool {
        for (i, relation) in self.relations.iter().enumerate() {
            if !self.are_relation_edges_valid(relation, i) {
                return false;
            }
        }
        true
    }

    fn are_all_commands_valid(&self) -> bool {
        for (i, command) in self.commands.iter().enumerate() {
            if !self.are_command_edges_valid(command, i) {
                return false;
            }
        }
        true
    }

    fn is_valid_root(&self) -> bool {
        match self.root {
            PlanRoot::Relation(relation_id) => (relation_id.0 as usize) < self.relations.len(),
            PlanRoot::Command(command_id) => (command_id.0 as usize) < self.commands.len(),
        }
    }
}

fn are_grouping_masks_valid(masks: &[Vec<bool>], num_groups: usize) -> bool {
    let mut i = 0usize;
    while i < masks.len() {
        if masks[i].len() != num_groups {
            return false;
        }
        i += 1;
    }
    true
}

fn are_slot_indices_in_bounds(slots: &[u32], num_groups: usize) -> bool {
    let mut i = 0usize;
    while i < slots.len() {
        if (slots[i] as usize) >= num_groups {
            return false;
        }
        i += 1;
    }
    true
}

fn are_grouping_fn_slots_valid(fn_slots: &[Option<Vec<u32>>], num_groups: usize) -> bool {
    let mut i = 0usize;
    while i < fn_slots.len() {
        if let Some(slots) = &fn_slots[i]
            && !are_slot_indices_in_bounds(slots.as_slice(), num_groups)
        {
            return false;
        }
        i += 1;
    }
    true
}
