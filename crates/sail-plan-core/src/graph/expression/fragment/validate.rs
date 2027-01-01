// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, TimestampZone, UnionField,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::fragment::ExpressionFragment;
use crate::graph::expression::{
    CallArgument, CaseExpression, ColumnReference, Expression, ExpressionKind, FunctionCall,
    GroupingSetExpression, LambdaParameter, SortOrderExpression, WildcardOptions, WindowFrame,
    WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::{AttributeId, ExpressionId, SymbolId, ValueId};
use crate::graph::metadata::Metadata;
use crate::graph::resources::FunctionDefinition;
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, Value, ValueStore};

#[derive(Clone, Copy)]
struct FragmentValidateContext<'a> {
    fragment: &'a ExpressionFragment,
}

pub(crate) fn validate_fragment(fragment: &ExpressionFragment) -> PlanResult<()> {
    let context = FragmentValidateContext { fragment };
    context.validate()
}

pub(crate) fn are_expressions_below(expressions: &[ExpressionId], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < expressions.len() {
        if (expressions[i].0 as usize) >= max_rank {
            return false;
        }
        i += 1;
    }
    true
}

impl<'a> FragmentValidateContext<'a> {
    fn validate(self) -> PlanResult<()> {
        let origin = self.fragment.origin;
        if !self.are_all_data_types_valid() {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !self.are_all_values_valid() {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !self.are_all_functions_valid() {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !self.is_optional_relation_schema_valid(self.fragment.input_schema.as_ref()) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !self.are_all_fields_valid(
            self.fragment.data_types.len(),
            self.fragment.parameters.as_slice(),
        ) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !self.is_optional_field_valid(self.fragment.output_field.as_ref()) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !are_expressions_below(
            self.fragment.roots.as_slice(),
            self.fragment.expressions.len(),
        ) {
            return Err(PlanError::InvalidFragment { origin });
        }
        self.validate_expressions()
    }

    fn validate_expressions(self) -> PlanResult<()> {
        let mut i = 0usize;
        while i < self.fragment.expressions.len() {
            if !self.is_expression_valid(&self.fragment.expressions[i], i) {
                return Err(PlanError::InvalidFragment {
                    origin: self.fragment.expressions[i].origin,
                });
            }
            i += 1;
        }
        Ok(())
    }

    fn is_expression_valid(self, expression: &Expression, max_expression_rank: usize) -> bool {
        let data_type_count = self.fragment.data_types.len();
        if let Deferred::Ready(field) = &expression.field
            && !self.is_field_valid(data_type_count, field)
        {
            return false;
        }
        match &expression.kind {
            ExpressionKind::Literal(typed_value) => self.is_typed_value_valid(*typed_value),
            ExpressionKind::Column(column) => self.is_column_valid(column),
            ExpressionKind::ArgumentSlot(index) => {
                (*index as usize) < self.fragment.parameters.len()
            }
            ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. } => false,
            ExpressionKind::DefaultColumnValue => true,
            ExpressionKind::Unary {
                expression: child, ..
            } => (child.0 as usize) < max_expression_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expression_rank && (right.0 as usize) < max_expression_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expression.0 as usize) < max_expression_rank
                    && (cast.target_type.0 as usize) < data_type_count
            }
            ExpressionKind::Case(case) => is_case_valid(case, max_expression_rank),
            ExpressionKind::InList(in_list) => {
                (in_list.expression.0 as usize) < max_expression_rank
                    && are_expressions_below(in_list.list.as_slice(), max_expression_rank)
            }
            ExpressionKind::Like(like) => {
                (like.expression.0 as usize) < max_expression_rank
                    && (like.pattern.0 as usize) < max_expression_rank
            }
            ExpressionKind::GetStructField(get) => {
                (get.expression.0 as usize) < max_expression_rank
                    && self.fragment.symbols.contains(get.field_name)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                (child.0 as usize) < max_expression_rank
                    && (extraction.0 as usize) < max_expression_rank
            }
            ExpressionKind::UpdateFields(update) => {
                (update.struct_expression.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(update.field_path.as_slice())
                    && is_optional_expression_below(update.value_expression, max_expression_rank)
            }
            ExpressionKind::FunctionCall(call) => {
                self.is_function_call_valid(call, max_expression_rank)
            }
            ExpressionKind::Window(window) => {
                (window.function.0 as usize) < max_expression_rank
                    && self.is_window_spec_valid(&window.spec, max_expression_rank)
            }
            ExpressionKind::Lambda(lambda) => {
                (lambda.body.0 as usize) < max_expression_rank
                    && self.are_lambda_parameters_valid(lambda.parameters.as_slice())
            }
            ExpressionKind::LambdaVariable { name, .. } => self.are_symbols_valid(name.as_slice()),
            ExpressionKind::GroupingSet(grouping) => {
                is_grouping_set_valid(grouping, max_expression_rank)
            }
            ExpressionKind::Wildcard { qualifier, options } => {
                let options_valid = match options {
                    Some(options) => self.is_wildcard_options_valid(options, max_expression_rank),
                    None => true,
                };
                self.are_symbols_valid(qualifier.as_slice()) && options_valid
            }
            ExpressionKind::Alias(alias) => {
                (alias.expression.0 as usize) < max_expression_rank
                    && self.fragment.symbols.contains(alias.name)
                    && self.is_optional_metadata_valid(&alias.metadata)
            }
            ExpressionKind::MultiAlias(alias) => {
                (alias.expression.0 as usize) < max_expression_rank
                    && self.are_symbols_valid(alias.names.as_slice())
                    && self.is_optional_metadata_valid(&alias.metadata)
            }
            ExpressionKind::Between(between) => {
                (between.expression.0 as usize) < max_expression_rank
                    && (between.low.0 as usize) < max_expression_rank
                    && (between.high.0 as usize) < max_expression_rank
            }
            ExpressionKind::UnresolvedRegex { pattern, .. } => {
                self.fragment.symbols.contains(*pattern)
            }
            ExpressionKind::Placeholder { name } => self.fragment.symbols.contains(*name),
            ExpressionKind::IdentifierClause { expression: child } => {
                (child.0 as usize) < max_expression_rank
            }
            ExpressionKind::UnresolvedTemporal { value, .. } => {
                self.fragment.symbols.contains(*value)
            }
            ExpressionKind::SortOrder(order) => (order.expression.0 as usize) < max_expression_rank,
        }
    }

    fn is_column_valid(self, column: &ColumnReference) -> bool {
        match column {
            ColumnReference::Unresolved(unresolved) => {
                self.fragment.symbols.contains(unresolved.name)
                    && self.are_symbols_valid(unresolved.qualifier.as_slice())
            }
            ColumnReference::Resolved(attribute) => {
                optional_schema_contains_attribute(self.fragment.input_schema.as_ref(), *attribute)
            }
            ColumnReference::Bound { attribute, .. } => {
                optional_schema_contains_attribute(self.fragment.input_schema.as_ref(), *attribute)
            }
        }
    }

    fn is_function_call_valid(self, call: &FunctionCall, max_expression_rank: usize) -> bool {
        let function_valid = match &call.function {
            Deferred::Ready(id) => (id.0 as usize) < self.fragment.functions.len(),
            Deferred::Pending(syntax) => {
                self.are_symbols_valid(syntax.name.as_slice())
                    && self.are_symbols_valid(syntax.output_field_names.as_slice())
                    && is_optional_expression_below(syntax.filter, max_expression_rank)
                    && are_sort_orders_below(syntax.order_by.as_slice(), max_expression_rank)
            }
        };
        function_valid
            && self.are_call_arguments_valid(call.arguments.as_slice(), max_expression_rank)
            && self.are_optional_typed_values_valid(call.argument_constants.as_slice())
            && self.are_optional_metadata_valid(call.argument_metadata.as_slice())
            && is_optional_expression_below(call.filter, max_expression_rank)
            && are_sort_orders_below(call.order_by.as_slice(), max_expression_rank)
    }

    fn are_all_data_types_valid(self) -> bool {
        let data_types = self.fragment.data_types.as_slice();
        let mut i = 0usize;
        while i < data_types.len() {
            if !self.is_data_type_valid(&data_types[i], i) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn are_all_values_valid(self) -> bool {
        let values: &ValueStore = &self.fragment.values;
        let mut i = 0usize;
        while i < values.len() {
            let Some(value) = values.get(ValueId(i as u32)) else {
                return false;
            };
            if !self.is_value_valid(value, i) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn are_all_functions_valid(self) -> bool {
        let functions: &[FunctionDefinition] = self.fragment.functions.as_slice();
        let mut i = 0usize;
        while i < functions.len() {
            if !self.fragment.symbols.contains(functions[i].key.name)
                || !self.fragment.symbols.contains(functions[i].primitive.name)
            {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_optional_relation_schema_valid(self, schema: Option<&RelationSchema>) -> bool {
        let Some(schema) = schema else {
            return true;
        };
        if !self.is_metadata_valid(&schema.metadata) {
            return false;
        }
        self.are_all_attributes_valid(schema.attributes.as_slice())
    }

    fn are_all_attributes_valid(self, attributes: &[Attribute]) -> bool {
        let data_type_count = self.fragment.data_types.len();
        let mut i = 0usize;
        while i < attributes.len() {
            if !self.is_field_valid(data_type_count, &attributes[i].field) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn are_all_fields_valid(self, data_type_count: usize, fields: &[Field]) -> bool {
        let mut i = 0usize;
        while i < fields.len() {
            if !self.is_field_valid(data_type_count, &fields[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_optional_field_valid(self, field: Option<&Field>) -> bool {
        match field {
            Some(field) => self.is_field_valid(self.fragment.data_types.len(), field),
            None => true,
        }
    }

    fn are_symbols_valid(self, list: &[SymbolId]) -> bool {
        let symbols: &SymbolTable = &self.fragment.symbols;
        let mut i = 0usize;
        while i < list.len() {
            if !symbols.contains(list[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_metadata_valid(self, metadata: &Metadata) -> bool {
        let mut i = 0usize;
        while i < metadata.entries.len() {
            if !self.fragment.symbols.contains(metadata.entries[i].key)
                || !self.fragment.symbols.contains(metadata.entries[i].value)
            {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_optional_metadata_valid(self, metadata: &Option<Metadata>) -> bool {
        match metadata {
            Some(metadata) => self.is_metadata_valid(metadata),
            None => true,
        }
    }

    fn are_optional_metadata_valid(self, items: &[Option<Metadata>]) -> bool {
        let mut i = 0usize;
        while i < items.len() {
            if !self.is_optional_metadata_valid(&items[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_wildcard_options_valid(
        self,
        options: &WildcardOptions,
        max_expression_rank: usize,
    ) -> bool {
        let ilike_valid = match options.ilike_pattern {
            Some(pattern) => self.fragment.symbols.contains(pattern),
            None => true,
        };
        let exclude_valid = match &options.exclude_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let except_valid = match &options.except_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let replace_valid = match &options.replace_columns {
            Some(replaces) => {
                let mut ok = true;
                let mut i = 0usize;
                while ok && i < replaces.len() {
                    if !self.fragment.symbols.contains(replaces[i].column_name)
                        || (replaces[i].expression.0 as usize) >= max_expression_rank
                    {
                        ok = false;
                    }
                    i += 1;
                }
                ok
            }
            None => true,
        };
        let rename_valid = match &options.rename_columns {
            Some(renames) => {
                let mut ok = true;
                let mut i = 0usize;
                while ok && i < renames.len() {
                    if !self.fragment.symbols.contains(renames[i].0)
                        || !self.fragment.symbols.contains(renames[i].1)
                    {
                        ok = false;
                    }
                    i += 1;
                }
                ok
            }
            None => true,
        };
        ilike_valid && exclude_valid && except_valid && replace_valid && rename_valid
    }

    fn is_field_valid(self, data_type_count: usize, field: &Field) -> bool {
        self.fragment.symbols.contains(field.name)
            && (field.data_type.0 as usize) < data_type_count
            && self.is_metadata_valid(&field.metadata)
    }

    fn are_union_fields_valid(self, data_type_count: usize, fields: &[UnionField]) -> bool {
        let mut i = 0usize;
        while i < fields.len() {
            if !self.is_field_valid(data_type_count, &fields[i].field) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_data_type_valid(self, data_type: &DataType, max_type_rank: usize) -> bool {
        match data_type {
            DataType::Timestamp {
                zone: TimestampZone::Named(symbol),
                ..
            } => self.fragment.symbols.contains(*symbol),
            DataType::List { item }
            | DataType::LargeList { item }
            | DataType::FixedSizeList { item, .. } => self.is_field_valid(max_type_rank, item),
            DataType::Struct { fields } => {
                self.are_all_fields_valid(max_type_rank, fields.as_slice())
            }
            DataType::Map {
                entry_name,
                key,
                value,
                ..
            } => {
                self.fragment.symbols.contains(*entry_name)
                    && self.is_field_valid(max_type_rank, key)
                    && self.is_field_valid(max_type_rank, value)
            }
            DataType::Union { fields, .. } => {
                self.are_union_fields_valid(max_type_rank, fields.as_slice())
            }
            DataType::Dictionary { key, value } => {
                (key.0 as usize) < max_type_rank && (value.0 as usize) < max_type_rank
            }
            DataType::RunEndEncoded { run_ends, values } => {
                self.is_field_valid(max_type_rank, run_ends)
                    && self.is_field_valid(max_type_rank, values)
            }
            _ => true,
        }
    }

    fn is_value_valid(self, value: &Value, max_value_rank: usize) -> bool {
        match value {
            Value::Utf8(symbol) => self.fragment.symbols.contains(*symbol),
            Value::Timestamp {
                display: Some(symbol),
                ..
            } => self.fragment.symbols.contains(*symbol),
            Value::List(items) | Value::Struct(items) => {
                are_optional_values_below(items.as_slice(), max_value_rank)
            }
            Value::Map { keys, values } => {
                keys.len() == values.len()
                    && are_optional_values_below(keys.as_slice(), max_value_rank)
                    && are_optional_values_below(values.as_slice(), max_value_rank)
            }
            _ => true,
        }
    }

    fn is_typed_value_valid(self, typed_value: TypedValue) -> bool {
        if (typed_value.data_type.0 as usize) >= self.fragment.data_types.len() {
            return false;
        }
        match typed_value.value {
            Some(id) => self.fragment.values.contains(id),
            None => true,
        }
    }

    fn is_optional_typed_value_valid(self, option: &Option<TypedValue>) -> bool {
        match option {
            Some(typed_value) => {
                let data_type_ok =
                    (typed_value.data_type.0 as usize) < self.fragment.data_types.len();
                let value_ok = match typed_value.value {
                    Some(value_id) => (value_id.0 as usize) < self.fragment.values.len(),
                    None => true,
                };
                data_type_ok && value_ok
            }
            None => true,
        }
    }

    fn are_optional_typed_values_valid(self, values: &[Option<TypedValue>]) -> bool {
        let mut i = 0usize;
        while i < values.len() {
            if !self.is_optional_typed_value_valid(&values[i]) {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_optional_symbol_valid(self, name: Option<SymbolId>) -> bool {
        match name {
            Some(symbol) => self.fragment.symbols.contains(symbol),
            None => true,
        }
    }

    fn are_call_arguments_valid(self, arguments: &[CallArgument], max_rank: usize) -> bool {
        let mut i = 0usize;
        while i < arguments.len() {
            if (arguments[i].expression.0 as usize) >= max_rank
                || !self.is_optional_symbol_valid(arguments[i].name)
            {
                return false;
            }
            i += 1;
        }
        true
    }

    fn is_window_spec_valid(self, spec: &WindowSpec, max_rank: usize) -> bool {
        match spec {
            WindowSpec::Named(symbol) => self.fragment.symbols.contains(*symbol),
            WindowSpec::Inline {
                cluster_by,
                partition_by,
                order_by,
                frame,
            } => {
                are_expressions_below(cluster_by.as_slice(), max_rank)
                    && are_expressions_below(partition_by.as_slice(), max_rank)
                    && are_sort_orders_below(order_by.as_slice(), max_rank)
                    && is_optional_window_frame_valid(frame.as_ref(), max_rank)
            }
        }
    }

    fn are_lambda_parameters_valid(self, parameters: &[LambdaParameter]) -> bool {
        let data_type_count = self.fragment.data_types.len();
        let mut i = 0usize;
        while i < parameters.len() {
            if !self.are_symbols_valid(parameters[i].name.as_slice()) {
                return false;
            }
            if let Deferred::Ready(field) = &parameters[i].field
                && !self.is_field_valid(data_type_count, field)
            {
                return false;
            }
            i += 1;
        }
        true
    }
}

fn optional_schema_contains_attribute(
    schema: Option<&RelationSchema>,
    attribute: AttributeId,
) -> bool {
    match schema {
        Some(schema) => attributes_contain_id(schema.attributes.as_slice(), attribute),
        None => false,
    }
}

fn attributes_contain_id(attributes: &[Attribute], attribute: AttributeId) -> bool {
    let mut i = 0usize;
    while i < attributes.len() {
        if attributes[i].id == attribute {
            return true;
        }
        i += 1;
    }
    false
}

fn is_optional_value_below(item: Option<ValueId>, max_rank: usize) -> bool {
    match item {
        Some(id) => (id.0 as usize) < max_rank,
        None => true,
    }
}

fn are_optional_values_below(items: &[Option<ValueId>], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if !is_optional_value_below(items[i], max_rank) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_optional_expression_below(expression: Option<ExpressionId>, max_rank: usize) -> bool {
    match expression {
        Some(id) => (id.0 as usize) < max_rank,
        None => true,
    }
}

fn are_sort_orders_below(orders: &[SortOrderExpression], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < orders.len() {
        if (orders[i].expression.0 as usize) >= max_rank {
            return false;
        }
        i += 1;
    }
    true
}

fn are_case_branches_below(branches: &[(ExpressionId, ExpressionId)], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < branches.len() {
        let (when_expression, then_expression) = branches[i];
        if (when_expression.0 as usize) >= max_rank || (then_expression.0 as usize) >= max_rank {
            return false;
        }
        i += 1;
    }
    true
}

fn is_case_valid(case: &CaseExpression, max_rank: usize) -> bool {
    is_optional_expression_below(case.operand, max_rank)
        && is_optional_expression_below(case.else_expression, max_rank)
        && are_case_branches_below(case.when_then.as_slice(), max_rank)
}

fn is_window_boundary_valid(boundary: WindowFrameBoundary, max_rank: usize) -> bool {
    match boundary {
        WindowFrameBoundary::UnboundedPreceding
        | WindowFrameBoundary::CurrentRow
        | WindowFrameBoundary::UnboundedFollowing => true,
        WindowFrameBoundary::Preceding(id)
        | WindowFrameBoundary::Following(id)
        | WindowFrameBoundary::Value(id) => (id.0 as usize) < max_rank,
    }
}

fn is_optional_window_frame_valid(frame: Option<&WindowFrame>, max_rank: usize) -> bool {
    match frame {
        Some(frame) => {
            is_window_boundary_valid(frame.lower, max_rank)
                && is_window_boundary_valid(frame.upper, max_rank)
        }
        None => true,
    }
}

fn are_grouping_sets_below(sets: &[Vec<ExpressionId>], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < sets.len() {
        if !are_expressions_below(sets[i].as_slice(), max_rank) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_grouping_set_valid(grouping: &GroupingSetExpression, max_rank: usize) -> bool {
    match grouping {
        GroupingSetExpression::Rollup(items) | GroupingSetExpression::Cube(items) => {
            are_expressions_below(items.as_slice(), max_rank)
        }
        GroupingSetExpression::GroupingSets(sets) => {
            are_grouping_sets_below(sets.as_slice(), max_rank)
        }
    }
}
