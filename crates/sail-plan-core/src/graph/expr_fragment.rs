// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::context::PlanContext;
use crate::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, TimestampZone, UnionField,
};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CallArgument, CaseExpression, CastExpression, ColumnReference,
    Expression, ExpressionKind, ExpressionProperties, FunctionCall, FunctionSyntax, GetStructField,
    GroupingSetExpr, InListExpression, LambdaExpression, LambdaParam, LikeExpression,
    MultiAliasSyntax, SortOrderExpr, UnresolvedColumn, UpdateFields, WindowExpression, WindowFrame,
    WindowFrameBoundary, WindowSpec,
};
use crate::graph::id::{
    AttributeId, DataTypeId, ExpressionId, FunctionId, RelationId, SiteId, SymbolId, ValueId,
};
use crate::graph::metadata::{Metadata, MetadataEntry};
use crate::graph::origin::Origin;
use crate::graph::relation::{Empty, Relation, RelationKind};
use crate::graph::resources::{
    ExternalFunctionBinding, FunctionDefinition, FunctionKey, FunctionPrimitiveKey, PlanResources,
};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, Value, ValueStore};
use crate::graph::{PlanGraph, PlanRoot};

/// Self-contained portable expression fragment carrying only the symbols, data types, values,
/// expressions, and bound function definitions reachable from its roots.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExpressionFragment {
    pub context: PlanContext,
    pub input_schema: Option<RelationSchema>,
    pub parameters: Vec<Field>,
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    pub expressions: Vec<Expression>,
    pub functions: Vec<FunctionDefinition>,
    pub roots: Vec<ExpressionId>,
    pub output_field: Option<Field>,
    pub origin: Origin,
}

impl ExpressionFragment {
    /// Validates internal storage integrity, DAG ordering, parameter bounds, and input column
    /// completeness of this expression fragment.
    pub fn validate(&self) -> PlanResult<()> {
        let origin = self.origin;
        if !are_all_data_types_valid(&self.symbols, self.data_types.as_slice()) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !are_all_values_valid(&self.symbols, &self.values) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !are_all_functions_valid(&self.symbols, self.functions.as_slice()) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !is_opt_relation_schema_valid(
            &self.symbols,
            self.data_types.len(),
            self.input_schema.as_ref(),
        ) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !are_all_fields_valid(
            &self.symbols,
            self.data_types.len(),
            self.parameters.as_slice(),
        ) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !is_opt_field_valid(
            &self.symbols,
            self.data_types.len(),
            self.output_field.as_ref(),
        ) {
            return Err(PlanError::InvalidFragment { origin });
        }
        if !are_exprs_below(self.roots.as_slice(), self.expressions.len()) {
            return Err(PlanError::InvalidFragment { origin });
        }
        validate_fragment_expressions(self)
    }

    /// Converts a closed expression fragment (without unbound `ArgumentSlot`s) into a minimal
    /// `PlanGraph` suitable for host-side expression evaluation or filter pushdown translation.
    pub fn to_eval_graph(&self) -> PlanResult<PlanGraph> {
        self.validate()?;
        check_no_argument_slots(self.expressions.as_slice())?;
        let relation_schema = clone_or_empty_schema(self.input_schema.as_ref());
        let next_attribute_id = compute_next_attribute_id(relation_schema.attributes.as_slice());
        let next_site_id = compute_next_site_id(self.expressions.as_slice());
        let leaf = Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: true,
            }),
            schema: Deferred::Ready(relation_schema),
            origin: self.origin,
        };
        Ok(PlanGraph {
            root: PlanRoot::Relation(RelationId(0)),
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            data_types: self.data_types.clone(),
            values: self.values.clone(),
            expressions: self.expressions.clone(),
            relations: vec![leaf],
            commands: Vec::new(),
            resources: PlanResources {
                sources: Vec::new(),
                functions: self.functions.clone(),
                snapshots: Vec::new(),
            },
            next_attribute_id,
            next_site_id,
        })
    }

    fn is_fragment_expression_valid(&self, expr: &Expression, max_expr_rank: usize) -> bool {
        if let Deferred::Ready(field) = &expr.field
            && !is_field_valid(&self.symbols, self.data_types.len(), field)
        {
            return false;
        }
        match &expr.kind {
            ExpressionKind::Literal(tv) => {
                is_typed_value_valid(self.data_types.len(), &self.values, *tv)
            }
            ExpressionKind::Column(column) => self.is_fragment_column_valid(column),
            ExpressionKind::ArgumentSlot(index) => (*index as usize) < self.parameters.len(),
            ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. } => false,
            ExpressionKind::DefaultColumnValue => true,
            ExpressionKind::Unary {
                expression: child, ..
            } => (child.0 as usize) < max_expr_rank,
            ExpressionKind::Binary { left, right, .. } => {
                (left.0 as usize) < max_expr_rank && (right.0 as usize) < max_expr_rank
            }
            ExpressionKind::Cast(cast) => {
                (cast.expression.0 as usize) < max_expr_rank
                    && (cast.target_type.0 as usize) < self.data_types.len()
            }
            ExpressionKind::Case(case) => is_case_valid(case, max_expr_rank),
            ExpressionKind::InList(in_list) => {
                (in_list.expression.0 as usize) < max_expr_rank
                    && are_exprs_below(in_list.list.as_slice(), max_expr_rank)
            }
            ExpressionKind::Like(like) => {
                (like.expression.0 as usize) < max_expr_rank
                    && (like.pattern.0 as usize) < max_expr_rank
            }
            ExpressionKind::GetStructField(get) => {
                (get.expression.0 as usize) < max_expr_rank && self.symbols.contains(get.field_name)
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                (child.0 as usize) < max_expr_rank && (extraction.0 as usize) < max_expr_rank
            }
            ExpressionKind::UpdateFields(update) => {
                (update.struct_expr.0 as usize) < max_expr_rank
                    && are_symbols_valid(&self.symbols, update.field_path.as_slice())
                    && opt_expr_below(update.value_expr, max_expr_rank)
            }
            ExpressionKind::FunctionCall(call) => self.is_fragment_call_valid(call, max_expr_rank),
            ExpressionKind::Window(window) => {
                (window.function.0 as usize) < max_expr_rank
                    && is_window_spec_valid(&self.symbols, &window.spec, max_expr_rank)
            }
            ExpressionKind::Lambda(lambda) => {
                (lambda.body.0 as usize) < max_expr_rank
                    && are_lambda_params_valid(
                        &self.symbols,
                        self.data_types.len(),
                        lambda.parameters.as_slice(),
                    )
            }
            ExpressionKind::LambdaVariable { name, .. } => {
                are_symbols_valid(&self.symbols, name.as_slice())
            }
            ExpressionKind::GroupingSet(grouping) => is_grouping_set_valid(grouping, max_expr_rank),
            ExpressionKind::Wildcard { qualifier } => {
                are_symbols_valid(&self.symbols, qualifier.as_slice())
            }
            ExpressionKind::Alias(alias) => {
                (alias.expression.0 as usize) < max_expr_rank
                    && self.symbols.contains(alias.name)
                    && is_opt_metadata_valid(&self.symbols, &alias.metadata)
            }
            ExpressionKind::MultiAlias(alias) => {
                (alias.expression.0 as usize) < max_expr_rank
                    && are_symbols_valid(&self.symbols, alias.names.as_slice())
                    && is_opt_metadata_valid(&self.symbols, &alias.metadata)
            }
            ExpressionKind::Between(between) => {
                (between.expression.0 as usize) < max_expr_rank
                    && (between.low.0 as usize) < max_expr_rank
                    && (between.high.0 as usize) < max_expr_rank
            }
            ExpressionKind::UnresolvedRegex { pattern, .. } => self.symbols.contains(*pattern),
            ExpressionKind::Placeholder { name } => self.symbols.contains(*name),
            ExpressionKind::IdentifierClause { expression: child } => {
                (child.0 as usize) < max_expr_rank
            }
            ExpressionKind::UnresolvedTemporal { value, .. } => self.symbols.contains(*value),
            ExpressionKind::SortOrder(order) => (order.expression.0 as usize) < max_expr_rank,
        }
    }

    fn is_fragment_column_valid(&self, column: &ColumnReference) -> bool {
        match column {
            ColumnReference::Unresolved(unresolved) => {
                self.symbols.contains(unresolved.name)
                    && are_symbols_valid(&self.symbols, unresolved.qualifier.as_slice())
            }
            ColumnReference::Resolved(attr) => {
                opt_schema_contains_attribute(self.input_schema.as_ref(), *attr)
            }
            ColumnReference::Bound { attribute, .. } => {
                opt_schema_contains_attribute(self.input_schema.as_ref(), *attribute)
            }
        }
    }

    fn is_fragment_call_valid(&self, call: &FunctionCall, max_expr_rank: usize) -> bool {
        let fn_valid = match &call.function {
            Deferred::Ready(id) => (id.0 as usize) < self.functions.len(),
            Deferred::Pending(syntax) => {
                are_symbols_valid(&self.symbols, syntax.name.as_slice())
                    && opt_expr_below(syntax.filter, max_expr_rank)
                    && are_sort_orders_below(syntax.order_by.as_slice(), max_expr_rank)
            }
        };
        fn_valid
            && are_call_args_valid(&self.symbols, call.arguments.as_slice(), max_expr_rank)
            && are_opt_typed_values_valid(
                self.data_types.len(),
                self.values.len(),
                call.argument_constants.as_slice(),
            )
            && opt_expr_below(call.filter, max_expr_rank)
            && are_sort_orders_below(call.order_by.as_slice(), max_expr_rank)
    }
}

fn is_opt_typed_value_valid(
    type_count: usize,
    value_count: usize,
    opt: &Option<TypedValue>,
) -> bool {
    match opt {
        Some(tv) => {
            let dt_ok = (tv.data_type.0 as usize) < type_count;
            let val_ok = match tv.value {
                Some(vid) => (vid.0 as usize) < value_count,
                None => true,
            };
            dt_ok && val_ok
        }
        None => true,
    }
}

fn are_opt_typed_values_valid(
    type_count: usize,
    value_count: usize,
    values: &[Option<TypedValue>],
) -> bool {
    let mut i = 0usize;
    while i < values.len() {
        if !is_opt_typed_value_valid(type_count, value_count, &values[i]) {
            return false;
        }
        i += 1;
    }
    true
}

/// Compact local table builder for copying selected `Field` and `TypedValue` descriptors
/// out of a `PlanGraph` without cloning unrelated graph storage.
pub struct CompactTableBuilder {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub values: ValueStore,
    type_map: Vec<Option<DataTypeId>>,
    value_map: Vec<Option<ValueId>>,
}

impl CompactTableBuilder {
    pub fn new(src_type_count: usize, src_value_count: usize) -> Self {
        Self {
            symbols: SymbolTable::new(),
            data_types: Vec::new(),
            values: ValueStore::new(),
            type_map: vec![None; src_type_count],
            value_map: vec![None; src_value_count],
        }
    }

    pub fn copy_symbol(&mut self, src: &SymbolTable, id: SymbolId) -> PlanResult<SymbolId> {
        let Some(text) = src.get(id) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        self.symbols.intern(text)
    }

    pub fn copy_data_type(
        &mut self,
        src_symbols: &SymbolTable,
        src_types: &[DataType],
        root: DataTypeId,
    ) -> PlanResult<DataTypeId> {
        let idx = root.0 as usize;
        if idx >= src_types.len() || idx >= self.type_map.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(mapped) = self.type_map[idx] {
            return Ok(mapped);
        }
        let mut needed = vec![false; idx + 1];
        mark_reachable_types_from_id(src_types, root, needed.as_mut_slice())?;
        self.copy_needed_data_types(src_symbols, src_types, needed.as_slice(), idx)?;
        match self.type_map[idx] {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        }
    }

    fn copy_needed_data_types(
        &mut self,
        src_symbols: &SymbolTable,
        src_types: &[DataType],
        needed: &[bool],
        max_idx: usize,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i <= max_idx {
            if needed[i] && self.type_map[i].is_none() {
                let remapped = remap_data_type_with_opt_map(
                    &src_types[i],
                    src_symbols,
                    &mut self.symbols,
                    self.type_map.as_slice(),
                )?;
                let new_id = DataTypeId(self.data_types.len() as u32);
                self.data_types.push(remapped);
                self.type_map[i] = Some(new_id);
            }
            i += 1;
        }
        Ok(())
    }

    pub fn copy_field(
        &mut self,
        src_symbols: &SymbolTable,
        src_types: &[DataType],
        field: &Field,
    ) -> PlanResult<Field> {
        let name = self.copy_symbol(src_symbols, field.name)?;
        let data_type = self.copy_data_type(src_symbols, src_types, field.data_type)?;
        let metadata = copy_metadata(&field.metadata, src_symbols, &mut self.symbols)?;
        Ok(Field {
            name,
            data_type,
            nullable: field.nullable,
            metadata,
        })
    }

    pub fn copy_value(
        &mut self,
        src_symbols: &SymbolTable,
        src_values: &ValueStore,
        root: ValueId,
    ) -> PlanResult<ValueId> {
        let idx = root.0 as usize;
        if idx >= src_values.len() || idx >= self.value_map.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(mapped) = self.value_map[idx] {
            return Ok(mapped);
        }
        let mut needed = vec![false; idx + 1];
        mark_reachable_values_from_id(src_values, root, needed.as_mut_slice())?;
        self.copy_needed_values(src_symbols, src_values, needed.as_slice(), idx)?;
        match self.value_map[idx] {
            Some(mapped) => Ok(mapped),
            None => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        }
    }

    fn copy_needed_values(
        &mut self,
        src_symbols: &SymbolTable,
        src_values: &ValueStore,
        needed: &[bool],
        max_idx: usize,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i <= max_idx {
            if needed[i] && self.value_map[i].is_none() {
                self.copy_single_value_at(src_symbols, src_values, i)?;
            }
            i += 1;
        }
        Ok(())
    }

    fn copy_single_value_at(
        &mut self,
        src_symbols: &SymbolTable,
        src_values: &ValueStore,
        index: usize,
    ) -> PlanResult<()> {
        let Some(val) = src_values.get(ValueId(index as u32)) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let remapped = remap_value_with_opt_map(
            val,
            src_symbols,
            &mut self.symbols,
            self.value_map.as_slice(),
        )?;
        let new_id = self.values.add(remapped)?;
        self.value_map[index] = Some(new_id);
        Ok(())
    }

    pub fn into_parts(self) -> (SymbolTable, Vec<DataType>, ValueStore) {
        (self.symbols, self.data_types, self.values)
    }

    pub fn copy_typed_value(
        &mut self,
        src_symbols: &SymbolTable,
        src_types: &[DataType],
        src_values: &ValueStore,
        tv: TypedValue,
    ) -> PlanResult<TypedValue> {
        let data_type = self.copy_data_type(src_symbols, src_types, tv.data_type)?;
        let value = match tv.value {
            Some(vid) => Some(self.copy_value(src_symbols, src_values, vid)?),
            None => None,
        };
        Ok(TypedValue { data_type, value })
    }
}

impl PlanGraph {
    /// Extracts a self-contained portable `ExpressionFragment` containing only the expressions,
    /// symbols, data types, values, and bound function definitions reachable from `roots`.
    pub fn extract_expression_fragment(
        &self,
        roots: &[ExpressionId],
        input_schema: Option<RelationSchema>,
        parameters: Vec<Field>,
    ) -> PlanResult<ExpressionFragment> {
        if !self.is_valid_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let reachable_exprs = collect_reachable_fragment_expressions(self, roots)?;
        let mut tables = CompactTableBuilder::new(self.data_types.len(), self.values.len());
        let mut functions = Vec::new();
        let mut func_map = vec![None; self.resources.functions.len()];

        let mapped_input_schema = match &input_schema {
            Some(schema) => Some(copy_relation_schema(self, &mut tables, schema)?),
            None => None,
        };
        let mapped_parameters = copy_field_slice(self, &mut tables, parameters.as_slice())?;

        let (expressions, expr_map) = copy_reachable_expressions_into_fragment(
            self,
            reachable_exprs.as_slice(),
            &mut tables,
            &mut functions,
            func_map.as_mut_slice(),
        )?;
        let mapped_roots = map_expr_slice(expr_map.as_slice(), roots, Origin::none())?;
        let (output_field, origin) =
            extract_fragment_output_meta(expressions.as_slice(), mapped_roots.as_slice());

        let fragment = ExpressionFragment {
            context: self.context.clone(),
            input_schema: mapped_input_schema,
            parameters: mapped_parameters,
            symbols: tables.symbols,
            data_types: tables.data_types,
            values: tables.values,
            expressions,
            functions,
            roots: mapped_roots,
            output_field,
            origin,
        };
        fragment.validate()?;
        Ok(fragment)
    }

    /// Validates and imports a portable `ExpressionFragment` into this graph, substituting each
    /// `ArgumentSlot(i)` with `arg_bindings[i]` and remapping all local symbol, type, value,
    /// function, site, and expression IDs while preserving external identities.
    pub fn import_expression_fragment(
        &mut self,
        fragment: &ExpressionFragment,
        arg_bindings: &[ExpressionId],
        origin_override: Option<Origin>,
    ) -> PlanResult<Vec<ExpressionId>> {
        fragment.validate()?;
        if arg_bindings.len() != fragment.parameters.len() {
            return Err(PlanError::InvalidFragment {
                origin: fragment.origin,
            });
        }
        if !are_exprs_below(arg_bindings, self.expressions.len()) {
            return Err(PlanError::InvalidIndex {
                origin: fragment.origin,
            });
        }

        let symbol_map = import_symbol_table(self, &fragment.symbols)?;
        let type_map =
            import_data_type_table(self, fragment.data_types.as_slice(), symbol_map.as_slice())?;
        let value_map = import_value_store(self, &fragment.values, symbol_map.as_slice())?;
        let func_map =
            import_function_defs(self, fragment.functions.as_slice(), symbol_map.as_slice())?;

        let expr_map = import_all_fragment_expressions(
            self,
            fragment.expressions.as_slice(),
            arg_bindings,
            symbol_map.as_slice(),
            type_map.as_slice(),
            value_map.as_slice(),
            func_map.as_slice(),
            origin_override,
        )?;
        map_expr_slice(
            expr_map.as_slice(),
            fragment.roots.as_slice(),
            fragment.origin,
        )
    }

    /// Imports a direct `ExternalFunctionBinding` (without expansion or literal folding) into this
    /// `PlanGraph`, registering its `FunctionDefinition` and remapping its return field,
    /// coercions, and argument constants.
    pub fn import_external_function_binding(
        &mut self,
        binding: &ExternalFunctionBinding,
        origin: Origin,
    ) -> PlanResult<ImportedFunctionBinding> {
        if binding.expansion.is_some() || binding.folded_literal.is_some() {
            return Err(PlanError::InvalidResponse { origin });
        }
        let symbol_map = import_symbol_table(self, &binding.symbols)?;
        let type_map =
            import_data_type_table(self, binding.data_types.as_slice(), symbol_map.as_slice())?;
        let value_map = import_value_store(self, &binding.values, symbol_map.as_slice())?;
        let key_name = require_sym(symbol_map.as_slice(), binding.key_name)?;
        let primitive_name = require_sym(symbol_map.as_slice(), binding.primitive_name)?;
        let return_field = remap_field_with_maps(
            &binding.return_field,
            symbol_map.as_slice(),
            type_map.as_slice(),
        )?;
        let coercions = map_binding_coercions(binding.coercions.as_slice(), type_map.as_slice())?;
        let argument_constants = map_binding_argument_constants(
            binding.argument_constants.as_slice(),
            type_map.as_slice(),
            value_map.as_slice(),
        )?;
        let function_id = self.resources_mut().add_function(FunctionDefinition {
            key: FunctionKey {
                name: key_name,
                version: binding.key_version,
            },
            primitive: FunctionPrimitiveKey {
                name: primitive_name,
                version: binding.primitive_version,
            },
            kind: binding.kind,
            options: binding.options,
        })?;
        Ok(ImportedFunctionBinding {
            function_id,
            coercions,
            argument_constants,
            return_field,
            properties: binding.properties,
        })
    }
}

fn map_binding_coercions(
    coercions: &[Option<DataTypeId>],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Option<DataTypeId>>> {
    let mut out = Vec::with_capacity(coercions.len());
    let mut i = 0usize;
    while i < coercions.len() {
        let item = coercions[i];
        let mapped = match item {
            Some(dt) => Some(require_dt(type_map, dt)?),
            None => None,
        };
        out.push(mapped);
        i += 1;
    }
    Ok(out)
}

fn map_binding_argument_constants(
    constants: &[Option<TypedValue>],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(constants.len());
    let mut i = 0usize;
    while i < constants.len() {
        let item = constants[i];
        let mapped = match item {
            Some(tv) => {
                let data_type = require_dt(type_map, tv.data_type)?;
                let value = match tv.value {
                    Some(v) => Some(require_val(value_map, v)?),
                    None => None,
                };
                Some(TypedValue { data_type, value })
            }
            None => None,
        };
        out.push(mapped);
        i += 1;
    }
    Ok(out)
}

/// Imported artifacts of an `ExternalFunctionBinding` mapped into a target `PlanGraph`.
#[cfg_attr(not(lean), derive(Debug, Clone))]
pub struct ImportedFunctionBinding {
    pub function_id: FunctionId,
    pub coercions: Vec<Option<DataTypeId>>,
    pub argument_constants: Vec<Option<TypedValue>>,
    pub return_field: Field,
    pub properties: ExpressionProperties,
}

// --- Validation Helpers ---

fn are_all_data_types_valid(symbols: &SymbolTable, data_types: &[DataType]) -> bool {
    let mut i = 0usize;
    while i < data_types.len() {
        if !is_data_type_valid(symbols, &data_types[i], i) {
            return false;
        }
        i += 1;
    }
    true
}

fn are_all_values_valid(symbols: &SymbolTable, values: &ValueStore) -> bool {
    let mut i = 0usize;
    while i < values.len() {
        let Some(val) = values.get(ValueId(i as u32)) else {
            return false;
        };
        if !is_value_valid(symbols, val, i) {
            return false;
        }
        i += 1;
    }
    true
}

fn are_all_functions_valid(symbols: &SymbolTable, functions: &[FunctionDefinition]) -> bool {
    let mut i = 0usize;
    while i < functions.len() {
        if !symbols.contains(functions[i].key.name)
            || !symbols.contains(functions[i].primitive.name)
        {
            return false;
        }
        i += 1;
    }
    true
}

fn is_opt_relation_schema_valid(
    symbols: &SymbolTable,
    type_count: usize,
    schema: Option<&RelationSchema>,
) -> bool {
    let Some(schema) = schema else {
        return true;
    };
    if !is_metadata_valid(symbols, &schema.metadata) {
        return false;
    }
    are_all_attributes_valid(symbols, type_count, schema.attributes.as_slice())
}

fn are_all_attributes_valid(
    symbols: &SymbolTable,
    type_count: usize,
    attributes: &[Attribute],
) -> bool {
    let mut i = 0usize;
    while i < attributes.len() {
        if !is_field_valid(symbols, type_count, &attributes[i].field) {
            return false;
        }
        i += 1;
    }
    true
}

fn are_all_fields_valid(symbols: &SymbolTable, type_count: usize, fields: &[Field]) -> bool {
    let mut i = 0usize;
    while i < fields.len() {
        if !is_field_valid(symbols, type_count, &fields[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_opt_field_valid(symbols: &SymbolTable, type_count: usize, field: Option<&Field>) -> bool {
    match field {
        Some(f) => is_field_valid(symbols, type_count, f),
        None => true,
    }
}

fn validate_fragment_expressions(fragment: &ExpressionFragment) -> PlanResult<()> {
    let mut i = 0usize;
    while i < fragment.expressions.len() {
        if !fragment.is_fragment_expression_valid(&fragment.expressions[i], i) {
            return Err(PlanError::InvalidFragment {
                origin: fragment.expressions[i].origin,
            });
        }
        i += 1;
    }
    Ok(())
}

fn check_no_argument_slots(expressions: &[Expression]) -> PlanResult<()> {
    let mut i = 0usize;
    while i < expressions.len() {
        if matches!(expressions[i].kind, ExpressionKind::ArgumentSlot(_)) {
            return Err(PlanError::InvalidFragment {
                origin: expressions[i].origin,
            });
        }
        i += 1;
    }
    Ok(())
}

fn clone_or_empty_schema(schema: Option<&RelationSchema>) -> RelationSchema {
    match schema {
        Some(s) => s.clone(),
        None => RelationSchema::new(Vec::new()),
    }
}

fn compute_next_attribute_id(attributes: &[Attribute]) -> u32 {
    let mut next = 1u32;
    let mut i = 0usize;
    while i < attributes.len() {
        let candidate = attributes[i].id.0.saturating_add(1);
        if candidate > next {
            next = candidate;
        }
        i += 1;
    }
    next
}

fn expr_site_next(expr: &Expression) -> u32 {
    match &expr.kind {
        ExpressionKind::FunctionCall(call) => call.site.0.saturating_add(1),
        _ => 1,
    }
}

fn compute_next_site_id(expressions: &[Expression]) -> u32 {
    let mut next = 1u32;
    let mut i = 0usize;
    while i < expressions.len() {
        let candidate = expr_site_next(&expressions[i]);
        if candidate > next {
            next = candidate;
        }
        i += 1;
    }
    next
}

fn opt_schema_contains_attribute(schema: Option<&RelationSchema>, attribute: AttributeId) -> bool {
    match schema {
        Some(s) => attributes_contain_id(s.attributes.as_slice(), attribute),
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

fn are_symbols_valid(symbols: &SymbolTable, list: &[SymbolId]) -> bool {
    let mut i = 0usize;
    while i < list.len() {
        if !symbols.contains(list[i]) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_metadata_valid(symbols: &SymbolTable, metadata: &Metadata) -> bool {
    let mut i = 0usize;
    while i < metadata.entries.len() {
        if !symbols.contains(metadata.entries[i].key)
            || !symbols.contains(metadata.entries[i].value)
        {
            return false;
        }
        i += 1;
    }
    true
}

fn is_opt_metadata_valid(symbols: &SymbolTable, metadata: &Option<Metadata>) -> bool {
    match metadata {
        Some(meta) => is_metadata_valid(symbols, meta),
        None => true,
    }
}

fn is_field_valid(symbols: &SymbolTable, type_count: usize, field: &Field) -> bool {
    symbols.contains(field.name)
        && (field.data_type.0 as usize) < type_count
        && is_metadata_valid(symbols, &field.metadata)
}

fn are_union_fields_valid(symbols: &SymbolTable, type_count: usize, fields: &[UnionField]) -> bool {
    let mut i = 0usize;
    while i < fields.len() {
        if !is_field_valid(symbols, type_count, &fields[i].field) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_data_type_valid(symbols: &SymbolTable, dt: &DataType, max_type_rank: usize) -> bool {
    match dt {
        DataType::Timestamp {
            zone: TimestampZone::Named(sym),
            ..
        } => symbols.contains(*sym),
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => is_field_valid(symbols, max_type_rank, item),
        DataType::Struct { fields } => {
            are_all_fields_valid(symbols, max_type_rank, fields.as_slice())
        }
        DataType::Map {
            entry_name,
            key,
            value,
            ..
        } => {
            symbols.contains(*entry_name)
                && is_field_valid(symbols, max_type_rank, key)
                && is_field_valid(symbols, max_type_rank, value)
        }
        DataType::Union { fields, .. } => {
            are_union_fields_valid(symbols, max_type_rank, fields.as_slice())
        }
        DataType::Dictionary { key, value } => {
            (key.0 as usize) < max_type_rank && (value.0 as usize) < max_type_rank
        }
        _ => true,
    }
}

fn is_opt_value_below(item: Option<ValueId>, max_rank: usize) -> bool {
    match item {
        Some(id) => (id.0 as usize) < max_rank,
        None => true,
    }
}

fn are_opt_values_below(items: &[Option<ValueId>], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < items.len() {
        if !is_opt_value_below(items[i], max_rank) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_value_valid(symbols: &SymbolTable, value: &Value, max_value_rank: usize) -> bool {
    match value {
        Value::Utf8(sym) => symbols.contains(*sym),
        Value::List(items) | Value::Struct(items) => {
            are_opt_values_below(items.as_slice(), max_value_rank)
        }
        Value::Map { keys, values } => {
            keys.len() == values.len()
                && are_opt_values_below(keys.as_slice(), max_value_rank)
                && are_opt_values_below(values.as_slice(), max_value_rank)
        }
        _ => true,
    }
}

fn is_typed_value_valid(type_count: usize, values: &ValueStore, tv: TypedValue) -> bool {
    if (tv.data_type.0 as usize) >= type_count {
        return false;
    }
    match tv.value {
        Some(id) => values.contains(id),
        None => true,
    }
}

fn opt_expr_below(expr: Option<ExpressionId>, max_rank: usize) -> bool {
    match expr {
        Some(id) => (id.0 as usize) < max_rank,
        None => true,
    }
}

fn are_exprs_below(exprs: &[ExpressionId], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < exprs.len() {
        if (exprs[i].0 as usize) >= max_rank {
            return false;
        }
        i += 1;
    }
    true
}

fn are_sort_orders_below(orders: &[SortOrderExpr], max_rank: usize) -> bool {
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
        let (w, t) = branches[i];
        if (w.0 as usize) >= max_rank || (t.0 as usize) >= max_rank {
            return false;
        }
        i += 1;
    }
    true
}

fn is_case_valid(case: &CaseExpression, max_rank: usize) -> bool {
    opt_expr_below(case.operand, max_rank)
        && opt_expr_below(case.else_expr, max_rank)
        && are_case_branches_below(case.when_then.as_slice(), max_rank)
}

fn is_opt_symbol_valid(symbols: &SymbolTable, name: Option<SymbolId>) -> bool {
    match name {
        Some(sym) => symbols.contains(sym),
        None => true,
    }
}

fn are_call_args_valid(symbols: &SymbolTable, args: &[CallArgument], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < args.len() {
        if (args[i].expression.0 as usize) >= max_rank
            || !is_opt_symbol_valid(symbols, args[i].name)
        {
            return false;
        }
        i += 1;
    }
    true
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

fn is_opt_window_frame_valid(frame: Option<&WindowFrame>, max_rank: usize) -> bool {
    match frame {
        Some(f) => {
            is_window_boundary_valid(f.lower, max_rank)
                && is_window_boundary_valid(f.upper, max_rank)
        }
        None => true,
    }
}

fn is_window_spec_valid(symbols: &SymbolTable, spec: &WindowSpec, max_rank: usize) -> bool {
    match spec {
        WindowSpec::Named(sym) => symbols.contains(*sym),
        WindowSpec::Inline {
            cluster_by,
            partition_by,
            order_by,
            frame,
        } => {
            are_exprs_below(cluster_by.as_slice(), max_rank)
                && are_exprs_below(partition_by.as_slice(), max_rank)
                && are_sort_orders_below(order_by.as_slice(), max_rank)
                && is_opt_window_frame_valid(frame.as_ref(), max_rank)
        }
    }
}

fn are_lambda_params_valid(
    symbols: &SymbolTable,
    type_count: usize,
    params: &[LambdaParam],
) -> bool {
    let mut i = 0usize;
    while i < params.len() {
        if !are_symbols_valid(symbols, params[i].name.as_slice()) {
            return false;
        }
        if let Deferred::Ready(field) = &params[i].field
            && !is_field_valid(symbols, type_count, field)
        {
            return false;
        }
        i += 1;
    }
    true
}

fn are_grouping_sets_below(sets: &[Vec<ExpressionId>], max_rank: usize) -> bool {
    let mut i = 0usize;
    while i < sets.len() {
        if !are_exprs_below(sets[i].as_slice(), max_rank) {
            return false;
        }
        i += 1;
    }
    true
}

fn is_grouping_set_valid(grouping: &GroupingSetExpr, max_rank: usize) -> bool {
    match grouping {
        GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
            are_exprs_below(items.as_slice(), max_rank)
        }
        GroupingSetExpr::GroupingSets(sets) => are_grouping_sets_below(sets.as_slice(), max_rank),
    }
}

// --- Reachability & Extraction Helpers ---

fn collect_initial_fragment_stack(
    expr_count: usize,
    roots: &[ExpressionId],
) -> PlanResult<Vec<ExpressionId>> {
    let mut stack = Vec::with_capacity(roots.len());
    let mut i = 0usize;
    while i < roots.len() {
        let root = roots[i];
        if (root.0 as usize) >= expr_count {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        }
        stack.push(root);
        i += 1;
    }
    Ok(stack)
}

fn visit_fragment_expr(
    graph: &PlanGraph,
    id: ExpressionId,
    reachable: &mut [bool],
    stack: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let idx = id.0 as usize;
    if idx >= reachable.len() {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    }
    if !reachable[idx] {
        let expr = &graph.expressions[idx];
        if is_disallowed_in_expression_fragment(&expr.kind) {
            return Err(PlanError::InvalidFragment {
                origin: expr.origin,
            });
        }
        reachable[idx] = true;
        expr.push_children(stack);
    }
    Ok(())
}

fn collect_reachable_fragment_expressions(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> PlanResult<Vec<bool>> {
    let mut reachable = vec![false; graph.expressions.len()];
    let mut stack = collect_initial_fragment_stack(graph.expressions.len(), roots)?;
    while let Some(id) = stack.pop() {
        visit_fragment_expr(graph, id, reachable.as_mut_slice(), &mut stack)?;
    }
    Ok(reachable)
}

fn is_disallowed_in_expression_fragment(kind: &ExpressionKind) -> bool {
    matches!(
        kind,
        ExpressionKind::OuterReference { .. }
            | ExpressionKind::ScalarSubquery { .. }
            | ExpressionKind::Exists { .. }
            | ExpressionKind::InSubquery { .. }
            | ExpressionKind::TableArgument { .. }
            | ExpressionKind::SubqueryRef { .. }
    )
}

fn mark_reachable_types_from_id(
    src_types: &[DataType],
    root: DataTypeId,
    needed: &mut [bool],
) -> PlanResult<()> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= src_types.len() || idx >= needed.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if !needed[idx] {
            needed[idx] = true;
            push_data_type_children(&src_types[idx], &mut stack);
        }
    }
    Ok(())
}

fn push_struct_field_types(fields: &[Field], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].data_type);
        i += 1;
    }
}

fn push_union_field_types(fields: &[UnionField], stack: &mut Vec<DataTypeId>) {
    let mut i = 0usize;
    while i < fields.len() {
        stack.push(fields[i].field.data_type);
        i += 1;
    }
}

fn push_data_type_children(dt: &DataType, stack: &mut Vec<DataTypeId>) {
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => stack.push(item.data_type),
        DataType::Struct { fields } => push_struct_field_types(fields.as_slice(), stack),
        DataType::Map { key, value, .. } => {
            stack.push(key.data_type);
            stack.push(value.data_type);
        }
        DataType::Union { fields, .. } => push_union_field_types(fields.as_slice(), stack),
        DataType::Dictionary { key, value } => {
            stack.push(*key);
            stack.push(*value);
        }
        _ => {}
    }
}

fn mark_reachable_values_from_id(
    src_values: &ValueStore,
    root: ValueId,
    needed: &mut [bool],
) -> PlanResult<()> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let idx = id.0 as usize;
        if idx >= src_values.len() || idx >= needed.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if !needed[idx] {
            needed[idx] = true;
            let Some(val) = src_values.get(id) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            push_value_children(val, &mut stack);
        }
    }
    Ok(())
}

fn push_opt_value_id(item: Option<ValueId>, stack: &mut Vec<ValueId>) {
    if let Some(id) = item {
        stack.push(id);
    }
}

fn push_opt_value_ids(items: &[Option<ValueId>], stack: &mut Vec<ValueId>) {
    let mut i = 0usize;
    while i < items.len() {
        push_opt_value_id(items[i], stack);
        i += 1;
    }
}

fn push_value_children(val: &Value, stack: &mut Vec<ValueId>) {
    match val {
        Value::List(items) | Value::Struct(items) => {
            push_opt_value_ids(items.as_slice(), stack);
        }
        Value::Map { keys, values } => {
            push_opt_value_ids(keys.as_slice(), stack);
            push_opt_value_ids(values.as_slice(), stack);
        }
        _ => {}
    }
}

fn copy_opt_metadata(
    metadata: &Option<Metadata>,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
) -> PlanResult<Option<Metadata>> {
    match metadata {
        Some(meta) => Ok(Some(copy_metadata(meta, src_symbols, dest_symbols)?)),
        None => Ok(None),
    }
}

fn copy_metadata(
    metadata: &Metadata,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    let mut i = 0usize;
    while i < metadata.entries.len() {
        let entry = &metadata.entries[i];
        let Some(key_str) = src_symbols.get(entry.key) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let Some(val_str) = src_symbols.get(entry.value) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        entries.push(MetadataEntry {
            key: dest_symbols.intern(key_str)?,
            value: dest_symbols.intern(val_str)?,
        });
        i += 1;
    }
    Ok(Metadata { entries })
}

fn remap_field_with_opt_type_map(
    field: &Field,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Field> {
    let Some(name_str) = src_symbols.get(field.name) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let name = dest_symbols.intern(name_str)?;
    let Some(&Some(data_type)) = type_map.get(field.data_type.0 as usize) else {
        return Err(PlanError::InvalidIndex {
            origin: Origin::none(),
        });
    };
    let metadata = copy_metadata(&field.metadata, src_symbols, dest_symbols)?;
    Ok(Field {
        name,
        data_type,
        nullable: field.nullable,
        metadata,
    })
}

fn remap_struct_fields_with_opt_map(
    fields: &[Field],
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(remap_field_with_opt_type_map(
            &fields[i],
            src_symbols,
            dest_symbols,
            type_map,
        )?);
        i += 1;
    }
    Ok(out)
}

fn remap_union_fields_with_opt_map(
    fields: &[UnionField],
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<Vec<UnionField>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(UnionField {
            tag: fields[i].tag,
            field: remap_field_with_opt_type_map(
                &fields[i].field,
                src_symbols,
                dest_symbols,
                type_map,
            )?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_data_type_with_opt_map(
    dt: &DataType,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    type_map: &[Option<DataTypeId>],
) -> PlanResult<DataType> {
    match dt {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => {
                    let Some(s) = src_symbols.get(*sym) else {
                        return Err(PlanError::InvalidIndex {
                            origin: Origin::none(),
                        });
                    };
                    TimestampZone::Named(dest_symbols.intern(s)?)
                }
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: remap_field_with_opt_type_map(item, src_symbols, dest_symbols, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field_with_opt_type_map(item, src_symbols, dest_symbols, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field_with_opt_type_map(item, src_symbols, dest_symbols, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_struct_fields_with_opt_map(
                fields.as_slice(),
                src_symbols,
                dest_symbols,
                type_map,
            )?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => {
            let Some(s) = src_symbols.get(*entry_name) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(DataType::Map {
                entry_name: dest_symbols.intern(s)?,
                key: remap_field_with_opt_type_map(key, src_symbols, dest_symbols, type_map)?,
                value: remap_field_with_opt_type_map(value, src_symbols, dest_symbols, type_map)?,
                keys_sorted: *keys_sorted,
            })
        }
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields_with_opt_map(
                fields.as_slice(),
                src_symbols,
                dest_symbols,
                type_map,
            )?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => {
            let Some(&Some(mapped_key)) = type_map.get(key.0 as usize) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            let Some(&Some(mapped_value)) = type_map.get(value.0 as usize) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(DataType::Dictionary {
                key: mapped_key,
                value: mapped_value,
            })
        }
        other => Ok(other.clone()),
    }
}

fn remap_one_opt_value_with_opt_map(
    item: Option<ValueId>,
    value_map: &[Option<ValueId>],
) -> PlanResult<Option<ValueId>> {
    match item {
        Some(id) => match value_map.get(id.0 as usize) {
            Some(&Some(mapped)) => Ok(Some(mapped)),
            _ => Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            }),
        },
        None => Ok(None),
    }
}

fn remap_opt_values_with_opt_map(
    items: &[Option<ValueId>],
    value_map: &[Option<ValueId>],
) -> PlanResult<Vec<Option<ValueId>>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(remap_one_opt_value_with_opt_map(items[i], value_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_value_with_opt_map(
    val: &Value,
    src_symbols: &SymbolTable,
    dest_symbols: &mut SymbolTable,
    value_map: &[Option<ValueId>],
) -> PlanResult<Value> {
    match val {
        Value::Utf8(sym) => {
            let Some(s) = src_symbols.get(*sym) else {
                return Err(PlanError::InvalidIndex {
                    origin: Origin::none(),
                });
            };
            Ok(Value::Utf8(dest_symbols.intern(s)?))
        }
        Value::List(items) => Ok(Value::List(remap_opt_values_with_opt_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Struct(items) => Ok(Value::Struct(remap_opt_values_with_opt_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: remap_opt_values_with_opt_map(keys.as_slice(), value_map)?,
            values: remap_opt_values_with_opt_map(values.as_slice(), value_map)?,
        }),
        other => Ok(other.clone()),
    }
}

fn copy_relation_schema(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    schema: &RelationSchema,
) -> PlanResult<RelationSchema> {
    let mut attributes = Vec::with_capacity(schema.attributes.len());
    let mut i = 0usize;
    while i < schema.attributes.len() {
        let attr = &schema.attributes[i];
        attributes.push(Attribute {
            id: attr.id,
            field: tables.copy_field(&graph.symbols, graph.data_types.as_slice(), &attr.field)?,
        });
        i += 1;
    }
    let metadata = copy_metadata(&schema.metadata, &graph.symbols, &mut tables.symbols)?;
    Ok(RelationSchema {
        attributes,
        metadata,
    })
}

fn copy_field_slice(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    fields: &[Field],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(tables.copy_field(&graph.symbols, graph.data_types.as_slice(), &fields[i])?);
        i += 1;
    }
    Ok(out)
}

fn copy_symbol_slice(
    src: &SymbolTable,
    tables: &mut CompactTableBuilder,
    symbols: &[SymbolId],
) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(symbols.len());
    let mut i = 0usize;
    while i < symbols.len() {
        out.push(tables.copy_symbol(src, symbols[i])?);
        i += 1;
    }
    Ok(out)
}

fn copy_function_id(
    graph: &PlanGraph,
    id: FunctionId,
    tables: &mut CompactTableBuilder,
    functions: &mut Vec<FunctionDefinition>,
    func_map: &mut [Option<FunctionId>],
) -> PlanResult<FunctionId> {
    let idx = id.0 as usize;
    if idx >= func_map.len() {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    }
    let existing = func_map[idx];
    if let Some(mapped) = existing {
        return Ok(mapped);
    }
    let Some(def) = graph.resources.function(id) else {
        return Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        });
    };
    let copied = FunctionDefinition {
        key: FunctionKey {
            name: tables.copy_symbol(&graph.symbols, def.key.name)?,
            version: def.key.version,
        },
        primitive: FunctionPrimitiveKey {
            name: tables.copy_symbol(&graph.symbols, def.primitive.name)?,
            version: def.primitive.version,
        },
        kind: def.kind,
        options: def.options,
    };
    let new_id = FunctionId(functions.len() as u32);
    functions.push(copied);
    func_map[idx] = Some(new_id);
    Ok(new_id)
}

fn map_expr_id(
    expr_map: &[Option<ExpressionId>],
    id: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match expr_map.get(id.0 as usize) {
        Some(&Some(mapped)) => Ok(mapped),
        _ => Err(PlanError::InvalidFragment { origin }),
    }
}

fn map_opt_expr_id(
    expr_map: &[Option<ExpressionId>],
    id: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    match id {
        Some(id) => Ok(Some(map_expr_id(expr_map, id, origin)?)),
        None => Ok(None),
    }
}

fn map_expr_slice(
    expr_map: &[Option<ExpressionId>],
    ids: &[ExpressionId],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(ids.len());
    let mut i = 0usize;
    while i < ids.len() {
        out.push(map_expr_id(expr_map, ids[i], origin)?);
        i += 1;
    }
    Ok(out)
}

fn map_case_branches(
    expr_map: &[Option<ExpressionId>],
    branches: &[(ExpressionId, ExpressionId)],
    origin: Origin,
) -> PlanResult<Vec<(ExpressionId, ExpressionId)>> {
    let mut out = Vec::with_capacity(branches.len());
    let mut i = 0usize;
    while i < branches.len() {
        let (w, t) = branches[i];
        out.push((
            map_expr_id(expr_map, w, origin)?,
            map_expr_id(expr_map, t, origin)?,
        ));
        i += 1;
    }
    Ok(out)
}

fn map_grouping_sets(
    expr_map: &[Option<ExpressionId>],
    sets: &[Vec<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<Vec<ExpressionId>>> {
    let mut out = Vec::with_capacity(sets.len());
    let mut i = 0usize;
    while i < sets.len() {
        out.push(map_expr_slice(expr_map, sets[i].as_slice(), origin)?);
        i += 1;
    }
    Ok(out)
}

fn map_sort_orders(
    expr_map: &[Option<ExpressionId>],
    orders: &[SortOrderExpr],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out = Vec::with_capacity(orders.len());
    let mut i = 0usize;
    while i < orders.len() {
        let order = &orders[i];
        out.push(SortOrderExpr {
            expression: map_expr_id(expr_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        });
        i += 1;
    }
    Ok(out)
}

fn map_window_boundary(
    expr_map: &[Option<ExpressionId>],
    boundary: WindowFrameBoundary,
    origin: Origin,
) -> PlanResult<WindowFrameBoundary> {
    match boundary {
        WindowFrameBoundary::UnboundedPreceding => Ok(WindowFrameBoundary::UnboundedPreceding),
        WindowFrameBoundary::CurrentRow => Ok(WindowFrameBoundary::CurrentRow),
        WindowFrameBoundary::UnboundedFollowing => Ok(WindowFrameBoundary::UnboundedFollowing),
        WindowFrameBoundary::Preceding(id) => Ok(WindowFrameBoundary::Preceding(map_expr_id(
            expr_map, id, origin,
        )?)),
        WindowFrameBoundary::Following(id) => Ok(WindowFrameBoundary::Following(map_expr_id(
            expr_map, id, origin,
        )?)),
        WindowFrameBoundary::Value(id) => Ok(WindowFrameBoundary::Value(map_expr_id(
            expr_map, id, origin,
        )?)),
    }
}

fn copy_call_args_into_fragment(
    src_symbols: &SymbolTable,
    tables: &mut CompactTableBuilder,
    args: &[CallArgument],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        let arg = &args[i];
        let name = match arg.name {
            Some(sym) => Some(tables.copy_symbol(src_symbols, sym)?),
            None => None,
        };
        out.push(CallArgument {
            name,
            expression: map_expr_id(expr_map, arg.expression, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn copy_lambda_params_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    params: &[LambdaParam],
) -> PlanResult<Vec<LambdaParam>> {
    let mut out = Vec::with_capacity(params.len());
    let mut i = 0usize;
    while i < params.len() {
        let p = &params[i];
        let field = match &p.field {
            Deferred::Ready(f) => Deferred::Ready(tables.copy_field(
                &graph.symbols,
                graph.data_types.as_slice(),
                f,
            )?),
            Deferred::Pending(()) => Deferred::Pending(()),
        };
        out.push(LambdaParam {
            name: copy_symbol_slice(&graph.symbols, tables, p.name.as_slice())?,
            id: p.id,
            field,
        });
        i += 1;
    }
    Ok(out)
}

fn copy_reachable_expressions_into_fragment(
    graph: &PlanGraph,
    reachable_exprs: &[bool],
    tables: &mut CompactTableBuilder,
    functions: &mut Vec<FunctionDefinition>,
    func_map: &mut [Option<FunctionId>],
) -> PlanResult<(Vec<Expression>, Vec<Option<ExpressionId>>)> {
    let mut expr_map: Vec<Option<ExpressionId>> = vec![None; graph.expressions.len()];
    let mut expressions = Vec::new();
    let mut i = 0usize;
    while i < graph.expressions.len() {
        if i < reachable_exprs.len() && reachable_exprs[i] {
            let mapped_expr = copy_expression_into_fragment(
                graph,
                &graph.expressions[i],
                tables,
                functions,
                func_map,
                expr_map.as_slice(),
            )?;
            let new_id = ExpressionId(expressions.len() as u32);
            expressions.push(mapped_expr);
            expr_map[i] = Some(new_id);
        }
        i += 1;
    }
    Ok((expressions, expr_map))
}

fn extract_fragment_output_meta(
    expressions: &[Expression],
    mapped_roots: &[ExpressionId],
) -> (Option<Field>, Origin) {
    if mapped_roots.len() == 1 {
        let idx = mapped_roots[0].0 as usize;
        if idx < expressions.len() {
            let root_expr = &expressions[idx];
            return (root_expr.field.as_ready().cloned(), root_expr.origin);
        }
    }
    (None, Origin::none())
}

fn copy_expression_into_fragment(
    graph: &PlanGraph,
    expr: &Expression,
    tables: &mut CompactTableBuilder,
    functions: &mut Vec<FunctionDefinition>,
    func_map: &mut [Option<FunctionId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let origin = expr.origin;
    let field = match &expr.field {
        Deferred::Ready(f) => {
            Deferred::Ready(tables.copy_field(&graph.symbols, graph.data_types.as_slice(), f)?)
        }
        Deferred::Pending(()) => Deferred::Pending(()),
    };
    let kind = copy_expression_kind_into_fragment(
        graph, &expr.kind, origin, tables, functions, func_map, expr_map,
    )?;
    Ok(Expression {
        kind,
        field,
        properties: expr.properties,
        origin,
    })
}

fn copy_expression_kind_into_fragment(
    graph: &PlanGraph,
    kind: &ExpressionKind,
    origin: Origin,
    tables: &mut CompactTableBuilder,
    functions: &mut Vec<FunctionDefinition>,
    func_map: &mut [Option<FunctionId>],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<ExpressionKind> {
    match kind {
        ExpressionKind::Literal(tv) => Ok(ExpressionKind::Literal(tables.copy_typed_value(
            &graph.symbols,
            graph.data_types.as_slice(),
            &graph.values,
            *tv,
        )?)),
        ExpressionKind::Column(column) => Ok(ExpressionKind::Column(match column {
            ColumnReference::Unresolved(u) => ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: copy_symbol_slice(&graph.symbols, tables, u.qualifier.as_slice())?,
                name: tables.copy_symbol(&graph.symbols, u.name)?,
                plan_id: u.plan_id,
                is_metadata_column: u.is_metadata_column,
                resolved_index: u.resolved_index,
            }),
            ColumnReference::Resolved(attr) => ColumnReference::Resolved(*attr),
            ColumnReference::Bound { attribute, slot } => ColumnReference::Bound {
                attribute: *attribute,
                slot: *slot,
            },
        })),
        ExpressionKind::ArgumentSlot(index) => Ok(ExpressionKind::ArgumentSlot(*index)),
        ExpressionKind::DefaultColumnValue => Ok(ExpressionKind::DefaultColumnValue),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(ExpressionKind::Unary {
            operator: *operator,
            expression: map_expr_id(expr_map, *child, origin)?,
        }),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(ExpressionKind::Binary {
            operator: *operator,
            left: map_expr_id(expr_map, *left, origin)?,
            right: map_expr_id(expr_map, *right, origin)?,
        }),
        ExpressionKind::Cast(cast) => Ok(ExpressionKind::Cast(CastExpression {
            expression: map_expr_id(expr_map, cast.expression, origin)?,
            target_type: tables.copy_data_type(
                &graph.symbols,
                graph.data_types.as_slice(),
                cast.target_type,
            )?,
            naming: cast.naming,
            is_try: cast.is_try,
        })),
        ExpressionKind::Case(case) => Ok(ExpressionKind::Case(CaseExpression {
            operand: map_opt_expr_id(expr_map, case.operand, origin)?,
            when_then: map_case_branches(expr_map, case.when_then.as_slice(), origin)?,
            else_expr: map_opt_expr_id(expr_map, case.else_expr, origin)?,
        })),
        ExpressionKind::InList(in_list) => Ok(ExpressionKind::InList(InListExpression {
            expression: map_expr_id(expr_map, in_list.expression, origin)?,
            list: map_expr_slice(expr_map, in_list.list.as_slice(), origin)?,
            negated: in_list.negated,
        })),
        ExpressionKind::Like(like) => Ok(ExpressionKind::Like(LikeExpression {
            expression: map_expr_id(expr_map, like.expression, origin)?,
            pattern: map_expr_id(expr_map, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        })),
        ExpressionKind::GetStructField(get) => Ok(ExpressionKind::GetStructField(GetStructField {
            expression: map_expr_id(expr_map, get.expression, origin)?,
            field_index: get.field_index,
            field_name: tables.copy_symbol(&graph.symbols, get.field_name)?,
        })),
        ExpressionKind::ExtractValue { child, extraction } => Ok(ExpressionKind::ExtractValue {
            child: map_expr_id(expr_map, *child, origin)?,
            extraction: map_expr_id(expr_map, *extraction, origin)?,
        }),
        ExpressionKind::UpdateFields(update) => Ok(ExpressionKind::UpdateFields(UpdateFields {
            struct_expr: map_expr_id(expr_map, update.struct_expr, origin)?,
            field_path: copy_symbol_slice(&graph.symbols, tables, update.field_path.as_slice())?,
            value_expr: map_opt_expr_id(expr_map, update.value_expr, origin)?,
        })),
        ExpressionKind::FunctionCall(call) => {
            let function = match &call.function {
                Deferred::Ready(id) => {
                    Deferred::Ready(copy_function_id(graph, *id, tables, functions, func_map)?)
                }
                Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                    name: copy_symbol_slice(&graph.symbols, tables, syntax.name.as_slice())?,
                    inline_id: syntax.inline_id,
                    inline_is_aggregate: syntax.inline_is_aggregate,
                    is_distinct: syntax.is_distinct,
                    is_user_defined: syntax.is_user_defined,
                    is_internal: syntax.is_internal,
                    ignore_nulls: syntax.ignore_nulls,
                    filter: map_opt_expr_id(expr_map, syntax.filter, origin)?,
                    order_by: map_sort_orders(expr_map, syntax.order_by.as_slice(), origin)?,
                    capabilities: syntax.capabilities,
                }),
            };
            let arguments = copy_call_args_into_fragment(
                &graph.symbols,
                tables,
                call.arguments.as_slice(),
                expr_map,
                origin,
            )?;
            let argument_constants = copy_opt_typed_values_into_fragment(
                graph,
                tables,
                call.argument_constants.as_slice(),
            )?;
            Ok(ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function,
                arguments,
                argument_constants,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: map_opt_expr_id(expr_map, call.filter, origin)?,
                order_by: map_sort_orders(expr_map, call.order_by.as_slice(), origin)?,
            }))
        }
        ExpressionKind::Window(window) => {
            let spec = match &window.spec {
                WindowSpec::Named(sym) => {
                    WindowSpec::Named(tables.copy_symbol(&graph.symbols, *sym)?)
                }
                WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                } => {
                    let frame = match frame {
                        Some(f) => Some(WindowFrame {
                            kind: f.kind,
                            lower: map_window_boundary(expr_map, f.lower, origin)?,
                            upper: map_window_boundary(expr_map, f.upper, origin)?,
                        }),
                        None => None,
                    };
                    WindowSpec::Inline {
                        cluster_by: map_expr_slice(expr_map, cluster_by.as_slice(), origin)?,
                        partition_by: map_expr_slice(expr_map, partition_by.as_slice(), origin)?,
                        order_by: map_sort_orders(expr_map, order_by.as_slice(), origin)?,
                        frame,
                    }
                }
            };
            Ok(ExpressionKind::Window(WindowExpression {
                function: map_expr_id(expr_map, window.function, origin)?,
                spec,
            }))
        }
        ExpressionKind::Lambda(lambda) => Ok(ExpressionKind::Lambda(LambdaExpression {
            parameters: copy_lambda_params_into_fragment(
                graph,
                tables,
                lambda.parameters.as_slice(),
            )?,
            body: map_expr_id(expr_map, lambda.body, origin)?,
        })),
        ExpressionKind::LambdaVariable { name, id } => Ok(ExpressionKind::LambdaVariable {
            name: copy_symbol_slice(&graph.symbols, tables, name.as_slice())?,
            id: *id,
        }),
        ExpressionKind::GroupingSet(grouping) => Ok(ExpressionKind::GroupingSet(match grouping {
            GroupingSetExpr::Rollup(items) => {
                GroupingSetExpr::Rollup(map_expr_slice(expr_map, items.as_slice(), origin)?)
            }
            GroupingSetExpr::Cube(items) => {
                GroupingSetExpr::Cube(map_expr_slice(expr_map, items.as_slice(), origin)?)
            }
            GroupingSetExpr::GroupingSets(sets) => {
                GroupingSetExpr::GroupingSets(map_grouping_sets(expr_map, sets.as_slice(), origin)?)
            }
        })),
        ExpressionKind::Wildcard { qualifier } => Ok(ExpressionKind::Wildcard {
            qualifier: copy_symbol_slice(&graph.symbols, tables, qualifier.as_slice())?,
        }),
        ExpressionKind::Alias(alias) => Ok(ExpressionKind::Alias(AliasSyntax {
            expression: map_expr_id(expr_map, alias.expression, origin)?,
            name: tables.copy_symbol(&graph.symbols, alias.name)?,
            metadata: copy_opt_metadata(&alias.metadata, &graph.symbols, &mut tables.symbols)?,
        })),
        ExpressionKind::MultiAlias(alias) => Ok(ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: map_expr_id(expr_map, alias.expression, origin)?,
            names: copy_symbol_slice(&graph.symbols, tables, alias.names.as_slice())?,
            metadata: copy_opt_metadata(&alias.metadata, &graph.symbols, &mut tables.symbols)?,
        })),
        ExpressionKind::Between(between) => Ok(ExpressionKind::Between(BetweenSyntax {
            expression: map_expr_id(expr_map, between.expression, origin)?,
            low: map_expr_id(expr_map, between.low, origin)?,
            high: map_expr_id(expr_map, between.high, origin)?,
            negated: between.negated,
        })),
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
            Ok(ExpressionKind::UnresolvedRegex {
                pattern: tables.copy_symbol(&graph.symbols, *pattern)?,
                plan_id: *plan_id,
            })
        }
        ExpressionKind::Placeholder { name } => Ok(ExpressionKind::Placeholder {
            name: tables.copy_symbol(&graph.symbols, *name)?,
        }),
        ExpressionKind::IdentifierClause { expression: child } => {
            Ok(ExpressionKind::IdentifierClause {
                expression: map_expr_id(expr_map, *child, origin)?,
            })
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            Ok(ExpressionKind::UnresolvedTemporal {
                kind: *kind,
                value: tables.copy_symbol(&graph.symbols, *value)?,
            })
        }
        ExpressionKind::SortOrder(order) => Ok(ExpressionKind::SortOrder(SortOrderExpr {
            expression: map_expr_id(expr_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        })),
        ExpressionKind::OuterReference { .. }
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::TableArgument { .. }
        | ExpressionKind::SubqueryRef { .. } => Err(PlanError::InvalidFragment { origin }),
    }
}

// --- Fragment Import Helpers ---

fn require_sym(map: &[SymbolId], id: SymbolId) -> PlanResult<SymbolId> {
    match map.get(id.0 as usize) {
        Some(&mapped) => Ok(mapped),
        None => Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        }),
    }
}

fn require_dt(map: &[DataTypeId], id: DataTypeId) -> PlanResult<DataTypeId> {
    match map.get(id.0 as usize) {
        Some(&mapped) => Ok(mapped),
        None => Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        }),
    }
}

fn require_val(map: &[ValueId], id: ValueId) -> PlanResult<ValueId> {
    match map.get(id.0 as usize) {
        Some(&mapped) => Ok(mapped),
        None => Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        }),
    }
}

fn require_fn(map: &[FunctionId], id: FunctionId) -> PlanResult<FunctionId> {
    match map.get(id.0 as usize) {
        Some(&mapped) => Ok(mapped),
        None => Err(PlanError::InvalidFragment {
            origin: Origin::none(),
        }),
    }
}

fn import_symbol_table(graph: &mut PlanGraph, src: &SymbolTable) -> PlanResult<Vec<SymbolId>> {
    let mut map = Vec::with_capacity(src.len());
    let mut i = 0usize;
    while i < src.len() {
        let Some(text) = src.get(SymbolId(i as u32)) else {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        };
        map.push(graph.intern_symbol(text)?);
        i += 1;
    }
    Ok(map)
}

fn remap_opt_metadata_with_map(
    metadata: &Option<Metadata>,
    symbol_map: &[SymbolId],
) -> PlanResult<Option<Metadata>> {
    match metadata {
        Some(meta) => Ok(Some(remap_metadata_with_map(meta, symbol_map)?)),
        None => Ok(None),
    }
}

fn remap_metadata_with_map(metadata: &Metadata, symbol_map: &[SymbolId]) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    let mut i = 0usize;
    while i < metadata.entries.len() {
        let entry = &metadata.entries[i];
        entries.push(MetadataEntry {
            key: require_sym(symbol_map, entry.key)?,
            value: require_sym(symbol_map, entry.value)?,
        });
        i += 1;
    }
    Ok(Metadata { entries })
}

fn remap_field_with_maps(
    field: &Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Field> {
    Ok(Field {
        name: require_sym(symbol_map, field.name)?,
        data_type: require_dt(type_map, field.data_type)?,
        nullable: field.nullable,
        metadata: remap_metadata_with_map(&field.metadata, symbol_map)?,
    })
}

fn remap_struct_fields_with_maps(
    fields: &[Field],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Field>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(remap_field_with_maps(&fields[i], symbol_map, type_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_union_fields_with_maps(
    fields: &[UnionField],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<UnionField>> {
    let mut out = Vec::with_capacity(fields.len());
    let mut i = 0usize;
    while i < fields.len() {
        out.push(UnionField {
            tag: fields[i].tag,
            field: remap_field_with_maps(&fields[i].field, symbol_map, type_map)?,
        });
        i += 1;
    }
    Ok(out)
}

fn remap_single_data_type(
    dt: &DataType,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<DataType> {
    match dt {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => TimestampZone::Named(require_sym(symbol_map, *sym)?),
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: remap_field_with_maps(item, symbol_map, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field_with_maps(item, symbol_map, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field_with_maps(item, symbol_map, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_struct_fields_with_maps(fields.as_slice(), symbol_map, type_map)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: require_sym(symbol_map, *entry_name)?,
            key: remap_field_with_maps(key, symbol_map, type_map)?,
            value: remap_field_with_maps(value, symbol_map, type_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields_with_maps(fields.as_slice(), symbol_map, type_map)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: require_dt(type_map, *key)?,
            value: require_dt(type_map, *value)?,
        }),
        other => Ok(other.clone()),
    }
}

fn import_data_type_table(
    graph: &mut PlanGraph,
    src_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(src_types.len());
    let mut i = 0usize;
    while i < src_types.len() {
        let remapped = remap_single_data_type(&src_types[i], symbol_map, type_map.as_slice())?;
        type_map.push(graph.add_data_type(remapped)?);
        i += 1;
    }
    Ok(type_map)
}

fn remap_one_opt_value_with_map(
    item: Option<ValueId>,
    value_map: &[ValueId],
) -> PlanResult<Option<ValueId>> {
    match item {
        Some(id) => Ok(Some(require_val(value_map, id)?)),
        None => Ok(None),
    }
}

fn remap_opt_values_with_map(
    items: &[Option<ValueId>],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<ValueId>>> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(remap_one_opt_value_with_map(items[i], value_map)?);
        i += 1;
    }
    Ok(out)
}

fn remap_single_value(
    val: &Value,
    symbol_map: &[SymbolId],
    value_map: &[ValueId],
) -> PlanResult<Value> {
    match val {
        Value::Utf8(sym) => Ok(Value::Utf8(require_sym(symbol_map, *sym)?)),
        Value::List(items) => Ok(Value::List(remap_opt_values_with_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Struct(items) => Ok(Value::Struct(remap_opt_values_with_map(
            items.as_slice(),
            value_map,
        )?)),
        Value::Map { keys, values } => Ok(Value::Map {
            keys: remap_opt_values_with_map(keys.as_slice(), value_map)?,
            values: remap_opt_values_with_map(values.as_slice(), value_map)?,
        }),
        other => Ok(other.clone()),
    }
}

fn import_value_store(
    graph: &mut PlanGraph,
    src_values: &ValueStore,
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<ValueId>> {
    let mut value_map = Vec::with_capacity(src_values.len());
    let mut i = 0usize;
    while i < src_values.len() {
        let Some(val) = src_values.get(ValueId(i as u32)) else {
            return Err(PlanError::InvalidFragment {
                origin: Origin::none(),
            });
        };
        let remapped = remap_single_value(val, symbol_map, value_map.as_slice())?;
        value_map.push(graph.add_value(remapped)?);
        i += 1;
    }
    Ok(value_map)
}

fn import_function_defs(
    graph: &mut PlanGraph,
    functions: &[FunctionDefinition],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<FunctionId>> {
    let mut map = Vec::with_capacity(functions.len());
    let mut i = 0usize;
    while i < functions.len() {
        let func = &functions[i];
        let def = FunctionDefinition {
            key: FunctionKey {
                name: require_sym(symbol_map, func.key.name)?,
                version: func.key.version,
            },
            primitive: FunctionPrimitiveKey {
                name: require_sym(symbol_map, func.primitive.name)?,
                version: func.primitive.version,
            },
            kind: func.kind,
            options: func.options,
        };
        map.push(graph.resources_mut().add_function(def)?);
        i += 1;
    }
    Ok(map)
}

fn remap_sym_slice(symbols: &[SymbolId], symbol_map: &[SymbolId]) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(symbols.len());
    let mut i = 0usize;
    while i < symbols.len() {
        out.push(require_sym(symbol_map, symbols[i])?);
        i += 1;
    }
    Ok(out)
}

fn import_call_args(
    args: &[CallArgument],
    symbol_map: &[SymbolId],
    expr_map: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        let arg = &args[i];
        let name = match arg.name {
            Some(sym) => Some(require_sym(symbol_map, sym)?),
            None => None,
        };
        out.push(CallArgument {
            name,
            expression: map_expr_id(expr_map, arg.expression, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn import_lambda_params(
    params: &[LambdaParam],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<LambdaParam>> {
    let mut out = Vec::with_capacity(params.len());
    let mut i = 0usize;
    while i < params.len() {
        let p = &params[i];
        let field = match &p.field {
            Deferred::Ready(f) => Deferred::Ready(remap_field_with_maps(f, symbol_map, type_map)?),
            Deferred::Pending(()) => Deferred::Pending(()),
        };
        out.push(LambdaParam {
            name: remap_sym_slice(p.name.as_slice(), symbol_map)?,
            id: p.id,
            field,
        });
        i += 1;
    }
    Ok(out)
}

fn import_all_fragment_expressions(
    graph: &mut PlanGraph,
    expressions: &[Expression],
    arg_bindings: &[ExpressionId],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    func_map: &[FunctionId],
    origin_override: Option<Origin>,
) -> PlanResult<Vec<Option<ExpressionId>>> {
    let mut expr_map: Vec<Option<ExpressionId>> = vec![None; expressions.len()];
    let mut i = 0usize;
    while i < expressions.len() {
        let new_id = import_one_fragment_expression_or_slot(
            graph,
            &expressions[i],
            arg_bindings,
            symbol_map,
            type_map,
            value_map,
            func_map,
            expr_map.as_slice(),
            origin_override,
        )?;
        expr_map[i] = Some(new_id);
        i += 1;
    }
    Ok(expr_map)
}

#[expect(clippy::too_many_arguments)]
fn import_one_fragment_expression_or_slot(
    graph: &mut PlanGraph,
    expr: &Expression,
    arg_bindings: &[ExpressionId],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    func_map: &[FunctionId],
    expr_map: &[Option<ExpressionId>],
    origin_override: Option<Origin>,
) -> PlanResult<ExpressionId> {
    if let Some(slot_index) = expr.kind.as_argument_slot() {
        let idx = slot_index as usize;
        if idx >= arg_bindings.len() {
            return Err(PlanError::InvalidFragment {
                origin: expr.origin,
            });
        }
        return Ok(arg_bindings[idx]);
    }
    let imported = import_fragment_expression(
        graph,
        expr,
        symbol_map,
        type_map,
        value_map,
        func_map,
        expr_map,
        origin_override,
    )?;
    graph.add_expression(imported)
}

fn import_fragment_expression(
    graph: &mut PlanGraph,
    expr: &Expression,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    func_map: &[FunctionId],
    expr_map: &[Option<ExpressionId>],
    origin_override: Option<Origin>,
) -> PlanResult<Expression> {
    let origin = origin_override.unwrap_or(expr.origin);
    let field = match &expr.field {
        Deferred::Ready(f) => Deferred::Ready(remap_field_with_maps(f, symbol_map, type_map)?),
        Deferred::Pending(()) => Deferred::Pending(()),
    };
    let kind = import_fragment_expression_kind(
        graph, &expr.kind, origin, symbol_map, type_map, value_map, func_map, expr_map,
    )?;
    Ok(Expression {
        kind,
        field,
        properties: expr.properties,
        origin,
    })
}

fn import_fragment_expression_kind(
    graph: &mut PlanGraph,
    kind: &ExpressionKind,
    origin: Origin,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
    func_map: &[FunctionId],
    expr_map: &[Option<ExpressionId>],
) -> PlanResult<ExpressionKind> {
    match kind {
        ExpressionKind::Literal(tv) => {
            let value = match tv.value {
                Some(vid) => Some(require_val(value_map, vid)?),
                None => None,
            };
            Ok(ExpressionKind::Literal(TypedValue {
                data_type: require_dt(type_map, tv.data_type)?,
                value,
            }))
        }
        ExpressionKind::Column(column) => Ok(ExpressionKind::Column(match column {
            ColumnReference::Unresolved(u) => ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: remap_sym_slice(u.qualifier.as_slice(), symbol_map)?,
                name: require_sym(symbol_map, u.name)?,
                plan_id: u.plan_id,
                is_metadata_column: u.is_metadata_column,
                resolved_index: u.resolved_index,
            }),
            ColumnReference::Resolved(attr) => ColumnReference::Resolved(*attr),
            ColumnReference::Bound { attribute, slot } => ColumnReference::Bound {
                attribute: *attribute,
                slot: *slot,
            },
        })),
        ExpressionKind::DefaultColumnValue => Ok(ExpressionKind::DefaultColumnValue),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => Ok(ExpressionKind::Unary {
            operator: *operator,
            expression: map_expr_id(expr_map, *child, origin)?,
        }),
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => Ok(ExpressionKind::Binary {
            operator: *operator,
            left: map_expr_id(expr_map, *left, origin)?,
            right: map_expr_id(expr_map, *right, origin)?,
        }),
        ExpressionKind::Cast(cast) => Ok(ExpressionKind::Cast(CastExpression {
            expression: map_expr_id(expr_map, cast.expression, origin)?,
            target_type: require_dt(type_map, cast.target_type)?,
            naming: cast.naming,
            is_try: cast.is_try,
        })),
        ExpressionKind::Case(case) => Ok(ExpressionKind::Case(CaseExpression {
            operand: map_opt_expr_id(expr_map, case.operand, origin)?,
            when_then: map_case_branches(expr_map, case.when_then.as_slice(), origin)?,
            else_expr: map_opt_expr_id(expr_map, case.else_expr, origin)?,
        })),
        ExpressionKind::InList(in_list) => Ok(ExpressionKind::InList(InListExpression {
            expression: map_expr_id(expr_map, in_list.expression, origin)?,
            list: map_expr_slice(expr_map, in_list.list.as_slice(), origin)?,
            negated: in_list.negated,
        })),
        ExpressionKind::Like(like) => Ok(ExpressionKind::Like(LikeExpression {
            expression: map_expr_id(expr_map, like.expression, origin)?,
            pattern: map_expr_id(expr_map, like.pattern, origin)?,
            negated: like.negated,
            escape_char: like.escape_char,
            case_insensitive: like.case_insensitive,
            is_similar_to: like.is_similar_to,
        })),
        ExpressionKind::GetStructField(get) => Ok(ExpressionKind::GetStructField(GetStructField {
            expression: map_expr_id(expr_map, get.expression, origin)?,
            field_index: get.field_index,
            field_name: require_sym(symbol_map, get.field_name)?,
        })),
        ExpressionKind::ExtractValue { child, extraction } => Ok(ExpressionKind::ExtractValue {
            child: map_expr_id(expr_map, *child, origin)?,
            extraction: map_expr_id(expr_map, *extraction, origin)?,
        }),
        ExpressionKind::UpdateFields(update) => Ok(ExpressionKind::UpdateFields(UpdateFields {
            struct_expr: map_expr_id(expr_map, update.struct_expr, origin)?,
            field_path: remap_sym_slice(update.field_path.as_slice(), symbol_map)?,
            value_expr: map_opt_expr_id(expr_map, update.value_expr, origin)?,
        })),
        ExpressionKind::FunctionCall(call) => {
            let site: SiteId = graph.allocate_site_id()?;
            let function = match &call.function {
                Deferred::Ready(id) => Deferred::Ready(require_fn(func_map, *id)?),
                Deferred::Pending(syntax) => Deferred::Pending(FunctionSyntax {
                    name: remap_sym_slice(syntax.name.as_slice(), symbol_map)?,
                    inline_id: syntax.inline_id,
                    inline_is_aggregate: syntax.inline_is_aggregate,
                    is_distinct: syntax.is_distinct,
                    is_user_defined: syntax.is_user_defined,
                    is_internal: syntax.is_internal,
                    ignore_nulls: syntax.ignore_nulls,
                    filter: map_opt_expr_id(expr_map, syntax.filter, origin)?,
                    order_by: map_sort_orders(expr_map, syntax.order_by.as_slice(), origin)?,
                    capabilities: syntax.capabilities,
                }),
            };
            let arguments =
                import_call_args(call.arguments.as_slice(), symbol_map, expr_map, origin)?;
            let argument_constants =
                import_opt_typed_values(call.argument_constants.as_slice(), type_map, value_map)?;
            Ok(ExpressionKind::FunctionCall(FunctionCall {
                site,
                function,
                arguments,
                argument_constants,
                is_distinct: call.is_distinct,
                ignore_nulls: call.ignore_nulls,
                filter: map_opt_expr_id(expr_map, call.filter, origin)?,
                order_by: map_sort_orders(expr_map, call.order_by.as_slice(), origin)?,
            }))
        }
        ExpressionKind::Window(window) => {
            let spec = match &window.spec {
                WindowSpec::Named(sym) => WindowSpec::Named(require_sym(symbol_map, *sym)?),
                WindowSpec::Inline {
                    cluster_by,
                    partition_by,
                    order_by,
                    frame,
                } => {
                    let frame = match frame {
                        Some(f) => Some(WindowFrame {
                            kind: f.kind,
                            lower: map_window_boundary(expr_map, f.lower, origin)?,
                            upper: map_window_boundary(expr_map, f.upper, origin)?,
                        }),
                        None => None,
                    };
                    WindowSpec::Inline {
                        cluster_by: map_expr_slice(expr_map, cluster_by.as_slice(), origin)?,
                        partition_by: map_expr_slice(expr_map, partition_by.as_slice(), origin)?,
                        order_by: map_sort_orders(expr_map, order_by.as_slice(), origin)?,
                        frame,
                    }
                }
            };
            Ok(ExpressionKind::Window(WindowExpression {
                function: map_expr_id(expr_map, window.function, origin)?,
                spec,
            }))
        }
        ExpressionKind::Lambda(lambda) => Ok(ExpressionKind::Lambda(LambdaExpression {
            parameters: import_lambda_params(lambda.parameters.as_slice(), symbol_map, type_map)?,
            body: map_expr_id(expr_map, lambda.body, origin)?,
        })),
        ExpressionKind::LambdaVariable { name, id } => Ok(ExpressionKind::LambdaVariable {
            name: remap_sym_slice(name.as_slice(), symbol_map)?,
            id: *id,
        }),
        ExpressionKind::GroupingSet(grouping) => Ok(ExpressionKind::GroupingSet(match grouping {
            GroupingSetExpr::Rollup(items) => {
                GroupingSetExpr::Rollup(map_expr_slice(expr_map, items.as_slice(), origin)?)
            }
            GroupingSetExpr::Cube(items) => {
                GroupingSetExpr::Cube(map_expr_slice(expr_map, items.as_slice(), origin)?)
            }
            GroupingSetExpr::GroupingSets(sets) => {
                GroupingSetExpr::GroupingSets(map_grouping_sets(expr_map, sets.as_slice(), origin)?)
            }
        })),
        ExpressionKind::Wildcard { qualifier } => Ok(ExpressionKind::Wildcard {
            qualifier: remap_sym_slice(qualifier.as_slice(), symbol_map)?,
        }),
        ExpressionKind::Alias(alias) => Ok(ExpressionKind::Alias(AliasSyntax {
            expression: map_expr_id(expr_map, alias.expression, origin)?,
            name: require_sym(symbol_map, alias.name)?,
            metadata: remap_opt_metadata_with_map(&alias.metadata, symbol_map)?,
        })),
        ExpressionKind::MultiAlias(alias) => Ok(ExpressionKind::MultiAlias(MultiAliasSyntax {
            expression: map_expr_id(expr_map, alias.expression, origin)?,
            names: remap_sym_slice(alias.names.as_slice(), symbol_map)?,
            metadata: remap_opt_metadata_with_map(&alias.metadata, symbol_map)?,
        })),
        ExpressionKind::Between(between) => Ok(ExpressionKind::Between(BetweenSyntax {
            expression: map_expr_id(expr_map, between.expression, origin)?,
            low: map_expr_id(expr_map, between.low, origin)?,
            high: map_expr_id(expr_map, between.high, origin)?,
            negated: between.negated,
        })),
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => {
            Ok(ExpressionKind::UnresolvedRegex {
                pattern: require_sym(symbol_map, *pattern)?,
                plan_id: *plan_id,
            })
        }
        ExpressionKind::Placeholder { name } => Ok(ExpressionKind::Placeholder {
            name: require_sym(symbol_map, *name)?,
        }),
        ExpressionKind::IdentifierClause { expression: child } => {
            Ok(ExpressionKind::IdentifierClause {
                expression: map_expr_id(expr_map, *child, origin)?,
            })
        }
        ExpressionKind::UnresolvedTemporal { kind, value } => {
            Ok(ExpressionKind::UnresolvedTemporal {
                kind: *kind,
                value: require_sym(symbol_map, *value)?,
            })
        }
        ExpressionKind::SortOrder(order) => Ok(ExpressionKind::SortOrder(SortOrderExpr {
            expression: map_expr_id(expr_map, order.expression, origin)?,
            ascending: order.ascending,
            nulls_first: order.nulls_first,
            explicit_direction: order.explicit_direction,
            explicit_nulls: order.explicit_nulls,
        })),
        ExpressionKind::ArgumentSlot(_)
        | ExpressionKind::OuterReference { .. }
        | ExpressionKind::ScalarSubquery { .. }
        | ExpressionKind::Exists { .. }
        | ExpressionKind::InSubquery { .. }
        | ExpressionKind::TableArgument { .. }
        | ExpressionKind::SubqueryRef { .. } => Err(PlanError::InvalidFragment { origin }),
    }
}

fn copy_opt_typed_value_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    opt: &Option<TypedValue>,
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => Ok(Some(tables.copy_typed_value(
            &graph.symbols,
            graph.data_types.as_slice(),
            &graph.values,
            *tv,
        )?)),
        None => Ok(None),
    }
}

fn copy_opt_typed_values_into_fragment(
    graph: &PlanGraph,
    tables: &mut CompactTableBuilder,
    values: &[Option<TypedValue>],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        out.push(copy_opt_typed_value_into_fragment(
            graph, tables, &values[i],
        )?);
        i += 1;
    }
    Ok(out)
}

fn import_opt_typed_value(
    opt: &Option<TypedValue>,
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Option<TypedValue>> {
    match opt {
        Some(tv) => {
            let value = match tv.value {
                Some(vid) => Some(require_val(value_map, vid)?),
                None => None,
            };
            Ok(Some(TypedValue {
                data_type: require_dt(type_map, tv.data_type)?,
                value,
            }))
        }
        None => Ok(None),
    }
}

fn import_opt_typed_values(
    values: &[Option<TypedValue>],
    type_map: &[DataTypeId],
    value_map: &[ValueId],
) -> PlanResult<Vec<Option<TypedValue>>> {
    let mut out = Vec::with_capacity(values.len());
    let mut i = 0usize;
    while i < values.len() {
        out.push(import_opt_typed_value(&values[i], type_map, value_map)?);
        i += 1;
    }
    Ok(out)
}
