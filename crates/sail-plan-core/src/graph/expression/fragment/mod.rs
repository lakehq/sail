// SPDX-License-Identifier: Apache-2.0

mod extract;
mod import;
mod remap;
mod validate;

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
#[cfg(not(lean))]
use crate::graph::PlanRoot;
use crate::graph::context::PlanContext;
#[cfg(not(lean))]
use crate::graph::data_type::Attribute;
use crate::graph::data_type::{DataType, Field, RelationSchema};
#[cfg(not(lean))]
use crate::graph::deferred::Deferred;
#[cfg(not(lean))]
use crate::graph::expression::ExpressionKind;
use crate::graph::expression::fragment::extract::extract_expression_fragment;
use crate::graph::expression::fragment::import::{
    import_expression_fragment, import_external_function_binding,
};
use crate::graph::expression::fragment::remap::{
    copy_metadata, mark_reachable_types_from_id, mark_reachable_values_from_id,
    remap_data_type_with_optional_map, remap_value_with_optional_map,
};
use crate::graph::expression::fragment::validate::validate_fragment;
use crate::graph::expression::{Expression, ExpressionProperties};
#[cfg(not(lean))]
use crate::graph::id::RelationId;
use crate::graph::id::{DataTypeId, ExpressionId, FunctionId, SymbolId, ValueId};
use crate::graph::origin::Origin;
#[cfg(not(lean))]
use crate::graph::relation::{Empty, Relation, RelationKind};
#[cfg(not(lean))]
use crate::graph::resources::PlanResources;
use crate::graph::resources::{ExternalFunctionBinding, FunctionDefinition};
use crate::graph::symbol::SymbolTable;
use crate::graph::value::{TypedValue, ValueStore};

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
        validate_fragment(self)
    }

    /// Converts a closed expression fragment (without unbound `ArgumentSlot`s) into a minimal
    /// `PlanGraph` suitable for host-side expression evaluation or filter pushdown translation.
    #[cfg(not(lean))]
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
        let index = root.0 as usize;
        if index >= src_types.len() || index >= self.type_map.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(mapped) = self.type_map[index] {
            return Ok(mapped);
        }
        let mut needed = vec![false; index + 1];
        mark_reachable_types_from_id(src_types, root, needed.as_mut_slice())?;
        self.copy_needed_data_types(src_symbols, src_types, needed.as_slice(), index)?;
        match self.type_map[index] {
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
        max_index: usize,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i <= max_index {
            if needed[i] && self.type_map[i].is_none() {
                let remapped = remap_data_type_with_optional_map(
                    &src_types[i],
                    src_symbols,
                    &mut self.symbols,
                    self.type_map.as_slice(),
                )?;
                let id = DataTypeId(self.data_types.len() as u32);
                self.data_types.push(remapped);
                self.type_map[i] = Some(id);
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
        let index = root.0 as usize;
        if index >= src_values.len() || index >= self.value_map.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if let Some(mapped) = self.value_map[index] {
            return Ok(mapped);
        }
        let mut needed = vec![false; index + 1];
        mark_reachable_values_from_id(src_values, root, needed.as_mut_slice())?;
        self.copy_needed_values(src_symbols, src_values, needed.as_slice(), index)?;
        match self.value_map[index] {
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
        max_index: usize,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i <= max_index {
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
        let Some(value) = src_values.get(ValueId(index as u32)) else {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        };
        let remapped = remap_value_with_optional_map(
            value,
            src_symbols,
            &mut self.symbols,
            self.value_map.as_slice(),
        )?;
        let id = self.values.add(remapped)?;
        self.value_map[index] = Some(id);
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
        typed_value: TypedValue,
    ) -> PlanResult<TypedValue> {
        let data_type = self.copy_data_type(src_symbols, src_types, typed_value.data_type)?;
        let value = match typed_value.value {
            Some(value_id) => Some(self.copy_value(src_symbols, src_values, value_id)?),
            None => None,
        };
        Ok(TypedValue { data_type, value })
    }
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

impl PlanGraph {
    /// Extracts a self-contained portable `ExpressionFragment` containing only the expressions,
    /// symbols, data types, values, and bound function definitions reachable from `roots`.
    pub fn extract_expression_fragment(
        &self,
        roots: &[ExpressionId],
        input_schema: Option<RelationSchema>,
        parameters: Vec<Field>,
    ) -> PlanResult<ExpressionFragment> {
        extract_expression_fragment(self, roots, input_schema, parameters)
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
        import_expression_fragment(self, fragment, arg_bindings, origin_override)
    }

    /// Imports a direct `ExternalFunctionBinding` (without expansion or literal folding) into this
    /// `PlanGraph`, registering its `FunctionDefinition` and remapping its return field,
    /// coercions, and argument constants.
    pub fn import_external_function_binding(
        &mut self,
        binding: &ExternalFunctionBinding,
        origin: Origin,
    ) -> PlanResult<ImportedFunctionBinding> {
        import_external_function_binding(self, binding, origin)
    }
}

#[cfg(not(lean))]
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

#[cfg(not(lean))]
fn clone_or_empty_schema(schema: Option<&RelationSchema>) -> RelationSchema {
    match schema {
        Some(schema) => schema.clone(),
        None => RelationSchema::new(Vec::new()),
    }
}

#[cfg(not(lean))]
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

#[cfg(not(lean))]
fn expression_next_site_id(expression: &Expression) -> u32 {
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => call.site.0.saturating_add(1),
        _ => 1,
    }
}

#[cfg(not(lean))]
fn compute_next_site_id(expressions: &[Expression]) -> u32 {
    let mut next = 1u32;
    let mut i = 0usize;
    while i < expressions.len() {
        let candidate = expression_next_site_id(&expressions[i]);
        if candidate > next {
            next = candidate;
        }
        i += 1;
    }
    next
}
