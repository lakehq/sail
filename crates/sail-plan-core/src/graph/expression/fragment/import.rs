// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::PlanGraph;
use crate::graph::expression::fragment::validate::are_expressions_below;
use crate::graph::expression::fragment::{ExpressionFragment, ImportedFunctionBinding};
use crate::graph::expression::{Expression, ExpressionKind};
use crate::graph::id::{DataTypeId, ExpressionId, FunctionId, SymbolId, ValueId};
use crate::graph::origin::Origin;
use crate::graph::remap::{
    GraphIdMaps, RemapErrorKind, import_data_type_table, import_function_definitions,
    import_symbol_table, import_value_store, is_fragment_expression_kind, remap_expression_kind,
};
use crate::graph::resources::{
    ExternalFunctionBinding, FunctionDefinition, FunctionKey, FunctionPrimitiveKey,
};

#[derive(Clone, Copy)]
struct FragmentImportContext<'a> {
    argument_bindings: &'a [ExpressionId],
    symbol_map: &'a [SymbolId],
    type_map: &'a [DataTypeId],
    value_map: &'a [ValueId],
    function_map: &'a [FunctionId],
    origin_override: Option<Origin>,
}

pub(crate) fn import_expression_fragment(
    graph: &mut PlanGraph,
    fragment: &ExpressionFragment,
    argument_bindings: &[ExpressionId],
    origin_override: Option<Origin>,
) -> PlanResult<Vec<ExpressionId>> {
    fragment.validate()?;
    if argument_bindings.len() != fragment.parameters.len() {
        return Err(PlanError::InvalidFragment {
            origin: fragment.origin,
        });
    }
    if !are_expressions_below(argument_bindings, graph.expressions.len()) {
        return Err(PlanError::InvalidIndex {
            origin: fragment.origin,
        });
    }

    let symbol_map = import_symbol_table(graph, &fragment.symbols, RemapErrorKind::Fragment)?;
    let type_map = import_data_type_table(
        graph,
        fragment.data_types.as_slice(),
        symbol_map.as_slice(),
        RemapErrorKind::Fragment,
    )?;
    let value_map = import_value_store(
        graph,
        &fragment.values,
        symbol_map.as_slice(),
        RemapErrorKind::Fragment,
    )?;
    let function_map = import_function_definitions(
        graph,
        fragment.functions.as_slice(),
        symbol_map.as_slice(),
        RemapErrorKind::Fragment,
    )?;

    let context = FragmentImportContext {
        argument_bindings,
        symbol_map: symbol_map.as_slice(),
        type_map: type_map.as_slice(),
        value_map: value_map.as_slice(),
        function_map: function_map.as_slice(),
        origin_override,
    };
    let expression_map = context.import_all_expressions(graph, fragment.expressions.as_slice())?;
    let root_maps = GraphIdMaps {
        expressions: Some(expression_map.as_slice()),
        ..GraphIdMaps::identity(RemapErrorKind::Fragment)
    };
    root_maps.expression_list(fragment.roots.as_slice(), fragment.origin)
}

pub(crate) fn import_external_function_binding(
    graph: &mut PlanGraph,
    binding: &ExternalFunctionBinding,
    origin: Origin,
) -> PlanResult<ImportedFunctionBinding> {
    if binding.expansion.is_some() || binding.folded_literal.is_some() {
        return Err(PlanError::InvalidResponse { origin });
    }
    let symbol_map = import_symbol_table(graph, &binding.symbols, RemapErrorKind::Fragment)?;
    let type_map = import_data_type_table(
        graph,
        binding.data_types.as_slice(),
        symbol_map.as_slice(),
        RemapErrorKind::Fragment,
    )?;
    let value_map = import_value_store(
        graph,
        &binding.values,
        symbol_map.as_slice(),
        RemapErrorKind::Fragment,
    )?;
    let maps = GraphIdMaps {
        symbols: Some(symbol_map.as_slice()),
        data_types: Some(type_map.as_slice()),
        values: Some(value_map.as_slice()),
        ..GraphIdMaps::identity(RemapErrorKind::Fragment)
    };
    let key_name = maps.symbol(binding.key_name, Origin::none())?;
    let primitive_name = maps.symbol(binding.primitive_name, Origin::none())?;
    let return_field = maps.field(&binding.return_field, Origin::none())?;
    let coercions = maps.opt_data_type_list(binding.coercions.as_slice(), Origin::none())?;
    let argument_constants =
        maps.opt_typed_values(binding.argument_constants.as_slice(), Origin::none())?;
    let function_id = graph.resources_mut().add_function(FunctionDefinition {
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

impl<'a> FragmentImportContext<'a> {
    fn import_all_expressions(
        self,
        graph: &mut PlanGraph,
        expressions: &[Expression],
    ) -> PlanResult<Vec<Option<ExpressionId>>> {
        let mut expression_map: Vec<Option<ExpressionId>> = vec![None; expressions.len()];
        let mut i = 0usize;
        while i < expressions.len() {
            let id = self.import_fragment_expression_or_slot(
                graph,
                &expressions[i],
                expression_map.as_slice(),
            )?;
            expression_map[i] = Some(id);
            i += 1;
        }
        Ok(expression_map)
    }

    fn import_fragment_expression_or_slot(
        self,
        graph: &mut PlanGraph,
        expression: &Expression,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let Some(slot_index) = expression.kind.as_argument_slot() {
            let index = slot_index as usize;
            if index >= self.argument_bindings.len() {
                return Err(PlanError::InvalidFragment {
                    origin: expression.origin,
                });
            }
            return Ok(self.argument_bindings[index]);
        }
        let imported = self.import_fragment_expression(graph, expression, expression_map)?;
        graph.add_expression(imported)
    }

    fn import_fragment_expression(
        self,
        graph: &mut PlanGraph,
        expression: &Expression,
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<Expression> {
        let origin = self.origin_override.unwrap_or(expression.origin);
        if !is_fragment_expression_kind(&expression.kind) {
            return Err(PlanError::InvalidFragment { origin });
        }
        let maps = GraphIdMaps {
            symbols: Some(self.symbol_map),
            data_types: Some(self.type_map),
            values: Some(self.value_map),
            functions: Some(self.function_map),
            expressions: Some(expression_map),
            ..GraphIdMaps::identity(RemapErrorKind::Fragment)
        };
        let field = maps.deferred_field(&expression.field, Origin::none())?;
        let mut kind = remap_expression_kind(&expression.kind, maps, origin)?;
        if let ExpressionKind::FunctionCall(call) = &mut kind {
            call.site = graph.allocate_site_id()?;
        }
        Ok(Expression {
            kind,
            field,
            properties: expression.properties,
            origin,
        })
    }
}
