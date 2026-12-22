// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{CallArgument, ExpressionKind, FunctionCall};
use sail_plan_core::graph::id::{ExpressionId, FunctionId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::resources::{
    FunctionDefinition, FunctionKey, FunctionOptions, FunctionPrimitiveKey,
};
use sail_plan_macros::rule;

/// Built-in surface function mapping resolved synchronously in the analyzer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltinPrimitive {
    Abs,
    Lower,
    Upper,
    Length,
    Coalesce,
}

impl BuiltinPrimitive {
    pub fn primitive_name(self) -> &'static str {
        match self {
            Self::Abs => "sail.abs",
            Self::Lower => "sail.lower",
            Self::Upper => "sail.upper",
            Self::Length => "sail.length",
            Self::Coalesce => "sail.coalesce",
        }
    }

    pub fn options(self) -> FunctionOptions {
        match self {
            Self::Coalesce => FunctionOptions {
                deterministic: true,
                strict: false,
                fallible: false,
            },
            Self::Abs | Self::Lower | Self::Upper | Self::Length => FunctionOptions::pure_total(),
        }
    }
}

/// Pure built-in function resolver registry mapping surface names to primitives.
pub struct FunctionResolverRegistry;

impl FunctionResolverRegistry {
    pub fn lookup_builtin(name: &str) -> Option<BuiltinPrimitive> {
        if name.eq_ignore_ascii_case("abs") {
            Some(BuiltinPrimitive::Abs)
        } else if name.eq_ignore_ascii_case("lower") || name.eq_ignore_ascii_case("lcase") {
            Some(BuiltinPrimitive::Lower)
        } else if name.eq_ignore_ascii_case("upper") || name.eq_ignore_ascii_case("ucase") {
            Some(BuiltinPrimitive::Upper)
        } else if name.eq_ignore_ascii_case("length")
            || name.eq_ignore_ascii_case("char_length")
            || name.eq_ignore_ascii_case("character_length")
        {
            Some(BuiltinPrimitive::Length)
        } else if name.eq_ignore_ascii_case("coalesce") || name.eq_ignore_ascii_case("nvl") {
            Some(BuiltinPrimitive::Coalesce)
        } else {
            None
        }
    }
}

fn check_arguments_unnamed(arguments: &[CallArgument], origin: Origin) -> PlanResult<()> {
    for argument in arguments {
        if argument.name.is_some() {
            return Err(PlanError::UnsupportedSyntax { origin });
        }
    }
    Ok(())
}

fn extract_function_call(
    graph: &PlanGraph,
    expression_id: ExpressionId,
) -> Option<(FunctionCall, Origin)> {
    let expression = graph.expression(expression_id)?;
    match &expression.kind {
        ExpressionKind::FunctionCall(call) => Some((call.clone(), expression.origin)),
        _ => None,
    }
}

fn resolve_one_function_call(graph: &mut PlanGraph, expression_id: ExpressionId) -> PlanResult<()> {
    let Some((call, origin)) = extract_function_call(graph, expression_id) else {
        return Ok(());
    };
    check_arguments_unnamed(call.arguments.as_slice(), origin)?;
    let function_id: FunctionId = match &call.function {
        Deferred::Ready(function_id) => {
            if graph.resources().function(*function_id).is_none() {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            *function_id
        }
        Deferred::Pending(syntax) => {
            if syntax.is_distinct || syntax.name.len() != 1 {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            let name = graph.require_symbol(syntax.name[0], origin)?;
            let Some(primitive) = FunctionResolverRegistry::lookup_builtin(name) else {
                return Err(PlanError::UnresolvedFunction { origin });
            };
            let primitive_symbol = graph.intern_symbol(primitive.primitive_name())?;
            graph.resources_mut().add_function(FunctionDefinition {
                key: FunctionKey {
                    name: primitive_symbol,
                    version: 1,
                },
                primitive: FunctionPrimitiveKey {
                    name: primitive_symbol,
                    version: 1,
                },
                options: primitive.options(),
            })?
        }
    };
    if let Some(expression) = graph.expression_mut(expression_id)
        && let ExpressionKind::FunctionCall(call) = &mut expression.kind
    {
        call.function = Deferred::Ready(function_id);
    }
    Ok(())
}

/// Resolves function calls in reachable expressions to versioned primitive definitions.
#[rule(
    method = resolve_functions,
    requires(Desugared, ColumnsResolved),
    ensures(Desugared, ColumnsResolved, FunctionsResolved),
    preserves(),
)]
pub struct ResolveFunctions;

fn resolve_reachable_function_calls(graph: &mut PlanGraph) -> PlanResult<()> {
    let reachable = graph.reachable_expressions();
    let count = graph.expressions().len();
    for i in 0..count {
        if i < reachable.len() && reachable[i] {
            resolve_one_function_call(graph, ExpressionId(i as u32))?;
        }
    }
    Ok(())
}

impl ResolveFunctions {
    fn resolve_functions(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        resolve_reachable_function_calls(&mut graph)?;
        Ok(graph)
    }
}
