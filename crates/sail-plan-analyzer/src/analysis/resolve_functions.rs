// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::expression::{CallArgument, ExpressionKind, FunctionCall};
use sail_plan_core::graph::id::{ExpressionId, FunctionId};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::resources::{
    FunctionDefinition, FunctionKey, FunctionOptions, FunctionPrimitiveKey,
};
use sail_plan_core::graph::symbol::bytes_equal_ignore_ascii_case;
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
    pub fn lookup_builtin(name_bytes: &[u8]) -> Option<BuiltinPrimitive> {
        if bytes_equal_ignore_ascii_case(name_bytes, b"abs") {
            Some(BuiltinPrimitive::Abs)
        } else if bytes_equal_ignore_ascii_case(name_bytes, b"lower")
            || bytes_equal_ignore_ascii_case(name_bytes, b"lcase")
        {
            Some(BuiltinPrimitive::Lower)
        } else if bytes_equal_ignore_ascii_case(name_bytes, b"upper")
            || bytes_equal_ignore_ascii_case(name_bytes, b"ucase")
        {
            Some(BuiltinPrimitive::Upper)
        } else if bytes_equal_ignore_ascii_case(name_bytes, b"length")
            || bytes_equal_ignore_ascii_case(name_bytes, b"char_length")
            || bytes_equal_ignore_ascii_case(name_bytes, b"character_length")
        {
            Some(BuiltinPrimitive::Length)
        } else if bytes_equal_ignore_ascii_case(name_bytes, b"coalesce")
            || bytes_equal_ignore_ascii_case(name_bytes, b"nvl")
        {
            Some(BuiltinPrimitive::Coalesce)
        } else {
            None
        }
    }
}

fn arg_is_unnamed(arg: &CallArgument) -> bool {
    arg.name.is_none()
}

fn check_args_unnamed(args: &[CallArgument], origin: Origin) -> PlanResult<()> {
    let mut aidx: usize = 0;
    let mut ok = true;
    while aidx < args.len() && ok {
        if !arg_is_unnamed(&args[aidx]) {
            ok = false;
        }
        aidx += 1;
    }
    if ok {
        Ok(())
    } else {
        Err(PlanError::UnsupportedSyntax { origin })
    }
}

fn get_function_call(graph: &PlanGraph, eid: ExpressionId) -> Option<(FunctionCall, Origin)> {
    let e = graph.expression(eid)?;
    match &e.kind {
        ExpressionKind::FunctionCall(call) => Some((call.clone(), e.origin)),
        _ => None,
    }
}

fn resolve_one_function_call(graph: &mut PlanGraph, eid: ExpressionId) -> PlanResult<()> {
    let Some((call, origin)) = get_function_call(graph, eid) else {
        return Ok(());
    };
    check_args_unnamed(call.arguments.as_slice(), origin)?;
    let resolved_fid: FunctionId = match &call.function {
        Deferred::Ready(fid) => {
            if graph.resources().function(*fid).is_none() {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            *fid
        }
        Deferred::Pending(syn) => {
            if syn.is_distinct || syn.name.len() != 1 {
                return Err(PlanError::UnresolvedFunction { origin });
            }
            let name_sym = syn.name[0];
            let Some(name_bytes) = graph.symbols().get_bytes(name_sym) else {
                return Err(PlanError::InvalidIndex { origin });
            };
            let name_owned: Vec<u8> = name_bytes.to_vec();
            let Some(primitive) = FunctionResolverRegistry::lookup_builtin(name_owned.as_slice())
            else {
                return Err(PlanError::UnresolvedFunction { origin });
            };
            let prim_sym = graph.intern_str(primitive.primitive_name())?;
            graph.resources_mut().add_function(FunctionDefinition {
                key: FunctionKey {
                    name: prim_sym,
                    version: 1,
                },
                primitive: FunctionPrimitiveKey {
                    name: prim_sym,
                    version: 1,
                },
                options: primitive.options(),
            })?
        }
    };
    if let Some(expr_mut) = graph.expression_mut(eid)
        && let ExpressionKind::FunctionCall(call_mut) = &mut expr_mut.kind
    {
        call_mut.function = Deferred::Ready(resolved_fid);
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

impl ResolveFunctions {
    fn resolve_functions(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let expr_reach = graph.reachable_expressions();
        let count = graph.expressions().len();
        let mut eidx: usize = 0;
        let mut err: Option<PlanError> = None;
        while eidx < count && err.is_none() {
            let is_reach = eidx < expr_reach.len() && expr_reach[eidx];
            if is_reach
                && let Err(e) = resolve_one_function_call(&mut graph, ExpressionId(eidx as u32))
            {
                err = Some(e);
            }
            eidx += 1;
        }
        match err {
            Some(e) => Err(e),
            None => Ok(graph),
        }
    }
}
