// SPDX-License-Identifier: Apache-2.0

//! Named arguments and default values for built-in functions.

use sail_common::spec;

use crate::error::{PlanError, PlanResult};
use crate::function::{
    get_built_in_aggregate_function, get_built_in_function, get_built_in_window_function,
};

struct Parameter {
    name: &'static str,
    default: Option<spec::Literal>,
}

fn required(name: &'static str) -> Parameter {
    Parameter {
        name,
        default: None,
    }
}

fn optional(name: &'static str, default: spec::Literal) -> Parameter {
    Parameter {
        name,
        default: Some(default),
    }
}

fn string(value: &str) -> spec::Literal {
    spec::Literal::Utf8 {
        value: Some(value.to_string()),
    }
}

fn int(value: i32) -> spec::Literal {
    spec::Literal::Int32 { value: Some(value) }
}

fn boolean(value: bool) -> spec::Literal {
    spec::Literal::Boolean { value: Some(value) }
}

/// Returns the parameters of a built-in function that accepts named arguments.
///
/// These are all the functions that define `functionSignature` in Spark 4.3. Spark rejects
/// named arguments for all other built-in functions.
fn get_parameters(canonical_function_name: &str) -> Option<Vec<Parameter>> {
    let lg_nom_entries = || optional("lgNomEntries", int(12));
    let mode = || optional("mode", string("sum"));
    let parameters = match canonical_function_name {
        "count_min_sketch" => vec![
            required("column"),
            required("epsilon"),
            required("confidence"),
            required("seed"),
        ],
        "counter_diff" => vec![
            required("value"),
            optional("start_time", spec::Literal::Null),
        ],
        "explode" | "explode_outer" | "posexplode" | "posexplode_outer" => {
            vec![required("collection")]
        }
        "inline" | "inline_outer" | "variant_explode" | "variant_explode_outer" => {
            vec![required("input")]
        }
        "mask" => vec![
            required("str"),
            optional("upperChar", string("X")),
            optional("lowerChar", string("x")),
            optional("digitChar", string("n")),
            optional("otherChar", spec::Literal::Null),
        ],
        "tuple_sketch_agg_double" | "tuple_sketch_agg_integer" => {
            vec![
                required("key"),
                required("summary"),
                lg_nom_entries(),
                mode(),
            ]
        }
        "tuple_union_agg_double" | "tuple_union_agg_integer" => {
            vec![required("child"), lg_nom_entries(), mode()]
        }
        "tuple_union_double"
        | "tuple_union_integer"
        | "tuple_union_theta_double"
        | "tuple_union_theta_integer" => {
            vec![
                required("first"),
                required("second"),
                lg_nom_entries(),
                mode(),
            ]
        }
        "variant_set" | "try_variant_set" => vec![
            required("v"),
            required("path"),
            required("val"),
            optional("create_if_missing", boolean(true)),
        ],
        "variant_strip_nulls" => {
            vec![required("v"), optional("include_arrays", boolean(true))]
        }
        _ => return None,
    };
    Some(parameters)
}

/// Whether the function evaluates constant arguments when it is resolved, which needs the values of
/// query parameters.
pub(crate) fn has_constant_arguments(canonical_function_name: &str) -> bool {
    matches!(
        canonical_function_name,
        "tuple_sketch_agg_double" | "tuple_sketch_summary_double"
    )
}

fn is_built_in(canonical_function_name: &str) -> bool {
    get_built_in_function(canonical_function_name).is_ok()
        || get_built_in_aggregate_function(canonical_function_name).is_ok()
        || get_built_in_window_function(canonical_function_name).is_ok()
}

pub(crate) fn named_arguments_not_supported(function_name: &str) -> PlanError {
    PlanError::analysis(format!(
        "[NAMED_PARAMETERS_NOT_SUPPORTED] Named parameters are not supported for function \
         `{function_name}`; please retry the query with positional arguments to the function \
         call instead."
    ))
}

/// Puts the arguments of a built-in function in the order of its parameters, and adds the
/// default values of the missing ones.
///
/// `names` has the name of each argument, or `None` for a positional argument.
pub(crate) fn bind_built_in_arguments(
    function_name: &str,
    arguments: Vec<spec::Expr>,
    names: &[Option<String>],
    case_sensitive: bool,
) -> PlanResult<Vec<spec::Expr>> {
    let canonical_function_name = function_name.to_ascii_lowercase();
    let Some(parameters) = get_parameters(&canonical_function_name) else {
        // The caller reports unknown functions.
        if names.iter().any(Option::is_some) && is_built_in(&canonical_function_name) {
            return Err(named_arguments_not_supported(function_name));
        }
        return Ok(arguments);
    };

    let mut slots: Vec<Option<spec::Expr>> = parameters.iter().map(|_| None).collect();
    let positional_count = names.iter().take_while(|name| name.is_none()).count();
    let mut arguments = arguments.into_iter();
    let positional = arguments
        .by_ref()
        .take(positional_count)
        .collect::<Vec<_>>();

    for (argument, name) in arguments.zip(&names[positional_count..]) {
        let Some(name) = name else {
            return Err(PlanError::analysis(format!(
                "[UNEXPECTED_POSITIONAL_ARGUMENT] Cannot invoke routine `{function_name}` \
                 because it contains positional argument(s) following a named argument; please \
                 rearrange them so the positional arguments come first and then retry the query \
                 again."
            )));
        };
        let Some(index) = parameters.iter().position(|p| {
            if case_sensitive {
                p.name == name
            } else {
                p.name.eq_ignore_ascii_case(name)
            }
        }) else {
            let candidates = parameters
                .iter()
                .map(|p| format!("`{}`", p.name))
                .collect::<Vec<_>>()
                .join(" ");
            return Err(PlanError::analysis(format!(
                "[UNRECOGNIZED_PARAMETER_NAME] Cannot invoke routine `{function_name}` because \
                 the routine call included a named argument reference for the argument named \
                 `{name}`, but this routine does not include any signature containing an \
                 argument with this name. Did you mean one of the following? [{candidates}]."
            )));
        };
        if index < positional_count {
            return Err(PlanError::analysis(format!(
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.BOTH_POSITIONAL_AND_NAMED] Call to \
                 routine `{function_name}` is invalid because it includes multiple argument \
                 assignments to the same parameter name `{name}`. A positional argument and \
                 named argument both referred to the same parameter. Please remove the named \
                 argument referring to this parameter."
            )));
        }
        if slots[index].replace(argument).is_some() {
            return Err(PlanError::analysis(format!(
                "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE] Call \
                 to routine `{function_name}` is invalid because it includes multiple argument \
                 assignments to the same parameter name `{name}`. More than one named argument \
                 referred to the same parameter. Please assign a value only once."
            )));
        }
    }

    if positional.len() > parameters.len() {
        return Err(PlanError::analysis(format!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function_name}` requires {} to {} \
             parameters but the actual number is {}.",
            parameters.iter().filter(|p| p.default.is_none()).count(),
            parameters.len(),
            positional.len(),
        )));
    }

    for (slot, argument) in slots.iter_mut().zip(positional) {
        *slot = Some(argument);
    }
    slots
        .into_iter()
        .zip(parameters)
        .map(|(slot, parameter)| {
            slot.or(parameter.default.map(spec::Expr::Literal))
                .ok_or_else(|| {
                    PlanError::analysis(format!(
                        "[REQUIRED_PARAMETER_NOT_FOUND] Cannot invoke routine \
                         `{function_name}` because the parameter named `{}` is required, but \
                         the routine call did not supply a value. Please update the routine call \
                         to supply an argument value and retry the query again.",
                        parameter.name
                    ))
                })
        })
        .collect()
}
