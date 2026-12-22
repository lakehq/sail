// SPDX-License-Identifier: Apache-2.0

use proc_macro2::TokenStream;
use quote::quote;
use syn::ItemStruct;

use crate::parse::RuleAttribute;

/// Expands a validated `#[rule(...)]` struct into its `Rule`, `Applicable`, and `Provides` impls.
pub(crate) fn expand_rule(attribute: &RuleAttribute, item: &ItemStruct) -> TokenStream {
    let identifier = &item.ident;
    let method = &attribute.method;

    let requires_checks = if attribute.requires.is_empty() {
        quote! { true }
    } else {
        let checks = attribute.requires.iter().map(|constraint| {
            quote! {
                <::sail_plan_core::constraint::#constraint as ::sail_plan_core::rule::Constraint>::holds(graph)
            }
        });
        quote! { #(#checks)&&* }
    };

    let ensures_checks = if attribute.ensures.is_empty() {
        quote! { true }
    } else {
        let checks = attribute.ensures.iter().map(|constraint| {
            quote! {
                <::sail_plan_core::constraint::#constraint as ::sail_plan_core::rule::Constraint>::holds(graph)
            }
        });
        quote! { #(#checks)&&* }
    };

    let preserves_checks = if attribute.preserves.is_empty() {
        quote! { true }
    } else {
        let checks = attribute.preserves.iter().map(|constraint| {
            quote! {
                (!<::sail_plan_core::constraint::#constraint as ::sail_plan_core::rule::Constraint>::holds(before)
                    || <::sail_plan_core::constraint::#constraint as ::sail_plan_core::rule::Constraint>::holds(after))
            }
        });
        quote! { #(#checks)&&* }
    };

    let applicable_bounds = attribute.requires.iter().map(|constraint| {
        quote! { M: ::sail_plan_core::rule::Satisfies<::sail_plan_core::constraint::#constraint> }
    });

    let ensures_provides = attribute.ensures.iter().map(|constraint| {
        quote! {
            impl<M> ::sail_plan_core::rule::Provides<M, ::sail_plan_core::constraint::#constraint> for #identifier {}
        }
    });

    let preserves_provides = attribute.preserves.iter().map(|constraint| {
        quote! {
            impl<M> ::sail_plan_core::rule::Provides<M, ::sail_plan_core::constraint::#constraint> for #identifier
            where
                M: ::sail_plan_core::rule::Satisfies<::sail_plan_core::constraint::#constraint>,
            {}
        }
    });

    quote! {
        #item

        impl ::sail_plan_core::rule::Rule for #identifier {
            fn apply(
                &self,
                graph: ::sail_plan_core::graph::PlanGraph,
            ) -> ::sail_plan_core::error::PlanResult<::sail_plan_core::graph::PlanGraph> {
                #identifier::#method(self, graph)
            }

            fn requires(graph: &::sail_plan_core::graph::PlanGraph) -> bool {
                #requires_checks
            }

            fn ensures(graph: &::sail_plan_core::graph::PlanGraph) -> bool {
                #ensures_checks
            }

            fn preserves(
                before: &::sail_plan_core::graph::PlanGraph,
                after: &::sail_plan_core::graph::PlanGraph,
            ) -> bool {
                #preserves_checks
            }
        }

        impl<M> ::sail_plan_core::rule::Applicable<M> for #identifier
        where
            #(#applicable_bounds,)*
        {}

        #(#ensures_provides)*
        #(#preserves_provides)*
    }
}
