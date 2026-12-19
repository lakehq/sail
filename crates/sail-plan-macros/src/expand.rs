// SPDX-License-Identifier: Apache-2.0

use proc_macro2::TokenStream;
use quote::quote;
use syn::ItemStruct;

use crate::parse::RuleAttr;

/// Expands a validated `#[rule(...)]` struct into its `Rule`, `Applicable`, and `Provides` impls.
pub(crate) fn expand_rule(attr: &RuleAttr, item: &ItemStruct) -> TokenStream {
    let ident = &item.ident;
    let method = &attr.method;

    let requires_checks = if attr.requires.is_empty() {
        quote! { true }
    } else {
        let checks = attr.requires.iter().map(|c| {
            quote! {
                <::sail_plan_core::constraint::#c as ::sail_plan_core::rule::Constraint>::holds(graph)
            }
        });
        quote! { #(#checks)&&* }
    };

    let ensures_checks = if attr.ensures.is_empty() {
        quote! { true }
    } else {
        let checks = attr.ensures.iter().map(|c| {
            quote! {
                <::sail_plan_core::constraint::#c as ::sail_plan_core::rule::Constraint>::holds(graph)
            }
        });
        quote! { #(#checks)&&* }
    };

    let preserves_checks = if attr.preserves.is_empty() {
        quote! { true }
    } else {
        let checks = attr.preserves.iter().map(|c| {
            quote! {
                (!<::sail_plan_core::constraint::#c as ::sail_plan_core::rule::Constraint>::holds(before)
                    || <::sail_plan_core::constraint::#c as ::sail_plan_core::rule::Constraint>::holds(after))
            }
        });
        quote! { #(#checks)&&* }
    };

    let applicable_bounds = attr.requires.iter().map(|c| {
        quote! { M: ::sail_plan_core::rule::Satisfies<::sail_plan_core::constraint::#c> }
    });

    let ensures_provides = attr.ensures.iter().map(|c| {
        quote! {
            impl<M> ::sail_plan_core::rule::Provides<M, ::sail_plan_core::constraint::#c> for #ident {}
        }
    });

    let preserves_provides = attr.preserves.iter().map(|c| {
        quote! {
            impl<M> ::sail_plan_core::rule::Provides<M, ::sail_plan_core::constraint::#c> for #ident
            where
                M: ::sail_plan_core::rule::Satisfies<::sail_plan_core::constraint::#c>,
            {}
        }
    });

    quote! {
        #item

        impl ::sail_plan_core::rule::Rule for #ident {
            fn apply(
                &self,
                graph: ::sail_plan_core::graph::PlanGraph,
            ) -> ::sail_plan_core::error::PlanResult<::sail_plan_core::graph::PlanGraph> {
                #ident::#method(self, graph)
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

        impl<M> ::sail_plan_core::rule::Applicable<M> for #ident
        where
            #(#applicable_bounds,)*
        {}

        #(#ensures_provides)*
        #(#preserves_provides)*
    }
}
