// SPDX-License-Identifier: Apache-2.0

mod expand;
mod parse;

use proc_macro::TokenStream;
use syn::parse_macro_input;

use crate::expand::expand_rule;
use crate::parse::{RuleAttribute, validate_target_struct};

/// Generates `Rule`, `Applicable`, and `Provides` implementations from a rule contract declaration.
#[proc_macro_attribute]
pub fn rule(attribute: TokenStream, item: TokenStream) -> TokenStream {
    let attribute = parse_macro_input!(attribute as RuleAttribute);
    let item = parse_macro_input!(item as syn::ItemStruct);
    if let Err(error) = validate_target_struct(&item) {
        return error.to_compile_error().into();
    }
    expand_rule(&attribute, &item).into()
}
