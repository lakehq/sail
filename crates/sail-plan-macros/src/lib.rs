// SPDX-License-Identifier: Apache-2.0

mod expand;
mod parse;

use proc_macro::TokenStream;
use syn::parse_macro_input;

use crate::expand::expand_rule;
use crate::parse::{RuleAttr, validate_target_struct};

/// Generates `Rule`, `Applicable`, and `Provides` implementations from a rule contract declaration.
#[proc_macro_attribute]
pub fn rule(attr: TokenStream, item: TokenStream) -> TokenStream {
    let parsed_attr = parse_macro_input!(attr as RuleAttr);
    let parsed_item = parse_macro_input!(item as syn::ItemStruct);
    if let Err(err) = validate_target_struct(&parsed_item) {
        return err.to_compile_error().into();
    }
    expand_rule(&parsed_attr, &parsed_item).into()
}
