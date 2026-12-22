// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{Error, Fields, Ident, ItemStruct, Result, Token, parenthesized};

/// Parsed arguments of a `#[rule(...)]` attribute.
pub(crate) struct RuleAttribute {
    pub(crate) method: Ident,
    pub(crate) requires: Vec<Ident>,
    pub(crate) ensures: Vec<Ident>,
    pub(crate) preserves: Vec<Ident>,
}

impl Parse for RuleAttribute {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let mut method: Option<Ident> = None;
        let mut requires: Option<Vec<Ident>> = None;
        let mut ensures: Option<Vec<Ident>> = None;
        let mut preserves: Option<Vec<Ident>> = None;

        while !input.is_empty() {
            let clause: Ident = input.parse()?;
            match clause.to_string().as_str() {
                "method" => {
                    if method.is_some() {
                        return Err(Error::new(clause.span(), "duplicate `method` clause"));
                    }
                    let _: Token![=] = input.parse()?;
                    let target: Ident = input.parse()?;
                    method = Some(target);
                }
                "requires" => {
                    if requires.is_some() {
                        return Err(Error::new(clause.span(), "duplicate `requires` clause"));
                    }
                    requires = Some(parse_constraint_list(input)?);
                }
                "ensures" => {
                    if ensures.is_some() {
                        return Err(Error::new(clause.span(), "duplicate `ensures` clause"));
                    }
                    ensures = Some(parse_constraint_list(input)?);
                }
                "preserves" => {
                    if preserves.is_some() {
                        return Err(Error::new(clause.span(), "duplicate `preserves` clause"));
                    }
                    preserves = Some(parse_constraint_list(input)?);
                }
                other => {
                    return Err(Error::new(
                        clause.span(),
                        format!(
                            "unknown clause `{other}`; expected `method`, `requires`, `ensures`, or `preserves`"
                        ),
                    ));
                }
            }

            if !input.is_empty() {
                let _: Token![,] = input.parse()?;
            }
        }

        let method =
            method.ok_or_else(|| Error::new(input.span(), "missing `method = ...` clause"))?;
        let requires =
            requires.ok_or_else(|| Error::new(input.span(), "missing `requires(...)` clause"))?;
        let ensures =
            ensures.ok_or_else(|| Error::new(input.span(), "missing `ensures(...)` clause"))?;
        let preserves =
            preserves.ok_or_else(|| Error::new(input.span(), "missing `preserves(...)` clause"))?;

        validate_unique(&requires, "requires")?;
        validate_unique(&ensures, "ensures")?;
        validate_unique(&preserves, "preserves")?;

        let required_set: HashSet<String> = requires.iter().map(ToString::to_string).collect();
        let ensured_set: HashSet<String> = ensures.iter().map(ToString::to_string).collect();
        for key in &preserves {
            let name = key.to_string();
            if required_set.contains(&name) {
                return Err(Error::new(
                    key.span(),
                    format!(
                        "`preserves` key `{name}` also appears in `requires`; list surviving required constraints in `ensures`"
                    ),
                ));
            }
            if ensured_set.contains(&name) {
                return Err(Error::new(
                    key.span(),
                    format!("`preserves` key `{name}` also appears in `ensures`"),
                ));
            }
        }

        Ok(Self {
            method,
            requires,
            ensures,
            preserves,
        })
    }
}

fn parse_constraint_list(input: ParseStream<'_>) -> Result<Vec<Ident>> {
    let content;
    parenthesized!(content in input);
    let items: Punctuated<Ident, Token![,]> = Punctuated::parse_terminated(&content)?;
    Ok(items.into_iter().collect())
}

fn validate_unique(keys: &[Ident], clause: &str) -> Result<()> {
    let mut seen: HashSet<String> = HashSet::new();
    for key in keys {
        let name = key.to_string();
        if !seen.insert(name.clone()) {
            return Err(Error::new(
                key.span(),
                format!("duplicate constraint `{name}` in `{clause}` clause"),
            ));
        }
    }
    Ok(())
}

/// Validates that the annotated item is a non-generic unit or named-field struct without duplicate `#[rule]`.
pub(crate) fn validate_target_struct(item: &ItemStruct) -> Result<()> {
    if !item.generics.params.is_empty() || item.generics.where_clause.is_some() {
        return Err(Error::new(
            item.generics
                .lt_token
                .map_or_else(|| item.ident.span(), |token| token.span),
            "`#[rule]` can only be applied to a non-generic struct",
        ));
    }
    match &item.fields {
        Fields::Unit | Fields::Named(_) => {}
        Fields::Unnamed(_) => {
            return Err(Error::new(
                item.ident.span(),
                "`#[rule]` can only be applied to a unit or named-field struct",
            ));
        }
    }
    for attribute in &item.attrs {
        if attribute.path().is_ident("rule") {
            return Err(Error::new(
                attribute
                    .path()
                    .get_ident()
                    .map_or_else(|| item.ident.span(), Ident::span),
                "`#[rule]` may only be applied once to a struct",
            ));
        }
    }
    Ok(())
}
