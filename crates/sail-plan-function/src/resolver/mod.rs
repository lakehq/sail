// SPDX-License-Identifier: Apache-2.0

mod catalog;
mod contracts;

use std::collections::HashMap;

use sail_common_datafusion::catalog::FunctionStatus;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    DiscoveredFunction, FunctionFallibility, FunctionLookupStep, FunctionNamespace,
    FunctionStability,
};
use sail_plan_core::graph::FunctionInvocationCapabilities;

use crate::builtin::{
    BUILT_IN_GENERATOR_FUNCTIONS, BUILT_IN_SCALAR_FUNCTIONS,
    list_built_in_aggregate_function_names, list_built_in_window_function_names,
};
use crate::resolver::catalog::{
    BUILTIN_ALIASES, INTERNAL_HELPER_NAMES, PUBLIC_OPERATOR_NAMES, PUBLIC_TABLE_FUNCTIONS,
    canonical_alias_target, generator_shape_for_name, higher_order_signature_for_name,
    is_map_passthrough_builtin, is_map_producing_builtin, is_outer_generator_name,
};
pub use crate::resolver::contracts::{BuiltinEvaluationContract, explicit_builtin_contract};

/// Authoritative Rust registration record for one logical built-in function or alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltinFunctionEntry {
    pub name: String,
    pub target: String,
    pub capabilities: FunctionInvocationCapabilities,
    pub stability: FunctionStability,
    pub foldable_at_plan_time: bool,
    pub strict: bool,
    pub fallibility: FunctionFallibility,
    pub is_public: bool,
    pub is_table_function: bool,
    pub is_operator: bool,
}

/// Authoritative Rust logical function resolver implementing the fixed Spark-compatible
/// namespace policy, capability discovery, explicit evaluation safety contracts, and public
/// catalog listing without relying on generated YAML registration.
#[derive(Debug, Clone)]
pub struct FunctionResolver {
    entries: HashMap<String, BuiltinFunctionEntry>,
}

impl FunctionResolver {
    /// Builds the default built-in resolver from all Rust-registered scalar, aggregate, window,
    /// generator, operator, and table functions.
    pub fn with_builtins() -> Self {
        let mut resolver = Self {
            entries: HashMap::new(),
        };

        for &name in BUILT_IN_SCALAR_FUNCTIONS.keys() {
            let entry = resolver.entry_or_default(name);
            entry.capabilities.is_scalar = true;
        }
        for name in list_built_in_aggregate_function_names() {
            let entry = resolver.entry_or_default(name);
            entry.capabilities.is_aggregate = true;
        }
        for name in list_built_in_window_function_names() {
            let entry = resolver.entry_or_default(name);
            entry.capabilities.is_window = true;
            if entry.capabilities.is_aggregate {
                entry.capabilities.aggregate_as_window = true;
            }
        }
        for &name in BUILT_IN_GENERATOR_FUNCTIONS.keys() {
            let entry = resolver.entry_or_default(name);
            entry.capabilities.is_generator = true;
            entry.capabilities.is_outer_generator = is_outer_generator_name(name);
            entry.capabilities.generator_shape = generator_shape_for_name(name);
        }
        for &name in PUBLIC_OPERATOR_NAMES {
            let entry = resolver.entry_or_default(name);
            entry.is_operator = true;
            entry.is_public = true;
        }
        for &name in PUBLIC_TABLE_FUNCTIONS {
            let entry = resolver.entry_or_default(name);
            entry.is_table_function = true;
            entry.is_public = true;
        }

        // Apply explicit authoritative safety contracts, higher-order signatures, map shapes,
        // and visibility to all canonical entries.
        let names: Vec<String> = resolver.entries.keys().cloned().collect();
        for name in names {
            let canonical_target = canonical_alias_target(name.as_str());
            let contract = explicit_builtin_contract(canonical_target)
                .unwrap_or_else(BuiltinEvaluationContract::ineligible);
            if let Some(entry) = resolver.entries.get_mut(&name) {
                entry.stability = contract.stability;
                entry.foldable_at_plan_time = contract.foldable_at_plan_time
                    && entry.capabilities.is_scalar
                    && contract.stability == FunctionStability::Immutable;
                entry.strict = contract.strict;
                entry.fallibility = contract.fallibility;
                entry.capabilities.is_volatile = contract.stability == FunctionStability::Volatile;
                entry.capabilities.foldable_at_plan_time = entry.foldable_at_plan_time;
                entry.capabilities.higher_order_signature =
                    higher_order_signature_for_name(canonical_target);
                entry.capabilities.produces_map = is_map_producing_builtin(canonical_target);
                entry.capabilities.preserves_child_map_shape =
                    is_map_passthrough_builtin(canonical_target);
                if INTERNAL_HELPER_NAMES.contains(&name.as_str()) {
                    entry.is_public = false;
                }
            }
        }

        // Derive alias safety properties from the canonical target entry when both are registered.
        for &(alias, target) in BUILTIN_ALIASES {
            if let Some(target_entry) = resolver.entries.get(target).cloned()
                && let Some(alias_entry) = resolver.entries.get_mut(alias)
            {
                alias_entry.stability = target_entry.stability;
                alias_entry.foldable_at_plan_time = target_entry.foldable_at_plan_time;
                alias_entry.strict = target_entry.strict;
                alias_entry.fallibility = target_entry.fallibility;
                alias_entry.capabilities.is_volatile = target_entry.capabilities.is_volatile;
                alias_entry.capabilities.foldable_at_plan_time =
                    target_entry.capabilities.foldable_at_plan_time;
            }
        }

        resolver
    }

    /// Registers a new logical alias pointing to an existing built-in function, validating that
    /// the target exists and the alias does not conflict with an existing registration.
    pub fn register_alias(
        &mut self,
        alias: &str,
        target: &str,
        is_public: bool,
    ) -> PlanBackendResult<()> {
        let alias_key = alias.to_ascii_lowercase();
        let target_key = target.to_ascii_lowercase();
        let Some(target_entry) = self.entries.get(&target_key).cloned() else {
            return Err(PlanBackendError::InvalidArgument(format!(
                "cannot register alias '{alias}' for unknown built-in '{target}'"
            )));
        };
        if let Some(existing) = self.entries.get(&alias_key) {
            if existing.target == target_entry.target {
                return Ok(());
            }
            return Err(PlanBackendError::InvalidArgument(format!(
                "conflicting function alias registration for '{alias}': existing target '{}', requested '{}'",
                existing.target, target_entry.target
            )));
        }
        self.entries.insert(
            alias_key.clone(),
            BuiltinFunctionEntry {
                name: alias_key,
                target: target_entry.target,
                capabilities: target_entry.capabilities,
                stability: target_entry.stability,
                foldable_at_plan_time: target_entry.foldable_at_plan_time,
                strict: target_entry.strict,
                fallibility: target_entry.fallibility,
                is_public,
                is_table_function: target_entry.is_table_function,
                is_operator: target_entry.is_operator,
            },
        );
        Ok(())
    }

    /// Resolves `name` under the fixed Spark-compatible namespace policy:
    /// - `is_internal == Some(true)`, `builtin.<name>`, or `system.builtin.<name>` resolves in
    ///   `FunctionNamespace::SystemBuiltin` and bypasses user shadowing.
    /// - Bare `<name>` resolves in `FunctionNamespace::Default`.
    /// - Any other qualified name (such as `default.<name>` or `other_db.<name>`) does NOT
    ///   resolve to a built-in function.
    pub fn parse_namespace(
        name: &[String],
        is_internal: Option<bool>,
    ) -> Option<(FunctionNamespace, &str)> {
        if is_internal == Some(true) {
            return name
                .last()
                .map(|leaf| (FunctionNamespace::SystemBuiltin, leaf.as_str()));
        }
        match name {
            [single] => Some((FunctionNamespace::Default, single.as_str())),
            [ns, single] if ns.eq_ignore_ascii_case("builtin") => {
                Some((FunctionNamespace::SystemBuiltin, single.as_str()))
            }
            [cat, ns, single]
                if cat.eq_ignore_ascii_case("system") && ns.eq_ignore_ascii_case("builtin") =>
            {
                Some((FunctionNamespace::SystemBuiltin, single.as_str()))
            }
            _ => None,
        }
    }

    /// Returns the authoritative ordered candidate sequence for resolving a function or table
    /// function reference under Spark-compatible namespace precedence rules:
    /// 1. Inline UDF handles never fall back.
    /// 2. Explicit system references (`is_internal`, `builtin.<name>`, `system.builtin.<name>`)
    ///    resolve only against system built-ins and bypass user shadowing.
    /// 3. Bare names check catalog registrations first, explicit user-defined session registrations
    ///    next, built-ins next, and fallback session registrations last.
    /// 4. Other qualified names never fall back to bare registrations or built-ins.
    pub fn plan_lookup(
        &self,
        name: &[String],
        inline_id: Option<u32>,
        is_user_defined: bool,
        is_internal: Option<bool>,
    ) -> Vec<FunctionLookupStep> {
        if let Some(id) = inline_id {
            return vec![FunctionLookupStep::InlineUdf(id)];
        }
        let parsed = Self::parse_namespace(name, is_internal);
        let explicit_system = is_internal == Some(true)
            || matches!(parsed, Some((FunctionNamespace::SystemBuiltin, _)));
        let discovered = self.discover(name, is_internal);
        if explicit_system {
            return discovered
                .into_iter()
                .map(FunctionLookupStep::Builtin)
                .collect();
        }
        let session_leaf = match name {
            [ns, single] if ns.eq_ignore_ascii_case("session") => Some(single),
            [cat, ns, single]
                if cat.eq_ignore_ascii_case("system") && ns.eq_ignore_ascii_case("session") =>
            {
                Some(single)
            }
            _ => None,
        };
        if let Some(raw) = session_leaf {
            let canonical = raw.to_ascii_lowercase();
            return vec![
                FunctionLookupStep::CatalogFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical.clone(),
                },
                FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical,
                },
            ];
        }
        let mut steps = Vec::new();
        if let [raw] = name {
            let canonical = raw.to_ascii_lowercase();
            steps.push(FunctionLookupStep::CatalogFunction {
                raw_name: raw.clone(),
                canonical_name: canonical.clone(),
            });
            if is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical.clone(),
                });
            }
            if let Some(d) = discovered {
                steps.push(FunctionLookupStep::Builtin(d));
            }
            if !is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical,
                });
            }
        } else if let Some(d) = discovered {
            steps.push(FunctionLookupStep::Builtin(d));
        }
        steps
    }

    /// Discovers built-in metadata for a function reference under the namespace policy.
    pub fn discover(
        &self,
        name: &[String],
        is_internal: Option<bool>,
    ) -> Option<DiscoveredFunction> {
        let (namespace, leaf) = Self::parse_namespace(name, is_internal)?;
        let key = leaf.to_ascii_lowercase();
        let entry = self.entries.get(&key)?;
        Some(DiscoveredFunction {
            canonical_name: entry.target.clone(),
            namespace,
            capabilities: entry.capabilities,
            stability: entry.stability,
            foldable_at_plan_time: entry.foldable_at_plan_time,
            strict: entry.strict,
            fallibility: entry.fallibility,
            is_public: entry.is_public,
        })
    }

    /// Returns whether a built-in function name (or alias) is registered.
    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(&name.to_ascii_lowercase())
    }

    /// Lists all public built-in functions, aliases, operators, and table functions for catalog
    /// discovery (`SHOW FUNCTIONS`, `spark.catalog.listFunctions()`, `getFunction`).
    pub fn list_public_function_statuses(&self) -> Vec<FunctionStatus> {
        let mut by_name: HashMap<String, FunctionStatus> = HashMap::new();
        for status in crate::metadata::all_built_in_public_function_statuses() {
            by_name.insert(status.name.clone(), status);
        }
        for entry in self.entries.values() {
            if !entry.is_public || by_name.contains_key(&entry.name) {
                continue;
            }
            let status = crate::metadata::built_in_public_function_status(&entry.name)
                .or_else(|| {
                    crate::metadata::built_in_public_function_status(&entry.target).map(
                        |mut status| {
                            status.name = entry.name.clone();
                            status
                        },
                    )
                })
                .unwrap_or_else(|| FunctionStatus {
                    name: entry.name.clone(),
                    catalog: None,
                    namespace: None,
                    signatures: Vec::new(),
                    usage: None,
                    arguments: None,
                    examples: None,
                    note: None,
                    since: None,
                    deprecated: None,
                    class_name: String::new(),
                    is_temporary: true,
                });
            by_name.insert(status.name.clone(), status);
        }
        let mut statuses: Vec<FunctionStatus> = by_name.into_values().collect();
        statuses.sort_by(|a, b| a.name.cmp(&b.name));
        statuses
    }

    fn entry_or_default(&mut self, name: &str) -> &mut BuiltinFunctionEntry {
        let canonical = name.to_ascii_lowercase();
        let default_contract = BuiltinEvaluationContract::ineligible();
        self.entries
            .entry(canonical.clone())
            .or_insert_with(|| BuiltinFunctionEntry {
                name: canonical.clone(),
                target: canonical,
                capabilities: FunctionInvocationCapabilities::unknown(),
                stability: default_contract.stability,
                foldable_at_plan_time: default_contract.foldable_at_plan_time,
                strict: default_contract.strict,
                fallibility: default_contract.fallibility,
                is_public: true,
                is_table_function: false,
                is_operator: false,
            })
    }
}

#[cfg(test)]
mod tests {
    use crate::resolver::catalog::canonical_alias_target;
    use crate::resolver::{FunctionResolver, explicit_builtin_contract};

    #[test]
    fn every_registered_builtin_has_explicit_evaluation_contract() {
        let resolver = FunctionResolver::with_builtins();
        let mut missing = Vec::new();
        for name in resolver.entries.keys() {
            let target = canonical_alias_target(name.as_str());
            if explicit_builtin_contract(target).is_none() {
                missing.push(name.clone());
            }
        }
        missing.sort();
        assert!(
            missing.is_empty(),
            "registered builtins missing explicit evaluation contract: {missing:?}"
        );
    }

    #[test]
    fn unknown_and_unsafe_builtins_are_not_foldable() -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(explicit_builtin_contract("nonexistent_udf"), None);
        let resolver = FunctionResolver::with_builtins();
        for unsafe_name in [
            "rand",
            "randn",
            "uuid",
            "raise_error",
            "assert_true",
            "reflect",
            "java_method",
            "current_timestamp",
            "now",
            "current_date",
            "curdate",
            "current_user",
            "user",
        ] {
            let discovered = resolver
                .discover(&[unsafe_name.to_string()], None)
                .ok_or_else(|| format!("expected builtin {unsafe_name}"))?;
            assert!(
                !discovered.foldable_at_plan_time,
                "{unsafe_name} must not be marked foldable_at_plan_time"
            );
        }
        let lower = resolver
            .discover(&["lower".to_string()], None)
            .ok_or("expected builtin lower")?;
        let lcase = resolver
            .discover(&["lcase".to_string()], None)
            .ok_or("expected builtin lcase")?;
        assert!(lower.foldable_at_plan_time);
        assert_eq!(lcase.stability, lower.stability);
        assert_eq!(lcase.foldable_at_plan_time, lower.foldable_at_plan_time);
        assert_eq!(lcase.strict, lower.strict);
        assert_eq!(lcase.fallibility, lower.fallibility);
        Ok(())
    }
}
