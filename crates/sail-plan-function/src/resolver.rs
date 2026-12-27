// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use sail_common_datafusion::catalog::FunctionStatus;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{DiscoveredFunction, FunctionNamespace, FunctionStability};
use sail_plan_core::graph::{
    FunctionInvocationCapabilities, GeneratorOutputShape, HigherOrderSignature,
};

use crate::builtin::{
    BUILT_IN_GENERATOR_FUNCTIONS, BUILT_IN_SCALAR_FUNCTIONS,
    list_built_in_aggregate_function_names, list_built_in_window_function_names,
};

/// Authoritative Rust registration record for one logical built-in function or alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltinFunctionEntry {
    pub name: String,
    pub target: String,
    pub capabilities: FunctionInvocationCapabilities,
    pub stability: FunctionStability,
    pub foldable_at_plan_time: bool,
    pub is_public: bool,
    pub is_table_function: bool,
    pub is_operator: bool,
}

const PUBLIC_OPERATOR_NAMES: &[&str] = &[
    "!", "!=", "%", "&", "*", "+", "-", "/", "<", "<=", "<=>", "<>", "=", "==", ">", ">=", "^",
    "and", "between", "div", "ilike", "in", "like", "mod", "not", "or", "regexp", "rlike", "||",
    "~",
];

const PUBLIC_TABLE_FUNCTIONS: &[&str] =
    &["range", "collations", "python_worker_logs", "sql_keywords"];

const INTERNAL_HELPER_NAMES: &[&str] = &[
    "spark_cast_to_udt",
    "spark_cast_to_variant",
    "spark_cast_to_uuid",
    "spark_try_cast_to_uuid",
    "spark_cast_to_day_time_interval",
    "spark_try_cast_to_day_time_interval",
    "spark_cast_to_year_month_interval",
    "spark_try_cast_to_year_month_interval",
];

/// Authoritative Rust logical function resolver implementing the fixed Spark-compatible
/// namespace policy, capability discovery, evaluation stability, and public catalog listing
/// without relying on generated YAML registration.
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

        // Apply explicit stability, plan-time foldability, higher-order signature, map shape, and visibility.
        for (name, entry) in &mut resolver.entries {
            let stability = stability_for_builtin(name.as_str());
            entry.stability = stability;
            entry.capabilities.is_volatile = stability == FunctionStability::Volatile;
            entry.capabilities.higher_order_signature =
                higher_order_signature_for_name(name.as_str());
            entry.capabilities.produces_map = is_map_producing_builtin(name.as_str());
            entry.capabilities.preserves_child_map_shape =
                is_map_passthrough_builtin(name.as_str());
            entry.foldable_at_plan_time = is_foldable_builtin(name.as_str(), stability);
            if INTERNAL_HELPER_NAMES.contains(&name.as_str()) {
                entry.is_public = false;
            }
        }

        resolver
    }

    fn entry_or_default(&mut self, name: &str) -> &mut BuiltinFunctionEntry {
        let canonical = name.to_ascii_lowercase();
        self.entries
            .entry(canonical.clone())
            .or_insert_with(|| BuiltinFunctionEntry {
                name: canonical.clone(),
                target: canonical,
                capabilities: FunctionInvocationCapabilities::unknown(),
                stability: FunctionStability::Immutable,
                foldable_at_plan_time: true,
                is_public: true,
                is_table_function: false,
                is_operator: false,
            })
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
        let mut statuses: Vec<FunctionStatus> = self
            .entries
            .values()
            .filter(|entry| entry.is_public)
            .map(|entry| FunctionStatus {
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
            })
            .collect();
        statuses.sort_by(|a, b| a.name.cmp(&b.name));
        statuses
    }
}

fn is_outer_generator_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "explode_outer" | "posexplode_outer" | "inline_outer" | "variant_explode_outer"
    )
}

fn generator_shape_for_name(name: &str) -> GeneratorOutputShape {
    match name.to_ascii_lowercase().as_str() {
        "posexplode" | "posexplode_outer" => GeneratorOutputShape::PosExplode,
        "inline" | "inline_outer" => GeneratorOutputShape::Inline,
        "variant_explode" | "variant_explode_outer" => GeneratorOutputShape::VariantExplode,
        "stack" => GeneratorOutputShape::Stack,
        "window" => GeneratorOutputShape::TimeWindow,
        "json_tuple" => GeneratorOutputShape::JsonTuple,
        _ => GeneratorOutputShape::SingleColumn,
    }
}

fn higher_order_signature_for_name(name: &str) -> HigherOrderSignature {
    match name.to_ascii_lowercase().as_str() {
        "transform" | "filter" => HigherOrderSignature::TransformOrFilter,
        "exists" | "forall" => HigherOrderSignature::ExistsOrForall,
        "array_sort" => HigherOrderSignature::ArraySort,
        "zip_with" => HigherOrderSignature::ZipWith,
        "aggregate" | "reduce" => HigherOrderSignature::Aggregate,
        "transform_keys" | "transform_values" | "map_filter" => HigherOrderSignature::MapKv,
        "map_zip_with" => HigherOrderSignature::MapZipWith,
        _ => HigherOrderSignature::None,
    }
}

fn is_map_producing_builtin(canonical: &str) -> bool {
    matches!(
        canonical,
        "map"
            | "map_from_arrays"
            | "map_from_entries"
            | "str_to_map"
            | "map_concat"
            | "map_filter"
            | "transform_keys"
            | "transform_values"
            | "map_zip_with"
    )
}

fn is_map_passthrough_builtin(canonical: &str) -> bool {
    matches!(
        canonical,
        "if" | "iff" | "coalesce" | "ifnull" | "nvl" | "nullif"
    )
}

fn stability_for_builtin(canonical: &str) -> FunctionStability {
    match canonical {
        "current_timestamp" | "now" | "current_date" | "curdate" | "localtimestamp"
        | "current_catalog" | "current_database" | "current_schema" | "current_user" | "user"
        | "session_user" => FunctionStability::QueryStable,
        "rand"
        | "randn"
        | "random"
        | "random_poisson"
        | "randstr"
        | "uniform"
        | "uuid"
        | "shuffle"
        | "monotonically_increasing_id"
        | "spark_partition_id"
        | "input_file_name"
        | "input_file_block_start"
        | "input_file_block_length"
        | "spark_monotonically_increasing_id"
        | "spark_input_file_name"
        | "spark_input_file_block_start"
        | "spark_input_file_block_length" => FunctionStability::Volatile,
        _ => FunctionStability::Immutable,
    }
}

fn is_foldable_builtin(canonical: &str, stability: FunctionStability) -> bool {
    if stability == FunctionStability::Volatile {
        return false;
    }
    !matches!(
        canonical,
        "raise_error" | "assert_true" | "reflect" | "java_method"
    )
}
