// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use sail_common_datafusion::catalog::FunctionStatus;
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::{
    DiscoveredFunction, FunctionFallibility, FunctionLookupStep, FunctionNamespace,
    FunctionStability,
};
use sail_plan_core::graph::{
    FunctionInvocationCapabilities, GeneratorOutputShape, HigherOrderSignature,
};

use crate::builtin::{
    BUILT_IN_GENERATOR_FUNCTIONS, BUILT_IN_SCALAR_FUNCTIONS,
    list_built_in_aggregate_function_names, list_built_in_window_function_names,
};

/// Authoritative evaluation safety contract for a built-in function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuiltinEvaluationContract {
    pub stability: FunctionStability,
    pub foldable_at_plan_time: bool,
    pub strict: bool,
    pub fallibility: FunctionFallibility,
}

impl BuiltinEvaluationContract {
    /// Conservative default for unknown functions and user-defined functions.
    pub const fn ineligible() -> Self {
        Self {
            stability: FunctionStability::Volatile,
            foldable_at_plan_time: false,
            strict: false,
            fallibility: FunctionFallibility::Always,
        }
    }

    pub const fn pure_foldable(strict: bool, fallibility: FunctionFallibility) -> Self {
        Self {
            stability: FunctionStability::Immutable,
            foldable_at_plan_time: true,
            strict,
            fallibility,
        }
    }

    pub const fn immutable_non_foldable(strict: bool, fallibility: FunctionFallibility) -> Self {
        Self {
            stability: FunctionStability::Immutable,
            foldable_at_plan_time: false,
            strict,
            fallibility,
        }
    }

    pub const fn query_stable(strict: bool, fallibility: FunctionFallibility) -> Self {
        Self {
            stability: FunctionStability::QueryStable,
            foldable_at_plan_time: false,
            strict,
            fallibility,
        }
    }

    pub const fn volatile(strict: bool, fallibility: FunctionFallibility) -> Self {
        Self {
            stability: FunctionStability::Volatile,
            foldable_at_plan_time: false,
            strict,
            fallibility,
        }
    }
}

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
    "__map_key",
    "__map_zip_key",
    "__map_zip_left_value",
    "__map_zip_right_value",
    "__zip_left",
    "finish",
    "merge",
];

/// Canonical alias mappings derived from authoritative target registrations.
const BUILTIN_ALIASES: &[(&str, &str)] = &[
    ("lcase", "lower"),
    ("ucase", "upper"),
    ("len", "length"),
    ("char_length", "character_length"),
    ("curdate", "current_date"),
    ("now", "current_timestamp"),
    ("iff", "if"),
    ("ceiling", "ceil"),
    ("power", "pow"),
    ("signum", "sign"),
    ("ifnull", "coalesce"),
    ("nvl", "coalesce"),
    ("dateadd", "date_add"),
    ("datediff", "date_diff"),
    ("datepart", "date_part"),
    ("timestampadd", "timestamp_add"),
    ("timestampdiff", "timestamp_diff"),
    ("substr", "substring"),
    ("strpos", "instr"),
    ("rlike", "regexp"),
    ("regexp_like", "regexp"),
    ("getbit", "bit_get"),
    ("day", "dayofmonth"),
    ("mod", "%"),
    ("==", "="),
    ("<>", "!="),
    ("!", "not"),
    ("~", "bitwise_not"),
    ("<<", "shiftleft"),
    (">>", "shiftright"),
    (">>>", "shiftrightunsigned"),
    ("user", "current_user"),
    ("session_user", "current_user"),
    ("current_schema", "current_database"),
    ("char", "chr"),
    ("to_varchar", "to_char"),
    ("mean", "avg"),
    ("std", "stddev"),
    ("stddev_samp", "stddev"),
    ("var_samp", "variance"),
    ("every", "bool_and"),
    ("some", "bool_or"),
    ("first_value", "first"),
    ("last_value", "last"),
    ("any_value", "first"),
];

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

fn canonical_alias_target(name: &str) -> &str {
    for &(alias, target) in BUILTIN_ALIASES {
        if alias == name {
            return target;
        }
    }
    name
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

/// Authoritative positive declaration of stability, plan-time folding permission, strictness,
/// and fallibility for every registered built-in function.
///
/// Any function absent from this table returns `None` and is treated as ineligible for
/// plan-time evaluation.
pub fn explicit_builtin_contract(canonical: &str) -> Option<BuiltinEvaluationContract> {
    use FunctionFallibility::{Always, InAnsiMode, Never};

    let contract = match canonical {
        // --- Operation-stable functions (specialized separately via EvaluationContext) ---
        "current_timestamp" | "current_date" | "localtimestamp" | "localtime" | "current_time"
        | "current_timezone" | "current_catalog" | "current_database" | "current_user" => {
            BuiltinEvaluationContract::query_stable(false, Never)
        }

        // --- Volatile functions (never foldable) ---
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
        | "spark_input_file_block_length" => BuiltinEvaluationContract::volatile(false, InAnsiMode),
        "jev_choice" | "jev_models" | "jev_noul" | "jev_score" | "jev_system_one" => {
            BuiltinEvaluationContract::immutable_non_foldable(false, Always)
        }

        // --- Immutable scalar functions explicitly disallowed from plan-time folding ---
        "raise_error" | "assert_true" | "reflect" | "try_reflect" | "java_method"
        | "current_path" => BuiltinEvaluationContract::immutable_non_foldable(false, Always),

        // Higher-order lambda functions and internal lambda helpers are not folded generically.
        "transform"
        | "filter"
        | "exists"
        | "forall"
        | "array_sort"
        | "zip_with"
        | "aggregate"
        | "reduce"
        | "transform_keys"
        | "transform_values"
        | "map_filter"
        | "map_zip_with"
        | "__map_key"
        | "__map_zip_key"
        | "__map_zip_left_value"
        | "__map_zip_right_value"
        | "__zip_left"
        | "finish"
        | "merge" => BuiltinEvaluationContract::immutable_non_foldable(false, InAnsiMode),

        // --- Explicitly declared pure, foldable, strict, total scalar builtins ---
        "isnull" | "isnotnull" | "equal_null" => {
            BuiltinEvaluationContract::pure_foldable(false, Never)
        }
        "not" | "and" | "or" | "coalesce" | "if" | "nvl2" | "nullif" | "case" | "when"
        | "between" | "in" => BuiltinEvaluationContract::pure_foldable(false, Never),
        "nanvl" | "nullifzero" | "zeroifnull" => {
            BuiltinEvaluationContract::pure_foldable(false, Never)
        }
        "isnan" | "=" | "!=" | "<" | "<=" | ">" | ">=" | "<=>" | "like" | "ilike" => {
            BuiltinEvaluationContract::pure_foldable(true, Never)
        }

        // Strict total string, hash, bitwise, and math functions.
        "ascii"
        | "base64"
        | "bit_length"
        | "btrim"
        | "character_length"
        | "chr"
        | "collate"
        | "collation"
        | "contains"
        | "decode"
        | "encode"
        | "endswith"
        | "find_in_set"
        | "initcap"
        | "instr"
        | "is_valid_utf8"
        | "jaro_winkler_similarity"
        | "left"
        | "length"
        | "levenshtein"
        | "locate"
        | "lower"
        | "ltrim"
        | "luhn_check"
        | "make_valid_utf8"
        | "octet_length"
        | "position"
        | "quote"
        | "replace"
        | "right"
        | "rtrim"
        | "sentences"
        | "soundex"
        | "split_part"
        | "startswith"
        | "substring"
        | "substring_index"
        | "to_base32"
        | "translate"
        | "trim"
        | "upper"
        | "reverse"
        | "bit_count"
        | "bitwise_not"
        | "shiftleft"
        | "shiftright"
        | "shiftrightunsigned"
        | "&"
        | "|"
        | "^"
        | "crc32"
        | "md5"
        | "sha"
        | "sha1"
        | "sha2"
        | "acos"
        | "acosh"
        | "asin"
        | "asinh"
        | "atan"
        | "atan2"
        | "atanh"
        | "bin"
        | "bround"
        | "cbrt"
        | "ceil"
        | "conv"
        | "cos"
        | "cosh"
        | "cot"
        | "csc"
        | "degrees"
        | "e"
        | "exp"
        | "expm1"
        | "factorial"
        | "floor"
        | "hex"
        | "hypot"
        | "ln"
        | "log"
        | "log10"
        | "log1p"
        | "log2"
        | "pi"
        | "pow"
        | "radians"
        | "rint"
        | "round"
        | "sec"
        | "sign"
        | "sin"
        | "sinh"
        | "sqrt"
        | "tan"
        | "tanh"
        | "positive"
        | "||"
        | "concat"
        | "url_encode"
        | "try_add"
        | "try_divide"
        | "try_mod"
        | "try_multiply"
        | "try_subtract"
        | "try_element_at"
        | "try_make_interval"
        | "try_make_timestamp"
        | "try_make_timestamp_ltz"
        | "try_make_timestamp_ntz"
        | "try_to_date"
        | "try_to_time"
        | "try_to_timestamp"
        | "try_to_timestamp_ntz"
        | "try_to_binary"
        | "try_to_number"
        | "try_validate_utf8"
        | "try_parse_url"
        | "try_url_decode"
        | "try_parse_json"
        | "try_variant_array_append"
        | "try_variant_get"
        | "try_variant_insert"
        | "try_variant_set"
        | "try_aes_decrypt"
        | "try_aes_encrypt"
        | "spark_try_cast_to_uuid"
        | "spark_try_cast_to_day_time_interval"
        | "spark_try_cast_to_year_month_interval" => {
            BuiltinEvaluationContract::pure_foldable(true, Never)
        }

        // Non-strict total constructors and null-tolerant pure foldable builtins.
        "array"
        | "array_append"
        | "array_compact"
        | "array_contains"
        | "array_contains_all"
        | "array_distinct"
        | "array_except"
        | "array_intersect"
        | "array_join"
        | "array_max"
        | "array_min"
        | "array_position"
        | "array_prepend"
        | "array_remove"
        | "array_size"
        | "array_union"
        | "arrays_overlap"
        | "arrays_zip"
        | "flatten"
        | "sort_array"
        | "array_concat"
        | "cardinality"
        | "deep_size"
        | "size"
        | "concat_ws"
        | "greatest"
        | "least"
        | "hash"
        | "xxhash64"
        | "struct"
        | "named_struct"
        | "typeof"
        | "version"
        | "map_contains_key"
        | "map_entries"
        | "map_keys"
        | "map_values"
        | "is_valid_variant"
        | "is_variant_null"
        | "schema_of_variant"
        | "to_variant_object"
        | "variant_strip_nulls"
        | "variant_to_json"
        | "spark_cast_to_variant"
        | "bitmap_bit_position"
        | "bitmap_bucket_number"
        | "bitmap_count"
        | "st_asbinary"
        | "st_srid"
        | "st_setsrid"
        | "vector_cosine_similarity"
        | "vector_inner_product"
        | "vector_l2_distance"
        | "vector_norm"
        | "vector_normalize" => BuiltinEvaluationContract::pure_foldable(false, Never),

        // Strict foldable builtins that may fail in ANSI mode (arithmetic, casts, date/time, indexing).
        "+"
        | "-"
        | "*"
        | "/"
        | "%"
        | "div"
        | "pmod"
        | "abs"
        | "negative"
        | "bit_get"
        | "cast"
        | "bigint"
        | "binary"
        | "boolean"
        | "date"
        | "decimal"
        | "double"
        | "float"
        | "int"
        | "smallint"
        | "string"
        | "time"
        | "timestamp"
        | "tinyint"
        | "element_at"
        | "get"
        | "add_days"
        | "add_months"
        | "add_years"
        | "convert_timezone"
        | "date_add"
        | "date_diff"
        | "date_format"
        | "date_from_unix_date"
        | "date_part"
        | "date_sub"
        | "date_trunc"
        | "dayname"
        | "dayofmonth"
        | "dayofweek"
        | "dayofyear"
        | "days"
        | "extract"
        | "from_unixtime"
        | "from_utc_timestamp"
        | "hour"
        | "last_day"
        | "make_date"
        | "make_dt_interval"
        | "make_interval"
        | "make_time"
        | "make_timestamp"
        | "make_timestamp_ltz"
        | "make_timestamp_ntz"
        | "make_ym_interval"
        | "minute"
        | "month"
        | "monthname"
        | "months"
        | "months_between"
        | "next_day"
        | "quarter"
        | "second"
        | "session_window"
        | "time_bucket"
        | "time_diff"
        | "time_from_micros"
        | "time_from_millis"
        | "time_from_seconds"
        | "time_to_micros"
        | "time_to_millis"
        | "time_to_seconds"
        | "time_trunc"
        | "timestamp_add"
        | "timestamp_diff"
        | "timestamp_micros"
        | "timestamp_millis"
        | "timestamp_nanos"
        | "timestamp_seconds"
        | "to_date"
        | "to_time"
        | "to_timestamp"
        | "to_timestamp_ltz"
        | "to_timestamp_ntz"
        | "to_unix_timestamp"
        | "to_utc_timestamp"
        | "trunc"
        | "unix_date"
        | "unix_micros"
        | "unix_millis"
        | "unix_nanos"
        | "unix_seconds"
        | "unix_timestamp"
        | "weekday"
        | "weekofyear"
        | "window"
        | "window_time"
        | "year"
        | "years"
        | "unhex"
        | "unbase64"
        | "from_base32"
        | "url_decode"
        | "to_char"
        | "to_number"
        | "to_binary"
        | "validate_utf8"
        | "spark_cast_to_day_time_interval"
        | "spark_cast_to_year_month_interval" => {
            BuiltinEvaluationContract::pure_foldable(true, InAnsiMode)
        }

        // Foldable builtins that can fail on invalid pattern/argument/key even outside ANSI mode.
        "regexp"
        | "regexp_count"
        | "regexp_extract"
        | "regexp_extract_all"
        | "regexp_instr"
        | "regexp_replace"
        | "regexp_substr"
        | "split"
        | "mask"
        | "overlay"
        | "repeat"
        | "space"
        | "lpad"
        | "rpad"
        | "format_number"
        | "format_string"
        | "printf"
        | "elt"
        | "width_bucket"
        | "array_insert"
        | "array_repeat"
        | "sequence"
        | "slice"
        | "parse_url"
        | "parse_json"
        | "variant_array_append"
        | "variant_delete"
        | "variant_get"
        | "variant_insert"
        | "variant_set"
        | "from_json"
        | "get_json_object"
        | "json_array_length"
        | "json_object_keys"
        | "json_tuple"
        | "schema_of_json"
        | "to_json"
        | "from_csv"
        | "schema_of_csv"
        | "to_csv"
        | "from_xml"
        | "schema_of_xml"
        | "to_xml"
        | "xpath"
        | "xpath_boolean"
        | "xpath_double"
        | "xpath_float"
        | "xpath_int"
        | "xpath_long"
        | "xpath_number"
        | "xpath_short"
        | "xpath_string"
        | "from_avro"
        | "schema_of_avro"
        | "to_avro"
        | "from_protobuf"
        | "to_protobuf"
        | "aes_decrypt"
        | "aes_encrypt"
        | "hmac"
        | "st_geogfromwkb"
        | "st_geomfromwkb"
        | "spark_cast_to_udt"
        | "spark_cast_to_uuid" => BuiltinEvaluationContract::pure_foldable(true, Always),

        // Map construction and sketch functions (non-strict or format-fallible, pure foldable).
        "map"
        | "map_concat"
        | "map_from_arrays"
        | "map_from_entries"
        | "str_to_map"
        | "approx_top_k_estimate"
        | "hll_sketch_estimate"
        | "hll_union"
        | "kll_sketch_get_n_bigint"
        | "kll_sketch_get_n_double"
        | "kll_sketch_get_n_float"
        | "kll_sketch_get_quantile_bigint"
        | "kll_sketch_get_quantile_double"
        | "kll_sketch_get_quantile_float"
        | "kll_sketch_get_rank_bigint"
        | "kll_sketch_get_rank_double"
        | "kll_sketch_get_rank_float"
        | "kll_sketch_merge_bigint"
        | "kll_sketch_merge_double"
        | "kll_sketch_merge_float"
        | "kll_sketch_to_string_bigint"
        | "kll_sketch_to_string_double"
        | "kll_sketch_to_string_float"
        | "theta_difference"
        | "theta_intersection"
        | "theta_sketch_estimate"
        | "theta_union"
        | "tuple_difference_double"
        | "tuple_difference_integer"
        | "tuple_difference_theta_double"
        | "tuple_difference_theta_integer"
        | "tuple_intersection_double"
        | "tuple_intersection_integer"
        | "tuple_intersection_theta_double"
        | "tuple_intersection_theta_integer"
        | "tuple_sketch_estimate_double"
        | "tuple_sketch_estimate_integer"
        | "tuple_sketch_summary_double"
        | "tuple_sketch_summary_integer"
        | "tuple_sketch_theta_double"
        | "tuple_sketch_theta_integer"
        | "tuple_union_double"
        | "tuple_union_integer"
        | "tuple_union_theta_double"
        | "tuple_union_theta_integer" => BuiltinEvaluationContract::pure_foldable(false, Always),

        // --- Aggregate, window, generator, and table functions (never scalar plan-time foldable) ---
        name if BUILT_IN_GENERATOR_FUNCTIONS.contains_key(name)
            || PUBLIC_TABLE_FUNCTIONS.contains(&name)
            || list_built_in_aggregate_function_names().any(|n| n == name)
            || list_built_in_window_function_names().any(|n| n == name) =>
        {
            BuiltinEvaluationContract::immutable_non_foldable(false, InAnsiMode)
        }

        _ => return None,
    };
    Some(contract)
}

#[cfg(test)]
mod tests {
    use super::*;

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
