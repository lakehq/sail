// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{GeneratorOutputShape, HigherOrderSignature};

pub(super) const PUBLIC_OPERATOR_NAMES: &[&str] = &[
    "!", "!=", "%", "&", "*", "+", "-", "/", "<", "<=", "<=>", "<>", "=", "==", ">", ">=", "^",
    "and", "between", "div", "ilike", "in", "like", "mod", "not", "or", "regexp", "rlike", "||",
    "~",
];

pub(super) const PUBLIC_TABLE_FUNCTIONS: &[&str] = &[
    "range",
    "collations",
    "python_worker_logs",
    "sql_keywords",
    "table_changes",
    "table_changes_by_path",
];

pub(super) const INTERNAL_HELPER_NAMES: &[&str] = &[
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
pub(super) const BUILTIN_ALIASES: &[(&str, &str)] = &[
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

pub(super) fn canonical_alias_target(name: &str) -> &str {
    for &(alias, target) in BUILTIN_ALIASES {
        if alias == name {
            return target;
        }
    }
    name
}

pub(super) fn is_outer_generator_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "explode_outer" | "posexplode_outer" | "inline_outer" | "variant_explode_outer"
    )
}

pub(super) fn generator_shape_for_name(name: &str) -> GeneratorOutputShape {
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

pub(super) fn higher_order_signature_for_name(name: &str) -> HigherOrderSignature {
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

pub(super) fn is_map_producing_builtin(canonical: &str) -> bool {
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

pub(super) fn is_map_passthrough_builtin(canonical: &str) -> bool {
    matches!(
        canonical,
        "if" | "iff" | "coalesce" | "ifnull" | "nvl" | "nullif"
    )
}
