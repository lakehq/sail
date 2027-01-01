// SPDX-License-Identifier: Apache-2.0

use sail_plan_backend::registry::{FunctionFallibility, FunctionStability};

use crate::builtin::{
    BUILT_IN_GENERATOR_FUNCTIONS, list_built_in_aggregate_function_names,
    list_built_in_window_function_names,
};
use crate::resolver::catalog::PUBLIC_TABLE_FUNCTIONS;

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
        | "spark_try_cast_to_year_month_interval"
        | "spark_try_cast_to_time" => BuiltinEvaluationContract::pure_foldable(true, Never),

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
        | "spark_cast_to_year_month_interval"
        | "spark_cast_to_time" => BuiltinEvaluationContract::pure_foldable(true, InAnsiMode),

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
