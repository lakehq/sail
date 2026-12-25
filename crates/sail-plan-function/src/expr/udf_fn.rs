// SPDX-License-Identifier: Apache-2.0

//! Direct `ScalarUDF` helper constructors returning [`FunctionExpr`] without bridging
//! through `datafusion::functions::expr_fn` or `datafusion_expr::Expr`.

use datafusion::config::ConfigOptions;
use datafusion::functions::{core, crypto, datetime, encoding, math, regex, string, unicode};
use datafusion::functions_nested as nested;
use datafusion_spark::function as spark;

use crate::expr::{FunctionExpr, call_udf};

// Core functions
pub fn coalesce(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::coalesce(), args)
}
pub fn nvl(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(core::nvl(), vec![a, b])
}
pub fn nvl2(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(core::nvl2(), vec![a, b, c])
}
pub fn nullif(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(core::nullif(), vec![a, b])
}
pub fn named_struct(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::named_struct(), args)
}
pub fn r#struct(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::r#struct(), args)
}
pub fn get_field(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(core::get_field(), vec![a, b])
}
pub fn greatest(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::greatest(), args)
}
pub fn least(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::least(), args)
}
pub fn arrow_typeof(a: FunctionExpr) -> FunctionExpr {
    call_udf(core::arrow_typeof(), vec![a])
}
pub fn version() -> FunctionExpr {
    call_udf(core::version(), vec![])
}

// Math functions
pub fn abs(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::abs(), vec![a])
}
pub fn acos(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::acos(), vec![a])
}
pub fn acosh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::acosh(), vec![a])
}
pub fn asin(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::asin(), vec![a])
}
pub fn asinh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::asinh(), vec![a])
}
pub fn atan(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::atan(), vec![a])
}
pub fn atan2(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(math::atan2(), vec![a, b])
}
pub fn atanh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::atanh(), vec![a])
}
pub fn cbrt(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::cbrt(), vec![a])
}
pub fn ceil(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::ceil(), vec![a])
}
pub fn cos(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::cos(), vec![a])
}
pub fn cosh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::cosh(), vec![a])
}
pub fn cot(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::cot(), vec![a])
}
pub fn degrees(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::degrees(), vec![a])
}
pub fn exp(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::exp(), vec![a])
}
pub fn factorial(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::factorial(), vec![a])
}
pub fn floor(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::floor(), vec![a])
}
pub fn gcd(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(math::gcd(), vec![a, b])
}
pub fn isnan(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::isnan(), vec![a])
}
pub fn iszero(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::iszero(), vec![a])
}
pub fn lcm(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(math::lcm(), vec![a, b])
}
pub fn ln(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::ln(), vec![a])
}
pub fn log(base: FunctionExpr, x: FunctionExpr) -> FunctionExpr {
    call_udf(math::log(), vec![base, x])
}
pub fn log2(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::log2(), vec![a])
}
pub fn log10(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::log10(), vec![a])
}
pub fn nanvl(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(math::nanvl(), vec![a, b])
}
pub fn pi() -> FunctionExpr {
    call_udf(math::pi(), vec![])
}
pub fn power(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(math::power(), vec![a, b])
}
pub fn radians(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::radians(), vec![a])
}
pub fn round(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(math::round(), args)
}
pub fn signum(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::signum(), vec![a])
}
pub fn sin(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::sin(), vec![a])
}
pub fn sinh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::sinh(), vec![a])
}
pub fn sqrt(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::sqrt(), vec![a])
}
pub fn tan(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::tan(), vec![a])
}
pub fn tanh(a: FunctionExpr) -> FunctionExpr {
    call_udf(math::tanh(), vec![a])
}
pub fn trunc(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(math::trunc(), args)
}

// String & Unicode functions
pub fn ascii(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::ascii(), vec![a])
}
pub fn bit_length(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::bit_length(), vec![a])
}
pub fn btrim(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(string::btrim(), args)
}
pub fn character_length(a: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::character_length(), vec![a])
}
pub fn chr(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::chr(), vec![a])
}
pub fn concat(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(string::concat(), args)
}
pub fn concat_ws(sep: FunctionExpr, args: Vec<FunctionExpr>) -> FunctionExpr {
    let mut all = Vec::with_capacity(args.len() + 1);
    all.push(sep);
    all.extend(args);
    call_udf(string::concat_ws(), all)
}
pub fn contains(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(string::contains(), vec![a, b])
}
pub fn ends_with(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(string::ends_with(), vec![a, b])
}
pub fn find_in_set(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::find_in_set(), vec![a, b])
}
pub fn initcap(a: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::initcap(), vec![a])
}
pub fn instr(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::strpos(), vec![a, b])
}
pub fn left(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::left(), vec![a, b])
}
pub fn levenshtein(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(string::levenshtein(), vec![a, b])
}
pub fn lower(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::lower(), vec![a])
}
pub fn lpad(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(unicode::lpad(), args)
}
pub fn ltrim(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(string::ltrim(), args)
}
pub fn octet_length(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::octet_length(), vec![a])
}
pub fn overlay(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(core::overlay(), args)
}
pub fn repeat(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(string::repeat(), vec![a, b])
}
pub fn replace(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(string::replace(), vec![a, b, c])
}
pub fn reverse(a: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::reverse(), vec![a])
}
pub fn right(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::right(), vec![a, b])
}
pub fn rpad(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(unicode::rpad(), args)
}
pub fn rtrim(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(string::rtrim(), args)
}
pub fn split_part(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(string::split_part(), vec![a, b, c])
}
pub fn starts_with(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(string::starts_with(), vec![a, b])
}
pub fn strpos(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::strpos(), vec![a, b])
}
pub fn substr(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::substr(), vec![a, b])
}
pub fn substring(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::substr(), vec![a, b, c])
}
pub fn substr_index(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::substr_index(), vec![a, b, c])
}
pub fn to_hex(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::to_hex(), vec![a])
}
pub fn translate(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(unicode::translate(), vec![a, b, c])
}
pub fn upper(a: FunctionExpr) -> FunctionExpr {
    call_udf(string::upper(), vec![a])
}
pub fn uuid() -> FunctionExpr {
    call_udf(string::uuid(), vec![])
}

// Crypto & encoding functions
pub fn md5(a: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::md5(), vec![a])
}
pub fn sha224(a: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::sha224(), vec![a])
}
pub fn sha256(a: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::sha256(), vec![a])
}
pub fn sha384(a: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::sha384(), vec![a])
}
pub fn sha512(a: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::sha512(), vec![a])
}
pub fn digest(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(crypto::digest(), vec![a, b])
}
pub fn encode(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(encoding::encode(), vec![a, b])
}
pub fn decode(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(encoding::decode(), vec![a, b])
}

// Regex functions
pub fn regexp_count(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(regex::regexp_count(), args)
}
pub fn regexp_instr(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(regex::regexp_instr(), args)
}
pub fn regexp_like(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(regex::regexp_like(), args)
}
pub fn regexp_match(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(regex::regexp_match(), args)
}
pub fn regexp_replace(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(regex::regexp_replace(), args)
}

// Datetime functions
pub fn current_date() -> FunctionExpr {
    call_udf(datetime::current_date(), vec![])
}
pub fn current_time() -> FunctionExpr {
    call_udf(datetime::current_time(), vec![])
}
pub fn date_bin(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(datetime::date_bin(), args)
}
pub fn date_part(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(datetime::date_part(), vec![a, b])
}
pub fn date_trunc(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(datetime::date_trunc(), vec![a, b])
}
pub fn from_unixtime(a: FunctionExpr) -> FunctionExpr {
    call_udf(datetime::from_unixtime(&ConfigOptions::default()), vec![a])
}
pub fn make_date(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(datetime::make_date(), vec![a, b, c])
}
pub fn now() -> FunctionExpr {
    call_udf(datetime::now(&ConfigOptions::default()), vec![])
}
pub fn to_char(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(datetime::to_char(), vec![a, b])
}
pub fn to_date(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(datetime::to_date(), args)
}
pub fn to_local_time(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(datetime::to_local_time(), args)
}
pub fn to_timestamp(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(datetime::to_timestamp(&ConfigOptions::default()), args)
}
pub fn to_timestamp_micros(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(
        datetime::to_timestamp_micros(&ConfigOptions::default()),
        args,
    )
}
pub fn to_timestamp_millis(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(
        datetime::to_timestamp_millis(&ConfigOptions::default()),
        args,
    )
}
pub fn to_timestamp_nanos(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(
        datetime::to_timestamp_nanos(&ConfigOptions::default()),
        args,
    )
}
pub fn to_timestamp_seconds(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(
        datetime::to_timestamp_seconds(&ConfigOptions::default()),
        args,
    )
}
pub fn to_unixtime(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(datetime::to_unixtime(), args)
}

// Nested / Array / Map functions
pub fn array_append(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::concat::array_append_udf(), vec![a, b])
}
pub fn array_concat(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(nested::concat::array_concat_udf(), args)
}
pub fn array_distinct(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::set_ops::array_distinct_udf(), vec![a])
}
pub fn array_element(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::extract::array_element_udf(), vec![a, b])
}
pub fn array_empty(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::empty::array_empty_udf(), vec![a])
}
pub fn array_except(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::except::array_except_udf(), vec![a, b])
}
pub fn array_has(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::array_has::array_has_udf(), vec![a, b])
}
pub fn array_has_all(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::array_has::array_has_all_udf(), vec![a, b])
}
pub fn array_has_any(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::array_has::array_has_any_udf(), vec![a, b])
}
pub fn array_intersect(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::set_ops::array_intersect_udf(), vec![a, b])
}
pub fn array_length(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::length::array_length_udf(), vec![a])
}
pub fn array_position(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::position::array_position_udf(), vec![a, b])
}
pub fn array_positions(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::position::array_positions_udf(), vec![a, b])
}
pub fn array_prepend(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::concat::array_prepend_udf(), vec![a, b])
}
pub fn array_remove(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::remove::array_remove_udf(), vec![a, b])
}
pub fn array_remove_all(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::remove::array_remove_all_udf(), vec![a, b])
}
pub fn array_repeat(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::repeat::array_repeat_udf(), vec![a, b])
}
pub fn array_replace_all(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(nested::replace::array_replace_all_udf(), vec![a, b, c])
}
pub fn array_reverse(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::reverse::array_reverse_udf(), vec![a])
}
pub fn array_slice(
    a: FunctionExpr,
    b: FunctionExpr,
    c: FunctionExpr,
    d: Option<FunctionExpr>,
) -> FunctionExpr {
    let mut args = vec![a, b, c];
    if let Some(step) = d {
        args.push(step);
    }
    call_udf(nested::extract::array_slice_udf(), args)
}
pub fn array_sort(
    a: FunctionExpr,
    b: Option<FunctionExpr>,
    c: Option<FunctionExpr>,
) -> FunctionExpr {
    let mut args = vec![a];
    if let Some(order) = b {
        args.push(order);
    }
    if let Some(nulls) = c {
        args.push(nulls);
    }
    call_udf(nested::sort::array_sort_udf(), args)
}
pub fn array_to_string(a: FunctionExpr, b: FunctionExpr, c: Option<FunctionExpr>) -> FunctionExpr {
    let mut args = vec![a, b];
    if let Some(null_str) = c {
        args.push(null_str);
    }
    call_udf(nested::string::array_to_string_udf(), args)
}
pub fn array_union(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::set_ops::array_union_udf(), vec![a, b])
}
pub fn cardinality(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::cardinality::cardinality_udf(), vec![a])
}
pub fn flatten(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::flatten::flatten_udf(), vec![a])
}
pub fn make_array(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(nested::make_array::make_array_udf(), args)
}
pub fn map(keys: Vec<FunctionExpr>, values: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(
        nested::map::map_udf(),
        vec![make_array(keys), make_array(values)],
    )
}
pub fn map_extract(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(nested::map_extract::map_extract_udf(), vec![a, b])
}
pub fn map_keys(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::map_keys::map_keys_udf(), vec![a])
}
pub fn map_values(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::map_values::map_values_udf(), vec![a])
}
pub fn map_entries(a: FunctionExpr) -> FunctionExpr {
    call_udf(nested::map_entries::map_entries_udf(), vec![a])
}
pub fn range(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(nested::range::range_udf(), vec![a, b, c])
}
pub fn gen_series(a: FunctionExpr, b: FunctionExpr, c: FunctionExpr) -> FunctionExpr {
    call_udf(nested::range::gen_series_udf(), vec![a, b, c])
}
pub fn string_to_array(a: FunctionExpr, b: FunctionExpr, c: Option<FunctionExpr>) -> FunctionExpr {
    let mut args = vec![a, b];
    if let Some(null_str) = c {
        args.push(null_str);
    }
    call_udf(nested::string::string_to_array_udf(), args)
}

// DataFusion-Spark functions
pub fn spark_bit_count(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitwise::bit_count(), vec![a])
}
pub fn spark_bitwise_not(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitwise::bitwise_not(), vec![a])
}
pub fn spark_bit_get(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitwise::bit_get(), vec![a, b])
}
pub fn spark_bitmap_bit_position(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitmap::bitmap_bit_position(), vec![a])
}
pub fn spark_bitmap_bucket_number(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitmap::bitmap_bucket_number(), vec![a])
}
pub fn spark_bitmap_count(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::bitmap::bitmap_count(), vec![a])
}
pub fn spark_crc32(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::hash::crc32(), vec![a])
}
pub fn spark_sha1(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::hash::sha1(), vec![a])
}
pub fn spark_sha2(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(spark::hash::sha2(), vec![a, b])
}
pub fn spark_expm1(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::math::expm1(), vec![a])
}
pub fn spark_factorial(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::math::factorial(), vec![a])
}
pub fn spark_hex(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::math::hex(), vec![a])
}
pub fn spark_hypot(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(spark::math::hypot(), vec![a, b])
}
pub fn spark_rint(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::math::rint(), vec![a])
}
pub fn spark_width_bucket(
    a: FunctionExpr,
    b: FunctionExpr,
    c: FunctionExpr,
    d: FunctionExpr,
) -> FunctionExpr {
    call_udf(spark::math::width_bucket(), vec![a, b, c, d])
}
pub fn spark_char(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::string::char(), vec![a])
}
pub fn spark_ilike(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(spark::string::ilike(), vec![a, b])
}
pub fn spark_like(a: FunctionExpr, b: FunctionExpr) -> FunctionExpr {
    call_udf(spark::string::like(), vec![a, b])
}
pub fn spark_luhn_check(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::string::luhn_check(), vec![a])
}
pub fn spark_space(a: FunctionExpr) -> FunctionExpr {
    call_udf(spark::string::space(), vec![a])
}
pub fn spark_substring(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(spark::string::substring(), args)
}
pub fn spark_json_tuple(args: Vec<FunctionExpr>) -> FunctionExpr {
    call_udf(spark::json::json_tuple(), args)
}
