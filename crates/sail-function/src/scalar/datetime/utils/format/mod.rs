// SPDX-License-Identifier: Apache-2.0

mod formatting;
mod locale;
mod parser;
mod parsing;
mod pattern;
mod zone_names;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use datafusion_common::Result;
pub use formatting::{WideDateTimeFormatInput, WideTimeZoneDisplay};
pub use parsing::WideParsedDateTime;
pub use pattern::{DateTimeFormat, LocaleSpec, ResolverStyle};

const FORMAT_CACHE_CAPACITY: usize = 128;

#[inline]
fn get_or_init_static(
    cell: &'static OnceLock<Arc<DateTimeFormat>>,
    compile: fn(&str) -> Result<DateTimeFormat>,
    pattern: &str,
) -> Result<Arc<DateTimeFormat>> {
    if let Some(cached) = cell.get() {
        return Ok(Arc::clone(cached));
    }
    let compiled = Arc::new(compile(pattern)?);
    let _ = cell.set(Arc::clone(&compiled));
    Ok(compiled)
}

fn get_or_compile_cached(
    cache: &'static OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>>,
    compile: fn(&str) -> Result<DateTimeFormat>,
    pattern: &str,
) -> Result<Arc<DateTimeFormat>> {
    let lock = cache.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = lock.lock()
        && let Some(cached) = guard.get(pattern)
    {
        return Ok(Arc::clone(cached));
    }
    let compiled = Arc::new(compile(pattern)?);
    if let Ok(mut guard) = lock.lock() {
        if guard.len() >= FORMAT_CACHE_CAPACITY {
            guard.clear();
        }
        guard.insert(pattern.into(), Arc::clone(&compiled));
    }
    Ok(compiled)
}

impl DateTimeFormat {
    /// Returns a cached compiled formatting pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns, matching Spark `DateTimeFormatterHelper`).
    pub fn for_formatting_cached(pattern: &str) -> Result<Arc<Self>> {
        static ISO_DATE: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static ISO_TS: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static WRITE_LTZ: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static WRITE_NTZ: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static CACHE: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>> = OnceLock::new();

        match pattern {
            "yyyy-MM-dd" => get_or_init_static(&ISO_DATE, Self::for_formatting, pattern),
            "yyyy-MM-dd HH:mm:ss" => get_or_init_static(&ISO_TS, Self::for_formatting, pattern),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]" => {
                get_or_init_static(&WRITE_LTZ, Self::for_formatting, pattern)
            }
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]" => {
                get_or_init_static(&WRITE_NTZ, Self::for_formatting, pattern)
            }
            _ => get_or_compile_cached(&CACHE, Self::for_formatting, pattern),
        }
    }

    /// Returns a cached compiled parsing pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns).
    pub fn for_parsing_cached(pattern: &str) -> Result<Arc<Self>> {
        static ISO_DATE: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static ISO_TS: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static WRITE_LTZ: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static WRITE_NTZ: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static CACHE: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>> = OnceLock::new();

        match pattern {
            "yyyy-MM-dd" => get_or_init_static(&ISO_DATE, Self::for_parsing, pattern),
            "yyyy-MM-dd HH:mm:ss" => get_or_init_static(&ISO_TS, Self::for_parsing, pattern),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]" => {
                get_or_init_static(&WRITE_LTZ, Self::for_parsing, pattern)
            }
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]" => {
                get_or_init_static(&WRITE_NTZ, Self::for_parsing, pattern)
            }
            _ => get_or_compile_cached(&CACHE, Self::for_parsing, pattern),
        }
    }

    /// Returns a cached compiled `TIME`-only formatting pattern.
    pub fn for_time_formatting_cached(pattern: &str) -> Result<Arc<Self>> {
        static ISO_TIME: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static ISO_TIME_US: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static CACHE: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>> = OnceLock::new();

        match pattern {
            "HH:mm:ss" => get_or_init_static(&ISO_TIME, Self::for_time_formatting, pattern),
            "HH:mm:ss[.SSSSSS]" => {
                get_or_init_static(&ISO_TIME_US, Self::for_time_formatting, pattern)
            }
            _ => get_or_compile_cached(&CACHE, Self::for_time_formatting, pattern),
        }
    }

    /// Returns a cached compiled `TIME`-only parsing pattern.
    pub fn for_time_parsing_cached(pattern: &str) -> Result<Arc<Self>> {
        static ISO_TIME: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static ISO_TIME_US: OnceLock<Arc<DateTimeFormat>> = OnceLock::new();
        static CACHE: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>> = OnceLock::new();

        match pattern {
            "HH:mm:ss" => get_or_init_static(&ISO_TIME, Self::for_time_parsing, pattern),
            "HH:mm:ss[.SSSSSS]" => {
                get_or_init_static(&ISO_TIME_US, Self::for_time_parsing, pattern)
            }
            _ => get_or_compile_cached(&CACHE, Self::for_time_parsing, pattern),
        }
    }
}
