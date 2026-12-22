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
pub use pattern::{DateTimeFormat, LocaleSpec};
pub use zone_names::{ZoneRule, resolve_zone_rule};

const FORMAT_CACHE_CAPACITY: usize = 128;

struct FormatCache {
    iso_date: OnceLock<Arc<DateTimeFormat>>,
    iso_ts: OnceLock<Arc<DateTimeFormat>>,
    write_ltz: OnceLock<Arc<DateTimeFormat>>,
    write_ntz: OnceLock<Arc<DateTimeFormat>>,
    iso_time: OnceLock<Arc<DateTimeFormat>>,
    iso_time_us: OnceLock<Arc<DateTimeFormat>>,
    custom: OnceLock<Mutex<HashMap<Box<str>, Arc<DateTimeFormat>>>>,
}

impl FormatCache {
    const fn new() -> Self {
        Self {
            iso_date: OnceLock::new(),
            iso_ts: OnceLock::new(),
            write_ltz: OnceLock::new(),
            write_ntz: OnceLock::new(),
            iso_time: OnceLock::new(),
            iso_time_us: OnceLock::new(),
            custom: OnceLock::new(),
        }
    }

    fn get_or_compile(
        &self,
        compile: fn(&str) -> Result<DateTimeFormat>,
        pattern: &str,
    ) -> Result<Arc<DateTimeFormat>> {
        let slot = match pattern {
            "yyyy-MM-dd" => Some(&self.iso_date),
            "yyyy-MM-dd HH:mm:ss" => Some(&self.iso_ts),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]" => Some(&self.write_ltz),
            "yyyy-MM-dd'T'HH:mm:ss[.SSS]" => Some(&self.write_ntz),
            "HH:mm:ss" => Some(&self.iso_time),
            "HH:mm:ss[.SSSSSS]" => Some(&self.iso_time_us),
            _ => None,
        };
        if let Some(cell) = slot {
            if let Some(cached) = cell.get() {
                return Ok(Arc::clone(cached));
            }
            let compiled = Arc::new(compile(pattern)?);
            let _ = cell.set(Arc::clone(&compiled));
            return Ok(compiled);
        }

        let lock = self.custom.get_or_init(|| Mutex::new(HashMap::new()));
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
}

impl DateTimeFormat {
    /// Returns a cached compiled formatting pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns, matching Spark `DateTimeFormatterHelper`).
    pub fn for_formatting_cached(pattern: &str) -> Result<Arc<Self>> {
        static CACHE: FormatCache = FormatCache::new();
        CACHE.get_or_compile(Self::for_formatting, pattern)
    }

    /// Returns a cached compiled parsing pattern (lock-free for common Spark ISO defaults;
    /// bounded 128-entry cache for custom patterns).
    pub fn for_parsing_cached(pattern: &str) -> Result<Arc<Self>> {
        static CACHE: FormatCache = FormatCache::new();
        CACHE.get_or_compile(Self::for_parsing, pattern)
    }
}
