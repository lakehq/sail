// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use datafusion_common::{Result, plan_datafusion_err, plan_err};

/// Parse mode for `from_avro`, matching Spark's `AvroDataToCatalyst` / `AvroOptions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum AvroParseMode {
    #[default]
    FailFast,
    Permissive,
}

impl AvroParseMode {
    fn from_option_str(value: &str) -> Result<Self> {
        match value.to_ascii_uppercase().as_str() {
            "FAILFAST" => Ok(Self::FailFast),
            "PERMISSIVE" => Ok(Self::Permissive),
            "DROPMALFORMED" => plan_err!(
                "from_avro does not support parse mode 'DROPMALFORMED'; supported modes are FAILFAST and PERMISSIVE"
            ),
            // Spark's `ParseMode.fromString` falls back to PERMISSIVE for unknown modes.
            _ => {
                log::warn!("{value} is not a valid parse mode. Using PERMISSIVE.");
                Ok(Self::Permissive)
            }
        }
    }
}

/// Validated options for `from_avro`.
///
/// Mirrors Spark's `AvroOptions` (case-insensitive option keys, last duplicate wins).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct FromAvroOptions {
    pub mode: AvroParseMode,
}

impl FromAvroOptions {
    const RECURSIVE_FIELD_MAX_DEPTH_LIMIT: i32 = 15;

    pub fn from_pairs(pairs: impl IntoIterator<Item = (String, String)>) -> Result<Self> {
        let mut params = HashMap::new();
        for (key, value) in pairs {
            params.insert(key.to_ascii_lowercase(), value);
        }

        let mut options = Self::default();
        if let Some(value) = params.get("mode") {
            options.mode = AvroParseMode::from_option_str(value)?;
        }
        if params.contains_key("avroschema") {
            return plan_err!("from_avro does not support option 'avroSchema' yet");
        }
        if params.contains_key("avroschemaurl") {
            return plan_err!("from_avro does not support option 'avroSchemaUrl'");
        }
        // Spark constructs FileSourceOptions and AvroOptions even for a single datum.
        // These flags are validated there but have no effect on the supported schemas.
        for key in [
            "ignoreCorruptFiles",
            "ignoreMissingFiles",
            "ignoreExtension",
            "positionalFieldMatching",
            "enableStableIdentifiersForUnionType",
        ] {
            if let Some(value) = params.get(&key.to_ascii_lowercase()) {
                validate_spark_bool(key, value)?;
            }
        }
        // `stableIdentifierPrefixForUnionType` accepts any string; unused until multi-branch unions land.

        if let Some(value) = params.get("datetimerebasemode")
            && !value.eq_ignore_ascii_case("CORRECTED")
        {
            return plan_err!(
                "from_avro only supports datetimeRebaseMode 'CORRECTED', got '{value}'"
            );
        }

        if let Some(value) = params.get("recursivefieldmaxdepth") {
            let depth = value.parse::<i32>().map_err(|_| {
                plan_datafusion_err!(
                    "invalid recursiveFieldMaxDepth '{value}': expected an integer"
                )
            })?;
            if depth > Self::RECURSIVE_FIELD_MAX_DEPTH_LIMIT {
                return plan_err!(
                    "invalid recursiveFieldMaxDepth '{depth}': must not be greater than {}",
                    Self::RECURSIVE_FIELD_MAX_DEPTH_LIMIT
                );
            }
        }

        Ok(options)
    }
}

fn validate_spark_bool(option_name: &str, value: &str) -> Result<()> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "false" => Ok(()),
        _ => plan_err!("invalid value '{value}' for Avro option '{option_name}': expected boolean"),
    }
}
