// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use sail_common_datafusion::utils::datetime::resolve_spark_timezone;

use super::{DefaultTimestampType, MapKeyDedupPolicy, PlanConfig};
use crate::error::{PlanError, PlanResult};

// Spark's persistent view wire format. Capture only settings used to interpret
// SQL. Catalog, storage and other session options must never be persisted here.
impl PlanConfig {
    fn view_flags(&mut self) -> impl Iterator<Item = (&'static str, &mut bool)> {
        [
            ("spark.sql.caseSensitive", &mut self.case_sensitive),
            ("spark.sql.ansi.enabled", &mut self.ansi_mode),
            ("spark.sql.groupByAliases", &mut self.group_by_aliases),
            ("spark.sql.groupByOrdinal", &mut self.group_by_ordinal),
            ("spark.sql.orderByOrdinal", &mut self.order_by_ordinal),
            ("spark.sql.crossJoin.enabled", &mut self.cross_join_enabled),
            ("spark.sql.legacy.sizeOfNull", &mut self.legacy_size_of_null),
            (
                "spark.sql.legacy.typeCoercion.datetimeToString.enabled",
                &mut self.legacy_type_coercion_datetime_to_string,
            ),
            (
                "spark.sql.legacy.allowParameterlessCount",
                &mut self.legacy_allow_parameterless_count,
            ),
            (
                "spark.sql.jsonGenerator.ignoreNullFields",
                &mut self.json_generator_ignore_null_fields,
            ),
        ]
        .into_iter()
    }

    pub(crate) fn view_sql_configs(&self) -> BTreeMap<String, String> {
        let mut configs: BTreeMap<_, _> = self
            .clone()
            .view_flags()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
        configs.insert(
            "spark.sql.session.timeZone".into(),
            self.session_timezone_id.to_string(),
        );
        let timestamp = match self.default_timestamp_type {
            DefaultTimestampType::TimestampLtz => "TIMESTAMP_LTZ",
            DefaultTimestampType::TimestampNtz => "TIMESTAMP_NTZ",
        };
        configs.insert("spark.sql.timestampType".into(), timestamp.into());
        let policy = match self.map_key_dedup_policy {
            MapKeyDedupPolicy::Exception => "EXCEPTION",
            MapKeyDedupPolicy::LastWin => "LAST_WIN",
        };
        configs.insert("spark.sql.mapKeyDedupPolicy".into(), policy.into());
        configs
    }

    pub(crate) fn with_view_sql_configs(
        mut self,
        configs: &BTreeMap<String, String>,
    ) -> PlanResult<Self> {
        let invalid = |key: &str| PlanError::analysis(format!("Invalid view SQL setting {key}"));
        for (key, target) in self.view_flags() {
            if let Some(value) = configs.get(key) {
                *target = value
                    .trim()
                    .to_ascii_lowercase()
                    .parse()
                    .map_err(|_| invalid(key))?;
            }
        }
        if let Some(zone) = configs.get("spark.sql.session.timeZone") {
            // Spark binds date expressions to the creation zone, but
            // current_timezone() still returns the invoking session's zone ID.
            self.session_timezone = resolve_spark_timezone(zone).as_ref().into();
        }
        if let Some(value) = configs.get("spark.sql.timestampType") {
            self.default_timestamp_type = match value.trim().to_ascii_uppercase().as_str() {
                "TIMESTAMP_LTZ" => DefaultTimestampType::TimestampLtz,
                "TIMESTAMP_NTZ" => DefaultTimestampType::TimestampNtz,
                _ => return Err(invalid("spark.sql.timestampType")),
            };
        }
        if let Some(value) = configs.get("spark.sql.mapKeyDedupPolicy") {
            self.map_key_dedup_policy = match value.trim().to_ascii_uppercase().as_str() {
                "EXCEPTION" => MapKeyDedupPolicy::Exception,
                "LAST_WIN" => MapKeyDedupPolicy::LastWin,
                _ => return Err(invalid("spark.sql.mapKeyDedupPolicy")),
            };
        }
        Ok(self)
    }
}
