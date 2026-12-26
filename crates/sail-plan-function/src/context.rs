// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_plan_backend::registry::FunctionPolicyOptions;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum DefaultTimestampType {
    TimestampLtz,
    #[expect(dead_code)]
    TimestampNtz,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum MapKeyDedupPolicy {
    #[default]
    Exception,
    LastWin,
}

/// Narrow operation-scoped context passed to built-in function binders and kernel factories (D09).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionContext {
    pub session_timezone: Arc<str>,
    pub session_timezone_id: Arc<str>,
    pub default_timestamp_type: DefaultTimestampType,
    pub session_user_id: String,
    pub case_sensitive: bool,
    pub ansi_mode: bool,
    pub legacy_size_of_null: bool,
    pub map_key_dedup_policy: MapKeyDedupPolicy,
    pub legacy_allow_parameterless_count: bool,
    pub json_generator_ignore_null_fields: bool,
    pub operation_timestamp_microseconds: i64,
}

impl Default for FunctionContext {
    fn default() -> Self {
        Self {
            session_timezone: Arc::from("UTC"),
            session_timezone_id: Arc::from("UTC"),
            default_timestamp_type: DefaultTimestampType::TimestampLtz,
            session_user_id: "sail".to_string(),
            case_sensitive: false,
            ansi_mode: true,
            legacy_size_of_null: true,
            map_key_dedup_policy: MapKeyDedupPolicy::Exception,
            legacy_allow_parameterless_count: false,
            json_generator_ignore_null_fields: true,
            operation_timestamp_microseconds: 0,
        }
    }
}

impl FunctionContext {
    pub fn from_operation(
        ansi_mode: bool,
        session_timezone: &str,
        session_user_id: &str,
        operation_timestamp_microseconds: i64,
        policy_options: FunctionPolicyOptions,
    ) -> Self {
        let mut ctx = Self {
            case_sensitive: policy_options.case_sensitive,
            ansi_mode,
            session_user_id: session_user_id.to_string(),
            operation_timestamp_microseconds,
            map_key_dedup_policy: if policy_options.map_key_dedup_policy_last_win {
                MapKeyDedupPolicy::LastWin
            } else {
                MapKeyDedupPolicy::Exception
            },
            legacy_size_of_null: policy_options.legacy_size_of_null,
            json_generator_ignore_null_fields: policy_options.json_generator_ignore_null_fields,
            legacy_allow_parameterless_count: policy_options.legacy_allow_parameterless_count,
            ..Self::default()
        };
        if !session_timezone.is_empty() {
            ctx = ctx.with_session_timezone(session_timezone);
        }
        ctx
    }

    pub fn with_session_timezone(mut self, id: &str) -> Self {
        self.session_timezone = Arc::from(resolve_spark_timezone(id).as_ref());
        self.session_timezone_id = Arc::from(id);
        self
    }

    pub fn session_timezone_label(&self) -> Arc<str> {
        match arrow_timezone_label(&self.session_timezone) {
            Cow::Borrowed(label) if label == self.session_timezone.as_ref() => {
                Arc::clone(&self.session_timezone)
            }
            label => Arc::from(label.as_ref()),
        }
    }
}
