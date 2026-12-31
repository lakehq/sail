// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use educe::Educe;
use sail_common_datafusion::utils::datetime::{arrow_timezone_label, resolve_spark_timezone};
use sail_plan_backend::registry::FunctionPolicyOptions;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub(crate) enum DefaultTimestampType {
    #[default]
    TimestampLtz,
    TimestampNtz,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub(crate) enum MapKeyDedupPolicy {
    #[default]
    Exception,
    LastWin,
}

/// Narrow operation-scoped context passed to built-in function binders and kernel factories.
#[derive(Debug, Clone, PartialEq, Eq, Educe)]
#[educe(Default)]
pub(crate) struct FunctionContext {
    #[educe(Default(expression = Arc::from("UTC")))]
    pub(crate) session_timezone: Arc<str>,
    #[educe(Default(expression = Arc::from("UTC")))]
    pub(crate) session_timezone_id: Arc<str>,
    pub(crate) default_timestamp_type: DefaultTimestampType,
    #[educe(Default(expression = "sail".to_string()))]
    pub(crate) session_user_id: String,
    pub(crate) case_sensitive: bool,
    #[educe(Default = true)]
    pub(crate) ansi_mode: bool,
    #[educe(Default = true)]
    pub(crate) legacy_size_of_null: bool,
    pub(crate) map_key_dedup_policy: MapKeyDedupPolicy,
    pub(crate) legacy_allow_parameterless_count: bool,
    #[educe(Default = true)]
    pub(crate) json_generator_ignore_null_fields: bool,
    pub(crate) operation_timestamp_microseconds: i64,
}

impl FunctionContext {
    pub(crate) fn from_operation(
        ansi_mode: bool,
        session_timezone: &str,
        session_user_id: &str,
        operation_timestamp_microseconds: i64,
        policy_options: FunctionPolicyOptions,
    ) -> Self {
        let mut ctx = Self {
            case_sensitive: policy_options.case_sensitive,
            default_timestamp_type: if policy_options.default_timestamp_type_ntz {
                DefaultTimestampType::TimestampNtz
            } else {
                DefaultTimestampType::TimestampLtz
            },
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

    pub(crate) fn with_session_timezone(mut self, id: &str) -> Self {
        self.session_timezone = Arc::from(resolve_spark_timezone(id).as_ref());
        self.session_timezone_id = Arc::from(id);
        self
    }

    pub(crate) fn session_timezone_label(&self) -> Arc<str> {
        match arrow_timezone_label(&self.session_timezone) {
            Cow::Borrowed(label) if label == self.session_timezone.as_ref() => {
                Arc::clone(&self.session_timezone)
            }
            label => Arc::from(label.as_ref()),
        }
    }
}
