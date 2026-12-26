// SPDX-License-Identifier: Apache-2.0

use sail_plan_backend::registry::FunctionPolicyOptions;

use crate::catalog::config::{MapKeyDedupPolicy, PlanConfig};

/// Builds the narrow per-call `PlanConfig` from operation-scoped options without mutating or
/// cloning the process-wide function registry.
pub(crate) fn build_operation_plan_config(
    ansi_mode: bool,
    session_timezone: &str,
    session_user_id: &str,
    policy_options: FunctionPolicyOptions,
) -> PlanConfig {
    let mut cfg = PlanConfig {
        ansi_mode,
        session_user_id: session_user_id.to_string(),
        map_key_dedup_policy: if policy_options.map_key_dedup_policy_last_win {
            MapKeyDedupPolicy::LastWin
        } else {
            MapKeyDedupPolicy::Exception
        },
        legacy_size_of_null: policy_options.legacy_size_of_null,
        json_generator_ignore_null_fields: policy_options.json_generator_ignore_null_fields,
        legacy_allow_parameterless_count: policy_options.legacy_allow_parameterless_count,
        ..PlanConfig::default()
    };
    if !session_timezone.is_empty() {
        cfg = cfg.with_session_timezone(session_timezone);
    }
    cfg
}
