// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex, OnceLock};

use arrow_schema::{DataType, FieldRef, Schema};
use datafusion::config::ConfigOptions;
use sail_plan_backend::arrow::{data_type_from_arrow, data_type_to_arrow};
use sail_plan_core::graph::SymbolTable;

use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::scalar::types::same_data_type_ignoring_inner_field_flags;

/// Lightweight environment shared by `BoundExpr` values constructed during a single bind or build.
#[derive(Debug, Clone)]
pub(crate) struct KernelEnv {
    pub(crate) input_schema: Arc<Schema>,
    pub(crate) session_timezone: Arc<str>,
    pub(crate) operation_timestamp_microseconds: i64,
    pub(crate) config_options: Arc<ConfigOptions>,
    pub(crate) coercion_recorder: Option<Arc<Mutex<SemanticCoercionRecorder>>>,
}

impl KernelEnv {
    pub(crate) fn new(
        input_schema: Arc<Schema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: None,
        }
    }

    pub(crate) fn for_binding(
        input_schema: Arc<Schema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
        recorder: Arc<Mutex<SemanticCoercionRecorder>>,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: Some(recorder),
        }
    }

    pub(crate) fn for_kernel_build(
        input_schema: Arc<Schema>,
        session_timezone: Arc<str>,
        operation_timestamp_microseconds: i64,
        recorder: Arc<Mutex<SemanticCoercionRecorder>>,
    ) -> Self {
        Self {
            input_schema,
            session_timezone,
            operation_timestamp_microseconds,
            config_options: Arc::new(ConfigOptions::default()),
            coercion_recorder: Some(recorder),
        }
    }

    pub(crate) fn default_env() -> Self {
        Self::new(Arc::new(Schema::empty()), Arc::from("UTC"), 0)
    }
}

/// Explicitly records semantic argument target types chosen during function binding, keeping
/// private kernel representation conversions separate without reverse-engineering physical trees.
#[derive(Debug)]
pub(crate) struct SemanticCoercionRecorder {
    targets: Vec<RecordedCoercion>,
}

impl SemanticCoercionRecorder {
    pub(crate) fn new(arg_count: usize) -> Self {
        Self {
            targets: vec![RecordedCoercion::Unseen; arg_count],
        }
    }

    pub(crate) fn record_semantic(&mut self, idx: usize, from: &DataType, to: &DataType) {
        let Some(slot) = self.targets.get_mut(idx) else {
            return;
        };
        if !is_portable_semantic_coercion(from, to) {
            *slot = RecordedCoercion::PrivateOrMixed;
            return;
        }
        *slot = match slot {
            RecordedCoercion::Unseen => RecordedCoercion::Target(to.clone()),
            RecordedCoercion::Target(prev) if prev == to => RecordedCoercion::Target(prev.clone()),
            RecordedCoercion::Target(_) | RecordedCoercion::PrivateOrMixed => {
                RecordedCoercion::PrivateOrMixed
            }
        };
    }

    pub(crate) fn record_private_or_uncast(&mut self, idx: usize) {
        if let Some(slot) = self.targets.get_mut(idx) {
            *slot = RecordedCoercion::PrivateOrMixed;
        }
    }

    pub(crate) fn finish(&self) -> Vec<Option<DataType>> {
        self.targets
            .iter()
            .map(|entry| match entry {
                RecordedCoercion::Target(dt) => Some(dt.clone()),
                RecordedCoercion::Unseen | RecordedCoercion::PrivateOrMixed => None,
            })
            .collect()
    }
}

/// Verifies after kernel construction that no argument required a hoisted semantic coercion that
/// was missing from the analyzer-provided argument types.
pub(crate) fn verify_no_uncoerced_semantic_arguments(
    recorder: &SemanticCoercionRecorder,
    arg_fields: &[FieldRef],
) -> PlanFunctionResult<()> {
    for (idx, target) in recorder.finish().into_iter().enumerate() {
        if let Some(target_dt) = target {
            let actual_dt = arg_fields
                .get(idx)
                .map(|f| f.data_type().to_string())
                .unwrap_or_else(|| "<unknown>".to_string());
            return Err(PlanFunctionError::invalid(format!(
                "kernel received argument {idx} of type {actual_dt} instead of bound semantic type {target_dt}"
            )));
        }
    }
    Ok(())
}

/// Returns `true` when coercing `from -> to` is a valid semantic coercion that round-trips
/// losslessly through the portable graph data type system.
pub(crate) fn is_portable_semantic_coercion(from: &DataType, to: &DataType) -> bool {
    if from == to
        || matches!(to, DataType::Null)
        || same_data_type_ignoring_inner_field_flags(from, to)
    {
        return false;
    }
    if matches!(
        from,
        DataType::Date32
            | DataType::Date64
            | DataType::Duration(_)
            | DataType::Interval(_)
            | DataType::Timestamp(_, _)
            | DataType::Time32(_)
            | DataType::Time64(_)
    ) && (to.is_numeric() || matches!(to, DataType::Boolean))
    {
        return false;
    }
    if from.is_numeric()
        && matches!(
            to,
            DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Timestamp(_, _)
                | DataType::Duration(_)
        )
    {
        return false;
    }
    let mut syms = SymbolTable::new();
    let mut types = Vec::new();
    let Ok(dt_id) = data_type_from_arrow(&mut syms, &mut types, to) else {
        return false;
    };
    data_type_to_arrow(&syms, &types, dt_id).is_ok_and(|rt| rt == *to)
}

pub(crate) fn record_semantic_arg_target(
    env: &Option<KernelEnv>,
    argument_index: Option<usize>,
    from: &DataType,
    to: &DataType,
) {
    if let (Some(idx), Some(e)) = (argument_index, env.as_ref())
        && let Some(rec) = &e.coercion_recorder
        && let Ok(mut guard) = rec.lock()
    {
        if from == to {
            guard.record_private_or_uncast(idx);
        } else {
            guard.record_semantic(idx, from, to);
        }
    }
}

pub(crate) fn record_private_arg_use(env: &Option<KernelEnv>, argument_index: Option<usize>) {
    if let (Some(idx), Some(e)) = (argument_index, env.as_ref())
        && let Some(rec) = &e.coercion_recorder
        && let Ok(mut guard) = rec.lock()
    {
        guard.record_private_or_uncast(idx);
    }
}

pub(crate) fn merge_env(a: Option<KernelEnv>, b: Option<KernelEnv>) -> Option<KernelEnv> {
    a.or(b)
}

pub(crate) fn env_timezone(env: &Option<KernelEnv>) -> &str {
    env.as_ref()
        .map(|e| e.session_timezone.as_ref())
        .unwrap_or("UTC")
}

pub(crate) fn empty_arrow_schema() -> &'static Schema {
    static EMPTY: OnceLock<Schema> = OnceLock::new();
    EMPTY.get_or_init(Schema::empty)
}

#[derive(Debug, Clone)]
enum RecordedCoercion {
    Unseen,
    Target(DataType),
    PrivateOrMixed,
}
