// SPDX-License-Identifier: Apache-2.0

use std::fmt::Display;
use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::config::{ConfigField, ConfigOptions, OptimizerOptions, Visit};
use datafusion::execution::{FunctionRegistry, SessionState};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::config::{InitialConfigOptions, builtin_config_entries};
use sail_common_datafusion::session::time_zone::set_spark_session_time_zone;
use sail_plan::resolver::PlanResolver;
use sail_plan_service::migration::build_physical_plan_with_placement;
use sail_session::unified_planner::Planner;
use sail_sql_analyzer::parser::parse_native_config_value;

use crate::config::{ConfigKeyValue, parse_broadcast_threshold};
use crate::error::{SparkError, SparkResult};
use crate::session::SparkSession;
use crate::spark::config::SparkConfigKey;
use crate::spark::connect::{ConfigResponse, KeyValue};

const BROADCAST_KEY: &str = SparkConfigKey::SPARK_SQL_AUTO_BROADCAST_JOIN_THRESHOLD;
const DATAFUSION_BROADCAST_BYTES: &str =
    "datafusion.optimizer.hash_join_single_partition_threshold";
const DATAFUSION_BROADCAST_ROWS: &str =
    "datafusion.optimizer.hash_join_single_partition_threshold_rows";

const DATAFUSION_TIME_ZONE_KEY: &str = "datafusion.execution.time_zone";
const DATAFUSION_ENABLE_ANSI_MODE_KEY: &str = "datafusion.execution.enable_ansi_mode";
const DATAFUSION_PARQUET_BINARY_AS_STRING_KEY: &str =
    "datafusion.execution.parquet.binary_as_string";

pub(crate) async fn handle_sql_config(
    ctx: &SessionContext,
    plan: &spec::Plan,
) -> SparkResult<Option<RecordBatch>> {
    let spec::Plan::Command(command) = plan else {
        return Ok(None);
    };
    match &command.node {
        spec::CommandNode::SetVariable { variable, .. }
            if native_config_key(variable).is_some_and(|key| {
                key != DATAFUSION_TIME_ZONE_KEY && key != DATAFUSION_ENABLE_ANSI_MODE_KEY
            }) =>
        {
            let spark = ctx.extension::<SparkSession>()?;
            execute_native_config(ctx, command.node.clone()).await?;
            if let Some(key) = native_config_key(variable) {
                spark.add_native_config_key(key.to_string())?;
            }
            Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty()))))
        }
        spec::CommandNode::SetVariable { variable, value } => {
            // `datafusion.execution.time_zone` and `datafusion.execution.enable_ansi_mode`
            // alias the corresponding Spark session settings so that the DataFusion options
            // and `PlanConfig` cannot disagree. Spark stores them as unrelated keys.
            let (key, value) = if variable == DATAFUSION_TIME_ZONE_KEY {
                // A DataFusion setting decodes a quoted SQL literal.
                let value = parse_native_config_value(value).unwrap_or_else(|_| value.clone());
                (SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE, value)
            } else if variable == DATAFUSION_ENABLE_ANSI_MODE_KEY {
                let value = parse_native_config_value(value).unwrap_or_else(|_| value.clone());
                (SparkConfigKey::SPARK_SQL_ANSI_ENABLED, value)
            } else {
                (variable.as_str(), value.clone())
            };
            handle_config_set(
                ctx,
                vec![KeyValue {
                    key: key.to_string(),
                    value: Some(value.clone()),
                }],
            )?;
            let schema = Arc::new(Schema::new(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, false),
            ]));
            Ok(Some(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![variable.as_str()])),
                    Arc::new(StringArray::from(vec![value.as_str()])),
                ],
            )?))
        }
        spec::CommandNode::ResetVariable { variable } => {
            let spark = ctx.extension::<SparkSession>()?;
            // `datafusion.execution.time_zone` and `datafusion.execution.enable_ansi_mode`
            // reset the corresponding Spark session settings. Spark unsets only the key.
            let variable = match variable.as_deref() {
                Some(DATAFUSION_TIME_ZONE_KEY) => {
                    Some(SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string())
                }
                Some(DATAFUSION_ENABLE_ANSI_MODE_KEY) => {
                    Some(SparkConfigKey::SPARK_SQL_ANSI_ENABLED.to_string())
                }
                _ => variable.clone(),
            };
            if let Some(key) = variable.as_deref().and_then(native_config_key) {
                reset_native_config(ctx, &spark, key).await?;
                return Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty()))));
            }
            let keys = match &variable {
                Some(key) => vec![key.clone()],
                None => spark
                    .get_all_config(None)?
                    .into_iter()
                    .map(|kv| kv.key)
                    .collect(),
            };
            handle_config_unset(ctx, keys)?;
            if variable.is_none() {
                // Only reset native settings changed by SQL, preserving Sail's other defaults.
                // Spark keys are unset first so `sync_parquet_binary_as_string` sees
                // `spark.sql.parquet.binaryAsString` already unset and never transiently flips
                // `datafusion.execution.parquet.binary_as_string` to the stale Spark value.
                for key in spark.native_config_keys()? {
                    reset_native_config(ctx, &spark, &key).await?;
                }
            }
            Ok(Some(RecordBatch::new_empty(Arc::new(Schema::empty()))))
        }
        _ => Ok(None),
    }
}

fn native_config_key(variable: &str) -> Option<&str> {
    if variable.starts_with("datafusion.") {
        Some(variable)
    } else {
        None
    }
}

async fn execute_native_config(
    ctx: &SessionContext,
    command: spec::CommandNode,
) -> SparkResult<()> {
    let spark = ctx.extension::<SparkSession>()?;
    let plan = spec::Plan::Command(spec::CommandPlan::new(command));
    match Planner::from_context(ctx).as_ref() {
        Planner::Legacy => {
            let resolver = PlanResolver::new(ctx, spark.plan_config()?);
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            ctx.execute_logical_plan(plan).await?;
        }
        Planner::Unified(unified) => {
            let service_config = spark.service_plan_config(ctx)?;
            let built = build_physical_plan_with_placement(
                ctx,
                &service_config,
                unified.kernels_for_config(&service_config),
                &plan,
            )
            .await?;
            let mut stream = unified.execute_built_plan(ctx, built).await?;
            while stream.try_next().await?.is_some() {}
        }
    }
    Ok(())
}

fn has_builtin_config_value(options: &ConfigOptions, key: &str) -> bool {
    struct Visitor<'a> {
        key: &'a str,
        has_value: bool,
    }

    impl Visit for Visitor<'_> {
        fn some<V: Display>(&mut self, key: &str, _value: V, _description: &'static str) {
            if key == self.key {
                self.has_value = true;
            }
        }

        fn none(&mut self, key: &str, _description: &'static str) {
            if key == self.key {
                self.has_value = false;
            }
        }
    }

    let mut visitor = Visitor {
        key,
        has_value: false,
    };
    options.visit(&mut visitor, "datafusion", "");
    visitor.has_value
}

/// Restores the value a native option had when the session started, as Spark's RESET does,
/// rather than DataFusion's default, which differs from Sail's for some options. The Parquet
/// `binary_as_string` option follows `spark.sql.parquet.binaryAsString` again, which gives its
/// startup value while that key is unset. Any other key that names no single session option, such
/// as a group of options or a `datafusion.runtime.*` setting, uses DataFusion's reset, as does a
/// session without [`InitialConfigOptions`] attached.
async fn reset_native_config(
    ctx: &SessionContext,
    spark: &SparkSession,
    key: &str,
) -> SparkResult<()> {
    if key == DATAFUSION_PARQUET_BINARY_AS_STRING_KEY {
        sync_parquet_binary_as_string(ctx, spark)?;
    } else if matches!(key, DATAFUSION_BROADCAST_BYTES | DATAFUSION_BROADCAST_ROWS) {
        sync_broadcast_threshold(ctx, spark, Some(key))?;
    } else if !restore_initial_native_option(ctx, key)? {
        execute_native_config(
            ctx,
            spec::CommandNode::ResetVariable {
                variable: Some(key.to_string()),
            },
        )
        .await?;
    }
    spark.remove_native_config_key(key)
}

/// Rebuilds the scalar functions that depend on the session options from the options the session
/// has now, as DataFusion's SET and RESET do after they change an option. The functions in this
/// module that change the session options outside DataFusion call it while they still hold the
/// write lock.
fn update_config_dependent_functions(state: &mut SessionState) -> SparkResult<()> {
    let options = state.config().options();
    let functions: Vec<_> = state
        .scalar_functions()
        .values()
        .filter_map(|function| function.inner().with_updated_config(options).map(Arc::new))
        .collect();
    for function in functions {
        state.register_udf(function)?;
    }
    Ok(())
}

/// Restores the startup value of a built-in DataFusion session option, returning `false` when the
/// session has no [`InitialConfigOptions`] or `key` is not a built-in session option.
///
/// Setting some options also sets others, as
/// `datafusion.optimizer.enable_dynamic_filter_pushdown` does for the dynamic filter options it
/// stands for, so each built-in option that setting the key to its startup value changes in a copy
/// of the startup options also gets its own startup value back, whatever its current value.
fn restore_initial_native_option(ctx: &SessionContext, key: &str) -> SparkResult<bool> {
    let Some(initial) = ctx
        .state_ref()
        .read()
        .config()
        .get_extension::<InitialConfigOptions>()
    else {
        return Ok(false);
    };
    let entries = builtin_config_entries(initial.options());
    let Some(start_value) = entries.get(key) else {
        return Ok(false);
    };
    let Some(value) = start_value.as_deref() else {
        // `set` cannot give an option no value. An option that starts without one gets
        // DataFusion's default if it has a value now, and keeps no value otherwise, since a reset
        // would give it one.
        let state_ref = ctx.state_ref();
        let mut state = state_ref.write();
        if has_builtin_config_value(state.config_options(), key) {
            state.config_mut().options_mut().reset(key)?;
            update_config_dependent_functions(&mut state)?;
        }
        return Ok(true);
    };
    let mut probe = initial.options().clone();
    probe.set(key, value)?;
    let probed = builtin_config_entries(&probe);
    let side_effects: Vec<(&str, &str)> = entries
        .iter()
        .filter_map(|(other_key, other_start)| {
            if other_key != key
                && probed.get(other_key) != Some(other_start)
                && let Some(other_value) = other_start.as_deref()
            {
                Some((other_key.as_str(), other_value))
            } else {
                None
            }
        })
        .collect();
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let options = state.config_mut().options_mut();
    options.set(key, value)?;
    for (other_key, other_value) in side_effects {
        options.set(other_key, other_value)?;
    }
    update_config_dependent_functions(&mut state)?;
    Ok(true)
}

/// Mirrors `spark.sql.parquet.binaryAsString` onto the DataFusion session configuration, which is
/// where Parquet read options take their session defaults from. Sail otherwise keeps the key in the
/// Spark session only, so setting it has no effect on reads. The value set in the session overrides
/// the value the session started with, and unsetting it restores that value, which is the Sail
/// `parquet.binary_as_string` option unless a mutator or factory changed it. A read option still
/// overrides both, since option layers are merged after the session defaults.
///
/// The DataFusion write lock is taken before the Spark session value is read, so that two
/// concurrent requests cannot interleave their read and their write and leave the mirror holding
/// the value of whichever request read first. The Spark session has its own lock, which is only
/// ever taken while holding the DataFusion one, never the other way round.
fn sync_parquet_binary_as_string(ctx: &SessionContext, spark: &SparkSession) -> SparkResult<()> {
    let key = SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING;
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let value = match spark.get_config_if_set(key)? {
        Some(value) => value.trim().to_lowercase().parse::<bool>()?,
        None => state
            .config()
            .get_extension::<InitialConfigOptions>()
            .map_or(spark.options().parquet_binary_as_string, |initial| {
                initial.options().execution.parquet.binary_as_string
            }),
    };
    state
        .config_mut()
        .options_mut()
        .execution
        .parquet
        .binary_as_string = value;
    update_config_dependent_functions(&mut state)
}

/// Includes the default for the active Spark version.
pub(crate) fn spark_broadcast_threshold(spark: &SparkSession) -> SparkResult<usize> {
    let value = spark
        .get_config(vec![BROADCAST_KEY.to_string()])?
        .pop()
        .and_then(|kv| kv.value)
        .ok_or_else(|| SparkError::missing(BROADCAST_KEY))?;
    parse_broadcast_threshold(&value)
}

/// Read the Spark override under the DataFusion write lock, as for Parquet. A native
/// RESET affects just the named option, a Spark SET or RESET updates both thresholds.
fn sync_broadcast_threshold(
    ctx: &SessionContext,
    spark: &SparkSession,
    native_key: Option<&str>,
) -> SparkResult<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let initial = state.config().get_extension::<InitialConfigOptions>();
    let initial = initial.as_ref().map(|i| &i.options().optimizer);
    let value = spark.get_config_if_set(BROADCAST_KEY)?;
    let bytes = match (&value, initial) {
        (Some(value), _) => parse_broadcast_threshold(value)?,
        (None, Some(initial)) => initial.hash_join_single_partition_threshold,
        (None, None) => spark_broadcast_threshold(spark)?,
    };
    let rows = match initial {
        Some(initial) if value.is_none() => initial.hash_join_single_partition_threshold_rows,
        _ if bytes == 0 => 0,
        Some(initial) if initial.hash_join_single_partition_threshold != 0 => {
            initial.hash_join_single_partition_threshold_rows
        }
        _ => OptimizerOptions::default().hash_join_single_partition_threshold_rows,
    };
    let optimizer = &mut state.config_mut().options_mut().optimizer;
    if native_key != Some(DATAFUSION_BROADCAST_ROWS) {
        optimizer.hash_join_single_partition_threshold = bytes;
    }
    if native_key != Some(DATAFUSION_BROADCAST_BYTES) {
        optimizer.hash_join_single_partition_threshold_rows = rows;
    }
    update_config_dependent_functions(&mut state)
}

pub(crate) fn handle_config_get(
    ctx: &SessionContext,
    keys: Vec<String>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let warnings = spark.get_config_warnings_by_keys(&keys)?;
    let pairs = spark.get_config(keys)?;
    let pairs = pairs.into_iter().map(Into::into).collect();
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs,
        warnings,
    })
}

pub(crate) fn handle_config_set(
    ctx: &SessionContext,
    kv: Vec<KeyValue>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let kv: Vec<ConfigKeyValue> = kv.into_iter().map(Into::into).collect();
    let warnings = spark.get_config_warnings(&kv)?;
    // A request that fails on one pair keeps the pairs applied before it, as Spark does, so the
    // mirror follows what the session holds on the error path as well. Returning the error without
    // mirroring would leave `conf.get` reporting a value that Parquet reads ignore. The pairs are
    // applied one at a time to tell whether the request reached the key: a rejected value, or a
    // failure before the key, leaves the DataFusion option alone, including one set directly with
    // `SET datafusion.execution.parquet.binary_as_string`. The error of the request is the one the
    // caller needs, so it takes precedence over a mirroring error.
    let parquet_binary_as_string_key = SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING;
    let mut sets_parquet_binary_as_string = false;
    let mut sets_session_timezone_or_ansi = false;
    let mut sets_broadcast = false;
    let result = kv.into_iter().try_for_each(|pair| {
        let is_parquet_binary_as_string = pair.key == parquet_binary_as_string_key;
        let is_broadcast = pair.key == BROADCAST_KEY;
        let is_session_timezone = pair.key == SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE;
        let is_ansi_enabled = pair.key == SparkConfigKey::SPARK_SQL_ANSI_ENABLED;
        spark.set_config(vec![pair])?;
        sets_parquet_binary_as_string |= is_parquet_binary_as_string;
        sets_session_timezone_or_ansi |= is_session_timezone || is_ansi_enabled;
        sets_broadcast |= is_broadcast;
        Ok(())
    });
    let mirrored = if sets_parquet_binary_as_string {
        sync_parquet_binary_as_string(ctx, &spark)
    } else {
        Ok(())
    };
    let timezone_mirrored = if sets_session_timezone_or_ansi {
        sync_session_timezone_and_ansi(ctx, &spark)
    } else {
        Ok(())
    };
    let broadcast_mirrored = if sets_broadcast {
        sync_broadcast_threshold(ctx, &spark, None)
    } else {
        Ok(())
    };
    result
        .and(mirrored)
        .and(timezone_mirrored)
        .and(broadcast_mirrored)?;
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs: Vec::new(),
        warnings,
    })
}

pub(crate) fn handle_config_get_with_default(
    ctx: &SessionContext,
    kv: Vec<KeyValue>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let kv: Vec<ConfigKeyValue> = kv.into_iter().map(Into::into).collect();
    let warnings = spark.get_config_warnings(&kv)?;
    let pairs = spark.get_config_with_default(kv)?;
    let pairs = pairs.into_iter().map(Into::into).collect();
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs,
        warnings,
    })
}

pub(crate) fn handle_config_get_option(
    ctx: &SessionContext,
    keys: Vec<String>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let warnings = spark.get_config_warnings_by_keys(&keys)?;
    let pairs = spark.get_config_option(keys)?;
    let pairs = pairs.into_iter().map(Into::into).collect();
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs,
        warnings,
    })
}

pub(crate) fn handle_config_get_all(
    ctx: &SessionContext,
    prefix: Option<String>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let kv = spark.get_all_config(prefix.as_deref())?;
    let warnings = spark.get_config_warnings(&kv)?;
    let pairs = kv.into_iter().map(Into::into).collect();
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs,
        warnings,
    })
}

pub(crate) fn handle_config_unset(
    ctx: &SessionContext,
    keys: Vec<String>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let warnings = spark.get_config_warnings_by_keys(&keys)?;
    let unsets_session_timezone = keys
        .iter()
        .any(|k| k == SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE);
    let unsets_ansi_enabled = keys
        .iter()
        .any(|k| k == SparkConfigKey::SPARK_SQL_ANSI_ENABLED);
    let unsets_parquet_binary_as_string = keys
        .iter()
        .any(|k| k == SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING);
    let unsets_broadcast = keys.iter().any(|k| k == BROADCAST_KEY);
    spark.unset_config(keys)?;
    // Mirror before anything else can return an error, for the same reason as in
    // `handle_config_set`. Unsetting either removes every key or none of them, so there is no
    // partially applied request to mirror here.
    let mirrored = if unsets_parquet_binary_as_string {
        sync_parquet_binary_as_string(ctx, &spark)
    } else {
        Ok(())
    };
    let tz_ansi_mirrored = if unsets_session_timezone || unsets_ansi_enabled {
        sync_session_timezone_and_ansi(ctx, &spark)
    } else {
        Ok(())
    };
    let broadcast_mirrored = if unsets_broadcast {
        sync_broadcast_threshold(ctx, &spark, None)
    } else {
        Ok(())
    };
    mirrored.and(tz_ansi_mirrored).and(broadcast_mirrored)?;
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs: Vec::new(),
        warnings,
    })
}

fn sync_session_timezone_and_ansi(ctx: &SessionContext, spark: &SparkSession) -> SparkResult<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let pairs = spark.get_config_option(vec![
        SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
        SparkConfigKey::SPARK_SQL_ANSI_ENABLED.to_string(),
    ])?;
    let tz = pairs
        .first()
        .and_then(|kv| kv.value.as_deref())
        .unwrap_or("UTC");
    let ansi = pairs
        .get(1)
        .and_then(|kv| kv.value.as_deref())
        .map(|v| v.trim().to_lowercase().parse::<bool>())
        .transpose()?
        .unwrap_or(true);
    let options = state.config_mut().options_mut();
    options.execution.enable_ansi_mode = ansi;
    set_spark_session_time_zone(options, tz)?;
    update_config_dependent_functions(&mut state)
}

pub(crate) fn handle_config_is_modifiable(
    ctx: &SessionContext,
    keys: Vec<String>,
) -> SparkResult<ConfigResponse> {
    let spark = ctx.extension::<SparkSession>()?;
    let warnings = spark.get_config_warnings_by_keys(&keys)?;
    let pairs = keys
        .into_iter()
        .map(|key| -> SparkResult<_> {
            let modifiable = spark.is_config_modifiable(key.as_str())?;
            let value = if modifiable { "true" } else { "false" };
            Ok(KeyValue {
                key: key.clone(),
                value: Some(value.to_string()),
            })
        })
        .collect::<SparkResult<Vec<_>>>()?;
    Ok(ConfigResponse {
        session_id: spark.session_id().to_string(),
        server_side_session_id: spark.server_session_id().to_string(),
        pairs,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use datafusion::arrow::datatypes::FieldRef;
    use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
    use datafusion::common::{DataFusionError, ScalarValue, internal_err};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::logical_expr::{
        ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };
    use datafusion::prelude::SessionConfig;
    use pyo3::Python;
    use sail_common::actor::ActorSystem;
    use sail_common::config::AppConfig;
    use sail_common::runtime::RuntimeHandle;
    use sail_session::session_factory::{
        ServerSessionFactory, ServerSessionInfo, ServerSessionMutator, SessionFactory,
    };
    use sail_session::session_manager::create_session_manager;

    use super::*;
    use crate::session::SparkSessionOptions;
    use crate::session_manager::tests::test_runtime;
    use crate::session_manager::{
        SparkSessionMutator, create_spark_session_factory,
        create_spark_session_manager_with_factory,
    };

    const KEY: &str = SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING;

    fn test_context(parquet_binary_as_string: bool) -> SparkResult<SessionContext> {
        test_context_with_options(parquet_binary_as_string, &[])
    }

    /// Creates a session that starts with the given DataFusion options, as if the session factory
    /// had set them.
    fn test_context_with_options(
        parquet_binary_as_string: bool,
        options: &[(&str, &str)],
    ) -> SparkResult<SessionContext> {
        let mut config = SessionConfig::new();
        for (key, value) in options {
            config.options_mut().set(key, value)?;
        }
        test_context_with_config(parquet_binary_as_string, config)
    }

    fn build_test_context(
        parquet_binary_as_string: bool,
        mut config: SessionConfig,
        attach_initial: bool,
    ) -> SparkResult<SessionContext> {
        // The session configuration reads the PySpark version through the Python interpreter,
        // which a test binary has to initialize itself. Each test runs in its own process under
        // `cargo nextest`, so no other test can have initialized it.
        Python::initialize();
        // The session factory seeds the DataFusion option from the Sail configuration, so the
        // mirror starts out agreeing with `SparkSessionOptions`.
        config.options_mut().execution.parquet.binary_as_string = parquet_binary_as_string;
        let spark = Arc::new(SparkSession::try_new(
            "server-session".to_string(),
            "session".to_string(),
            "user".to_string(),
            SparkSessionOptions {
                execution_heartbeat_interval: Duration::from_secs(60),
                parquet_binary_as_string,
            },
        )?);
        let mut config = config.with_extension(spark);
        if attach_initial {
            let initial = Arc::new(InitialConfigOptions::new(config.options().clone()));
            config = config.with_extension(initial);
        }
        Ok(SessionContext::new_with_config(config))
    }

    /// Creates a session that starts with the given DataFusion configuration.
    fn test_context_with_config(
        parquet_binary_as_string: bool,
        config: SessionConfig,
    ) -> SparkResult<SessionContext> {
        build_test_context(parquet_binary_as_string, config, true)
    }

    #[tokio::test]
    async fn broadcast_threshold_mirrors_successful_changes_and_restores_native_defaults()
    -> SparkResult<()> {
        let ctx = test_context_with_options(
            false,
            &[
                (DATAFUSION_BROADCAST_BYTES, "500"),
                (DATAFUSION_BROADCAST_ROWS, "7"),
            ],
        )?;
        let thresholds = || {
            let state = ctx.state();
            let optimizer = &state.config_options().optimizer;
            (
                optimizer.hash_join_single_partition_threshold,
                optimizer.hash_join_single_partition_threshold_rows,
            )
        };
        let pair = |value: &str| KeyValue {
            key: BROADCAST_KEY.to_string(),
            value: Some(value.to_string()),
        };
        assert!(handle_config_set(&ctx, vec![pair("-1"), pair("invalid")]).is_err());
        assert_eq!(thresholds(), (0, 0));
        handle_config_set(&ctx, vec![pair("2MiB")])?;
        assert_eq!(thresholds(), (2 << 20, 7));
        handle_sql_config(&ctx, &set_native_plan(DATAFUSION_BROADCAST_BYTES, "3")).await?;
        handle_sql_config(&ctx, &set_native_plan(DATAFUSION_BROADCAST_ROWS, "4")).await?;
        assert!(handle_config_set(&ctx, vec![pair("1.2g")]).is_err());
        assert_eq!(thresholds(), (3, 4));
        handle_sql_config(&ctx, &reset_plan(DATAFUSION_BROADCAST_BYTES)).await?;
        assert_eq!(thresholds(), (2 << 20, 4));
        handle_sql_config(&ctx, &reset_all_plan()).await?;
        assert_eq!(thresholds(), (500, 7));

        // An embedding can supply independent native limits, including a
        // nonzero row threshold while collection by bytes is disabled.
        let ctx = test_context_with_options(
            false,
            &[
                (DATAFUSION_BROADCAST_BYTES, "0"),
                (DATAFUSION_BROADCAST_ROWS, "7"),
            ],
        )?;
        handle_sql_config(&ctx, &set_native_plan(DATAFUSION_BROADCAST_ROWS, "4")).await?;
        handle_sql_config(&ctx, &reset_plan(DATAFUSION_BROADCAST_ROWS)).await?;
        let state = ctx.state();
        let optimizer = &state.config_options().optimizer;
        assert_eq!(optimizer.hash_join_single_partition_threshold, 0);
        assert_eq!(optimizer.hash_join_single_partition_threshold_rows, 7);
        Ok(())
    }

    fn set(ctx: &SessionContext, value: &str) -> SparkResult<ConfigResponse> {
        handle_config_set(
            ctx,
            vec![KeyValue {
                key: KEY.to_string(),
                value: Some(value.to_string()),
            }],
        )
    }

    fn session_value(ctx: &SessionContext) -> SparkResult<Option<String>> {
        ctx.extension::<SparkSession>()?.get_config_if_set(KEY)
    }

    fn mirrored_value(ctx: &SessionContext) -> bool {
        ctx.state_ref()
            .read()
            .config()
            .options()
            .execution
            .parquet
            .binary_as_string
    }

    /// Sets the DataFusion option directly, as `SET datafusion.execution.parquet.binary_as_string`
    /// does, which leaves the Spark key as it was.
    fn set_native_value(ctx: &SessionContext, value: bool) {
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .parquet
            .binary_as_string = value;
    }

    #[test]
    fn test_set_and_unset_mirror_the_session_value() -> SparkResult<()> {
        let ctx = test_context(true)?;
        set(&ctx, "false")?;
        assert!(!mirrored_value(&ctx));
        set(&ctx, " TRUE ")?;
        assert!(mirrored_value(&ctx));
        handle_config_unset(&ctx, vec![KEY.to_string()])?;
        assert!(mirrored_value(&ctx));
        Ok(())
    }

    #[test]
    fn test_non_boolean_value_changes_neither_configuration() -> SparkResult<()> {
        let ctx = test_context(false)?;
        set(&ctx, "true")?;
        assert!(set(&ctx, "yes").is_err());
        assert_eq!(session_value(&ctx)?, Some("true".to_string()));
        assert!(mirrored_value(&ctx));
        Ok(())
    }

    #[test]
    fn test_a_failed_batch_mirrors_the_pair_it_applied() -> SparkResult<()> {
        let ctx = test_context(false)?;
        let kv = vec![
            KeyValue {
                key: KEY.to_string(),
                value: Some("true".to_string()),
            },
            KeyValue {
                key: SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS.to_string(),
                value: Some("0".to_string()),
            },
        ];
        assert!(handle_config_set(&ctx, kv).is_err());
        assert_eq!(session_value(&ctx)?, Some("true".to_string()));
        assert!(mirrored_value(&ctx));
        Ok(())
    }

    #[test]
    fn test_a_failed_batch_does_not_mirror_a_pair_it_did_not_apply() -> SparkResult<()> {
        let ctx = test_context(false)?;
        set_native_value(&ctx, true);
        let kv = vec![
            KeyValue {
                key: SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS.to_string(),
                value: Some("0".to_string()),
            },
            KeyValue {
                key: KEY.to_string(),
                value: Some("true".to_string()),
            },
        ];
        assert!(handle_config_set(&ctx, kv).is_err());
        assert_eq!(session_value(&ctx)?, None);
        assert!(mirrored_value(&ctx));
        Ok(())
    }

    #[test]
    fn test_non_boolean_value_of_an_unset_key_changes_neither_configuration() -> SparkResult<()> {
        let ctx = test_context(false)?;
        set_native_value(&ctx, true);
        assert!(set(&ctx, "yes").is_err());
        assert_eq!(session_value(&ctx)?, None);
        assert!(mirrored_value(&ctx));
        Ok(())
    }

    fn command_plan(command: spec::CommandNode) -> spec::Plan {
        spec::Plan::Command(spec::CommandPlan::new(command))
    }

    fn set_native_plan(key: &str, value: &str) -> spec::Plan {
        command_plan(spec::CommandNode::SetVariable {
            variable: key.to_string(),
            value: value.to_string(),
        })
    }

    fn reset_plan(key: &str) -> spec::Plan {
        command_plan(spec::CommandNode::ResetVariable {
            variable: Some(key.to_string()),
        })
    }

    fn reset_all_plan() -> spec::Plan {
        command_plan(spec::CommandNode::ResetVariable { variable: None })
    }

    fn native_value(ctx: &SessionContext, key: &str) -> Option<String> {
        ctx.state_ref()
            .read()
            .config_options()
            .entries()
            .into_iter()
            .find(|entry| entry.key == key)
            .and_then(|entry| entry.value)
    }

    const COERCE_INT96: &str = "datafusion.execution.parquet.coerce_int96";
    const METADATA_SIZE_HINT: &str = "datafusion.execution.parquet.metadata_size_hint";
    /// Startup values that differ from DataFusion's defaults, which are no INT96 coercion and a
    /// 512 KiB hint.
    const STARTUP_OPTIONS: [(&str, &str); 2] =
        [(COERCE_INT96, "us"), (METADATA_SIZE_HINT, "1048576")];

    /// Like Spark's RESET, a RESET of a native option restores the value the session started
    /// with rather than DataFusion's default.
    #[tokio::test]
    async fn test_reset_restores_the_startup_value_of_a_native_option() -> SparkResult<()> {
        for reset_each_key in [true, false] {
            let ctx = test_context_with_options(false, &STARTUP_OPTIONS)?;
            for (key, value) in [
                (COERCE_INT96, "ms"),
                (COERCE_INT96, "s"),
                (METADATA_SIZE_HINT, "8"),
            ] {
                handle_sql_config(&ctx, &set_native_plan(key, value)).await?;
                assert_eq!(native_value(&ctx, key).as_deref(), Some(value));
            }
            if reset_each_key {
                for (key, _) in STARTUP_OPTIONS {
                    handle_sql_config(&ctx, &reset_plan(key)).await?;
                }
            } else {
                handle_sql_config(&ctx, &reset_all_plan()).await?;
            }
            for (key, value) in STARTUP_OPTIONS {
                assert_eq!(native_value(&ctx, key).as_deref(), Some(value), "{key}");
            }
        }
        Ok(())
    }

    /// A scalar function that captures some session options when it is built, as DataFusion's
    /// `now` captures the time zone, so that a test can tell whether a change of the options
    /// rebuilt it.
    #[derive(Debug, Clone, PartialEq, Eq, Hash)]
    struct ConfigFunc {
        signature: Signature,
        batch_size: usize,
        time_zone: Option<String>,
        binary_as_string: bool,
    }

    impl ConfigFunc {
        fn new(options: &ConfigOptions) -> Self {
            Self {
                signature: Signature::nullary(Volatility::Stable),
                batch_size: options.execution.batch_size.into(),
                time_zone: options
                    .execution
                    .time_zone
                    .as_ref()
                    .map(ToString::to_string),
                binary_as_string: options.execution.parquet.binary_as_string,
            }
        }
    }

    impl ScalarUDFImpl for ConfigFunc {
        fn name(&self) -> &str {
            "config_func"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> datafusion::common::Result<DataType> {
            internal_err!(
                "`return_type` should not be called; `return_field_from_args` is used instead"
            )
        }

        fn return_field_from_args(
            &self,
            _args: ReturnFieldArgs,
        ) -> datafusion::common::Result<FieldRef> {
            Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
        }

        fn invoke_with_args(
            &self,
            _args: ScalarFunctionArgs,
        ) -> datafusion::common::Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                self.batch_size.to_string(),
            ))))
        }

        fn with_updated_config(&self, options: &ConfigOptions) -> Option<ScalarUDF> {
            Some(Self::new(options).into())
        }
    }

    /// Registers a [`ConfigFunc`] built from the options the session has now.
    fn register_config_func(ctx: &SessionContext) {
        let function = ConfigFunc::new(ctx.state_ref().read().config_options());
        ctx.register_udf(function.into());
    }

    /// Returns the registered [`ConfigFunc`].
    fn config_func(ctx: &SessionContext) -> Option<ConfigFunc> {
        let state = ctx.state_ref();
        let state = state.read();
        let function: &dyn Any = state
            .scalar_functions()
            .get("config_func")?
            .inner()
            .as_ref();
        function.downcast_ref::<ConfigFunc>().cloned()
    }

    /// A RESET of a native option rebuilds the scalar functions that depend on the session
    /// options, as DataFusion's RESET does, so that they see the restored value.
    #[tokio::test]
    async fn test_reset_of_a_native_option_updates_config_dependent_functions() -> SparkResult<()> {
        const BATCH_SIZE: &str = "datafusion.execution.batch_size";
        let ctx = test_context_with_options(false, &[(BATCH_SIZE, "100")])?;
        register_config_func(&ctx);
        handle_sql_config(&ctx, &set_native_plan(BATCH_SIZE, "200")).await?;
        assert_eq!(
            config_func(&ctx).map(|function| function.batch_size),
            Some(200)
        );
        handle_sql_config(&ctx, &reset_plan(BATCH_SIZE)).await?;
        assert_eq!(
            config_func(&ctx).map(|function| function.batch_size),
            Some(100)
        );
        Ok(())
    }

    /// Setting the session time zone rebuilds the scalar functions that depend on the session
    /// options, as DataFusion's SET does, so that they see the new DataFusion time zone.
    #[test]
    fn test_set_of_the_session_time_zone_updates_config_dependent_functions() -> SparkResult<()> {
        let ctx = test_context(false)?;
        register_config_func(&ctx);
        let before = native_value(&ctx, DATAFUSION_TIME_ZONE_KEY);
        assert_eq!(
            config_func(&ctx).map(|function| function.time_zone),
            Some(before.clone())
        );
        handle_config_set(
            &ctx,
            vec![KeyValue {
                key: SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
                value: Some("+05:00".to_string()),
            }],
        )?;
        let after = native_value(&ctx, DATAFUSION_TIME_ZONE_KEY);
        assert_ne!(after, before);
        assert_eq!(
            config_func(&ctx).map(|function| function.time_zone),
            Some(after)
        );
        Ok(())
    }

    /// Setting `spark.sql.parquet.binaryAsString` rebuilds the scalar functions that depend on the
    /// session options, so that they see the mirrored DataFusion option.
    #[test]
    fn test_set_of_binary_as_string_updates_config_dependent_functions() -> SparkResult<()> {
        let ctx = test_context(false)?;
        register_config_func(&ctx);
        assert_eq!(
            config_func(&ctx).map(|function| function.binary_as_string),
            Some(false)
        );
        set(&ctx, "true")?;
        assert_eq!(
            config_func(&ctx).map(|function| function.binary_as_string),
            Some(true)
        );
        Ok(())
    }

    /// A RESET of a native option the session did not change keeps its startup value.
    #[tokio::test]
    async fn test_reset_keeps_the_startup_value_of_an_unchanged_native_option() -> SparkResult<()> {
        let ctx = test_context_with_options(false, &STARTUP_OPTIONS)?;
        handle_sql_config(&ctx, &reset_plan(COERCE_INT96)).await?;
        assert_eq!(native_value(&ctx, COERCE_INT96).as_deref(), Some("us"));
        Ok(())
    }

    /// A RESET of a native option that starts without a value keeps it without one, but once the
    /// option is set, a RESET gives it DataFusion's default, since no SET can take its value away.
    #[tokio::test]
    async fn test_reset_of_a_native_option_without_a_startup_value() -> SparkResult<()> {
        const TRUNCATE_LENGTH: &str = "datafusion.execution.parquet.statistics_truncate_length";
        let mut config = SessionConfig::new();
        config
            .options_mut()
            .execution
            .parquet
            .statistics_truncate_length = None;
        let ctx = test_context_with_config(false, config)?;
        handle_sql_config(&ctx, &reset_plan(TRUNCATE_LENGTH)).await?;
        assert_eq!(native_value(&ctx, TRUNCATE_LENGTH), None);
        handle_sql_config(&ctx, &set_native_plan(TRUNCATE_LENGTH, "10")).await?;
        handle_sql_config(&ctx, &reset_plan(TRUNCATE_LENGTH)).await?;
        assert_eq!(native_value(&ctx, TRUNCATE_LENGTH).as_deref(), Some("64"));
        Ok(())
    }

    /// A RESET of the native `binary_as_string` option makes it follow
    /// `spark.sql.parquet.binaryAsString` again, or its startup value while that key is unset.
    #[tokio::test]
    async fn test_reset_of_native_binary_as_string_follows_the_spark_key() -> SparkResult<()> {
        const BINARY_AS_STRING: &str = DATAFUSION_PARQUET_BINARY_AS_STRING_KEY;
        // DataFusion's default reads binary columns as binary.
        let ctx = test_context(true)?;
        handle_sql_config(&ctx, &reset_plan(BINARY_AS_STRING)).await?;
        assert!(mirrored_value(&ctx));
        handle_sql_config(&ctx, &set_native_plan(BINARY_AS_STRING, "false")).await?;
        handle_sql_config(&ctx, &reset_plan(BINARY_AS_STRING)).await?;
        assert!(mirrored_value(&ctx));
        set(&ctx, "false")?;
        handle_sql_config(&ctx, &set_native_plan(BINARY_AS_STRING, "true")).await?;
        handle_sql_config(&ctx, &reset_plan(BINARY_AS_STRING)).await?;
        assert!(!mirrored_value(&ctx));
        Ok(())
    }

    /// DataFusion sets the dynamic filter options together through
    /// `datafusion.optimizer.enable_dynamic_filter_pushdown`. A RESET gives each of them the value
    /// the session started with, including one Sail starts differently from the others.
    #[tokio::test]
    async fn test_reset_restores_options_that_are_set_together() -> SparkResult<()> {
        const ALL: &str = "datafusion.optimizer.enable_dynamic_filter_pushdown";
        const TOPK: &str = "datafusion.optimizer.enable_topk_dynamic_filter_pushdown";
        const JOIN: &str = "datafusion.optimizer.enable_join_dynamic_filter_pushdown";
        const AGGREGATE: &str = "datafusion.optimizer.enable_aggregate_dynamic_filter_pushdown";
        let values =
            |ctx: &SessionContext| [ALL, TOPK, JOIN, AGGREGATE].map(|key| native_value(ctx, key));
        let flags = |all, topk, join, aggregate| {
            [all, topk, join, aggregate].map(|value: bool| Some(value.to_string()))
        };
        let ctx = test_context_with_options(false, &[(JOIN, "false")])?;
        handle_sql_config(&ctx, &reset_plan(ALL)).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        handle_sql_config(&ctx, &set_native_plan(ALL, "false")).await?;
        handle_sql_config(&ctx, &reset_plan(TOPK)).await?;
        assert_eq!(values(&ctx), flags(false, true, false, false));
        handle_sql_config(&ctx, &reset_plan(ALL)).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        handle_sql_config(&ctx, &set_native_plan(ALL, "false")).await?;
        handle_sql_config(&ctx, &reset_all_plan()).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        // An option that already has the value a RESET sets it to through another key still gets
        // its startup value back.
        handle_sql_config(&ctx, &set_native_plan(ALL, "true")).await?;
        handle_sql_config(&ctx, &reset_plan(ALL)).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        handle_sql_config(&ctx, &set_native_plan(ALL, "true")).await?;
        handle_sql_config(&ctx, &reset_all_plan()).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        handle_sql_config(&ctx, &set_native_plan(JOIN, "true")).await?;
        handle_sql_config(&ctx, &reset_plan(ALL)).await?;
        assert_eq!(values(&ctx), flags(true, true, false, true));
        Ok(())
    }

    /// Concurrent SETs of a native option in one session leave the value a RESET restores as the
    /// one the session started with.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_reset_after_concurrent_sets_restores_the_startup_value() -> SparkResult<()> {
        let ctx = test_context_with_options(false, &STARTUP_OPTIONS)?;
        for _ in 0..100 {
            let tasks = ["ms", "s", "ns", "ms", "s", "ns", "ms", "s"].map(|value| {
                let ctx = ctx.clone();
                tokio::spawn(async move {
                    handle_sql_config(&ctx, &set_native_plan(COERCE_INT96, value)).await
                })
            });
            for task in tasks {
                task.await??;
            }
            handle_sql_config(&ctx, &reset_plan(COERCE_INT96)).await?;
            assert_eq!(native_value(&ctx, COERCE_INT96).as_deref(), Some("us"));
        }
        Ok(())
    }

    const IGNORE_SUBDIRECTORY: &str = "datafusion.execution.listing_table_ignore_subdirectory";
    /// The options a mutator wrapping `SparkSessionMutator` sets after it, one to DataFusion's
    /// default, which Sail changes, one to a value that is neither DataFusion's nor Sail's, and
    /// the option that mirrors `spark.sql.parquet.binaryAsString` to the opposite of Sail's
    /// default.
    const WRAPPER_OPTIONS: [(&str, &str); 3] = [
        (IGNORE_SUBDIRECTORY, "true"),
        (COERCE_INT96, "ms"),
        (DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "true"),
    ];

    struct WrappingMutator(SparkSessionMutator);

    impl ServerSessionMutator for WrappingMutator {
        fn mutate_config(
            &self,
            config: SessionConfig,
            info: &ServerSessionInfo,
        ) -> datafusion::common::Result<SessionConfig> {
            let mut config = self.0.mutate_config(config, info)?;
            for (key, value) in WRAPPER_OPTIONS {
                config.options_mut().set(key, value)?;
            }
            Ok(config)
        }

        fn mutate_state(
            &self,
            builder: SessionStateBuilder,
            info: &ServerSessionInfo,
        ) -> datafusion::common::Result<SessionStateBuilder> {
            self.0.mutate_state(builder, info)
        }

        fn mutate_runtime_env(
            &self,
            builder: RuntimeEnvBuilder,
            info: &ServerSessionInfo,
        ) -> datafusion::common::Result<RuntimeEnvBuilder> {
            self.0.mutate_runtime_env(builder, info)
        }
    }

    fn wrapping_session_factory(
        config: Arc<AppConfig>,
        runtime: RuntimeHandle,
    ) -> Box<dyn SessionFactory<ServerSessionInfo>> {
        let mutator = Box::new(WrappingMutator(SparkSessionMutator::new(config.clone())));
        Box::new(ServerSessionFactory::new(config, runtime, mutator))
    }

    /// A RESET of a native option restores the value the session starts with even when a mutator
    /// wrapping `SparkSessionMutator` sets it. So does a RESET or an unset of
    /// `spark.sql.parquet.binaryAsString` for the option that mirrors it.
    #[test]
    fn test_reset_restores_the_startup_value_a_wrapping_mutator_sets()
    -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        let (config, runtime) = test_runtime()?;
        let mut system = ActorSystem::new();
        let handle = runtime.primary().clone();
        handle.block_on(async {
            let manager = create_spark_session_manager_with_factory(
                config,
                runtime,
                &mut system,
                wrapping_session_factory,
            )
            .await?;
            let ctx = manager
                .get_or_create_session_context("session".to_string(), "user".to_string())
                .await?;
            let assert_startup_values = |ctx: &SessionContext| {
                for (key, value) in WRAPPER_OPTIONS {
                    assert_eq!(native_value(ctx, key).as_deref(), Some(value), "{key}");
                }
            };
            for (key, _) in WRAPPER_OPTIONS {
                handle_sql_config(&ctx, &reset_plan(key)).await?;
            }
            assert_startup_values(&ctx);
            for reset_each_key in [true, false] {
                for (key, value) in [
                    (IGNORE_SUBDIRECTORY, "false"),
                    (COERCE_INT96, "s"),
                    (DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "false"),
                ] {
                    handle_sql_config(&ctx, &set_native_plan(key, value)).await?;
                    assert_eq!(native_value(&ctx, key).as_deref(), Some(value));
                }
                if reset_each_key {
                    for (key, _) in WRAPPER_OPTIONS {
                        handle_sql_config(&ctx, &reset_plan(key)).await?;
                    }
                } else {
                    handle_sql_config(&ctx, &reset_all_plan()).await?;
                }
                assert_startup_values(&ctx);
            }
            handle_config_unset(&ctx, vec![KEY.to_string()])?;
            assert_startup_values(&ctx);
            set(&ctx, "false")?;
            handle_sql_config(&ctx, &reset_plan(KEY)).await?;
            assert_startup_values(&ctx);
            Ok(())
        })
    }

    #[derive(Debug, Clone)]
    struct RotatingReadOnlyExtension {
        flip: Arc<AtomicBool>,
        set_calls: Arc<AtomicUsize>,
    }

    impl ExtensionOptions for RotatingReadOnlyExtension {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn cloned(&self) -> Box<dyn ExtensionOptions> {
            Box::new(self.clone())
        }

        fn set(&mut self, key: &str, _value: &str) -> datafusion::common::Result<()> {
            self.set_calls.fetch_add(1, Ordering::SeqCst);
            Err(DataFusionError::Configuration(format!(
                "read-only extension key: {key}"
            )))
        }

        fn entries(&self) -> Vec<ConfigEntry> {
            let first = ConfigEntry {
                key: "embedder.alpha".to_string(),
                value: Some("1".to_string()),
                description: "",
            };
            let second = ConfigEntry {
                key: "embedder.beta".to_string(),
                value: Some("2".to_string()),
                description: "",
            };
            if self.flip.fetch_xor(true, Ordering::SeqCst) {
                vec![second, first]
            } else {
                vec![first, second]
            }
        }
    }

    impl ConfigExtension for RotatingReadOnlyExtension {
        const PREFIX: &'static str = "embedder";
    }

    /// A RESET of a built-in native option ignores registered `ConfigExtension` entries, even when
    /// an extension returns entries in non-deterministic order and rejects `set`.
    #[tokio::test]
    async fn test_reset_ignores_nondeterministic_read_only_config_extension() -> SparkResult<()> {
        const ALL: &str = "datafusion.optimizer.enable_dynamic_filter_pushdown";
        const JOIN: &str = "datafusion.optimizer.enable_join_dynamic_filter_pushdown";
        let set_calls = Arc::new(AtomicUsize::new(0));
        let extension = RotatingReadOnlyExtension {
            flip: Arc::new(AtomicBool::new(false)),
            set_calls: Arc::clone(&set_calls),
        };
        let mut config = SessionConfig::new();
        config.options_mut().extensions.insert(extension);
        config.options_mut().set(COERCE_INT96, "us")?;
        config.options_mut().set(JOIN, "false")?;
        let ctx = test_context_with_config(false, config)?;

        handle_sql_config(&ctx, &set_native_plan(COERCE_INT96, "ms")).await?;
        handle_sql_config(&ctx, &reset_plan(COERCE_INT96)).await?;
        assert_eq!(native_value(&ctx, COERCE_INT96).as_deref(), Some("us"));

        handle_sql_config(&ctx, &set_native_plan(ALL, "false")).await?;
        handle_sql_config(&ctx, &reset_plan(ALL)).await?;
        assert_eq!(native_value(&ctx, ALL).as_deref(), Some("true"));
        assert_eq!(native_value(&ctx, JOIN).as_deref(), Some("false"));
        assert_eq!(set_calls.load(Ordering::SeqCst), 0);
        Ok(())
    }

    /// A RESET restores startup values even when sessions are created through
    /// `sail_session::session_manager::create_session_manager` directly.
    #[test]
    fn test_reset_with_direct_create_session_manager() -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        let (config, runtime) = test_runtime()?;
        let mut system = ActorSystem::new();
        let handle = runtime.primary().clone();
        handle.block_on(async {
            let timeout = Duration::from_secs(config.spark.session_timeout_secs);

            let default_manager = create_session_manager(
                config.clone(),
                runtime.clone(),
                create_spark_session_factory,
                timeout,
                &mut system,
            )
            .await?;
            let default_ctx = default_manager
                .get_or_create_session_context("direct-default".to_string(), "user".to_string())
                .await?;
            handle_sql_config(&default_ctx, &set_native_plan(IGNORE_SUBDIRECTORY, "true")).await?;
            handle_sql_config(&default_ctx, &set_native_plan(COERCE_INT96, "ms")).await?;
            handle_sql_config(&default_ctx, &reset_plan(IGNORE_SUBDIRECTORY)).await?;
            handle_sql_config(&default_ctx, &reset_plan(COERCE_INT96)).await?;
            assert_eq!(
                native_value(&default_ctx, IGNORE_SUBDIRECTORY).as_deref(),
                Some("false")
            );
            assert_eq!(
                native_value(&default_ctx, COERCE_INT96).as_deref(),
                Some("us")
            );

            let wrapping_manager = create_session_manager(
                config,
                runtime,
                wrapping_session_factory,
                timeout,
                &mut system,
            )
            .await?;
            let wrapping_ctx = wrapping_manager
                .get_or_create_session_context("direct-wrapping".to_string(), "user".to_string())
                .await?;
            for (key, value) in [
                (IGNORE_SUBDIRECTORY, "false"),
                (COERCE_INT96, "s"),
                (DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "false"),
            ] {
                handle_sql_config(&wrapping_ctx, &set_native_plan(key, value)).await?;
            }
            handle_sql_config(&wrapping_ctx, &reset_all_plan()).await?;
            for (key, value) in WRAPPER_OPTIONS {
                assert_eq!(
                    native_value(&wrapping_ctx, key).as_deref(),
                    Some(value),
                    "{key}"
                );
            }
            Ok(())
        })
    }

    const OUTER_FACTORY_OPTIONS: [(&str, &str); 3] = [
        (IGNORE_SUBDIRECTORY, "true"),
        (COERCE_INT96, "ns"),
        (DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "true"),
    ];

    struct OuterMutatingSessionFactory {
        inner: Box<dyn SessionFactory<ServerSessionInfo>>,
    }

    impl SessionFactory<ServerSessionInfo> for OuterMutatingSessionFactory {
        fn create(
            &mut self,
            info: ServerSessionInfo,
        ) -> datafusion::common::Result<SessionContext> {
            let context = self.inner.create(info)?;
            {
                let state_ref = context.state_ref();
                let mut state = state_ref.write();
                let options = state.config_mut().options_mut();
                for (key, value) in OUTER_FACTORY_OPTIONS {
                    options.set(key, value)?;
                }
            }
            Ok(context)
        }
    }

    fn outer_wrapping_session_factory(
        config: Arc<AppConfig>,
        runtime: RuntimeHandle,
    ) -> Box<dyn SessionFactory<ServerSessionInfo>> {
        Box::new(OuterMutatingSessionFactory {
            inner: create_spark_session_factory(config, runtime),
        })
    }

    /// A RESET restores the final startup values mutated by an outer `SessionFactory` wrapper
    /// after `ServerSessionFactory::create` returns.
    #[test]
    fn test_reset_restores_the_startup_value_an_outer_session_factory_sets()
    -> Result<(), Box<dyn std::error::Error>> {
        Python::initialize();
        let (config, runtime) = test_runtime()?;
        let mut system = ActorSystem::new();
        let handle = runtime.primary().clone();
        handle.block_on(async {
            let manager = create_spark_session_manager_with_factory(
                config,
                runtime,
                &mut system,
                outer_wrapping_session_factory,
            )
            .await?;
            let ctx = manager
                .get_or_create_session_context("outer-factory".to_string(), "user".to_string())
                .await?;
            for (key, value) in [
                (IGNORE_SUBDIRECTORY, "false"),
                (COERCE_INT96, "s"),
                (DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "false"),
            ] {
                handle_sql_config(&ctx, &set_native_plan(key, value)).await?;
                assert_eq!(native_value(&ctx, key).as_deref(), Some(value));
            }
            for (key, value) in OUTER_FACTORY_OPTIONS {
                handle_sql_config(&ctx, &reset_plan(key)).await?;
                assert_eq!(native_value(&ctx, key).as_deref(), Some(value), "{key}");
            }
            set(&ctx, "false")?;
            assert!(!mirrored_value(&ctx));
            handle_config_unset(&ctx, vec![KEY.to_string()])?;
            assert!(mirrored_value(&ctx));
            Ok(())
        })
    }

    /// Without `InitialConfigOptions` attached, `binary_as_string` falls back to
    /// `SparkSessionOptions::parquet_binary_as_string` (while still following
    /// `spark.sql.parquet.binaryAsString` when set), and other native options fall back to
    /// DataFusion's default reset.
    #[tokio::test]
    async fn test_reset_without_initial_config_options_falls_back() -> SparkResult<()> {
        let mut config = SessionConfig::new();
        config.options_mut().set(COERCE_INT96, "us")?;
        let ctx = build_test_context(true, config, false)?;

        handle_sql_config(
            &ctx,
            &set_native_plan(DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "false"),
        )
        .await?;
        assert!(!mirrored_value(&ctx));
        handle_sql_config(&ctx, &reset_plan(DATAFUSION_PARQUET_BINARY_AS_STRING_KEY)).await?;
        assert!(mirrored_value(&ctx));

        set(&ctx, "false")?;
        assert!(!mirrored_value(&ctx));
        handle_sql_config(
            &ctx,
            &set_native_plan(DATAFUSION_PARQUET_BINARY_AS_STRING_KEY, "true"),
        )
        .await?;
        handle_sql_config(&ctx, &reset_plan(DATAFUSION_PARQUET_BINARY_AS_STRING_KEY)).await?;
        assert!(!mirrored_value(&ctx));
        handle_config_unset(&ctx, vec![KEY.to_string()])?;
        assert!(mirrored_value(&ctx));

        handle_sql_config(&ctx, &reset_plan(COERCE_INT96)).await?;
        assert_eq!(native_value(&ctx, COERCE_INT96), None);
        Ok(())
    }

    /// Plain `RESET` unsets Spark keys before resetting tracked native keys, so a concurrent
    /// reader never transiently observes a stale `spark.sql.parquet.binaryAsString` value when
    /// `datafusion.execution.parquet.binary_as_string` already matches the startup value.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_reset_all_does_not_transiently_flip_binary_as_string() -> SparkResult<()> {
        const MEMORY_LIMIT: &str = "datafusion.runtime.memory_limit";
        for startup in [false, true] {
            let stale_spark = !startup;
            let ctx = test_context(startup)?;
            for _ in 0..50 {
                set(&ctx, &stale_spark.to_string())?;
                handle_sql_config(
                    &ctx,
                    &set_native_plan(
                        DATAFUSION_PARQUET_BINARY_AS_STRING_KEY,
                        &startup.to_string(),
                    ),
                )
                .await?;
                handle_sql_config(&ctx, &set_native_plan(MEMORY_LIMIT, "100M")).await?;
                assert_eq!(mirrored_value(&ctx), startup);

                let observed_stale = Arc::new(AtomicBool::new(false));
                let done = Arc::new(AtomicBool::new(false));
                let barrier = Arc::new(tokio::sync::Barrier::new(2));
                let reader = {
                    let ctx = ctx.clone();
                    let observed_stale = Arc::clone(&observed_stale);
                    let done = Arc::clone(&done);
                    let barrier = Arc::clone(&barrier);
                    tokio::spawn(async move {
                        barrier.wait().await;
                        while !done.load(Ordering::Acquire) {
                            if mirrored_value(&ctx) == stale_spark {
                                observed_stale.store(true, Ordering::Release);
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                };

                barrier.wait().await;
                let reset_result = handle_sql_config(&ctx, &reset_all_plan()).await;
                done.store(true, Ordering::Release);
                reader.await?;
                reset_result?;

                assert!(
                    !observed_stale.load(Ordering::Acquire),
                    "concurrent reader observed stale Spark binary_as_string={stale_spark} during RESET (startup={startup})"
                );
                assert_eq!(mirrored_value(&ctx), startup);
                assert_eq!(session_value(&ctx)?, None);
            }
        }
        Ok(())
    }
}
