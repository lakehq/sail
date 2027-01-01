// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::TableFunction;
use datafusion::prelude::SessionContext;
use datafusion_common::ScalarValue;
use datafusion_expr::{AggregateUDF, ReturnFieldArgs, ScalarUDF, WindowFrame};
use datafusion_physical_expr::aggregate::AggregateFunctionExpr;
use datafusion_physical_expr::window::WindowExpr;
use datafusion_physical_expr::{PhysicalExpr, PhysicalSortExpr};
use educe::Educe;
use sail_common_datafusion::catalog::FunctionStatus;
use sail_plan_core::graph::{
    ExpressionFragment, ExpressionProperties, FunctionDefinition, FunctionInvocationCapabilities,
    FunctionKind, FunctionOptions, SemanticOptions,
};

use crate::error::{PlanBackendError, PlanBackendResult};

pub const LEASED_UDF_PREFIX: &str = "sail.leased.udf.";
pub const LEASED_UDAF_PREFIX: &str = "sail.leased.udaf.";

/// Stable operation-scoped resource ID for one specialized dynamic UDF or UDAF implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BoundFunctionId(pub u64);

/// Immutable Python UDTF generator specification pinned to one operation for `LATERAL VIEW`.
#[derive(Clone)]
pub struct BoundPythonUdtfGenerator {
    pub name: String,
    pub python_version: String,
    pub eval_type: sail_common::udf::PySparkUdfType,
    pub command: Vec<u8>,
    pub return_type: DataType,
    pub deterministic: bool,
    pub kwargs: Vec<Option<String>>,
    pub config: Arc<sail_python_udf::config::PySparkUdfConfig>,
}

/// Immutable dynamic function implementation pinned to one operation and retained through execution.
#[derive(Clone)]
pub enum BoundFunctionImplementation {
    Scalar(Arc<ScalarUDF>),
    Aggregate(Arc<AggregateUDF>),
    GeneratorUdtf(Arc<BoundPythonUdtfGenerator>),
}

pub fn leased_udf_primitive_name(id: BoundFunctionId) -> String {
    format!("{LEASED_UDF_PREFIX}{}", id.0)
}

pub fn leased_udaf_primitive_name(id: BoundFunctionId) -> String {
    format!("{LEASED_UDAF_PREFIX}{}", id.0)
}

pub fn parse_leased_udf_id(primitive_name: &str) -> Option<BoundFunctionId> {
    primitive_name
        .strip_prefix(LEASED_UDF_PREFIX)?
        .parse::<u64>()
        .ok()
        .map(BoundFunctionId)
}

pub fn parse_leased_udaf_id(primitive_name: &str) -> Option<BoundFunctionId> {
    primitive_name
        .strip_prefix(LEASED_UDAF_PREFIX)?
        .parse::<u64>()
        .ok()
        .map(BoundFunctionId)
}

pub fn parse_leased_function_id(primitive_name: &str) -> Option<BoundFunctionId> {
    parse_leased_udf_id(primitive_name).or_else(|| parse_leased_udaf_id(primitive_name))
}

/// Read-only lookup for operation-pinned dynamic function implementations.
pub trait BoundFunctionLookup: Send + Sync {
    fn bound_function(&self, id: BoundFunctionId) -> Option<&BoundFunctionImplementation>;
}

/// Empty `BoundFunctionLookup` for callers without pinned dynamic functions.
pub struct EmptyBoundFunctions;

impl BoundFunctionLookup for EmptyBoundFunctions {
    fn bound_function(&self, _id: BoundFunctionId) -> Option<&BoundFunctionImplementation> {
        None
    }
}

/// Operation-scoped Spark function policy options carried into binding and execution factories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Educe)]
#[educe(Default)]
pub struct FunctionPolicyOptions {
    pub case_sensitive: bool,
    pub default_timestamp_type_ntz: bool,
    pub map_key_dedup_policy_last_win: bool,
    #[educe(Default = true)]
    pub legacy_size_of_null: bool,
    #[educe(Default = true)]
    pub json_generator_ignore_null_fields: bool,
    pub legacy_allow_parameterless_count: bool,
}

impl FunctionPolicyOptions {
    pub fn from_semantic(semantic: &SemanticOptions) -> Self {
        Self {
            case_sensitive: semantic.case_sensitive,
            default_timestamp_type_ntz: semantic.default_timestamp_type_ntz,
            map_key_dedup_policy_last_win: semantic.map_key_dedup_policy_last_win,
            legacy_size_of_null: semantic.legacy_size_of_null,
            json_generator_ignore_null_fields: semantic.json_generator_ignore_null_fields,
            legacy_allow_parameterless_count: semantic.legacy_allow_parameterless_count,
        }
    }
}

/// Explicit evaluation stability classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionStability {
    Immutable,
    QueryStable,
    Volatile,
}

/// Explicit fallibility classification for built-in and registered functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionFallibility {
    /// Total function that does not fail for well-typed inputs regardless of ANSI mode.
    Never,
    /// Can fail on invalid or overflowing inputs when ANSI mode is enabled.
    InAnsiMode,
    /// Can fail regardless of ANSI mode.
    Always,
}

impl FunctionFallibility {
    pub const fn is_fallible(self, ansi_mode: bool) -> bool {
        match self {
            Self::Never => false,
            Self::InAnsiMode => ansi_mode,
            Self::Always => true,
        }
    }
}

/// Namespace resolution policy for a function reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionNamespace {
    SystemBuiltin,
    Default,
}

/// Ordered candidate step in the Spark-compatible function lookup policy produced by
/// `FunctionKernels::plan_function_lookup`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FunctionLookupStep {
    /// Operation-wide inline user-defined function handle (never falls back).
    InlineUdf(u32),
    /// Catalog-registered user function (`spark.udf.register`, `spark.udtf.register`).
    CatalogFunction {
        raw_name: String,
        canonical_name: String,
    },
    /// Session-registered DataFusion UDAF / UDF.
    SessionFunction {
        raw_name: String,
        canonical_name: String,
    },
    /// Authoritative built-in function discovered from `FunctionResolver`.
    Builtin(DiscoveredFunction),
}

/// Built-in or resolved function discovery metadata returned by `FunctionKernels::discover_function`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredFunction {
    pub canonical_name: String,
    pub namespace: FunctionNamespace,
    pub capabilities: FunctionInvocationCapabilities,
    pub stability: FunctionStability,
    pub foldable_at_plan_time: bool,
    pub strict: bool,
    pub fallibility: FunctionFallibility,
    pub is_public: bool,
}

/// Inputs passed to `FunctionKernels::bind_function` during analysis.
pub struct FunctionBindInput<'a> {
    pub session: &'a SessionContext,
    pub name: &'a [String],
    pub argument_fields: Vec<Arc<Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub argument_aliases: Vec<Option<String>>,
    pub argument_lambdas: Vec<Option<Vec<String>>>,
    pub order_by_fields: Vec<Arc<Field>>,
    pub is_distinct: bool,
    pub is_user_defined: bool,
    pub is_internal: Option<bool>,
    pub ignore_nulls: Option<bool>,
    pub has_filter: bool,
    pub has_order_by: bool,
    pub is_window: bool,
    pub is_generator: bool,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub operation_timestamp_microseconds: i64,
    pub default_catalog: Option<String>,
    pub default_database: Option<Vec<String>>,
    pub session_user_id: String,
    pub policy_options: FunctionPolicyOptions,
}

/// Result returned by `FunctionKernels::bind_function` for import into `PlanGraph`.
pub struct FunctionBindOutput {
    pub key_name: String,
    pub key_version: u32,
    pub primitive_name: String,
    pub primitive_version: u32,
    pub kind: FunctionKind,
    pub options: FunctionOptions,
    pub coercions: Vec<Option<DataType>>,
    pub return_field: Field,
    pub properties: ExpressionProperties,
    pub folded_literal: Option<ScalarValue>,
    pub expansion: Option<Box<ExpressionFragment>>,
}

/// Inputs passed to a scalar function kernel factory during execution plan assembly.
pub struct ScalarFunctionKernelContext {
    pub input_schema: Arc<Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub argument_aliases: Vec<Option<String>>,
    pub argument_lambdas: Vec<Option<Vec<String>>>,
    pub return_field: Arc<Field>,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub operation_timestamp_microseconds: i64,
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
}

/// Executable physical scalar function kernel built from a versioned primitive.
pub struct ScalarFunctionKernel {
    pub expression: Arc<dyn PhysicalExpr>,
}

/// Inputs passed to an aggregate function kernel factory during execution plan assembly.
pub struct AggregateFunctionKernelContext {
    pub input_schema: Arc<Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub return_field: Arc<Field>,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<Arc<dyn PhysicalExpr>>,
    pub order_by: Vec<PhysicalSortExpr>,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
}

/// Executable physical aggregate function kernel.
pub struct AggregateFunctionKernel {
    pub aggregate: Option<Arc<AggregateFunctionExpr>>,
    pub filter: Option<Arc<dyn PhysicalExpr>>,
    pub post_expression: Option<Arc<dyn PhysicalExpr>>,
}

/// Inputs passed to a window function kernel factory during execution plan assembly.
pub struct WindowFunctionKernelContext {
    pub input_schema: Arc<Schema>,
    pub argument_expressions: Vec<Arc<dyn PhysicalExpr>>,
    pub argument_fields: Vec<Arc<Field>>,
    pub argument_constants: Vec<Option<ScalarValue>>,
    pub argument_names: Vec<String>,
    pub partition_by: Vec<Arc<dyn PhysicalExpr>>,
    pub order_by: Vec<PhysicalSortExpr>,
    pub window_frame: WindowFrame,
    pub return_field: Arc<Field>,
    pub output_name: String,
    pub is_distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub ansi_mode: bool,
    pub session_timezone: String,
    pub policy_options: FunctionPolicyOptions,
    pub bound_function: Option<BoundFunctionImplementation>,
}

/// Executable physical window function kernel.
pub struct WindowFunctionKernel {
    pub window_expression: Option<Arc<dyn WindowExpr>>,
    pub post_expression: Option<Arc<dyn PhysicalExpr>>,
}

/// Backend kernel lookup interface implemented by `FunctionPrimitiveRegistry` in `sail-plan-function`.
pub trait FunctionKernels: Send + Sync {
    /// Discovers built-in function capabilities, evaluation stability, and namespace policy for
    /// `name` without mutating session state.
    fn discover_function(
        &self,
        _name: &[String],
        _is_internal: Option<bool>,
    ) -> Option<DiscoveredFunction> {
        None
    }

    /// Returns the authoritative ordered candidate sequence for resolving a function or table
    /// function reference under Spark-compatible namespace precedence rules.
    fn plan_function_lookup(
        &self,
        name: &[String],
        inline_id: Option<u32>,
        is_user_defined: bool,
        is_internal: Option<bool>,
    ) -> Vec<FunctionLookupStep> {
        if let Some(id) = inline_id {
            return vec![FunctionLookupStep::InlineUdf(id)];
        }
        let discovered = self.discover_function(name, is_internal);
        let explicit_system = is_internal == Some(true)
            || discovered
                .as_ref()
                .is_some_and(|d| d.namespace == FunctionNamespace::SystemBuiltin);
        if explicit_system {
            return discovered
                .into_iter()
                .map(FunctionLookupStep::Builtin)
                .collect();
        }
        let mut steps = Vec::new();
        if let [raw] = name {
            let canonical = raw.to_ascii_lowercase();
            steps.push(FunctionLookupStep::CatalogFunction {
                raw_name: raw.clone(),
                canonical_name: canonical.clone(),
            });
            if is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical.clone(),
                });
            }
            if let Some(d) = discovered {
                steps.push(FunctionLookupStep::Builtin(d));
            }
            if !is_user_defined {
                steps.push(FunctionLookupStep::SessionFunction {
                    raw_name: raw.clone(),
                    canonical_name: canonical,
                });
            }
        } else if let Some(d) = discovered {
            steps.push(FunctionLookupStep::Builtin(d));
        }
        steps
    }

    fn bind_function(
        &self,
        _input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<FunctionBindOutput> {
        Err(PlanBackendError::Unsupported(
            "external function binding is not supported by this kernel registry".to_string(),
        ))
    }

    fn infer_scalar_udf_field(
        &self,
        udf: Arc<ScalarUDF>,
        input: &FunctionBindInput<'_>,
    ) -> PlanBackendResult<Field> {
        let scalar_refs: Vec<Option<&ScalarValue>> = input
            .argument_constants
            .iter()
            .map(|c| c.as_ref())
            .collect();
        let field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &input.argument_fields,
            scalar_arguments: &scalar_refs,
        })?;
        Ok(field.as_ref().clone())
    }

    fn build_scalar_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;

    fn build_aggregate_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        _context: &AggregateFunctionKernelContext,
    ) -> PlanBackendResult<AggregateFunctionKernel> {
        Err(PlanBackendError::MissingKernel {
            name: primitive_name.to_string(),
            version: primitive_version,
        })
    }

    fn build_window_kernel(
        &self,
        primitive_name: &str,
        primitive_version: u32,
        _definition: &FunctionDefinition,
        _context: &WindowFunctionKernelContext,
    ) -> PlanBackendResult<WindowFunctionKernel> {
        Err(PlanBackendError::MissingKernel {
            name: primitive_name.to_string(),
            version: primitive_version,
        })
    }

    fn resolve_table_function(&self, _name: &str) -> Option<Arc<TableFunction>> {
        None
    }

    fn list_built_in_function_statuses(&self) -> Vec<FunctionStatus> {
        Vec::new()
    }
}
