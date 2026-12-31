// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion_expr::{AggregateUDF, ScalarUDF};
use sail_common::udf::PySparkUdfType;
use sail_common_datafusion::catalog::{TemporaryViewSource, UnifiedViewCapturedSource};
use sail_plan_core::graph::{ExpressionFragment, PlanGraph};

use crate::diagnostics::OriginMap;

/// Typed handle identifying an inline user-defined function registered in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InlineUdfHandle(pub u32);

/// Typed handle identifying a discovered function target pinned in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DiscoveredFunctionHandle(pub u32);

/// Typed handle identifying an inline Arrow IPC or explicit-schema local relation in one operation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LocalRelationHandle(pub String);

/// Typed handle identifying a host relation extension registered in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExtensionHandle(pub u32);

/// Typed handle identifying a function or table-function registration payload in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FunctionRegistrationHandle(pub u32);

/// Typed handle identifying a resolved write target pinned for one command site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct WriteTargetHandle(pub u32);

/// Typed handle identifying a speculative planning scope for session catalog registrations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogScopeHandle(pub u32);

/// Minimal host-owned representation of an inline Arrow IPC or explicit-schema local relation.
#[derive(Debug, Clone)]
pub struct HostLocalRelation {
    pub data: Option<Vec<u8>>,
    pub schema: Option<Arc<Schema>>,
}

/// Minimal host-owned implementation payload of an inline or registered scalar/aggregate UDF.
#[derive(Debug, Clone)]
pub enum HostUdfKind {
    Python {
        output_type: DataType,
        eval_type: PySparkUdfType,
        command: Vec<u8>,
        python_version: String,
    },
    Unsupported {
        description: String,
    },
}

/// Minimal host-owned definition of an inline or registered scalar/aggregate UDF.
#[derive(Debug, Clone)]
pub struct HostInlineUdf {
    pub function_name: String,
    pub deterministic: bool,
    pub is_distinct: bool,
    pub kind: HostUdfKind,
}

/// Minimal host-owned definition of an inline or registered Python table function (UDTF).
#[derive(Debug, Clone)]
pub struct HostTableUdf {
    pub function_name: String,
    pub deterministic: bool,
    pub return_type: Option<DataType>,
    pub eval_type: PySparkUdfType,
    pub command: Vec<u8>,
    pub python_version: String,
    /// Single multi-root portable expression fragment holding all argument expressions without
    /// duplicating shared subexpressions across arguments.
    pub arguments: Option<Box<ExpressionFragment>>,
    /// Optional named-argument keys aligned positionally with `arguments.roots`.
    pub argument_names: Vec<Option<String>>,
    /// Optional `TABLE(...)` relation arguments aligned positionally with `argument_names`.
    pub table_arguments: Vec<Option<Box<PlanGraph>>>,
}

/// Minimal host-owned payload for `CatalogCommand::RegisterFunction` and
/// `CatalogCommand::RegisterTableFunction`.
#[derive(Debug, Clone)]
pub enum HostFunctionRegistration {
    Scalar(HostInlineUdf),
    Table(HostTableUdf),
}

/// Minimal host-owned payload for opaque relation extensions.
#[derive(Debug, Clone)]
pub enum HostExtension {
    CachedRemoteRelation {
        relation_id: String,
    },
    InlineUdtf(HostTableUdf),
    MapPartitions {
        udf: HostInlineUdf,
    },
    GroupMap {
        udf: HostInlineUdf,
        num_groups: usize,
    },
    CoGroupMap {
        udf: HostInlineUdf,
        num_groups: usize,
    },
    Unsupported {
        kind: String,
    },
}

/// Stable function definition or overload set selected during discovery so a registration change
/// during suspension cannot swap implementations or alter scalar vs aggregate classification
/// before binding.
#[derive(Clone)]
pub enum DiscoveredFunctionTarget {
    Inline(InlineUdfHandle),
    Builtin {
        canonical_name: String,
        is_system: bool,
    },
    CatalogUdf {
        raw_name: String,
        udf: Arc<ScalarUDF>,
    },
    SessionUdaf {
        raw_name: String,
        udaf: Arc<AggregateUDF>,
    },
    SessionUdf {
        raw_name: String,
        udf: Arc<ScalarUDF>,
    },
}

/// Portable captured host-owned resources bundled with a stored temporary view `PlanGraph` so
/// each import into a future planning operation registers external resources afresh and remaps
/// graph-local handles without collisions.
#[derive(Clone, Default)]
pub(crate) struct CapturedViewResources {
    pub local_relations: HashMap<LocalRelationHandle, HostLocalRelation>,
    pub inline_udfs: HashMap<InlineUdfHandle, HostInlineUdf>,
    pub extensions: HashMap<ExtensionHandle, HostExtension>,
}

impl CapturedViewResources {
    pub fn is_empty(&self) -> bool {
        self.local_relations.is_empty() && self.inline_udfs.is_empty() && self.extensions.is_empty()
    }
}

/// Reusable portable definition of a temporary or global temporary view backed by `PlanGraph`.
#[derive(Clone)]
pub(crate) struct StoredUnifiedView {
    pub graph: Arc<PlanGraph>,
    pub resources: CapturedViewResources,
    pub origins: OriginMap,
}

/// Captured raw temporary view definition gathered during source resolution before the view
/// query relation is analyzed, consumed when finalizing the `CreateTempViewBuilder`.
#[derive(Clone)]
pub(crate) struct PendingTempViewCapture {
    pub stored_view: StoredUnifiedView,
    pub captured_sources: Vec<UnifiedViewCapturedSource>,
    pub source: Option<TemporaryViewSource>,
}
