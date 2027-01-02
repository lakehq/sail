// SPDX-License-Identifier: Apache-2.0

//! Native, spec-independent end-to-end integration tests for the unified planner.
//!
//! Every test in this file constructs portable `PlanGraph` structures directly without touching
//! Sail spec, SQL analyzer ASTs, or the temporary `migration/` adapter.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow::array::{Array, BooleanArray, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, provider_as_source};
use datafusion::prelude::SessionContext;
use datafusion_common::{ScalarValue, not_impl_err, plan_err};
use datafusion_expr::function::AccumulatorArgs;
use datafusion_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, LogicalPlan, ScalarUDF,
    ScalarUDFImpl, Signature, TableSource, Volatility,
};
use futures::TryStreamExt;
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
};
use sail_catalog_memory::MemoryCatalogProvider;
use sail_common::metadata::{SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY};
use sail_common_datafusion::catalog::display::{CatalogDisplay, OutputDisplay, TableListing};
use sail_common_datafusion::catalog::{DatabaseStatus, FunctionStatus, TableColumnStatus};
use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry, SinkInfo, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::plan::{PlanFormatter, PlanService};
use sail_data_source::formats::csv::CsvDataSource;
use sail_data_source::formats::json::JsonDataSource;
use sail_data_source::formats::parquet::ParquetDataSource;
use sail_plan_backend::arrow::{schema_from_arrow, schema_to_arrow};
use sail_plan_backend::registry::FunctionKernels;
use sail_plan_core::error::PlanResult;
use sail_plan_core::graph::{
    AlterView, AlterViewOperation, AnalyzeTable, AnalyzeTables, Assignment, BinaryOperator,
    CacheCommand, CacheTable, CallArgument, CallProcedure, CallTableProcedure, CaseExpression,
    CatalogCommand, Checkpoint, ColumnMapping, ColumnPath, ColumnReference, Command,
    CommandEffects, CommandKind, CommentOnCatalog, CommentOnDatabase, CreateCatalog,
    CreateDatabase, CreateTable, CreateTableMode as GraphCreateTableMode, CreateTemporaryView,
    DataType as GraphDataType, DataTypeId, Deferred, Delete, DescribeCatalog, DescribeQuery,
    DisplayCommand, DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, Explain,
    ExplainMode, Expression, ExpressionId, ExpressionKind, ExpressionScope, ExpressionUseContext,
    Field as GraphField, Filter, Insert, InsertMode, IsCached, Join, JoinCriteriaSyntax, JoinKind,
    ListCatalogs, Load, MaintenanceCommand, Merge, MergeActionKind, MergeClause, MergeClauseKind,
    Metadata, ObjectName, Origin, PartitionItem, PartitionSpec, PathTarget, PivotSyntax,
    PlanContext, PlanGraph, PlanRoot, ProcedureCommand, ProcedureTarget, Project, Range,
    RecoverPartitions, RefreshByPath, RefreshFunction, RefreshTable, Relation, RelationId,
    RelationKind, ReplaceWhere, Scan, ScopeInput, SelectItem, SessionCommand, SetCurrentDatabase,
    ShowPartitions, ShowString, SiteId, SnapshotSelector, SourceSyntax, SubqueryAlias,
    SurfaceRelationOp, SymbolTable, TableColumnDefinition, TableContents, TableDefinition,
    TableFileFormat, TargetRelation, TaskPlacement, TypedValue, UncacheTable, UnresolvedColumn,
    Update, Value, ValueStore, WriteCommand, WriteExistencePolicy, WriteInput, WriteOptions,
    WriteTarget,
};
use sail_plan_engine::schedule::{
    PlanningProgress, ScheduleMode, advance, cancel, start, start_observable,
};
use sail_plan_function::registry::FunctionPrimitiveRegistry;
use sail_plan_service::compile::{
    ExplainObservationOptions, PlanningMetrics, analyze, analyze_with_origins_and_metrics,
    collect_reachable_resources, compile, compile_graph_with_operation,
    compile_graph_with_operation_metrics, compile_observed_with_operation, optimize,
    optimize_with_origins_and_metrics,
};
use sail_plan_service::config::ServicePlanConfig;
use sail_plan_service::diagnostics::OriginMap;
use sail_plan_service::error::PlanServiceError;
use sail_plan_service::execute::{
    analyze_graph_schema, build, build_graph_with_operation, execute_built_plan,
    execute_graph_with_operation,
};
use sail_plan_service::explain::explain_graph_with_operation;
use sail_plan_service::operation::{
    CatalogLookupState, CatalogScopeHandle, EvaluationContext, PlanningOperation,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn pe<T>(res: PlanResult<T>) -> TestResult<T> {
    res.map_err(|e| format!("{e:?}").into())
}

struct EmptyOutputDisplay;

impl<T> OutputDisplay<T> for EmptyOutputDisplay {
    fn schema(&self) -> datafusion_common::Result<arrow_schema::SchemaRef> {
        Ok(Arc::new(Schema::empty()))
    }

    fn to_record_batch(&self, _values: Vec<T>) -> datafusion_common::Result<RecordBatch> {
        Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
    }
}

struct StringOutputDisplay;

impl OutputDisplay<String> for StringOutputDisplay {
    fn schema(&self) -> datafusion_common::Result<arrow_schema::SchemaRef> {
        Ok(Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )])))
    }

    fn to_record_batch(&self, values: Vec<String>) -> datafusion_common::Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            self.schema()?,
            vec![Arc::new(StringArray::from(values))],
        )?)
    }
}

struct BoolOutputDisplay;

impl OutputDisplay<bool> for BoolOutputDisplay {
    fn schema(&self) -> datafusion_common::Result<arrow_schema::SchemaRef> {
        Ok(Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Boolean,
            false,
        )])))
    }

    fn to_record_batch(&self, values: Vec<bool>) -> datafusion_common::Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            self.schema()?,
            vec![Arc::new(arrow::array::BooleanArray::from(values))],
        )?)
    }
}

#[derive(Default)]
struct TestCatalogDisplay;

impl CatalogDisplay for TestCatalogDisplay {
    fn empty(&self) -> Box<dyn OutputDisplay<()>> {
        Box::new(EmptyOutputDisplay)
    }

    fn bools(&self) -> Box<dyn OutputDisplay<bool>> {
        Box::new(BoolOutputDisplay)
    }

    fn strings(&self) -> Box<dyn OutputDisplay<String>> {
        Box::new(StringOutputDisplay)
    }

    fn catalogs(&self) -> Box<dyn OutputDisplay<String>> {
        Box::new(StringOutputDisplay)
    }

    fn tables(&self) -> Box<dyn OutputDisplay<TableListing>> {
        Box::new(EmptyOutputDisplay)
    }

    fn databases(&self) -> Box<dyn OutputDisplay<DatabaseStatus>> {
        Box::new(EmptyOutputDisplay)
    }

    fn table_columns(&self) -> Box<dyn OutputDisplay<TableColumnStatus>> {
        Box::new(EmptyOutputDisplay)
    }

    fn functions(&self) -> Box<dyn OutputDisplay<FunctionStatus>> {
        Box::new(EmptyOutputDisplay)
    }
}

#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
struct TestPlanFormatter;

impl PlanFormatter for TestPlanFormatter {
    fn data_type_to_simple_string(
        &self,
        data_type: &DataType,
    ) -> datafusion_common::Result<String> {
        Ok(format!("{data_type:?}"))
    }

    fn literal_to_string(
        &self,
        _literal: &ScalarValue,
        _display_timezone: &str,
    ) -> datafusion_common::Result<String> {
        not_impl_err!("unused in native test")
    }

    fn function_to_string(
        &self,
        _name: &str,
        _arguments: Vec<&str>,
        _is_distinct: bool,
    ) -> datafusion_common::Result<String> {
        not_impl_err!("unused in native test")
    }
}

struct MemoryTestDataSource {
    name: String,
    provider: Arc<dyn TableProvider>,
}

#[async_trait]
impl DataSource for MemoryTestDataSource {
    fn name(&self) -> &str {
        &self.name
    }

    async fn create_source(
        &self,
        _ctx: &dyn Session,
        _info: SourceInfo,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        Ok(provider_as_source(Arc::clone(&self.provider)))
    }

    async fn create_writer(
        &self,
        _ctx: &dyn Session,
        _info: SinkInfo,
    ) -> datafusion_common::Result<LogicalPlan> {
        plan_err!("test data source is read-only")
    }
}

fn create_test_context() -> TestResult<SessionContext> {
    let context = SessionContext::new();
    let registry = DataSourceRegistry::new();
    registry.register_data_source(Arc::new(ParquetDataSource::default()))?;
    registry.register_data_source(Arc::new(CsvDataSource::default()))?;
    registry.register_data_source(Arc::new(JsonDataSource::default()))?;
    let catalog = MemoryCatalogProvider::new(
        "sail".to_string(),
        vec![Arc::from("default")].try_into()?,
        None,
    );
    let catalog_manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([(
            "sail".to_string(),
            Arc::new(catalog) as Arc<dyn CatalogProvider>,
        )]),
        default_catalog: "sail".to_string(),
        default_database: vec!["default".to_string()],
        global_temporary_database: vec!["global_temp".to_string()],
    })?;
    let plan_service = PlanService::new(Box::new(TestCatalogDisplay), Box::new(TestPlanFormatter));
    context
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(registry));
    context
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(catalog_manager));
    context
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(plan_service));
    Ok(context)
}

fn new_direct_operation(
    context: &SessionContext,
    config: &ServicePlanConfig,
    kernels: Arc<dyn FunctionKernels>,
) -> PlanningOperation {
    PlanningOperation::new(context, config, kernels)
}

async fn register_mem_table(
    context: &SessionContext,
    name: &str,
    batch: RecordBatch,
) -> TestResult {
    let schema = batch.schema();
    let provider: Arc<dyn TableProvider> =
        Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])?);
    let format_name = format!("mem_native_{name}");
    let data_source_registry = context.extension::<DataSourceRegistry>()?;
    data_source_registry.register_data_source(Arc::new(MemoryTestDataSource {
        name: format_name.clone(),
        provider,
    }))?;
    let columns = schema
        .fields()
        .iter()
        .map(|field| CreateTableColumnOptions {
            name: field.name().clone(),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
            metadata: field
                .metadata()
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        })
        .collect();
    let catalog_manager = context.extension::<CatalogManager>()?;
    catalog_manager
        .create_table(
            &[name.to_string()],
            CreateTableOptions {
                columns,
                comment: None,
                constraints: Vec::new(),
                location: None,
                format: format_name,
                partition_by: Vec::new(),
                sort_by: Vec::new(),
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::Create,
                properties: Vec::new(),
                is_external: false,
                is_write_precondition: false,
            },
        )
        .await?;
    Ok(())
}

fn add_int32_lit(graph: &mut PlanGraph, val: i32, origin: Origin) -> TestResult<ExpressionId> {
    let ty = pe(graph.add_data_type(GraphDataType::Int32))?;
    let vid = pe(graph.add_value(Value::Int32(val)))?;
    pe(graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: ty,
            value: Some(vid),
        }),
        origin,
    )))
}

fn add_bool_lit(graph: &mut PlanGraph, val: bool, origin: Origin) -> TestResult<ExpressionId> {
    let ty = pe(graph.add_data_type(GraphDataType::Boolean))?;
    let vid = pe(graph.add_value(Value::Boolean(val)))?;
    pe(graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: ty,
            value: Some(vid),
        }),
        origin,
    )))
}

fn add_string_lit(graph: &mut PlanGraph, val: &str, origin: Origin) -> TestResult<ExpressionId> {
    let ty = pe(graph.add_data_type(GraphDataType::Utf8))?;
    let sym = pe(graph.intern_symbol(val))?;
    let vid = pe(graph.add_value(Value::Utf8(sym)))?;
    pe(graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: ty,
            value: Some(vid),
        }),
        origin,
    )))
}

fn add_col(
    graph: &mut PlanGraph,
    qualifier: &[&str],
    name: &str,
    origin: Origin,
) -> TestResult<ExpressionId> {
    let mut q = Vec::with_capacity(qualifier.len());
    for s in qualifier {
        q.push(pe(graph.intern_symbol(s))?);
    }
    let n = pe(graph.intern_symbol(name))?;
    pe(graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: q,
            name: n,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        origin,
    )))
}

fn add_named_scan(graph: &mut PlanGraph, name: &[&str], origin: Origin) -> TestResult<RelationId> {
    let site = pe(graph.allocate_site_id())?;
    let mut syms = Vec::with_capacity(name.len());
    for part in name {
        syms.push(pe(graph.intern_symbol(part))?);
    }
    pe(graph.add_relation_detached(Relation::new(
        RelationKind::Scan(Scan {
            site,
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: syms,
                options: Vec::new(),
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
        }),
        origin,
    )))
}

fn add_range(graph: &mut PlanGraph, start: i64, end: i64, step: i64) -> TestResult<RelationId> {
    pe(graph.add_relation_detached(Relation::new(
        RelationKind::Range(Range {
            start,
            end,
            step,
            num_partitions: None,
        }),
        Origin::none(),
    )))
}

async fn collect_batches(
    stream: datafusion::execution::SendableRecordBatchStream,
) -> TestResult<Vec<RecordBatch>> {
    Ok(stream.try_collect().await?)
}

// ---------------------------------------------------------------------------
// 1. Repeatable spec boundary & strict crate dependency hierarchy check
// ---------------------------------------------------------------------------

fn collect_files_with_ext(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files_with_ext(&path, ext, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some(ext) {
            out.push(path);
        }
    }
}

/// Strips Rust line comments, nested block comments, normal/byte string literals, and raw string
/// literals across an entire source file while keeping token boundaries separated by whitespace.
fn strip_rust_comments_and_strings(source: &str) -> String {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;
    while i < len {
        // Line comment
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push('\n');
            continue;
        }
        // Nested block comment
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let mut depth = 1usize;
            i += 2;
            while i < len && depth > 0 {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < len && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        // Raw string literal: r"...", r#"..."#, br"...", br#"..."#, cr"..."
        let is_raw_prefix = (bytes[i] == b'r'
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')))
            || (i + 1 < len
                && (bytes[i] == b'b' || bytes[i] == b'c')
                && bytes[i + 1] == b'r'
                && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_')));
        if is_raw_prefix {
            let r_pos = if bytes[i] == b'r' { i } else { i + 1 };
            let mut j = r_pos + 1;
            let mut hashes = 0usize;
            while j < len && bytes[j] == b'#' {
                hashes += 1;
                j += 1;
            }
            if j < len && bytes[j] == b'"' {
                j += 1;
                while j < len {
                    if bytes[j] == b'"' {
                        let mut k = j + 1;
                        let mut matched = 0usize;
                        while matched < hashes && k < len && bytes[k] == b'#' {
                            matched += 1;
                            k += 1;
                        }
                        if matched == hashes {
                            j = k;
                            break;
                        }
                    }
                    j += 1;
                }
                out.push(' ');
                i = j;
                continue;
            }
        }
        // Normal or byte/c string literal
        if bytes[i] == b'"' {
            i += 1;
            while i < len {
                if bytes[i] == b'\\' {
                    i = (i + 2).min(len);
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(' ');
            continue;
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

/// Strips Lean line comments (`-- ...`) and nested block comments (`/- ... -/`).
fn strip_lean_comments(source: &str) -> String {
    let bytes = source.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0;
    while i < len {
        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            out.push('\n');
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'-' {
            let mut depth = 1usize;
            i += 2;
            while i < len && depth > 0 {
                if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'-' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            out.push(' ');
            continue;
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

fn contains_ident(haystack: &str, ident: &str) -> bool {
    let h = haystack.as_bytes();
    let n = ident.as_bytes();
    if n.is_empty() || h.len() < n.len() {
        return false;
    }
    let mut pos = 0;
    while pos + n.len() <= h.len() {
        if let Some(rel) = haystack[pos..].find(ident) {
            let start = pos + rel;
            let end = start + n.len();
            let before_ok =
                start == 0 || !(h[start - 1].is_ascii_alphanumeric() || h[start - 1] == b'_');
            let after_ok = end == h.len() || !(h[end].is_ascii_alphanumeric() || h[end] == b'_');
            if before_ok && after_ok {
                return true;
            }
            pos = start + 1;
        } else {
            break;
        }
    }
    false
}

/// Parses `Cargo.lock` into a map from package name to its direct dependency names.
fn parse_cargo_lock_graph(lock_text: &str) -> HashMap<String, Vec<String>> {
    let mut graph: HashMap<String, Vec<String>> = HashMap::new();
    let mut current_pkg: Option<String> = None;
    let mut in_deps = false;
    for raw_line in lock_text.lines() {
        let line = raw_line.trim();
        if line == "[[package]]" {
            current_pkg = None;
            in_deps = false;
            continue;
        }
        if let Some(rest) = line.strip_prefix("name = \"")
            && let Some(name) = rest.strip_suffix('"')
        {
            current_pkg = Some(name.to_string());
            graph.entry(name.to_string()).or_default();
            in_deps = false;
            continue;
        }
        if line == "dependencies = [" {
            in_deps = true;
            continue;
        }
        if in_deps {
            if line == "]" {
                in_deps = false;
                continue;
            }
            let dep_entry = line.trim_end_matches(',').trim_matches('"');
            let dep_name = dep_entry.split_whitespace().next().unwrap_or("");
            if !dep_name.is_empty()
                && let Some(pkg) = &current_pkg
            {
                graph
                    .entry(pkg.clone())
                    .or_default()
                    .push(dep_name.to_string());
            }
        }
    }
    graph
}

#[test]
fn unified_planner_spec_and_crate_hierarchy_boundary_check() -> TestResult {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .ok_or("missing workspace root")?
        .to_path_buf();

    let unified_crates = [
        "sail-plan-core",
        "sail-plan-analyzer",
        "sail-plan-optimizer",
        "sail-plan-engine",
        "sail-plan-function",
        "sail-plan-backend",
        "sail-plan-service",
    ];
    let migration_dir = workspace_root.join("crates/sail-plan-service/src/migration");
    let service_lib_rs = workspace_root.join("crates/sail-plan-service/src/lib.rs");

    // Construct forbidden tokens with `concat!` so this file itself can be scanned cleanly.
    let tok_sc_spec = concat!("sail_common", "::", "spec");
    let tok_colon_spec = concat!("::", "spec", "::");
    let tok_crate_mig = concat!("crate", "::", "migration");
    let tok_self_mig = concat!("self", "::", "migration");
    let tok_super_mig = concat!("super", "::", "migration");
    let tok_svc_mig = concat!("sail_plan_service", "::", "migration");
    let tok_sc = concat!("sail_", "common");
    let tok_spec = concat!("sp", "ec");
    let tok_mig = concat!("migr", "ation");

    let mut files_to_scan = Vec::new();
    for crate_name in unified_crates {
        let crate_dir = workspace_root.join("crates").join(crate_name);
        collect_files_with_ext(&crate_dir, "rs", &mut files_to_scan);
    }
    // Also cover the unified session facade, including any submodules, tests, fixtures, or
    // generated sources under `sail-session` whose path references `unified_planner`.
    let session_dir = workspace_root.join("crates/sail-session");
    let mut session_files = Vec::new();
    collect_files_with_ext(&session_dir, "rs", &mut session_files);
    for file in session_files {
        if file.to_string_lossy().contains("unified_planner") {
            files_to_scan.push(file);
        }
    }

    let mut violations = Vec::new();
    for file in files_to_scan {
        if file.starts_with(&migration_dir) {
            continue;
        }
        let content = std::fs::read_to_string(&file)?;
        let stripped = strip_rust_comments_and_strings(&content);
        let normalized = stripped.split_whitespace().collect::<Vec<_>>().join(" ");
        let compact: String = stripped.chars().filter(|c| !c.is_whitespace()).collect();
        let rel = file.strip_prefix(&workspace_root)?.display();

        // 1. Direct qualified paths and reverse calls into migration.
        if compact.contains(tok_sc_spec)
            || compact.contains(tok_colon_spec)
            || compact.contains(tok_crate_mig)
            || compact.contains(tok_self_mig)
            || compact.contains(tok_super_mig)
            || compact.contains(tok_svc_mig)
        {
            violations.push(format!("{rel}: forbidden spec or migration path reference"));
        }

        // 2. Multi-line statements: grouped imports, aliases, and re-exports.
        let mut sc_aliases: Vec<String> = Vec::new();
        for raw_stmt in normalized.split(';') {
            let stmt = raw_stmt.trim();
            let is_use_stmt = stmt.starts_with("use ")
                || stmt.starts_with("pub use ")
                || stmt.starts_with("pub(crate) use ")
                || stmt.starts_with("pub(super) use ");
            if is_use_stmt {
                // Catch `use sail_common::{ ..., spec, ... }` across lines.
                if contains_ident(stmt, tok_sc) && contains_ident(stmt, tok_spec) {
                    violations.push(format!("{rel}: grouped or aliased spec import: {stmt}"));
                }
                // Catch `use sail_common as <alias>`.
                let alias_prefix = format!("{tok_sc} as ");
                if let Some(idx) = stmt.find(&alias_prefix) {
                    let after = &stmt[idx + alias_prefix.len()..];
                    if let Some(alias) = after
                        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                        .next()
                        && !alias.is_empty()
                    {
                        sc_aliases.push(alias.to_string());
                    }
                }
                // Catch `use crate::{ ..., migration, ... }` and `pub use ... migration`.
                if contains_ident(stmt, tok_mig) {
                    violations.push(format!(
                        "{rel}: grouped or re-exported migration import: {stmt}"
                    ));
                }
            }
            // Catch `extern crate sail_common as <alias>`.
            if stmt.starts_with("extern crate ")
                && let Some(idx) = stmt.find(&format!("{tok_sc} as "))
            {
                let after = &stmt[idx + tok_sc.len() + 4..];
                if let Some(alias) = after
                    .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .next()
                    && !alias.is_empty()
                {
                    sc_aliases.push(alias.to_string());
                }
            }
            // Only `crates/sail-plan-service/src/lib.rs` may declare `pub mod migration;`.
            if file != service_lib_rs
                && (stmt == format!("mod {tok_mig}")
                    || stmt == format!("pub mod {tok_mig}")
                    || stmt == format!("pub(crate) mod {tok_mig}"))
            {
                violations.push(format!("{rel}: unexpected migration module declaration"));
            }
        }
        for alias in &sc_aliases {
            let alias_spec = format!("{alias}::{tok_spec}");
            if compact.contains(&alias_spec) {
                violations.push(format!("{rel}: aliased spec access via {alias_spec}"));
            }
        }
    }

    // 3. Generated Lean sources for unified planner scenarios must not reference Sail spec or
    //    `migration`.
    let lean_scenarios_dir = workspace_root.join("lean/scenarios");
    if let Ok(entries) = std::fs::read_dir(&lean_scenarios_dir) {
        for entry in entries.flatten() {
            let dir_name = entry.file_name();
            let dir_str = dir_name.to_string_lossy();
            if !dir_str.starts_with("plan-") {
                continue;
            }
            let mut lean_files = Vec::new();
            collect_files_with_ext(&entry.path(), "lean", &mut lean_files);
            for lean_file in lean_files {
                let content = std::fs::read_to_string(&lean_file)?;
                let stripped = strip_lean_comments(&content);
                let rel = lean_file.strip_prefix(&workspace_root)?.display();
                if stripped.contains(tok_sc) || contains_ident(&stripped, tok_mig) {
                    violations.push(format!(
                        "{rel}: generated Lean source references forbidden spec or migration symbol"
                    ));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Unified planner spec or reverse-migration boundary violations found:\n{}",
        violations.join("\n")
    );

    // 4. Verify strict crate dependency hierarchy (both direct manifests and full transitive
    //    closure in Cargo.lock) for the four portable crates.
    let portable_crates = [
        "sail-plan-core",
        "sail-plan-analyzer",
        "sail-plan-optimizer",
        "sail-plan-engine",
    ];
    let forbidden_deps = [
        "datafusion",
        "arrow",
        "tokio",
        "sail-spark-connect",
        "sail-common",
        "sail-catalog",
        "sail-plan-function",
        "sail-plan-backend",
        "sail-plan-service",
    ];
    for crate_name in portable_crates {
        let manifest = std::fs::read_to_string(
            workspace_root
                .join("crates")
                .join(crate_name)
                .join("Cargo.toml"),
        )?;
        let mut in_dep_section = false;
        for line in manifest.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('[') {
                in_dep_section = trimmed == "[dependencies]" || trimmed == "[dev-dependencies]";
                continue;
            }
            if !in_dep_section || trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some((dep_key, _)) = trimmed.split_once('=') {
                let dep = dep_key.trim();
                for forbidden in forbidden_deps {
                    assert!(
                        dep != forbidden && !dep.starts_with(&format!("{forbidden}-")),
                        "Portable crate {crate_name} must not depend on {forbidden} (line: {trimmed})"
                    );
                }
            }
        }
    }

    let lock_text = std::fs::read_to_string(workspace_root.join("Cargo.lock"))?;
    let dep_graph = parse_cargo_lock_graph(&lock_text);
    for crate_name in portable_crates {
        let mut visited: HashSet<String> = HashSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        queue.push_back(crate_name.to_string());
        visited.insert(crate_name.to_string());
        while let Some(pkg) = queue.pop_front() {
            if let Some(deps) = dep_graph.get(&pkg) {
                for dep in deps {
                    for forbidden in forbidden_deps {
                        assert!(
                            dep != forbidden && !dep.starts_with(&format!("{forbidden}-")),
                            "Portable crate {crate_name} has forbidden transitive dependency {dep} via {pkg}"
                        );
                    }
                    if visited.insert(dep.clone()) {
                        queue.push_back(dep.clone());
                    }
                }
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 2. Spec-independent interval and UDT metadata round trips
// ---------------------------------------------------------------------------

#[test]
fn direct_graph_interval_and_udt_metadata_round_trip_without_spec() -> TestResult {
    let interval_meta = HashMap::from([(
        SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
        "INTERVAL DAY TO SECOND".to_string(),
    )]);
    let udt_meta = HashMap::from([(
        SAIL_SPARK_UDT_METADATA_KEY.to_string(),
        r#"{"pyClass":"org.example.PointUDT","sqlType":"struct<x:double,y:double>"}"#.to_string(),
    )]);
    let original = Schema::new(vec![
        Field::new(
            "iv",
            DataType::Duration(arrow_schema::TimeUnit::Microsecond),
            true,
        )
        .with_metadata(interval_meta),
        Field::new(
            "pt",
            DataType::Struct(
                vec![
                    Field::new("x", DataType::Float64, false),
                    Field::new("y", DataType::Float64, false),
                ]
                .into(),
            ),
            true,
        )
        .with_metadata(udt_meta),
    ]);
    let mut symbols = SymbolTable::new();
    let mut data_types = Vec::new();
    let portable = schema_from_arrow(&mut symbols, &mut data_types, &original)?;
    let restored = schema_to_arrow(&symbols, &data_types, &portable)?;

    assert_eq!(
        restored
            .field(0)
            .metadata()
            .get(SAIL_SPARK_INTERVAL_METADATA_KEY)
            .map(String::as_str),
        Some("INTERVAL DAY TO SECOND")
    );
    assert_eq!(
        restored
            .field(1)
            .metadata()
            .get(SAIL_SPARK_UDT_METADATA_KEY)
            .map(String::as_str),
        Some(r#"{"pyClass":"org.example.PointUDT","sqlType":"struct<x:double,y:double>"}"#)
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// 3. Native commands constructed directly in PlanGraph (zero spec, zero adapter)
// ---------------------------------------------------------------------------

fn build_create_table_graph(
    plan_ctx: PlanContext,
    table_name: &str,
    loc: &str,
) -> TestResult<PlanGraph> {
    let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
    let site = pe(graph.allocate_site_id())?;
    let t_sym = pe(graph.intern_symbol(table_name))?;
    let id_sym = pe(graph.intern_symbol("id"))?;
    let int_ty = pe(graph.add_data_type(GraphDataType::Int32))?;
    let fmt_sym = pe(graph.intern_symbol("json"))?;
    let loc_sym = pe(graph.intern_symbol(loc))?;
    let def = TableDefinition {
        external: true,
        columns: vec![TableColumnDefinition {
            name: id_sym,
            data_type: int_ty,
            metadata: Metadata::empty(),
            nullable: false,
            comment: None,
            default_sql: None,
            generated_always_as: None,
            identity: None,
        }],
        comment: None,
        constraints: Vec::new(),
        location: Some(loc_sym),
        file_format: Some(TableFileFormat::General { format: fmt_sym }),
        row_format: None,
        partition_by: Vec::new(),
        sort_by: Vec::new(),
        bucket_by: None,
        cluster_by: None,
        options: Vec::new(),
        properties: Vec::new(),
    };
    let cmd = pe(graph.add_command(
        Command::new(
            CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                name: ObjectName::new(vec![t_sym]),
                definition: def,
                mode: GraphCreateTableMode::Create,
                contents: TableContents::Empty,
                allow_format_path_write: false,
                empty_result: false,
            })),
            Origin::none(),
        )
        .with_site(site),
    ))?;
    pe(graph.set_command_root(cmd))?;
    Ok(graph)
}

#[tokio::test]
async fn direct_graph_commands_without_spec_or_adapter() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let temp_dir = tempfile::tempdir()?;

    // Noop command
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let cmd = pe(graph.add_command(Command::new(CommandKind::Noop, Origin::none())))?;
        pe(graph.set_command_root(cmd))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert!(batches.iter().all(|b| b.num_rows() == 0));
    }

    // Session command (CurrentCatalog)
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Session(SessionCommand::CurrentCatalog),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected StringArray")?;
        assert_eq!(arr.value(0), "sail");
    }

    // ShowString wrapping a directly constructed Range relation
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 1, 4, 1)?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Display(DisplayCommand::ShowString(ShowString {
                input: range,
                num_rows: 10,
                truncate: 20,
                vertical: false,
            })),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        let text = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected StringArray")?
            .value(0);
        assert!(
            text.contains("|  1|") && text.contains("|  3|"),
            "unexpected show: {text}"
        );
    }

    // Catalog CreateTable: analyze, build, and EXPLAIN leave external state unchanged.
    // Executing the command mutates catalog state exactly once.
    let table_loc = temp_dir
        .path()
        .join("native_tbl")
        .to_string_lossy()
        .to_string();
    let manager = context.extension::<CatalogManager>()?;

    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let _schema = analyze_graph_schema(&mut op, graph).await?;
        assert!(
            manager
                .get_table(&["native_tbl".to_string()])
                .await
                .is_err()
        );
    }

    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Driver);
        if let PlanRoot::Command(cmd_id) = compiled.graph().root() {
            let cmd = compiled
                .graph()
                .command(cmd_id)
                .ok_or("missing root command")?;
            assert_eq!(
                cmd.effects.as_ready(),
                Some(&CommandEffects::catalog_only())
            );
        }
        let _built = build(&context, &compiled).await?;
        assert!(
            manager
                .get_table(&["native_tbl".to_string()])
                .await
                .is_err()
        );
    }

    // Nested CommandKind::Explain wrapping CreateTable: explains without creating the table.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let inner_cmd = match graph.root() {
            PlanRoot::Command(c) => c,
            PlanRoot::Relation(_) => return Err("expected command root".into()),
        };
        let explain_cmd = pe(graph.add_command(Command::new(
            CommandKind::Explain(Explain {
                target: PlanRoot::Command(inner_cmd),
                mode: ExplainMode::Simple,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(explain_cmd))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert!(!batches.is_empty());
        assert!(
            manager
                .get_table(&["native_tbl".to_string()])
                .await
                .is_err()
        );
    }

    // Execute CreateTable once: succeeds, and executing a second time fails.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let _ = collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
            .await?;
        assert!(manager.get_table(&["native_tbl".to_string()]).await.is_ok());

        let op2 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph2 = build_create_table_graph(op2.plan_context(), "native_tbl", &table_loc)?;
        let second = execute_graph_with_operation(op2, OriginMap::new(), graph2).await;
        let second_err = match second {
            Ok(stream) => collect_batches(stream).await.err().map(|e| e.to_string()),
            Err(e) => Some(e.to_string()),
        };
        assert!(
            second_err.is_some(),
            "executing CREATE TABLE twice must fail on second execution"
        );
    }

    // Native temporary view creation + query from view without spec
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 10, 13, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let view_sym = pe(graph.intern_symbol("native_v"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateTemporaryView(CreateTemporaryView {
                    input: range,
                    view: view_sym,
                    columns: None,
                    comment: None,
                    properties: Vec::new(),
                    if_not_exists: false,
                    is_global: false,
                    replace: true,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let _ = collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
            .await?;

        let op2 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut q = PlanGraph::from_empty(op2.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut q, &["native_v"], Origin::none())?;
        pe(q.set_relation_root(scan))?;
        let batches =
            collect_batches(execute_graph_with_operation(op2, OriginMap::new(), q).await?).await?;
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 3);
    }

    Ok(())
}

#[tokio::test]
async fn direct_graph_write_procedure_maintenance_and_row_commands_without_spec() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let temp_dir = tempfile::tempdir()?;

    let tbl_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )?;
    register_mem_table(&context, "native_tbl", tbl_batch).await?;

    // Native Write command with Path target: EXPLAIN writes nothing, execution writes once.
    {
        let write_path = temp_dir.path().join("native_write_out");
        let build_write_graph = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
            let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
            let range = add_range(&mut graph, 0, 5, 1)?;
            let site = pe(graph.allocate_site_id())?;
            let fmt_sym = pe(graph.intern_symbol("json"))?;
            let path_sym = pe(graph.intern_symbol(&write_path.to_string_lossy()))?;
            let cmd = pe(graph.add_command(
                Command::new(
                    CommandKind::Write(WriteCommand::Insert(Insert {
                        target: WriteTarget::Path(PathTarget {
                            location: Some(path_sym),
                            provider: Some(fmt_sym),
                            local: false,
                            file_format: None,
                            row_format: None,
                            is_directory_insert: false,
                        }),
                        input: WriteInput {
                            relation: range,
                            mapping: ColumnMapping::ByPosition,
                            options: WriteOptions {
                                provider: Some(fmt_sym),
                                ..WriteOptions::default()
                            },
                        },
                        mode: InsertMode::Append,
                        partition: PartitionSpec::default(),
                        existence: WriteExistencePolicy::ErrorIfExists,
                        is_sql_insert: false,
                        resolve_format_path: false,
                    })),
                    Origin::none(),
                )
                .with_site(site),
            ))?;
            pe(graph.set_command_root(cmd))?;
            Ok(graph)
        };

        let op_explain = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let g_explain = build_write_graph(op_explain.plan_context())?;
        let explain_text = explain_graph_with_operation(
            op_explain,
            OriginMap::new(),
            g_explain,
            ExplainMode::Simple,
        )
        .await?;
        assert!(!explain_text.is_empty());
        assert!(!write_path.exists(), "EXPLAIN must never write files");

        let op_exec = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let g_exec = build_write_graph(op_exec.plan_context())?;
        let _ =
            collect_batches(execute_graph_with_operation(op_exec, OriginMap::new(), g_exec).await?)
                .await?;
        assert!(write_path.exists(), "executing Write must create output");
    }

    // Write Insert with embedded expression (ReplaceWhere { condition })
    {
        let insert_loc = temp_dir.path().join("native_insert_tbl");
        context
            .extension::<CatalogManager>()?
            .create_table(
                &["native_insert_tbl".to_string()],
                CreateTableOptions {
                    columns: vec![CreateTableColumnOptions {
                        name: "id".to_string(),
                        data_type: DataType::Int64,
                        nullable: false,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        metadata: Default::default(),
                    }],
                    comment: None,
                    constraints: Vec::new(),
                    location: Some(insert_loc.to_string_lossy().to_string()),
                    format: "parquet".to_string(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: Vec::new(),
                    is_external: true,
                    is_write_precondition: false,
                },
            )
            .await?;
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 1, 3, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_insert_tbl"))?;
        let id_col = add_col(&mut graph, &[], "id", Origin::none())?;
        let lit_one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let cond = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::GreaterThan,
                left: id_col,
                right: lit_one,
            },
            Origin::none(),
        )))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Write(WriteCommand::Insert(Insert {
                    target: WriteTarget::Table(ObjectName::new(vec![tbl_sym])),
                    input: WriteInput {
                        relation: range,
                        mapping: ColumnMapping::ByPosition,
                        options: WriteOptions::default(),
                    },
                    mode: InsertMode::ReplaceWhere(ReplaceWhere {
                        condition: cond,
                        condition_source: None,
                    }),
                    partition: PartitionSpec::default(),
                    existence: WriteExistencePolicy::RequireExisting,
                    is_sql_insert: true,
                    resolve_format_path: false,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Worker);
    }

    // Procedure command constructed natively
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let proc_sym = pe(graph.intern_symbol("nonexistent_proc"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Procedure(ProcedureCommand::CallProcedure(CallProcedure {
                    procedure: ObjectName::new(vec![proc_sym]),
                    arguments: Vec::new(),
                    named_arguments: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected procedure error".into()),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("nonexistent_proc") || err.to_string().contains("procedure"),
            "unexpected procedure error: {err}"
        );
    }

    // RemoteCheckpoint compiles natively, while RefreshTable and UncacheTable preserve
    // unsupported-feature diagnostics cleanly.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let rel_sym = pe(graph.intern_symbol("ckpt_rel_1"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Session(SessionCommand::Checkpoint(Checkpoint {
                    input: range,
                    relation_id: rel_sym,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Worker);
    }
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_tbl"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Maintenance(MaintenanceCommand::RefreshTable(RefreshTable {
                    table: ObjectName::new(vec![tbl_sym]),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected REFRESH TABLE unsupported error".into()),
            Err(e) => e,
        };
        assert!(err.to_string().contains("REFRESH TABLE"), "got: {err}");
    }
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("missing_cache_tbl"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Cache(CacheCommand::Uncache(UncacheTable {
                    table: ObjectName::new(vec![tbl_sym]),
                    if_exists: true,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected UNCACHE TABLE unsupported error".into()),
            Err(e) => e,
        };
        assert!(err.to_string().contains("UNCACHE TABLE"), "got: {err}");
    }

    // Write Delete constructed directly without spec (fails cleanly before any side effect)
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_tbl"))?;
        let target_scan = add_named_scan(&mut graph, &["native_tbl"], Origin::none())?;
        let pred = add_bool_lit(&mut graph, true, Origin::none())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Write(WriteCommand::Delete(Delete {
                    target: TargetRelation {
                        name: ObjectName::new(vec![tbl_sym]),
                        alias: None,
                        relation: target_scan,
                    },
                    condition: Some(pred),
                    condition_source: None,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected write error on non-lakehouse table".into()),
            Err(e) => e,
        };
        assert!(
            !err.to_string().is_empty(),
            "native WriteCommand::Delete on non-lakehouse target must fail cleanly"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 4. Callable planning boundaries: analyze + optimize + build vs compile
// ---------------------------------------------------------------------------

#[tokio::test]
async fn callable_boundaries_analyze_optimize_build_match_compile() -> TestResult {
    let context = create_test_context()?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("s", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![-5, 2, -9])),
            Arc::new(StringArray::from(vec!["AlPha", "BeTa", "GaMma"])),
        ],
    )?;
    register_mem_table(&context, "items", batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_query = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let scan = add_named_scan(&mut graph, &["items"], Origin::none())?;
        let x_col = add_col(&mut graph, &[], "x", Origin::none())?;
        let s_col = add_col(&mut graph, &[], "s", Origin::none())?;
        let abs_sym = pe(graph.intern_symbol("abs"))?;
        let abs_call = pe(graph.add_named_call(
            vec![abs_sym],
            vec![CallArgument {
                name: None,
                expression: x_col,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let lower_sym = pe(graph.intern_symbol("lower"))?;
        let lower_call = pe(graph.add_named_call(
            vec![lower_sym],
            vec![CallArgument {
                name: None,
                expression: s_col,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let a_sym = pe(graph.intern_symbol("ax"))?;
        let b_sym = pe(graph.intern_symbol("ls"))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: scan,
                items: vec![
                    SelectItem::Expression {
                        expression: abs_call,
                        alias: Some(a_sym),
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: lower_call,
                        alias: Some(b_sym),
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        Ok(graph)
    };

    // Path A: explicit analyze -> optimize -> build
    let mut op_a = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut origins_a = OriginMap::new();
    let mut metrics_a = PlanningMetrics::default();
    let g_a = build_query(op_a.plan_context())?;
    let analyzed =
        analyze_with_origins_and_metrics(&mut op_a, &mut origins_a, g_a, &mut metrics_a).await?;
    let analyze_source_reqs = metrics_a.source_requests;
    let analyze_bind_reqs = metrics_a.function_bind_requests;
    let compiled_a =
        optimize_with_origins_and_metrics(op_a, origins_a, analyzed, &mut metrics_a).await?;
    assert_eq!(metrics_a.source_requests, analyze_source_reqs);
    assert_eq!(metrics_a.function_bind_requests, analyze_bind_reqs);
    let built_a = build(&context, &compiled_a).await?;
    let rows_a = collect_batches(execute_built_plan(&context, built_a).await?).await?;

    // Path B: convenience compile -> build
    let op_b = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut metrics_b = PlanningMetrics::default();
    let g_b = build_query(op_b.plan_context())?;
    let compiled_b =
        compile_graph_with_operation_metrics(op_b, OriginMap::new(), g_b, &mut metrics_b).await?;
    let built_b = build(&context, &compiled_b).await?;
    let rows_b = collect_batches(execute_built_plan(&context, built_b).await?).await?;

    assert_eq!(metrics_a, metrics_b);
    assert_eq!(compiled_a.output_schema(), compiled_b.output_schema());
    assert_eq!(rows_a, rows_b);

    // Path C: disabled observation creates zero snapshots and identical metrics
    let rendered_flag = Arc::new(AtomicBool::new(false));
    let rendered_flag_cb = Arc::clone(&rendered_flag);
    let op_c = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let g_c = build_query(op_c.plan_context())?;
    let observed_off = compile_observed_with_operation(
        op_c,
        OriginMap::new(),
        g_c,
        ExplainObservationOptions {
            capture_input: false,
            capture_analyzed: false,
            record_steps: false,
        },
        move |_| {
            rendered_flag_cb.store(true, Ordering::SeqCst);
            String::new()
        },
    )
    .await?;
    assert!(
        !rendered_flag.load(Ordering::SeqCst),
        "disabled observation must never invoke snapshot renderer"
    );
    assert!(observed_off.steps.is_empty());
    assert_eq!(observed_off.metrics, metrics_b);

    // Path D: enabled observation yields equal metrics and non-empty steps
    let op_d = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let g_d = build_query(op_d.plan_context())?;
    let observed_on = compile_observed_with_operation(
        op_d,
        OriginMap::new(),
        g_d,
        ExplainObservationOptions {
            capture_input: false,
            capture_analyzed: true,
            record_steps: true,
        },
        |g| format!("nodes={}", g.relations().len()),
    )
    .await?;
    assert!(!observed_on.steps.is_empty());
    assert_eq!(observed_on.metrics, metrics_b);

    Ok(())
}

// ---------------------------------------------------------------------------
// 5. Explicit safety declaration for plan-time evaluation
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct CountingUdf {
    name: String,
    signature: Signature,
    counter: Arc<AtomicUsize>,
    multiplier: i32,
}

impl PartialEq for CountingUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.multiplier == other.multiplier
    }
}

impl Eq for CountingUdf {}

impl std::hash::Hash for CountingUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.multiplier.hash(state);
    }
}

impl CountingUdf {
    fn new(name: &str, volatility: Volatility, counter: Arc<AtomicUsize>, multiplier: i32) -> Self {
        Self {
            name: name.to_string(),
            signature: Signature::exact(vec![DataType::Int32], volatility),
            counter,
            multiplier,
        }
    }
}

impl ScalarUDFImpl for CountingUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(
        &self,
        args: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<ColumnarValue> {
        self.counter.fetch_add(1, Ordering::SeqCst);
        match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::Int32(v)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Int32(v.map(|n| n * self.multiplier)),
            )),
            ColumnarValue::Array(arr) => {
                let Some(ints) = arr.as_any().downcast_ref::<Int32Array>() else {
                    return plan_err!("expected Int32Array");
                };
                let out: Int32Array = ints
                    .iter()
                    .map(|v| v.map(|n| n * self.multiplier))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            _ => plan_err!("unsupported CountingUdf argument"),
        }
    }
}

#[tokio::test]
async fn plan_time_evaluation_safety_counting_udf_and_lazy_branches() -> TestResult {
    let context = create_test_context()?;
    let counter = Arc::new(AtomicUsize::new(0));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "counting_det",
        Volatility::Immutable,
        Arc::clone(&counter),
        10,
    )));

    let config = ServicePlanConfig {
        ansi_mode: true,
        ..ServicePlanConfig::default()
    };
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_udf_query = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let lit = add_int32_lit(&mut graph, 7, Origin::none())?;
        let fn_sym = pe(graph.intern_symbol("counting_det"))?;
        let call = pe(graph.add_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: lit,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        Ok(graph)
    };

    // Schema analysis: zero invocations.
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_udf_query(op.plan_context())?;
        let schema = analyze_graph_schema(&mut op, graph).await?;
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // EXPLAIN: zero invocations.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_udf_query(op.plan_context())?;
        let _ = explain_graph_with_operation(op, OriginMap::new(), graph, ExplainMode::Extended)
            .await?;
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // Execution: invoked during execution and returns 70.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_udf_query(op.plan_context())?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert!(counter.load(Ordering::SeqCst) >= 1);
        let val = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?
            .value(0);
        assert_eq!(val, 70);
    }

    // Lazy branch in ANSI mode: `CASE WHEN true THEN 42 ELSE 1 / 0 END` must succeed without
    // eagerly evaluating the unreachable `1 / 0` branch.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let cond = add_bool_lit(&mut graph, true, Origin::none())?;
        let then_val = add_int32_lit(&mut graph, 42, Origin::none())?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let zero = add_int32_lit(&mut graph, 0, Origin::none())?;
        let div_zero = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Divide,
                left: one,
                right: zero,
            },
            Origin::none(),
        )))?;
        let case_expr = pe(graph.add_expression(Expression::new(
            ExpressionKind::Case(CaseExpression {
                operand: None,
                when_then: vec![(cond, then_val)],
                else_expression: Some(div_zero),
            }),
            Origin::none(),
        )))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: case_expr,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert_eq!(batches[0].num_rows(), 1);
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 6. Typed resource registration, pinned leases, interleaved sessions & epoch 0
// ---------------------------------------------------------------------------

#[tokio::test]
async fn typed_resources_pinned_functions_interleaved_sessions_and_epoch_zero() -> TestResult {
    let session_a = create_test_context()?;
    let session_b = create_test_context()?;
    let counter_a1 = Arc::new(AtomicUsize::new(0));
    let counter_a2 = Arc::new(AtomicUsize::new(0));
    let counter_b = Arc::new(AtomicUsize::new(0));

    session_a.register_udf(ScalarUDF::from(CountingUdf::new(
        "shared_fn",
        Volatility::Immutable,
        Arc::clone(&counter_a1),
        2,
    )));
    session_b.register_udf(ScalarUDF::from(CountingUdf::new(
        "shared_fn",
        Volatility::Immutable,
        Arc::clone(&counter_b),
        100,
    )));

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_call = |plan_ctx: PlanContext, arg: i32| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let lit = add_int32_lit(&mut graph, arg, Origin::none())?;
        let sym = pe(graph.intern_symbol("shared_fn"))?;
        let call = pe(graph.add_named_call(
            vec![sym],
            vec![CallArgument {
                name: None,
                expression: lit,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        Ok(graph)
    };

    // Analyze in session_a (pins v1: multiplier = 2).
    let mut op_a = new_direct_operation(&session_a, &config, Arc::clone(&kernels));
    let g_a = build_call(op_a.plan_context(), 5)?;
    let analyzed_a = analyze(&mut op_a, g_a).await?;

    // Re-register `shared_fn` in session_a with multiplier = 999 while operation A is mid-flight.
    session_a.register_udf(ScalarUDF::from(CountingUdf::new(
        "shared_fn",
        Volatility::Immutable,
        Arc::clone(&counter_a2),
        999,
    )));

    // Compile and execute interleaved session_b (multiplier = 100).
    let op_b = new_direct_operation(&session_b, &config, Arc::clone(&kernels));
    let g_b = build_call(op_b.plan_context(), 5)?;
    let compiled_b = compile(op_b, g_b).await?;
    let built_b = build(&session_b, &compiled_b).await?;
    let rows_b = collect_batches(execute_built_plan(&session_b, built_b).await?).await?;
    assert_eq!(
        rows_b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?
            .value(0),
        500
    );

    // Finish operation A: must still execute the pinned v1 implementation (5 * 2 = 10).
    let compiled_a = optimize(op_a, analyzed_a).await?;
    let built_a = build(&session_a, &compiled_a).await?;
    let rows_a = collect_batches(execute_built_plan(&session_a, built_a).await?).await?;
    assert_eq!(
        rows_a[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?
            .value(0),
        10
    );
    assert_eq!(counter_a2.load(Ordering::SeqCst), 0);

    // Foreign lease rejection: validating graph B against lease A must fail.
    assert!(
        compiled_a
            .lease()
            .validate_provenance(compiled_b.graph())
            .is_err(),
        "foreign ExecutionLease must be rejected"
    );

    // Preserve epoch zero (`0`) in EvaluationContext.
    let eval_ctx_zero = EvaluationContext {
        operation_id: 777,
        operation_timestamp_microseconds: 0,
        session_timezone: "UTC".to_string(),
        default_catalog: Some("sail".to_string()),
        default_database: Some(vec!["default".to_string()]),
        session_user_id: "epoch_tester".to_string(),
    };
    let op_zero = PlanningOperation::with_snapshot(
        &session_a,
        &config,
        Arc::clone(&kernels),
        eval_ctx_zero,
        CatalogLookupState::new(),
        None,
    );
    assert_eq!(op_zero.eval_context.operation_timestamp_microseconds, 0);
    assert_eq!(
        op_zero
            .plan_context()
            .semantic
            .operation_timestamp_microseconds,
        0
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// 7. Structured portable diagnostics preserving origin & nested scope
// ---------------------------------------------------------------------------

#[tokio::test]
async fn structured_portable_diagnostics_preserve_origin_and_nested_scope() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Unresolved column with explicit Origin in OriginMap
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut origins = OriginMap::new();
        let bad_origin = origins.record_detailed(
            "line 3, col 12",
            Some(42),
            Some("missing_col".to_string()),
            vec!["view:inner_v".to_string()],
        );
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let bad_col = add_col(&mut graph, &[], "missing_col", bad_origin)?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: bad_col,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;

        let err = match compile_graph_with_operation(op, origins, graph).await {
            Ok(_) => return Err("expected unresolved column error".into()),
            Err(e) => e,
        };
        let diag = err.diagnostic().ok_or("expected structured diagnostic")?;
        assert_eq!(diag.code, "UNRESOLVED_COLUMN");
        assert_eq!(diag.origin, bad_origin);
        assert_eq!(diag.location.as_deref(), Some("line 3, col 12"));
        assert_eq!(diag.plan_id, Some(42));
        assert!(diag.scope_stack.iter().any(|s| s == "view:inner_v"));
        let rendered = diag.render_spark_message();
        assert!(rendered.contains("[UNRESOLVED_COLUMN]"), "got: {rendered}");
        assert!(rendered.contains("line 3, col 12"), "got: {rendered}");
        assert!(rendered.contains("view:inner_v"), "got: {rendered}");
    }

    // Unresolved function binding failure preserving Origin, identifier, and Spark rendering
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut origins = OriginMap::new();
        let fn_origin = origins.record("line 7, col 5", Some(99));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let arg = add_int32_lit(&mut graph, 1, Origin::none())?;
        let fn_sym = pe(graph.intern_symbol("no_such_func_xyz"))?;
        let call = pe(graph.add_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: arg,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            fn_origin,
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;

        let err = match compile_graph_with_operation(op, origins, graph).await {
            Ok(_) => return Err("expected unresolved function error".into()),
            Err(e) => e,
        };
        let diag = err.diagnostic().ok_or("expected structured diagnostic")?;
        assert_eq!(diag.code, "UNRESOLVED_ROUTINE");
        assert_eq!(diag.origin, fn_origin);
        assert_eq!(diag.identifier.as_deref(), Some("no_such_func_xyz"));
        assert_eq!(diag.location.as_deref(), Some("line 7, col 5"));
        let rendered = diag.render_spark_message();
        assert!(rendered.contains("[UNRESOLVED_ROUTINE]"), "got: {rendered}");
        assert!(rendered.contains("no_such_func_xyz"), "got: {rendered}");
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 8. Identity independent of storage, shared traversal, compaction & fragments
// ---------------------------------------------------------------------------

#[tokio::test]
async fn identity_traversal_self_join_and_fragment_validation() -> TestResult {
    let context = create_test_context()?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    register_mem_table(&context, "nodes", batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Self-join with aliased left/right scans of the same table.
    let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let left_scan = add_named_scan(&mut graph, &["nodes"], Origin::none())?;
    let right_scan = add_named_scan(&mut graph, &["nodes"], Origin::none())?;
    let l_sym = pe(graph.intern_symbol("l"))?;
    let r_sym = pe(graph.intern_symbol("r"))?;
    let left = pe(graph.add_relation_detached(Relation::new(
        RelationKind::SubqueryAlias(SubqueryAlias {
            input: left_scan,
            alias: l_sym,
            qualifier: Vec::new(),
            columns: Vec::new(),
        }),
        Origin::none(),
    )))?;
    let right = pe(graph.add_relation_detached(Relation::new(
        RelationKind::SubqueryAlias(SubqueryAlias {
            input: right_scan,
            alias: r_sym,
            qualifier: Vec::new(),
            columns: Vec::new(),
        }),
        Origin::none(),
    )))?;
    let l_id = add_col(&mut graph, &["l"], "id", Origin::none())?;
    let r_id = add_col(&mut graph, &["r"], "id", Origin::none())?;
    let join_cond = pe(graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: l_id,
            right: r_id,
        },
        Origin::none(),
    )))?;
    let join = pe(graph.add_relation_detached(Relation::new(
        RelationKind::Join(Join {
            left,
            right,
            kind: JoinKind::Inner,
            condition: Deferred::Pending(JoinCriteriaSyntax::On(join_cond)),
            join_data_type: None,
            strategy: Deferred::pending(),
        }),
        Origin::none(),
    )))?;
    let out_l = add_col(&mut graph, &["l"], "id", Origin::none())?;
    let out_r = add_col(&mut graph, &["r"], "id", Origin::none())?;
    let al = pe(graph.intern_symbol("left_id"))?;
    let ar = pe(graph.intern_symbol("right_id"))?;
    let proj = pe(graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: join,
            items: vec![
                SelectItem::Expression {
                    expression: out_l,
                    alias: Some(al),
                    metadata: None,
                },
                SelectItem::Expression {
                    expression: out_r,
                    alias: Some(ar),
                    metadata: None,
                },
            ],
        }),
        Origin::none(),
    )))?;
    pe(graph.set_relation_root(proj))?;

    // Unreachable dead scan must be pruned by compaction and omitted from reachable resources.
    let _dead_scan = add_named_scan(&mut graph, &["nonexistent_dead_table"], Origin::none())?;

    let compiled = compile(op, graph).await?;
    let reachable = collect_reachable_resources(compiled.graph())?;
    assert_eq!(reachable.sources.len(), 1);
    let built = build(&context, &compiled).await?;
    let rows = collect_batches(execute_built_plan(&context, built).await?).await?;
    let total_rows: usize = rows.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 2);

    // Malformed external graph with dangling expression reference is rejected immediately.
    let mut malformed = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let r = add_range(&mut malformed, 0, 1, 1)?;
    let err = match malformed.add_relation_detached(Relation::new(
        RelationKind::Filter(Filter {
            input: r,
            predicate: ExpressionId(9999),
        }),
        Origin::none(),
    )) {
        Ok(_) => return Err("expected InvalidIndex for dangling ExpressionId".into()),
        Err(e) => e,
    };
    assert_eq!(err.code(), "INVALID_PLAN_INDEX");

    // Observable engine schedule emits explicit steps on a valid graph.
    let empty_graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let mut progress = start_observable(ScheduleMode::Analyze, empty_graph);
    let mut steps = 0usize;
    while let PlanningProgress::Advanced { state, .. } = progress {
        steps += 1;
        progress = advance(state);
    }
    assert!(steps > 0);

    Ok(())
}

// ---------------------------------------------------------------------------
// 9. Deterministic planning across varied registration order
// ---------------------------------------------------------------------------

#[tokio::test]
async fn deterministic_planning_across_registration_order() -> TestResult {
    let make_context = |reverse_order: bool| async move {
        let ctx = create_test_context()?;
        let t1 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )?;
        let t2 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![2, 3, 4]))],
        )?;
        if reverse_order {
            register_mem_table(&ctx, "t2", t2).await?;
            register_mem_table(&ctx, "t1", t1).await?;
        } else {
            register_mem_table(&ctx, "t1", t1).await?;
            register_mem_table(&ctx, "t2", t2).await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(ctx)
    };

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let run_once = |ctx: SessionContext| {
        let config = config.clone();
        let kernels = Arc::clone(&kernels);
        async move {
            let op = new_direct_operation(&ctx, &config, kernels);
            let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
            let s1 = add_named_scan(&mut graph, &["t1"], Origin::none())?;
            let s2 = add_named_scan(&mut graph, &["t2"], Origin::none())?;
            let a1 = pe(graph.intern_symbol("a"))?;
            let a2 = pe(graph.intern_symbol("b"))?;
            let l = pe(graph.add_relation_detached(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: s1,
                    alias: a1,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                Origin::none(),
            )))?;
            let r = pe(graph.add_relation_detached(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: s2,
                    alias: a2,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                Origin::none(),
            )))?;
            let lk = add_col(&mut graph, &["a"], "k", Origin::none())?;
            let rk = add_col(&mut graph, &["b"], "k", Origin::none())?;
            let eq = pe(graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Equal,
                    left: lk,
                    right: rk,
                },
                Origin::none(),
            )))?;
            let j = pe(graph.add_relation_detached(Relation::new(
                RelationKind::Join(Join {
                    left: l,
                    right: r,
                    kind: JoinKind::Inner,
                    condition: Deferred::Pending(JoinCriteriaSyntax::On(eq)),
                    join_data_type: None,
                    strategy: Deferred::pending(),
                }),
                Origin::none(),
            )))?;
            pe(graph.set_relation_root(j))?;
            let compiled = compile(op, graph).await?;
            let schema = Arc::clone(compiled.output_schema());
            let placement = compiled.graph().root_placement();
            let built = build(&ctx, &compiled).await?;
            let batches = collect_batches(execute_built_plan(&ctx, built).await?).await?;
            let mut vals = Vec::new();
            for b in &batches {
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array")?;
                vals.extend(col.iter().flatten());
            }
            vals.sort();
            Ok::<_, Box<dyn std::error::Error>>((schema, placement, vals))
        }
    };

    let (schema_a, placement_a, vals_a) = run_once(make_context(false).await?).await?;
    let (schema_b, placement_b, vals_b) = run_once(make_context(true).await?).await?;
    assert_eq!(schema_a, schema_b);
    assert_eq!(placement_a, placement_b);
    assert_eq!(vals_a, vals_b);
    assert_eq!(vals_a, vec![2, 3]);

    Ok(())
}

// ---------------------------------------------------------------------------
// 10. Callable boundaries on native CommandKind::Explain
// ---------------------------------------------------------------------------

#[tokio::test]
async fn callable_boundaries_handle_explain_consistently() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_explain_create_db = |plan_ctx: PlanContext, db_name: &str| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let db_sym = pe(graph.intern_symbol(db_name))?;
        let site = pe(graph.allocate_site_id())?;
        let inner_cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateDatabase(CreateDatabase {
                    database: ObjectName::new(vec![db_sym]),
                    if_not_exists: false,
                    comment: None,
                    location: None,
                    properties: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        let explain_cmd = pe(graph.add_command(Command::new(
            CommandKind::Explain(Explain {
                mode: ExplainMode::Simple,
                target: PlanRoot::Command(inner_cmd),
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(explain_cmd))?;
        Ok(graph)
    };

    // Path A: explicit `analyze` -> `optimize` -> `build` -> execute.
    let mut op_a = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let g_a = build_explain_create_db(op_a.plan_context(), "never_created_explain_db")?;
    let analyzed_a = analyze(&mut op_a, g_a).await?;
    let compiled_a = optimize(op_a, analyzed_a).await?;
    assert_eq!(compiled_a.output_schema().fields().len(), 1);
    assert_eq!(compiled_a.output_schema().field(0).name(), "plan");
    assert!(!compiled_a.output_schema().field(0).is_nullable());
    let built_a = build(&context, &compiled_a).await?;
    assert_eq!(built_a.placement, TaskPlacement::Driver);
    let rows_a = collect_batches(execute_built_plan(&context, built_a).await?).await?;
    let text_a = rows_a[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0)
        .to_string();
    assert!(text_a.contains("Execution Plan"), "got: {text_a}");

    // Path B: convenience `compile` -> `build` -> execute.
    let op_b = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let g_b = build_explain_create_db(op_b.plan_context(), "never_created_explain_db")?;
    let compiled_b = compile(op_b, g_b).await?;
    assert_eq!(compiled_a.output_schema(), compiled_b.output_schema());
    let built_b = build(&context, &compiled_b).await?;
    assert_eq!(built_b.placement, TaskPlacement::Driver);
    let rows_b = collect_batches(execute_built_plan(&context, built_b).await?).await?;
    let text_b = rows_b[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0)
        .to_string();
    assert_eq!(text_a, text_b);

    // Neither path created the database.
    let manager = context.extension::<CatalogManager>()?;
    assert!(
        manager
            .get_database(&["never_created_explain_db"])
            .await
            .is_err(),
        "EXPLAIN through analyze/optimize/compile/build must leave catalog unchanged"
    );

    Ok(())
}

// ---------------------------------------------------------------------------
// 11. Procedures with embedded expressions, mutating session commands & write visibility
// ---------------------------------------------------------------------------

#[tokio::test]
async fn procedure_with_embedded_expressions_and_mutating_session_command() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. ProcedureCommand::CallProcedure with embedded scalar expressions.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let proc_sym = pe(graph.intern_symbol("unknown_native_proc"))?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let two = add_int32_lit(&mut graph, 2, Origin::none())?;
        let sum_expr = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Add,
                left: one,
                right: two,
            },
            Origin::none(),
        )))?;
        let arg_name = pe(graph.intern_symbol("limit_rows"))?;
        let named_val = add_int32_lit(&mut graph, 5, Origin::none())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Procedure(ProcedureCommand::CallProcedure(CallProcedure {
                    procedure: ObjectName::new(vec![proc_sym]),
                    arguments: vec![sum_expr],
                    named_arguments: vec![(arg_name, named_val)],
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = compile(op, graph).await;
        assert!(
            err.is_err(),
            "unregistered CallProcedure with embedded expressions must report explicit error"
        );
    }

    // 2. ProcedureCommand::CallTableProcedure with embedded named expression argument.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let fmt = pe(graph.intern_symbol("delta"))?;
        let proc_sym = pe(graph.intern_symbol("vacuum"))?;
        let tbl = pe(graph.intern_symbol("missing_lake_tbl"))?;
        let arg_k = pe(graph.intern_symbol("retention_hours"))?;
        let arg_v = add_int32_lit(&mut graph, 168, Origin::none())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Procedure(ProcedureCommand::CallTableProcedure(CallTableProcedure {
                    format: fmt,
                    procedure: proc_sym,
                    target: ProcedureTarget::Table(ObjectName::new(vec![tbl])),
                    arguments: vec![(arg_k, arg_v)],
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = compile(op, graph).await;
        assert!(
            err.is_err(),
            "CallTableProcedure on missing target must fail cleanly without mutating state"
        );
    }

    // 3. Mutating SessionCommand::SetCurrentDatabase: analyze, build, and EXPLAIN leave
    //    session default database unchanged. Executing applies the mutation once.
    {
        // Create target database first.
        let op_create = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut create_g = PlanGraph::from_empty(op_create.plan_context(), false, Origin::none());
        let db_sym = pe(create_g.intern_symbol("analytics_db"))?;
        let site = pe(create_g.allocate_site_id())?;
        let cmd = pe(create_g.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateDatabase(CreateDatabase {
                    database: ObjectName::new(vec![db_sym]),
                    if_not_exists: true,
                    comment: None,
                    location: None,
                    properties: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(create_g.set_command_root(cmd))?;
        let _ = collect_batches(
            execute_graph_with_operation(op_create, OriginMap::new(), create_g).await?,
        )
        .await?;

        let build_set_db = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
            let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
            let db_sym = pe(graph.intern_symbol("analytics_db"))?;
            let site = pe(graph.allocate_site_id())?;
            let cmd = pe(graph.add_command(
                Command::new(
                    CommandKind::Session(SessionCommand::SetCurrentDatabase(SetCurrentDatabase {
                        database: ObjectName::new(vec![db_sym]),
                    })),
                    Origin::none(),
                )
                .with_site(site),
            ))?;
            pe(graph.set_command_root(cmd))?;
            Ok(graph)
        };

        let manager = context.extension::<CatalogManager>()?;
        let initial_db = manager.default_database()?;

        // Analysis does not mutate current database.
        let mut op_analyze = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let set_db_graph = build_set_db(op_analyze.plan_context())?;
        let _ = analyze_graph_schema(&mut op_analyze, set_db_graph).await?;
        assert_eq!(manager.default_database()?, initial_db);

        // EXPLAIN does not mutate current database.
        let op_explain = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let explain_graph = build_set_db(op_explain.plan_context())?;
        let _ = explain_graph_with_operation(
            op_explain,
            OriginMap::new(),
            explain_graph,
            ExplainMode::Extended,
        )
        .await?;
        assert_eq!(manager.default_database()?, initial_db);

        // Compile + build does not mutate current database before execution.
        let op_exec = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let exec_graph = build_set_db(op_exec.plan_context())?;
        let compiled = compile(op_exec, exec_graph).await?;
        assert_eq!(compiled.plan.root_placement(), TaskPlacement::Driver);
        let built = build(&context, &compiled).await?;
        assert_eq!(manager.default_database()?, initial_db);

        // Executing applies the session mutation.
        let _ = collect_batches(execute_built_plan(&context, built).await?).await?;
        assert_eq!(manager.default_database()?, &["analytics_db"][..]);
    }

    Ok(())
}

#[tokio::test]
async fn write_update_and_merge_visibility_scope_checks() -> TestResult {
    let context = create_test_context()?;
    let target_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("t_val", DataType::Int32, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![10, 20])),
        ],
    )?;
    register_mem_table(&context, "write_target", target_batch).await?;
    let source_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("s_val", DataType::Int32, true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 3])),
            Arc::new(Int32Array::from(vec![100, 300])),
        ],
    )?;
    register_mem_table(&context, "write_source", source_batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. WriteCommand::Update referencing an unknown target column in SET must fail during
    //    analysis before any storage execution.
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let target_scan = add_named_scan(&mut graph, &["write_target"], Origin::none())?;
        let tbl_sym = pe(graph.intern_symbol("write_target"))?;
        let bad_col_sym = pe(graph.intern_symbol("nonexistent_col"))?;
        let rhs = add_int32_lit(&mut graph, 99, Origin::none())?;
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Write(WriteCommand::Update(Update {
                    target: TargetRelation {
                        name: ObjectName::new(vec![tbl_sym]),
                        alias: None,
                        relation: target_scan,
                    },
                    condition: None,
                    condition_source: None,
                    assignments: vec![Assignment {
                        column: ColumnPath::new(vec![bad_col_sym]),
                        value: rhs,
                    }],
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        assert!(
            analyze(&mut op, graph).await.is_err(),
            "native UPDATE with invalid target column must fail during analysis"
        );
    }

    // 2. WriteCommand::Merge where NOT MATCHED BY TARGET INSERT references a target-only
    //    column (`t_val`) must be rejected by visibility scoping during analysis.
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let target_scan = add_named_scan(&mut graph, &["write_target"], Origin::none())?;
        let source_scan = add_named_scan(&mut graph, &["write_source"], Origin::none())?;
        let tbl_sym = pe(graph.intern_symbol("write_target"))?;
        let t_alias = pe(graph.intern_symbol("t"))?;
        let s_alias = pe(graph.intern_symbol("s"))?;
        let t_id = add_col(&mut graph, &["t"], "id", Origin::none())?;
        let s_id = add_col(&mut graph, &["s"], "id", Origin::none())?;
        let match_cond = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: t_id,
                right: s_id,
            },
            Origin::none(),
        )))?;
        let id_sym = pe(graph.intern_symbol("id"))?;
        let t_val_sym = pe(graph.intern_symbol("t_val"))?;
        let ins_id = add_col(&mut graph, &["s"], "id", Origin::none())?;
        // Illegal in NOT MATCHED BY TARGET: target-only column `t.t_val`.
        let illegal_t_val = add_col(&mut graph, &["t"], "t_val", Origin::none())?;
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Write(WriteCommand::Merge(Merge {
                    target: TargetRelation {
                        name: ObjectName::new(vec![tbl_sym]),
                        alias: Some(t_alias),
                        relation: target_scan,
                    },
                    source: source_scan,
                    source_alias: Some(s_alias),
                    condition: match_cond,
                    condition_source: None,
                    clauses: vec![MergeClause {
                        kind: MergeClauseKind::NotMatchedByTarget,
                        condition: None,
                        condition_source: None,
                        action: MergeActionKind::InsertColumns {
                            columns: vec![
                                ColumnPath::new(vec![id_sym]),
                                ColumnPath::new(vec![t_val_sym]),
                            ],
                            values: vec![ins_id, illegal_t_val],
                        },
                    }],
                    schema_evolution: false,
                    target_schema_binding: None,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        assert!(
            analyze(&mut op, graph).await.is_err(),
            "native MERGE unmatched insert referencing target-only column must fail visibility check"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 12. Plan-time evaluation: lazy AND/OR, volatile child & constant-arg safety
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lazy_boolean_short_circuit_volatile_child_and_constant_arg_safety() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig {
        ansi_mode: true,
        ..ServicePlanConfig::default()
    };
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Lazy `false AND (1 / 0 = 0)` and `true OR (1 / 0 = 0)` under ANSI mode must not trap.
    for (op_kind, lhs_bool, expected) in [
        (BinaryOperator::And, false, false),
        (BinaryOperator::Or, true, true),
    ] {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let lhs = add_bool_lit(&mut graph, lhs_bool, Origin::none())?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let zero = add_int32_lit(&mut graph, 0, Origin::none())?;
        let div_zero = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Divide,
                left: one,
                right: zero,
            },
            Origin::none(),
        )))?;
        let zero_rhs = add_int32_lit(&mut graph, 0, Origin::none())?;
        let cmp = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: div_zero,
                right: zero_rhs,
            },
            Origin::none(),
        )))?;
        let expr = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: op_kind,
                left: lhs,
                right: cmp,
            },
            Origin::none(),
        )))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: expr,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        let val = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or("expected BooleanArray")?
            .value(0);
        assert_eq!(val, expected);
    }

    // 2. Volatile child blocks folding of an otherwise foldable parent builtin (`abs(rand())`).
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let rand_sym = pe(graph.intern_symbol("rand"))?;
        let rand_call = pe(graph.add_named_call(
            vec![rand_sym],
            Vec::new(),
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let abs_sym = pe(graph.intern_symbol("abs"))?;
        let abs_call = pe(graph.add_named_call(
            vec![abs_sym],
            vec![CallArgument {
                name: None,
                expression: rand_call,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: abs_call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let analyzed = analyze(&mut op, graph).await?;
        let PlanRoot::Relation(root_id) = analyzed.graph().root() else {
            return Err("expected relation root".into());
        };
        let RelationKind::Project(p) = &analyzed
            .graph()
            .relation(root_id)
            .ok_or("missing project")?
            .kind
        else {
            return Err("expected Project".into());
        };
        let SelectItem::Expression { expression, .. } = &p.items[0] else {
            return Err("expected expression item".into());
        };
        let expr_node = analyzed
            .graph()
            .expression(*expression)
            .ok_or("missing expr")?;
        let Deferred::Ready(props) = expr_node.properties else {
            return Err("expected ready properties".into());
        };
        assert!(props.volatile, "abs(rand()) must remain volatile");
        assert!(!props.constant, "abs(rand()) must not be marked constant");
    }

    // 3. Deterministic user UDF inside a constant-requiring argument position (`round(1.5, udf(1))`)
    //    must NEVER be invoked during schema analysis or EXPLAIN.
    {
        let udf_calls = Arc::new(AtomicUsize::new(0));
        context.register_udf(ScalarUDF::from(CountingUdf::new(
            "counting_scale_udf",
            Volatility::Immutable,
            Arc::clone(&udf_calls),
            1,
        )));
        let build_round_graph = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
            let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
            let range = add_range(&mut graph, 0, 1, 1)?;
            let f64_ty = pe(graph.add_data_type(GraphDataType::Float64))?;
            let val_v = pe(graph.add_value(Value::Float64Bits(1.5_f64.to_bits())))?;
            let val_lit = pe(graph.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: f64_ty,
                    value: Some(val_v),
                }),
                Origin::none(),
            )))?;
            let one = add_int32_lit(&mut graph, 1, Origin::none())?;
            let udf_sym = pe(graph.intern_symbol("counting_scale_udf"))?;
            let udf_call = pe(graph.add_named_call(
                vec![udf_sym],
                vec![CallArgument {
                    name: None,
                    expression: one,
                }],
                false,
                true,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            let round_sym = pe(graph.intern_symbol("round"))?;
            let round_call = pe(graph.add_named_call(
                vec![round_sym],
                vec![
                    CallArgument {
                        name: None,
                        expression: val_lit,
                    },
                    CallArgument {
                        name: None,
                        expression: udf_call,
                    },
                ],
                false,
                false,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            let proj = pe(graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: range,
                    items: vec![SelectItem::Expression {
                        expression: round_call,
                        alias: None,
                        metadata: None,
                    }],
                }),
                Origin::none(),
            )))?;
            pe(graph.set_relation_root(proj))?;
            Ok(graph)
        };

        let mut op_a = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let round_graph = build_round_graph(op_a.plan_context())?;
        let _ = analyze_graph_schema(&mut op_a, round_graph).await;
        assert_eq!(
            udf_calls.load(Ordering::SeqCst),
            0,
            "deterministic user UDF in constant-requiring slot must not run during analysis"
        );
        let op_e = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let round_explain_graph = build_round_graph(op_e.plan_context())?;
        let _ = explain_graph_with_operation(
            op_e,
            OriginMap::new(),
            round_explain_graph,
            ExplainMode::Extended,
        )
        .await;
        assert_eq!(
            udf_calls.load(Ordering::SeqCst),
            0,
            "deterministic user UDF in constant-requiring slot must not run during EXPLAIN"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 13. UDAF re-registration, captured view eval context & cancellation expiry
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct CountingSumUdaf {
    name: String,
    signature: Signature,
    multiplier: i64,
    calls: Arc<AtomicUsize>,
}

impl PartialEq for CountingSumUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.multiplier == other.multiplier
    }
}

impl Eq for CountingSumUdaf {}

impl std::hash::Hash for CountingSumUdaf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.multiplier.hash(state);
    }
}

#[derive(Debug)]
struct CountingSumAcc {
    total: i64,
    multiplier: i64,
    calls: Arc<AtomicUsize>,
}

impl Accumulator for CountingSumAcc {
    fn update_batch(&mut self, values: &[arrow::array::ArrayRef]) -> datafusion_common::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let arr = values[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Plan("expected Int64".to_string())
            })?;
        for v in arr.iter().flatten() {
            self.total += v;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> datafusion_common::Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.total * self.multiplier)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }

    fn state(&mut self) -> datafusion_common::Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.total))])
    }

    fn merge_batch(&mut self, states: &[arrow::array::ArrayRef]) -> datafusion_common::Result<()> {
        let arr = states[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Plan("expected Int64".to_string())
            })?;
        for v in arr.iter().flatten() {
            self.total += v;
        }
        Ok(())
    }
}

impl AggregateUDFImpl for CountingSumUdaf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Int64)
    }

    fn accumulator(
        &self,
        _acc_args: AccumulatorArgs<'_>,
    ) -> datafusion_common::Result<Box<dyn Accumulator>> {
        Ok(Box::new(CountingSumAcc {
            total: 0,
            multiplier: self.multiplier,
            calls: Arc::clone(&self.calls),
        }))
    }
}

#[tokio::test]
async fn udaf_reregistration_view_eval_context_and_cancellation_expiry() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Re-registering an aggregate function (UDAF) while an operation is suspended between
    //    `analyze` and `optimize` must still execute the pinned v1 implementation.
    {
        let calls_v1 = Arc::new(AtomicUsize::new(0));
        let calls_v2 = Arc::new(AtomicUsize::new(0));
        context.register_udaf(AggregateUDF::from(CountingSumUdaf {
            name: "pinned_udaf".to_string(),
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            multiplier: 3,
            calls: Arc::clone(&calls_v1),
        }));

        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 1, 4, 1)?; // 1 + 2 + 3 = 6
        let id_col = add_col(&mut graph, &[], "id", Origin::none())?;
        let sym = pe(graph.intern_symbol("pinned_udaf"))?;
        let agg_call = pe(graph.add_named_call(
            vec![sym],
            vec![CallArgument {
                name: None,
                expression: id_col,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: agg_call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;

        let analyzed = analyze(&mut op, graph).await?;

        // Re-register `pinned_udaf` with multiplier = 999 while `op` is suspended.
        context.register_udaf(AggregateUDF::from(CountingSumUdaf {
            name: "pinned_udaf".to_string(),
            signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
            multiplier: 999,
            calls: Arc::clone(&calls_v2),
        }));

        let compiled = optimize(op, analyzed).await?;
        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        let result = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array")?
            .value(0);
        assert_eq!(result, 18, "expected pinned v1 UDAF (6 * 3 = 18)");
        assert!(calls_v1.load(Ordering::SeqCst) > 0);
        assert_eq!(calls_v2.load(Ordering::SeqCst), 0);
    }

    // 2. Captured temporary view imported into a fresh operation with a different EvaluationContext
    //    (different timestamp, timezone, user) reflects the new operation context.
    {
        let eval_ctx_create = EvaluationContext {
            operation_id: 1001,
            operation_timestamp_microseconds: 1_000_000,
            session_timezone: "UTC".to_string(),
            default_catalog: Some("sail".to_string()),
            default_database: Some(vec!["default".to_string()]),
            session_user_id: "creator_user".to_string(),
        };
        let op_create = PlanningOperation::with_snapshot(
            &context,
            &config,
            Arc::clone(&kernels),
            eval_ctx_create,
            CatalogLookupState::new(),
            None,
        );
        let mut graph = PlanGraph::from_empty(op_create.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let cur_user_sym = pe(graph.intern_symbol("current_user"))?;
        let user_call = pe(graph.add_named_call(
            vec![cur_user_sym],
            Vec::new(),
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let cur_ts_sym = pe(graph.intern_symbol("current_timestamp"))?;
        let ts_call = pe(graph.add_named_call(
            vec![cur_ts_sym],
            Vec::new(),
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let u_alias = pe(graph.intern_symbol("u"))?;
        let t_alias = pe(graph.intern_symbol("ts"))?;
        let view_body = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![
                    SelectItem::Expression {
                        expression: user_call,
                        alias: Some(u_alias),
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: ts_call,
                        alias: Some(t_alias),
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        )))?;
        let view_sym = pe(graph.intern_symbol("eval_ctx_view"))?;
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateTemporaryView(CreateTemporaryView {
                    view: view_sym,
                    is_global: false,
                    input: view_body,
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let _ = collect_batches(
            execute_graph_with_operation(op_create, OriginMap::new(), graph).await?,
        )
        .await?;

        // Read the captured view in a new operation with a completely different EvaluationContext.
        let new_ts_micros: i64 = 1_700_000_000_000_000;
        let eval_ctx_read = EvaluationContext {
            operation_id: 2002,
            operation_timestamp_microseconds: new_ts_micros,
            session_timezone: "America/New_York".to_string(),
            default_catalog: Some("sail".to_string()),
            default_database: Some(vec!["default".to_string()]),
            session_user_id: "reader_user".to_string(),
        };
        let mut read_config = config.clone();
        read_config.session_timezone = "America/New_York".to_string();
        read_config.session_user_id = "reader_user".to_string();
        let op_read = PlanningOperation::with_snapshot(
            &context,
            &read_config,
            Arc::clone(&kernels),
            eval_ctx_read,
            CatalogLookupState::new(),
            None,
        );
        let mut read_graph = PlanGraph::from_empty(op_read.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut read_graph, &["eval_ctx_view"], Origin::none())?;
        pe(read_graph.set_relation_root(scan))?;
        let batches = collect_batches(
            execute_graph_with_operation(op_read, OriginMap::new(), read_graph).await?,
        )
        .await?;
        let u_val = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected StringArray")?
            .value(0);
        assert_eq!(u_val, "reader_user");
        let ts_val = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .ok_or("expected TimestampMicrosecondArray")?
            .value(0);
        assert_eq!(ts_val, new_ts_micros);
    }

    // 3. Cancellation mid-suspension via `cancel(state)` + `op.retire_scope(scope)` expires
    //    provisional resources in both `op.registry` and `op.catalog_state`.
    {
        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut graph, &["some_pending_table"], Origin::none())?;
        pe(graph.set_relation_root(scan))?;
        let mut progress = start(ScheduleMode::Compile, graph);
        let (suspended_state, scope_id) = loop {
            match progress {
                PlanningProgress::Advanced { state, .. } => progress = advance(state),
                PlanningProgress::Suspended {
                    state, requests, ..
                } => {
                    let s = requests.first().map(|r| r.scope.0).unwrap_or(0);
                    break (state, s);
                }
                PlanningProgress::Complete(_) => {
                    return Err("expected suspension on pending scan".into());
                }
                PlanningProgress::Failed(e) => return Err(format!("{e:?}").into()),
            }
        };
        let empty_exec = context
            .read_batch(RecordBatch::new_empty(Arc::new(Schema::empty())))?
            .create_physical_plan()
            .await?;
        op.registry
            .register_local_relation(scope_id, "provisional_lr", empty_exec);
        let provider: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new(
            "temp_cat".to_string(),
            vec![Arc::from("default")].try_into()?,
            None,
        ));
        op.catalog_state.register_session_catalog(
            CatalogScopeHandle(scope_id),
            "temp_cat".to_string(),
            provider,
        );
        assert_eq!(op.registry.local_relation_count(), 1);
        assert!(op.catalog_state.session_catalog("temp_cat").is_some());

        // Cancel the in-flight planning state and retire every reported speculative scope.
        let retired_scopes = cancel(suspended_state);
        assert!(
            retired_scopes.iter().any(|s| s.0 == scope_id),
            "cancel must report the suspended scope {scope_id}: {retired_scopes:?}"
        );
        for scope in retired_scopes {
            op.retire_scope(scope.0);
        }
        assert_eq!(op.registry.local_relation_count(), 0);
        assert!(op.catalog_state.session_catalog("temp_cat").is_none());
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 14. PIVOT: explicit analyze + optimize vs compile (zero repeated pivot scan)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pivot_explicit_analyze_optimize_matches_compile_without_repeat_scan() -> TestResult {
    let context = create_test_context()?;
    let sales_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dept", DataType::Utf8, false),
            Field::new("qtr", DataType::Utf8, false),
            Field::new("rev", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a", "a", "b"])),
            Arc::new(StringArray::from(vec!["Q1", "Q2", "Q1"])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )?;
    register_mem_table(&context, "pivot_sales", sales_batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_pivot_graph = |plan_ctx: PlanContext| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let scan = add_named_scan(&mut graph, &["pivot_sales"], Origin::none())?;
        let dept_col = add_col(&mut graph, &[], "dept", Origin::none())?;
        let qtr_col = add_col(&mut graph, &[], "qtr", Origin::none())?;
        let rev_col = add_col(&mut graph, &[], "rev", Origin::none())?;
        let sum_sym = pe(graph.intern_symbol("sum"))?;
        let sum_call = pe(graph.add_named_call(
            vec![sum_sym],
            vec![CallArgument {
                name: None,
                expression: rev_col,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let site = pe(graph.allocate_site_id())?;
        let pivot_rel = pe(graph.add_relation_detached(Relation::new(
            RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(PivotSyntax {
                site,
                input: scan,
                grouping: Some(vec![dept_col]),
                aggregate: vec![sum_call],
                columns: vec![qtr_col],
                values: Vec::new(),
                resolved: Deferred::pending(),
            })),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(pivot_rel))?;
        Ok(graph)
    };

    // Path A: explicit `analyze` -> `optimize` -> `build` under one PlanningOperation.
    let mut op_a = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut origins_a = OriginMap::new();
    let mut analyze_metrics = PlanningMetrics::default();
    let pivot_graph_a = build_pivot_graph(op_a.plan_context())?;
    let analyzed = analyze_with_origins_and_metrics(
        &mut op_a,
        &mut origins_a,
        pivot_graph_a,
        &mut analyze_metrics,
    )
    .await?;
    assert_eq!(
        analyze_metrics.pivot_requests, 1,
        "pivot scan must run once during analyze"
    );
    let mut optimize_metrics = PlanningMetrics::default();
    let compiled_a =
        optimize_with_origins_and_metrics(op_a, origins_a, analyzed, &mut optimize_metrics).await?;
    assert_eq!(
        optimize_metrics.pivot_requests, 0,
        "optimize must NOT repeat the pivot scan"
    );

    // Path B: convenience `compile` -> `build`.
    let op_b = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut compile_metrics = PlanningMetrics::default();
    let pivot_graph_b = build_pivot_graph(op_b.plan_context())?;
    let compiled_b = compile_graph_with_operation_metrics(
        op_b,
        OriginMap::new(),
        pivot_graph_b,
        &mut compile_metrics,
    )
    .await?;
    assert_eq!(compile_metrics.pivot_requests, 1);
    assert_eq!(compiled_a.output_schema(), compiled_b.output_schema());

    // Bound function identities match across both paths.
    let bound_fn_names = |g: &PlanGraph| -> Vec<String> {
        let mut names: Vec<String> = g
            .resources()
            .functions
            .iter()
            .filter_map(|f| g.symbols().get(f.key.name).map(ToString::to_string))
            .collect();
        names.sort();
        names
    };
    assert_eq!(
        bound_fn_names(compiled_a.graph()),
        bound_fn_names(compiled_b.graph())
    );

    let built_a = build(&context, &compiled_a).await?;
    let built_b = build(&context, &compiled_b).await?;
    let rows_a = collect_batches(execute_built_plan(&context, built_a).await?).await?;
    let rows_b = collect_batches(execute_built_plan(&context, built_b).await?).await?;
    let count_a: usize = rows_a.iter().map(RecordBatch::num_rows).sum();
    let count_b: usize = rows_b.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(count_a, 2);
    assert_eq!(count_a, count_b);

    Ok(())
}

#[tokio::test]
async fn pinned_function_handle_failure_and_sibling_operation_isolation() -> TestResult {
    use datafusion::physical_plan::execute_stream;
    use datafusion_expr::{ScalarUDF, Volatility};
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_backend::registry::{
        BoundFunctionImplementation, ReachableResources, ResourceRegistry,
    };
    use sail_plan_engine::runtime::{
        FunctionBindArgumentDescriptor, FunctionBindLookupRequest, FunctionDiscoverLookupRequest,
    };
    use sail_plan_service::services::{bind_function_request, discover_function_request};

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let counter_v1 = Arc::new(AtomicUsize::new(0));
    let counter_v2 = Arc::new(AtomicUsize::new(0));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "swap_fn",
        Volatility::Immutable,
        Arc::clone(&counter_v1),
        10,
    )));

    // 1. Discover pins the first implementation. Re-register before bind. Valid handle preserves
    //    the original binding, while a missing pinned handle fails explicitly without falling back.
    let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let discover_req = FunctionDiscoverLookupRequest {
        site: SiteId(1),
        expression: ExpressionId(0),
        origin: Origin::none(),
        name: vec!["swap_fn".to_string()],
        inline_id: None,
        inline_is_aggregate: false,
        is_user_defined: true,
        is_internal: None,
    };
    let caps = discover_function_request(
        &op.context,
        op.kernels.as_ref(),
        &mut op.catalog_state,
        &discover_req,
    )?;
    let pinned_handle = caps
        .target_handle
        .ok_or("expected pinned target handle from discovery")?;

    // Re-register with a different multiplier during suspension.
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "swap_fn",
        Volatility::Immutable,
        Arc::clone(&counter_v2),
        100,
    )));

    let mut arg_symbols = SymbolTable::new();
    let mut arg_types = Vec::new();
    let int_ty = pe(arg_types_push(&mut arg_types, GraphDataType::Int32))?;
    let arg_name = pe(arg_symbols.intern("x"))?;
    let arg_field = GraphField::new(arg_name, int_ty, false);

    // Valid pinned handle binds to v1 (multiplier 10), not the newly registered v2.
    let valid_bind_req = FunctionBindLookupRequest {
        site: SiteId(1),
        expression: ExpressionId(0),
        origin: Origin::none(),
        name: vec!["swap_fn".to_string()],
        inline_id: None,
        is_user_defined: true,
        is_internal: None,
        discovered_target_handle: Some(pinned_handle),
        is_distinct: false,
        ignore_nulls: None,
        has_filter: false,
        has_order_by: false,
        is_window: false,
        is_generator: false,
        symbols: arg_symbols.clone(),
        data_types: arg_types.clone(),
        values: ValueStore::new(),
        arguments: vec![FunctionBindArgumentDescriptor {
            field: arg_field.clone(),
            alias: None,
            lambda_parameters: None,
            literal_value: None,
            constant_fragment: None,
        }],
        order_by_fields: Vec::new(),
    };
    let bound_ok = bind_function_request(
        &op.context,
        &op.config,
        &op.eval_context,
        op.kernels.as_ref(),
        &op.catalog_state,
        &mut op.registry,
        0,
        &valid_bind_req,
    )?;
    let prim_name = bound_ok
        .symbols
        .get(bound_ok.primitive_name)
        .ok_or("missing bound primitive name")?;
    let bound_id = sail_plan_backend::registry::parse_leased_function_id(prim_name)
        .ok_or("expected leased function id")?;
    assert!(op.registry.bound_function(bound_id).is_some());

    // Missing pinned handle MUST fail explicitly instead of falling back to fresh lookup.
    let mut missing_bind_req = valid_bind_req.clone();
    missing_bind_req.discovered_target_handle = Some(pinned_handle.wrapping_add(9999));
    let missing_err = bind_function_request(
        &op.context,
        &op.config,
        &op.eval_context,
        op.kernels.as_ref(),
        &op.catalog_state,
        &mut op.registry,
        0,
        &missing_bind_req,
    )
    .err()
    .ok_or("missing pinned handle must fail explicitly")?;
    assert!(
        missing_err
            .to_string()
            .contains("missing discovered function target"),
        "unexpected error: {missing_err}"
    );

    // 2. Sibling child operations with identical signatures allocate distinct BoundFunctionIds
    //    and distinct operation provenance, so foreign sibling leases always fail.
    let build_call_graph = |plan_ctx: PlanContext, fn_name: &str| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let lit = add_int32_lit(&mut graph, 3, Origin::none())?;
        let sym = pe(graph.intern_symbol(fn_name))?;
        let call = pe(graph.add_named_call(
            vec![sym],
            vec![CallArgument {
                name: None,
                expression: lit,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        Ok(graph)
    };

    let parent_op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let sibling_a = parent_op.child();
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "sib_fn",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        7,
    )));
    let graph_a = build_call_graph(sibling_a.plan_context(), "sib_fn")?;
    let compiled_a = compile(sibling_a, graph_a).await?;

    let sibling_b = parent_op.child();
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "sib_fn",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        11,
    )));
    let graph_b = build_call_graph(sibling_b.plan_context(), "sib_fn")?;
    let compiled_b = compile(sibling_b, graph_b).await?;

    // Sibling operations must have distinct operation IDs and distinct leases.
    assert_ne!(
        compiled_a.lease().operation_id(),
        compiled_b.lease().operation_id()
    );
    // Executing sibling A with its own lease returns 3 * 7 = 21.
    let exec_a = build_execution_plan(
        &compiled_a.plan,
        compiled_a.lease(),
        compiled_a.kernels(),
        &context.state(),
    )
    .await?;
    let rows_a = collect_batches(execute_stream(exec_a, context.task_ctx())?).await?;
    assert_eq!(
        rows_a[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?
            .value(0),
        21
    );
    // Executing sibling B with its own lease returns 3 * 11 = 33.
    let exec_b = build_execution_plan(
        &compiled_b.plan,
        compiled_b.lease(),
        compiled_b.kernels(),
        &context.state(),
    )
    .await?;
    let rows_b = collect_batches(execute_stream(exec_b, context.task_ctx())?).await?;
    assert_eq!(
        rows_b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?
            .value(0),
        33
    );
    // Executing sibling A with sibling B lease MUST fail provenance validation.
    let cross_err = build_execution_plan(
        &compiled_a.plan,
        compiled_b.lease(),
        compiled_a.kernels(),
        &context.state(),
    )
    .await
    .err()
    .ok_or("foreign sibling lease must be rejected")?;
    assert!(
        cross_err.to_string().contains("provenance mismatch"),
        "unexpected error: {cross_err}"
    );

    // Even two manually constructed registries with the same operation ID allocate disjoint
    // BoundFunctionIds and retain only reachable implementations in ExecutionLease.
    let mut reg1 = ResourceRegistry::for_operation(4242);
    let mut reg2 = ResourceRegistry::for_operation(4242);
    let udf_a = Arc::new(ScalarUDF::from(CountingUdf::new(
        "m",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        2,
    )));
    let udf_b = Arc::new(ScalarUDF::from(CountingUdf::new(
        "m",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        3,
    )));
    let id1 = reg1.register_bound_function(1, BoundFunctionImplementation::Scalar(udf_a))?;
    let id_unused =
        reg1.register_bound_function(2, BoundFunctionImplementation::Scalar(Arc::clone(&udf_b)))?;
    let id2 = reg2.register_bound_function(1, BoundFunctionImplementation::Scalar(udf_b))?;
    assert_ne!(id1, id2);
    assert_ne!(id1, id_unused);
    reg1.retire_scope(2);
    assert!(reg1.bound_function(id_unused).is_none());
    let mut reachable = ReachableResources::default();
    reachable.bound_functions.insert(id1);
    let lease1 = reg1.into_execution_lease(&reachable)?;
    assert_eq!(lease1.bound_function_count(), 1);
    assert!(lease1.bound_function(id1).is_some());
    assert!(lease1.bound_function(id2).is_none());

    // Aggregate function handle pinning is covered end-to-end in
    // `pinned_aggregate_missing_handle_and_two_signatures`.
    Ok(())
}

fn arg_types_push(types: &mut Vec<GraphDataType>, dt: GraphDataType) -> PlanResult<DataTypeId> {
    let id = DataTypeId(types.len() as u32);
    types.push(dt);
    Ok(id)
}

#[tokio::test]
async fn semantic_argument_types_coercions_and_strict_kernel_mismatches() -> TestResult {
    use sail_plan_backend::registry::{
        FunctionBindInput, FunctionPolicyOptions, ScalarFunctionKernelContext,
    };

    let context = create_test_context()?;
    let registry = FunctionPrimitiveRegistry::with_builtins();

    fn make_bind_input<'a>(
        context: &'a SessionContext,
        name: &'a [String],
        fields: Vec<Arc<arrow_schema::Field>>,
        constants: Vec<Option<ScalarValue>>,
        is_window: bool,
        ansi_mode: bool,
    ) -> FunctionBindInput<'a> {
        let names = fields.iter().map(|f| f.name().clone()).collect();
        let len = fields.len();
        FunctionBindInput {
            session: context,
            name,
            argument_fields: fields,
            argument_constants: constants,
            argument_names: names,
            argument_aliases: vec![None; len],
            argument_lambdas: vec![None; len],
            order_by_fields: Vec::new(),
            is_distinct: false,
            is_user_defined: false,
            is_internal: None,
            ignore_nulls: None,
            has_filter: false,
            has_order_by: false,
            is_window,
            is_generator: false,
            ansi_mode,
            session_timezone: "UTC".to_string(),
            operation_timestamp_microseconds: 0,
            default_catalog: None,
            default_database: None,
            session_user_id: String::new(),
            policy_options: FunctionPolicyOptions::default(),
        }
    }

    // 1. `coalesce(Int32, Int64)` exposes explicit semantic widening of arg 0 to Int64.
    let coalesce_names = vec!["coalesce".to_string()];
    let coalesce_input = make_bind_input(
        &context,
        &coalesce_names,
        vec![
            Arc::new(arrow_schema::Field::new("a", DataType::Int32, true)),
            Arc::new(arrow_schema::Field::new("b", DataType::Int64, true)),
        ],
        vec![None, None],
        false,
        true,
    );
    let coalesce_out = registry.bind_function(&coalesce_input)?;
    assert_eq!(coalesce_out.coercions, vec![Some(DataType::Int64), None]);
    assert_eq!(coalesce_out.return_field.data_type(), &DataType::Int64);

    // 2. Date arithmetic (`Date32 + Int32`) retains its private Date32->Int32 representation
    //    conversion inside the kernel and does NOT hoist an Int32 semantic cast on arg 0.
    let plus_names = vec!["+".to_string()];
    let date_add_input = make_bind_input(
        &context,
        &plus_names,
        vec![
            Arc::new(arrow_schema::Field::new("d", DataType::Date32, false)),
            Arc::new(arrow_schema::Field::new("n", DataType::Int32, false)),
        ],
        vec![None, None],
        false,
        true,
    );
    let date_add_out = registry.bind_function(&date_add_input)?;
    assert_eq!(date_add_out.coercions[0], None);
    assert_eq!(date_add_out.return_field.data_type(), &DataType::Date32);

    // 3. Direct kernel build with mismatched uncast semantic inputs reports an error instead of
    //    silently repairing the mismatch.
    let dummy_def = sail_plan_core::graph::FunctionDefinition {
        key: sail_plan_core::graph::FunctionKey {
            name: sail_plan_core::graph::SymbolId(0),
            version: 1,
        },
        primitive: sail_plan_core::graph::FunctionPrimitiveKey {
            name: sail_plan_core::graph::SymbolId(0),
            version: 1,
        },
        kind: sail_plan_core::graph::FunctionKind::Scalar,
        options: sail_plan_core::graph::FunctionOptions::pure_total(),
    };
    let mismatch_schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("a", DataType::Int32, true),
        arrow_schema::Field::new("b", DataType::Int64, true),
    ]));
    let mismatch_ctx = ScalarFunctionKernelContext {
        input_schema: Arc::clone(&mismatch_schema),
        argument_expressions: vec![
            Arc::new(datafusion::physical_expr::expressions::Column::new("a", 0)),
            Arc::new(datafusion::physical_expr::expressions::Column::new("b", 1)),
        ],
        argument_fields: vec![
            Arc::new(mismatch_schema.field(0).clone()),
            Arc::new(mismatch_schema.field(1).clone()),
        ],
        argument_constants: vec![None, None],
        argument_names: vec!["a".to_string(), "b".to_string()],
        argument_aliases: vec![None, None],
        argument_lambdas: vec![None, None],
        return_field: Arc::new(arrow_schema::Field::new("coalesce", DataType::Int64, true)),
        bound_function: None,
        ansi_mode: true,
        session_timezone: "UTC".to_string(),
        operation_timestamp_microseconds: 0,
        policy_options: FunctionPolicyOptions::default(),
    };
    let mismatch_err = registry
        .build_scalar_kernel("spark.scalar.coalesce", 1, &dummy_def, &mismatch_ctx)
        .err()
        .ok_or("expected mismatched kernel argument types to be rejected")?;
    assert!(
        mismatch_err
            .to_string()
            .contains("instead of bound semantic type"),
        "unexpected error: {mismatch_err}"
    );

    // 4. Invalid scalar, aggregate, and window signatures propagate errors cleanly.
    let invalid_scalar_names = vec!["sin".to_string()];
    let bad_scalar = make_bind_input(
        &context,
        &invalid_scalar_names,
        vec![Arc::new(arrow_schema::Field::new(
            "s",
            DataType::Struct(arrow_schema::Fields::empty()),
            true,
        ))],
        vec![None],
        false,
        true,
    );
    assert!(registry.bind_function(&bad_scalar).is_err());

    let invalid_agg_names = vec!["sum".to_string()];
    let bad_agg = make_bind_input(
        &context,
        &invalid_agg_names,
        vec![Arc::new(arrow_schema::Field::new(
            "s",
            DataType::Struct(arrow_schema::Fields::empty()),
            true,
        ))],
        vec![None],
        false,
        true,
    );
    assert!(registry.bind_function(&bad_agg).is_err());

    let invalid_win_names = vec!["ntile".to_string()];
    let bad_win = make_bind_input(
        &context,
        &invalid_win_names,
        vec![Arc::new(arrow_schema::Field::new(
            "s",
            DataType::Struct(arrow_schema::Fields::empty()),
            true,
        ))],
        vec![None],
        true,
        true,
    );
    assert!(registry.bind_function(&bad_win).is_err());

    // Incompatible conditional branch types must propagate an error instead of falling back.
    let invalid_if_names = vec!["if".to_string()];
    let bad_if = make_bind_input(
        &context,
        &invalid_if_names,
        vec![
            Arc::new(arrow_schema::Field::new("cond", DataType::Boolean, false)),
            Arc::new(arrow_schema::Field::new("t", DataType::Int32, false)),
            Arc::new(arrow_schema::Field::new(
                "f",
                DataType::Struct(arrow_schema::Fields::empty()),
                false,
            )),
        ],
        vec![None, None, None],
        false,
        true,
    );
    assert!(
        registry.bind_function(&bad_if).is_err(),
        "incompatible IF branch types must fail binding"
    );

    // Invalid higher-order function input types must fail binding instead of falling back.
    let invalid_hof_names = vec!["transform".to_string()];
    let bad_hof = make_bind_input(
        &context,
        &invalid_hof_names,
        vec![
            Arc::new(arrow_schema::Field::new(
                "not_array",
                DataType::Int32,
                false,
            )),
            Arc::new(arrow_schema::Field::new(
                "not_lambda",
                DataType::Int32,
                false,
            )),
        ],
        vec![None, None],
        false,
        true,
    );
    assert!(
        registry.bind_function(&bad_hof).is_err(),
        "invalid higher-order function inputs must fail binding"
    );

    Ok(())
}

#[tokio::test]
async fn distinct_volatile_and_fallible_grouping_occurrences_and_checked_cube_masks() -> TestResult
{
    use datafusion_expr::{ScalarUDF, Volatility};
    use sail_plan_core::graph::{Aggregate, AggregateMode, GroupingSetExpression};

    let context = create_test_context()?;
    let counter = Arc::new(AtomicUsize::new(0));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "vol_group_udf",
        Volatility::Volatile,
        Arc::clone(&counter),
        1,
    )));
    let config = ServicePlanConfig {
        ansi_mode: true,
        ..ServicePlanConfig::default()
    };
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Two structurally identical volatile occurrences in different grouping sets MUST get
    //    distinct physical slots and distinct slot masks (`[[false, true], [true, false]]`),
    //    and execute twice (once per occurrence).
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let fn_sym = pe(graph.intern_symbol("vol_group_udf"))?;
        let lit1 = add_int32_lit(&mut graph, 5, Origin::none())?;
        let lit2 = add_int32_lit(&mut graph, 5, Origin::none())?;
        let occ1 = pe(graph.add_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: lit1,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let occ2 = pe(graph.add_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: lit2,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let gs = pe(graph.add_expression(Expression::new(
            ExpressionKind::GroupingSet(GroupingSetExpression::GroupingSets(vec![
                vec![occ1],
                vec![occ2],
            ])),
            Origin::none(),
        )))?;
        let count_sym = pe(graph.intern_symbol("count"))?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let cnt = pe(graph.add_system_call(
            count_sym,
            vec![CallArgument {
                name: None,
                expression: one,
            }],
            false,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let agg = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: range,
                grouping: vec![gs],
                aggregates: vec![cnt],
                aggregate_aliases: vec![None],
                having: None,
                with_grouping_expressions: false,
                mode: AggregateMode::Single,
                slot_mapping: None,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(agg))?;

        let compiled = compile(op, graph).await?;
        let slot_mapping = compiled
            .graph()
            .relations()
            .iter()
            .find_map(|r| match &r.kind {
                RelationKind::Aggregate(a) => a.slot_mapping.as_ref(),
                _ => None,
            })
            .ok_or("expected aggregate slot mapping")?;
        assert_eq!(slot_mapping.flat_group_expressions.len(), 2);
        assert_eq!(
            slot_mapping.grouping_set_masks,
            vec![vec![false, true], vec![true, false]]
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);

        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 2);
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    // 2. Control: a shareable pure duplicate (`id` column) in different grouping sets shares
    //    a single physical slot (`[[false], [false]]`).
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let id_sym = pe(graph.intern_symbol("id"))?;
        let c1 = pe(graph.add_unresolved_column(Vec::new(), id_sym, None, false, Origin::none()))?;
        let c2 = pe(graph.add_unresolved_column(Vec::new(), id_sym, None, false, Origin::none()))?;
        let gs = pe(graph.add_expression(Expression::new(
            ExpressionKind::GroupingSet(GroupingSetExpression::GroupingSets(vec![
                vec![c1],
                vec![c2],
            ])),
            Origin::none(),
        )))?;
        let count_sym = pe(graph.intern_symbol("count"))?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let cnt = pe(graph.add_system_call(
            count_sym,
            vec![CallArgument {
                name: None,
                expression: one,
            }],
            false,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let agg = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: range,
                grouping: vec![gs],
                aggregates: vec![cnt],
                aggregate_aliases: vec![None],
                having: None,
                with_grouping_expressions: false,
                mode: AggregateMode::Single,
                slot_mapping: None,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(agg))?;

        let compiled = compile(op, graph).await?;
        let slot_mapping = compiled
            .graph()
            .relations()
            .iter()
            .find_map(|r| match &r.kind {
                RelationKind::Aggregate(a) => a.slot_mapping.as_ref(),
                _ => None,
            })
            .ok_or("expected aggregate slot mapping")?;
        assert_eq!(slot_mapping.flat_group_expressions.len(), 1);
        assert_eq!(
            slot_mapping.grouping_set_masks,
            vec![vec![false], vec![false]]
        );
    }

    // 3. Invalid CUBE dimension (e.g. 64 items) must fail cleanly without shifting overflow or
    //    huge memory allocation.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let id_sym = pe(graph.intern_symbol("id"))?;
        let mut cube_items = Vec::with_capacity(64);
        for _ in 0..64 {
            cube_items.push(pe(graph.add_unresolved_column(
                Vec::new(),
                id_sym,
                None,
                false,
                Origin::none(),
            ))?);
        }
        let gs = pe(graph.add_expression(Expression::new(
            ExpressionKind::GroupingSet(GroupingSetExpression::Cube(cube_items)),
            Origin::none(),
        )))?;
        let count_sym = pe(graph.intern_symbol("count"))?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let cnt = pe(graph.add_system_call(
            count_sym,
            vec![CallArgument {
                name: None,
                expression: one,
            }],
            false,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let agg = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: range,
                grouping: vec![gs],
                aggregates: vec![cnt],
                aggregate_aliases: vec![None],
                having: None,
                with_grouping_expressions: false,
                mode: AggregateMode::Single,
                slot_mapping: None,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(agg))?;
        assert!(compile(op, graph).await.is_err());
    }

    Ok(())
}

#[tokio::test]
async fn operation_stable_builtins_and_aliases_specialize_consistently() -> TestResult {
    use sail_plan_service::operation::EvaluationContext;

    let context = create_test_context()?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let stable_fns = [
        "current_timestamp",
        "now",
        "current_date",
        "curdate",
        "localtimestamp",
        "current_time",
        "current_timezone",
        "current_catalog",
        "current_database",
        "current_schema",
        "current_user",
        "user",
        "session_user",
        "unix_timestamp",
    ];

    for (tz, instant) in [
        ("UTC", 0i64),
        ("Asia/Tokyo", 0i64),
        ("America/New_York", 1_700_000_000_000_000i64),
    ] {
        let config = ServicePlanConfig {
            session_timezone: tz.to_string(),
            operation_timestamp_microseconds: Some(instant),
            ..ServicePlanConfig::default()
        };
        let eval_ctx = EvaluationContext {
            operation_id: 9001,
            operation_timestamp_microseconds: instant,
            session_timezone: tz.to_string(),
            default_catalog: Some("sail".to_string()),
            default_database: Some(vec!["default".to_string()]),
            session_user_id: "alice".to_string(),
        };
        let op = PlanningOperation::with_snapshot(
            &context,
            &config,
            Arc::clone(&kernels),
            eval_ctx,
            sail_plan_service::operation::CatalogLookupState::new(),
            None,
        );
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let mut items = Vec::with_capacity(stable_fns.len());
        for &fn_name in &stable_fns {
            let sym = pe(graph.intern_symbol(fn_name))?;
            let call = pe(graph.add_named_call(
                vec![sym],
                Vec::new(),
                false,
                false,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            items.push(SelectItem::Expression {
                expression: call,
                alias: Some(sym),
                metadata: None,
            });
        }
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;

        let compiled = compile(op, graph).await?;
        let PlanRoot::Relation(root) = compiled.graph().root() else {
            return Err("expected relation root".into());
        };
        let Some(RelationKind::Project(p)) = compiled.graph().relation(root).map(|r| &r.kind)
        else {
            return Err("expected projection root".into());
        };
        for (idx, item) in p.items.iter().enumerate() {
            let SelectItem::Expression { expression, .. } = item else {
                return Err("expected expression item".into());
            };
            let expr = compiled
                .graph()
                .expression(*expression)
                .ok_or("missing expression")?;
            assert!(
                matches!(expr.kind, ExpressionKind::Literal(_)),
                "expected {} (tz={tz}, instant={instant}) to specialize to a typed Literal, got {:?}",
                stable_fns[idx],
                expr.kind
            );
        }
        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].num_columns(), stable_fns.len());
    }

    Ok(())
}

#[tokio::test]
async fn unified_explain_preserves_detail_across_all_entry_points() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_target_and_explain =
        |plan_ctx: PlanContext, mode: ExplainMode| -> TestResult<(PlanGraph, PlanGraph)> {
            let mut target_graph = PlanGraph::from_empty(plan_ctx.clone(), false, Origin::none());
            let range = add_range(&mut target_graph, 0, 10, 1)?;
            let id_sym = pe(target_graph.intern_symbol("id"))?;
            let id_col = pe(target_graph.add_unresolved_column(
                Vec::new(),
                id_sym,
                None,
                false,
                Origin::none(),
            ))?;
            let five = add_int32_lit(&mut target_graph, 5, Origin::none())?;
            let pred = pe(target_graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::GreaterThan,
                    left: id_col,
                    right: five,
                },
                Origin::none(),
            )))?;
            let filt = pe(target_graph.add_relation_detached(Relation::new(
                RelationKind::Filter(Filter {
                    input: range,
                    predicate: pred,
                }),
                Origin::none(),
            )))?;
            pe(target_graph.set_relation_root(filt))?;

            let mut explain_graph = target_graph.clone();
            let cmd = pe(
                explain_graph.add_command(sail_plan_core::graph::Command::new(
                    sail_plan_core::graph::CommandKind::Explain(Explain {
                        mode,
                        target: PlanRoot::Relation(filt),
                    }),
                    Origin::none(),
                )),
            )?;
            pe(explain_graph.set_command_root(cmd))?;
            Ok((target_graph, explain_graph))
        };

    let read_explain_string = |batches: &[RecordBatch]| -> TestResult<String> {
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or("expected StringArray")?;
        Ok(arr.value(0).to_string())
    };

    for mode in [
        ExplainMode::Simple,
        ExplainMode::Extended,
        ExplainMode::Verbose,
    ] {
        // Entry 1: `explain_graph_with_operation`
        let op1 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let (target1, _) = build_target_and_explain(op1.plan_context(), mode)?;
        let text1 = explain_graph_with_operation(op1, OriginMap::new(), target1, mode).await?;

        // Entry 2: direct `build_graph_with_operation`
        let op2 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let (_, explain2) = build_target_and_explain(op2.plan_context(), mode)?;
        let built2 = build_graph_with_operation(op2, OriginMap::new(), explain2).await?;
        let text2 = read_explain_string(
            &collect_batches(execute_built_plan(&context, built2).await?).await?,
        )?;

        // Entry 3: explicit `compile -> build`
        let op3 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let (_, explain3) = build_target_and_explain(op3.plan_context(), mode)?;
        let compiled3 = compile(op3, explain3).await?;
        let built3 = build(&context, &compiled3).await?;
        let text3 = read_explain_string(
            &collect_batches(execute_built_plan(&context, built3).await?).await?,
        )?;

        // Entry 4: explicit `analyze -> optimize -> build`
        let mut op4 = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let (_, explain4) = build_target_and_explain(op4.plan_context(), mode)?;
        let analyzed4 = analyze(&mut op4, explain4).await?;
        let compiled4 = optimize(op4, analyzed4).await?;
        let built4 = build(&context, &compiled4).await?;
        let text4 = read_explain_string(
            &collect_batches(execute_built_plan(&context, built4).await?).await?,
        )?;

        assert_eq!(
            text1, text2,
            "mode={mode:?} explain vs build_graph mismatch"
        );
        assert_eq!(
            text1, text3,
            "mode={mode:?} explain vs compile->build mismatch"
        );
        assert_eq!(
            text1, text4,
            "mode={mode:?} explain vs analyze->optimize->build mismatch"
        );

        match mode {
            ExplainMode::Simple => {
                assert!(text1.contains("== Unified Physical Plan =="));
                assert!(!text1.contains("== Analyzed Unified Plan =="));
            }
            ExplainMode::Extended => {
                assert!(text1.contains("== Analyzed Unified Plan =="));
                assert!(text1.contains("== Optimized Physical Unified Plan =="));
            }
            ExplainMode::Verbose => {
                assert!(text1.contains("== Input Unified Plan =="));
                assert!(text1.contains("== Planning Steps =="));
                assert!(text1.contains("== Analyzed Unified Plan =="));
                assert!(text1.contains("== Backend Physical Optimization =="));
            }
            _ => {}
        }
    }

    // Ordinary non-EXPLAIN compilation captures zero explain observations.
    let op_plain = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let (plain_target, _) = build_target_and_explain(op_plain.plan_context(), ExplainMode::Simple)?;
    let compiled_plain = compile(op_plain, plain_target).await?;
    assert!(compiled_plain.observations().is_none());

    Ok(())
}

#[tokio::test]
async fn handle_exhaustion_and_all_unsupported_command_dispositions() -> TestResult {
    use sail_plan_backend::registry::{BoundFunctionImplementation, ResourceRegistry};
    use sail_plan_core::graph::{CatalogCommand, Command, CommandKind, MaintenanceCommand};
    use sail_plan_service::operation::{
        CatalogLookupState, DiscoveredFunctionTarget, HostExtension, HostFunctionRegistration,
        HostInlineUdf, HostLocalRelation, HostUdfKind,
    };

    // 1. Checked handle exhaustion in CatalogLookupState and ResourceRegistry without allocating
    //    billions of objects.
    let mut state = CatalogLookupState::new();
    state.set_handle_counters_for_test(u32::MAX, u32::MAX, u64::MAX, u32::MAX, u32::MAX);
    let dummy_udf = HostInlineUdf {
        function_name: "f".to_string(),
        deterministic: true,
        is_distinct: false,
        kind: HostUdfKind::Unsupported {
            description: "test".to_string(),
        },
    };
    assert!(state.register_inline_udf(dummy_udf.clone()).is_err());
    assert!(
        state
            .register_discovered_function(DiscoveredFunctionTarget::Builtin {
                canonical_name: "abs".to_string(),
                is_system: true,
            })
            .is_err()
    );
    assert!(
        state
            .register_local_relation(
                1,
                HostLocalRelation {
                    data: None,
                    schema: None,
                },
            )
            .is_err()
    );
    assert!(
        state
            .register_extension(HostExtension::Unsupported {
                kind: "test".to_string(),
            })
            .is_err()
    );
    assert!(
        state
            .register_function_registration(HostFunctionRegistration::Scalar(dummy_udf))
            .is_err()
    );

    let mut reg = ResourceRegistry::for_operation(1).with_bound_function_counter_start(u64::MAX);
    let udf = Arc::new(datafusion_expr::ScalarUDF::from(CountingUdf::new(
        "exhaust",
        datafusion_expr::Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        1,
    )));
    assert!(
        reg.register_bound_function(0, BoundFunctionImplementation::Scalar(udf))
            .is_err()
    );

    // 2. Explicit negative coverage for all 17 intentionally unsupported catalog and maintenance
    //    command variants through direct PlanGraph execution.
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    type CommandBuilder = Box<dyn Fn(&mut PlanGraph) -> PlanResult<CommandKind>>;
    let unsupported_builders: Vec<(&str, CommandBuilder)> = vec![
        (
            "CreateCatalog",
            Box::new(|g| {
                let s = g.intern_symbol("c")?;
                Ok(CommandKind::Catalog(CatalogCommand::CreateCatalog(
                    CreateCatalog {
                        catalog: s,
                        options: Vec::new(),
                    },
                )))
            }),
        ),
        (
            "DescribeCatalog",
            Box::new(|g| {
                let s = g.intern_symbol("c")?;
                Ok(CommandKind::Catalog(CatalogCommand::DescribeCatalog(
                    DescribeCatalog {
                        catalog: ObjectName::new(vec![s]),
                        extended: false,
                    },
                )))
            }),
        ),
        (
            "CommentOnCatalog",
            Box::new(|g| {
                let s = g.intern_symbol("c")?;
                Ok(CommandKind::Catalog(CatalogCommand::CommentOnCatalog(
                    CommentOnCatalog {
                        catalog: ObjectName::new(vec![s]),
                        value: None,
                    },
                )))
            }),
        ),
        (
            "CommentOnDatabase",
            Box::new(|g| {
                let s = g.intern_symbol("db")?;
                Ok(CommandKind::Catalog(CatalogCommand::CommentOnDatabase(
                    CommentOnDatabase {
                        database: ObjectName::new(vec![s]),
                        value: None,
                    },
                )))
            }),
        ),
        (
            "DescribeQuery",
            Box::new(|g| {
                let r = g.add_relation_detached(Relation::new(
                    RelationKind::Empty(sail_plan_core::graph::Empty {
                        produce_one_row: true,
                    }),
                    Origin::none(),
                ))?;
                Ok(CommandKind::Catalog(CatalogCommand::DescribeQuery(
                    DescribeQuery { query: r },
                )))
            }),
        ),
        (
            "AlterView",
            Box::new(|g| {
                let s = g.intern_symbol("v")?;
                Ok(CommandKind::Catalog(CatalogCommand::AlterView(AlterView {
                    view: ObjectName::new(vec![s]),
                    if_exists: false,
                    operation: AlterViewOperation::Unknown,
                })))
            }),
        ),
        (
            "RefreshFunction",
            Box::new(|g| {
                let s = g.intern_symbol("f")?;
                Ok(CommandKind::Catalog(CatalogCommand::RefreshFunction(
                    RefreshFunction {
                        function: ObjectName::new(vec![s]),
                    },
                )))
            }),
        ),
        (
            "RecoverPartitions",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Maintenance(
                    MaintenanceCommand::RecoverPartitions(RecoverPartitions {
                        table: ObjectName::new(vec![s]),
                    }),
                ))
            }),
        ),
        (
            "IsCached",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Cache(CacheCommand::IsCached(IsCached {
                    table: ObjectName::new(vec![s]),
                })))
            }),
        ),
        (
            "CacheTable",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Cache(CacheCommand::Cache(CacheTable {
                    table: ObjectName::new(vec![s]),
                    lazy: false,
                    storage_level: None,
                    query: None,
                })))
            }),
        ),
        (
            "UncacheTable",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Cache(CacheCommand::Uncache(UncacheTable {
                    table: ObjectName::new(vec![s]),
                    if_exists: true,
                })))
            }),
        ),
        (
            "ClearCache",
            Box::new(|_| Ok(CommandKind::Cache(CacheCommand::Clear))),
        ),
        (
            "RefreshTable",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Maintenance(MaintenanceCommand::RefreshTable(
                    RefreshTable {
                        table: ObjectName::new(vec![s]),
                    },
                )))
            }),
        ),
        (
            "RefreshByPath",
            Box::new(|g| {
                let s = g.intern_symbol("/tmp/p")?;
                Ok(CommandKind::Maintenance(MaintenanceCommand::RefreshByPath(
                    RefreshByPath { path: s },
                )))
            }),
        ),
        (
            "LoadData",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                let p = g.intern_symbol("/tmp/p")?;
                Ok(CommandKind::Write(WriteCommand::Load(Load {
                    local: false,
                    location: p,
                    overwrite: false,
                    target: ObjectName::new(vec![s]),
                    partition: Vec::new(),
                })))
            }),
        ),
        (
            "AnalyzeTable",
            Box::new(|g| {
                let s = g.intern_symbol("t")?;
                Ok(CommandKind::Maintenance(MaintenanceCommand::AnalyzeTable(
                    AnalyzeTable {
                        table: ObjectName::new(vec![s]),
                        partition: Vec::new(),
                        no_scan: false,
                        columns: Vec::new(),
                    },
                )))
            }),
        ),
        (
            "AnalyzeTables",
            Box::new(|_| {
                Ok(CommandKind::Maintenance(MaintenanceCommand::AnalyzeTables(
                    AnalyzeTables {
                        from: None,
                        no_scan: false,
                    },
                )))
            }),
        ),
    ];

    assert_eq!(unsupported_builders.len(), 17);
    for (label, builder) in unsupported_builders {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let kind = pe(builder(&mut graph))?;
        let cmd = pe(graph.add_command(Command::new(kind, Origin::none()).with_site(site)))?;
        pe(graph.set_command_root(cmd))?;
        let err = compile(op, graph)
            .await
            .err()
            .ok_or_else(|| format!("{label} should return Unsupported error"))?;
        assert!(
            matches!(err, PlanServiceError::Unsupported(_)),
            "{label}: expected PlanServiceError::Unsupported, got {err:?}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn self_contained_command_requests_and_udtf_fragment_scaling() -> TestResult {
    use sail_plan_core::graph::{CatalogCommand, Command, CommandKind};
    use sail_plan_engine::runtime::{RequestPayload, SourceLookupSyntax};
    use sail_plan_engine::schedule::{PlanningProgress, ScheduleMode, start};
    use sail_plan_service::services::resolve_source_request;

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. A suspended Command source request carries its own self-contained command_fragment and
    //    can be fulfilled after the original PlanGraph is dropped.
    let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let request = {
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        // Add an unrelated relation to prove the command fragment compacts it away.
        let _unrelated = add_range(&mut graph, 0, 100, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::ListCatalogs(ListCatalogs { pattern: None })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        match start(ScheduleMode::Analyze, graph) {
            PlanningProgress::Suspended { mut requests, .. } => requests.remove(0),
            _ => return Err("expected suspended command source lookup".into()),
        }
        // Original `graph` is dropped here.
    };
    let RequestPayload::ResolveSource(source_req) = request.payload else {
        return Err("expected ResolveSource request".into());
    };
    let SourceLookupSyntax::Command {
        ref command_fragment,
    } = source_req.syntax
    else {
        return Err("expected SourceLookupSyntax::Command".into());
    };
    assert_eq!(
        command_fragment.relations().len(),
        0,
        "unrelated relations must not be copied into command_fragment"
    );
    let mut origins = OriginMap::new();
    let resolved = resolve_source_request(&mut op, &mut origins, 0, &source_req).await?;
    assert!(matches!(
        resolved,
        sail_plan_analyzer::analysis::ResolvedSourcePayload::Schema(_)
    ));

    // 2. Multi-root UDTF argument fragments share common subexpressions without O(N^2) node
    //    duplication as call width increases.
    let build_shared_width_fragment = |width: usize| -> TestResult<usize> {
        let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let shared = add_int32_lit(&mut graph, 42, Origin::none())?;
        let mut roots = Vec::with_capacity(width);
        for i in 0..width {
            let offset = add_int32_lit(&mut graph, i as i32, Origin::none())?;
            let sum = pe(graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Add,
                    left: shared,
                    right: offset,
                },
                Origin::none(),
            )))?;
            roots.push(sum);
        }
        let frag = pe(graph.extract_expression_fragment(&roots, None, Vec::new()))?;
        Ok(frag.expressions.len())
    };
    let nodes_4 = build_shared_width_fragment(4)?;
    let nodes_32 = build_shared_width_fragment(32)?;
    assert_eq!(nodes_4, 1 + 4 * 2);
    assert_eq!(nodes_32, 1 + 32 * 2);

    Ok(())
}

#[tokio::test]
async fn guard_plan_time_evaluation_procedure_lazy_branches_and_partition_commands() -> TestResult {
    use datafusion::logical_expr::LogicalPlanBuilder;
    use sail_common_datafusion::catalog::CatalogPartitionField;
    use sail_common_datafusion::lakeprocedure::{
        LakeProcedure, LakeProcedureAccess, LakeProcedureCall, LakeProcedureDataType,
        LakeProcedureField, LakeProcedureParameter, LakeProcedurePlan, LakeProcedurePlanningTarget,
        LakeProcedureProvider, LakeProcedureResolution, LakeProcedureTarget, LakeProcedureValue,
    };
    use sail_common_datafusion::lakesource::LakeSource;

    struct MockProbeLakeSource;

    #[async_trait]
    impl DataSource for MockProbeLakeSource {
        fn name(&self) -> &str {
            "probe_lake"
        }

        fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
            Some(self)
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> datafusion_common::Result<Arc<dyn TableSource>> {
            plan_err!("probe source does not read tables")
        }

        async fn create_writer(
            &self,
            _ctx: &dyn Session,
            _info: SinkInfo,
        ) -> datafusion_common::Result<LogicalPlan> {
            plan_err!("probe source does not write tables")
        }
    }

    #[async_trait]
    impl LakeProcedureProvider for MockProbeLakeSource {
        fn resolve_procedure(&self, namespace: &[String], name: &str) -> LakeProcedureResolution {
            if namespace.len() == 1
                && namespace[0].eq_ignore_ascii_case("system")
                && name.eq_ignore_ascii_case("probe_proc")
            {
                self.get_procedure(name)
            } else {
                LakeProcedureResolution::Unrecognized
            }
        }

        fn get_procedure(&self, name: &str) -> LakeProcedureResolution {
            if name.eq_ignore_ascii_case("probe_proc") {
                LakeProcedureResolution::Supported(LakeProcedure {
                    name: "probe_proc".to_string(),
                    parameters: vec![LakeProcedureParameter::required(
                        "val",
                        LakeProcedureDataType::Int64,
                    )],
                    output: vec![LakeProcedureField::new("val", DataType::Int64, true)],
                    access: LakeProcedureAccess::MetadataRead,
                    target: LakeProcedureTarget::Catalog,
                    effects: sail_common_datafusion::lakeprocedure::LakeProcedureEffects::read_only(
                    ),
                })
            } else {
                LakeProcedureResolution::Unrecognized
            }
        }

        async fn plan_procedure(
            &self,
            _session: &dyn Session,
            _target: LakeProcedurePlanningTarget,
            call: &LakeProcedureCall,
        ) -> datafusion_common::Result<LakeProcedurePlan> {
            let value = match call.invocation.argument("val") {
                Some(LakeProcedureValue::Int64(v)) => Some(*v),
                _ => None,
            };
            let schema = call.invocation.procedure.schema();
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![value]))],
            )?;
            let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]])?);
            let plan =
                LogicalPlanBuilder::scan("probe_proc", provider_as_source(table), None)?.build()?;
            Ok(LakeProcedurePlan::coordinator(plan))
        }
    }

    impl LakeSource for MockProbeLakeSource {
        fn procedure_provider(self: Arc<Self>) -> Option<Arc<dyn LakeProcedureProvider>> {
            Some(self)
        }
    }

    let context = create_test_context()?;
    context
        .extension::<DataSourceRegistry>()?
        .register_data_source(Arc::new(MockProbeLakeSource))?;
    let counter = Arc::new(AtomicUsize::new(0));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "probe_guard_udf",
        Volatility::Immutable,
        Arc::clone(&counter),
        3,
    )));
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_proc_call_graph = |plan_ctx: PlanContext,
                                 build_arg: &dyn Fn(&mut PlanGraph) -> TestResult<ExpressionId>|
     -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let sys_sym = pe(graph.intern_symbol("system"))?;
        let proc_sym = pe(graph.intern_symbol("probe_proc"))?;
        let arg = build_arg(&mut graph)?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Procedure(ProcedureCommand::CallProcedure(CallProcedure {
                    procedure: ObjectName::new(vec![sys_sym, proc_sym]),
                    arguments: vec![arg],
                    named_arguments: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        Ok(graph)
    };

    // 1. Registered procedure argument containing a user UDF reaches constant evaluation and is
    //    rejected as non-foldable without invoking user code during analysis, compile, or EXPLAIN.
    for ansi_mode in [true, false] {
        let config = ServicePlanConfig {
            ansi_mode,
            ..ServicePlanConfig::default()
        };
        let make_udf_arg = |graph: &mut PlanGraph| -> TestResult<ExpressionId> {
            let fn_sym = pe(graph.intern_symbol("probe_guard_udf"))?;
            let lit = add_int32_lit(graph, 7, Origin::none())?;
            pe(graph.add_named_call(
                vec![fn_sym],
                vec![CallArgument {
                    name: None,
                    expression: lit,
                }],
                false,
                true,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))
        };

        let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_proc_call_graph(op.plan_context(), &make_udf_arg)?;
        let analyze_err = analyze(&mut op, graph)
            .await
            .err()
            .ok_or("expected user UDF procedure argument to fail analysis")?;
        assert_eq!(
            analyze_err.to_string(),
            "invalid plan input: Procedure arguments must be foldable constants"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);

        let op_compile = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph_compile = build_proc_call_graph(op_compile.plan_context(), &make_udf_arg)?;
        let err = compile(op_compile, graph_compile)
            .await
            .err()
            .ok_or("expected user UDF procedure argument to fail compilation")?;
        assert_eq!(
            err.to_string(),
            "invalid plan input: Procedure arguments must be foldable constants"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);

        let op_exp = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph_exp = build_proc_call_graph(op_exp.plan_context(), &make_udf_arg)?;
        let exp_err =
            explain_graph_with_operation(op_exp, OriginMap::new(), graph_exp, ExplainMode::Simple)
                .await
                .err()
                .ok_or("expected EXPLAIN of ineligible procedure argument to fail")?;
        assert!(
            exp_err.to_string().contains("foldable constants"),
            "unexpected EXPLAIN error: {exp_err}"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // 2. Eligible failing constant (`1 / 0`) in a procedure argument distinguishes evaluation
    //    failure (ANSI=true) from unavailable non-foldable expressions and folds to NULL in
    //    non-ANSI mode.
    for ansi_mode in [true, false] {
        let config = ServicePlanConfig {
            ansi_mode,
            ..ServicePlanConfig::default()
        };
        let make_div_zero_arg = |graph: &mut PlanGraph| -> TestResult<ExpressionId> {
            let one = add_int32_lit(graph, 1, Origin::none())?;
            let zero = add_int32_lit(graph, 0, Origin::none())?;
            pe(graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Divide,
                    left: one,
                    right: zero,
                },
                Origin::none(),
            )))
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_proc_call_graph(op.plan_context(), &make_div_zero_arg)?;
        let res = compile(op, graph).await;
        if ansi_mode {
            let err = res
                .err()
                .ok_or("expected eligible failing constant 1/0 to fail in ANSI mode")?;
            let msg = err.to_string();
            assert!(
                msg.contains("Procedure arguments must be foldable constants:")
                    && msg.len()
                        > "invalid plan input: Procedure arguments must be foldable constants: "
                            .len(),
                "expected evaluation error detail for eligible failing constant, got: {msg}"
            );
        } else {
            let compiled = res?;
            let built = build(&context, &compiled).await?;
            let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
            assert!(batches[0].column(0).is_null(0));
        }
    }

    // 3. Searched CASE with a non-literal earlier WHEN and dead `WHEN false` / post-`WHEN true`
    //    arms containing a user UDF prunes the dead arms and folds cleanly without calling the UDF.
    {
        let config = ServicePlanConfig {
            ansi_mode: true,
            ..ServicePlanConfig::default()
        };
        let make_searched_case_arg = |graph: &mut PlanGraph| -> TestResult<ExpressionId> {
            let one = add_int32_lit(graph, 1, Origin::none())?;
            let one_b = add_int32_lit(graph, 1, Origin::none())?;
            let three = add_int32_lit(graph, 3, Origin::none())?;
            let sum_two = pe(graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Add,
                    left: one,
                    right: one_b,
                },
                Origin::none(),
            )))?;
            let non_lit_false = pe(graph.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::Equal,
                    left: sum_two,
                    right: three,
                },
                Origin::none(),
            )))?;
            let lit_false = add_bool_lit(graph, false, Origin::none())?;
            let lit_true = add_bool_lit(graph, true, Origin::none())?;
            let fn_sym = pe(graph.intern_symbol("probe_guard_udf"))?;
            let udf_arg = add_int32_lit(graph, 1, Origin::none())?;
            let udf_call_a = pe(graph.add_named_call(
                vec![fn_sym],
                vec![CallArgument {
                    name: None,
                    expression: udf_arg,
                }],
                false,
                true,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            let udf_call_b = pe(graph.add_named_call(
                vec![fn_sym],
                vec![CallArgument {
                    name: None,
                    expression: udf_arg,
                }],
                false,
                true,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            let ten = add_int32_lit(graph, 10, Origin::none())?;
            let forty_two = add_int32_lit(graph, 42, Origin::none())?;
            let ninety_nine = add_int32_lit(graph, 99, Origin::none())?;
            pe(graph.add_expression(Expression::new(
                ExpressionKind::Case(CaseExpression {
                    operand: None,
                    when_then: vec![
                        (non_lit_false, ten),
                        (lit_false, udf_call_a),
                        (lit_true, forty_two),
                        (non_lit_false, udf_call_b),
                    ],
                    else_expression: Some(ninety_nine),
                }),
                Origin::none(),
            )))
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let graph = build_proc_call_graph(op.plan_context(), &make_searched_case_arg)?;
        let compiled = compile(op, graph).await?;
        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        let out_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array")?;
        assert_eq!(out_col.value(0), 42);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // 4. Partition command (`SHOW PARTITIONS`) on a real partitioned Delta catalog table reaches
    //    partition constant evaluation and rejects a user UDF without invoking it, while surfacing
    //    an evaluation error for an eligible failing constant (`1 / 0`) in ANSI mode.
    {
        struct PartitionCapableTestSource;

        #[async_trait]
        impl sail_common_datafusion::datasource::DataSource for PartitionCapableTestSource {
            fn name(&self) -> &str {
                "delta"
            }

            async fn create_source(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                _info: sail_common_datafusion::datasource::SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn datafusion_expr::TableSource>> {
                Err(datafusion_common::DataFusionError::NotImplemented(
                    "not needed".to_string(),
                ))
            }

            async fn create_writer(
                &self,
                _ctx: &dyn datafusion::catalog::Session,
                _info: sail_common_datafusion::datasource::SinkInfo,
            ) -> datafusion_common::Result<datafusion_expr::LogicalPlan> {
                Err(datafusion_common::DataFusionError::NotImplemented(
                    "not needed".to_string(),
                ))
            }

            fn as_lake_source(
                self: Arc<Self>,
            ) -> Option<Arc<dyn sail_common_datafusion::lakesource::LakeSource>> {
                Some(self)
            }
        }

        #[async_trait]
        impl sail_common_datafusion::lakesource::LakeSource for PartitionCapableTestSource {
            fn write_capabilities(
                &self,
            ) -> sail_common_datafusion::lakesource::LakeWriteCapabilities {
                sail_common_datafusion::lakesource::LakeWriteCapabilities {
                    partition_writes: true,
                    ..Default::default()
                }
            }
        }

        context
            .extension::<sail_common_datafusion::datasource::DataSourceRegistry>()?
            .register_data_source(Arc::new(PartitionCapableTestSource))?;

        let catalog_manager = context.extension::<CatalogManager>()?;
        catalog_manager
            .create_table(
                &["part_tbl".to_string()],
                CreateTableOptions {
                    columns: vec![
                        CreateTableColumnOptions {
                            name: "id".to_string(),
                            data_type: DataType::Int32,
                            nullable: false,
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            metadata: Default::default(),
                        },
                        CreateTableColumnOptions {
                            name: "p".to_string(),
                            data_type: DataType::Int32,
                            nullable: true,
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            metadata: Default::default(),
                        },
                    ],
                    comment: None,
                    constraints: Vec::new(),
                    location: None,
                    format: "delta".to_string(),
                    partition_by: vec![CatalogPartitionField {
                        column: "p".to_string(),
                        transform: None,
                    }],
                    sort_by: Vec::new(),
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: Vec::new(),
                    is_external: false,
                    is_write_precondition: false,
                },
            )
            .await?;

        let config = ServicePlanConfig {
            ansi_mode: true,
            ..ServicePlanConfig::default()
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("part_tbl"))?;
        let col_sym = pe(graph.intern_symbol("p"))?;
        let fn_sym = pe(graph.intern_symbol("probe_guard_udf"))?;
        let lit = add_int32_lit(&mut graph, 1, Origin::none())?;
        let call = pe(graph.add_named_call(
            vec![fn_sym],
            vec![CallArgument {
                name: None,
                expression: lit,
            }],
            false,
            true,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::ShowPartitions(ShowPartitions {
                    table: ObjectName::new(vec![tbl_sym]),
                    partition: vec![PartitionItem {
                        column: col_sym,
                        value: Some(call),
                    }],
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let err = compile(op, graph)
            .await
            .err()
            .ok_or("expected SHOW PARTITIONS with user UDF to fail")?;
        assert!(
            err.to_string()
                .contains("SHOW PARTITIONS requires a foldable constant value"),
            "unexpected SHOW PARTITIONS error: {err}"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 0);

        // Eligible failing constant (`1 / 0`) in ANSI mode surfaces its evaluation error rather
        // than the non-foldable rejection message.
        let op_fail = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph_fail = PlanGraph::from_empty(op_fail.plan_context(), false, Origin::none());
        let site_fail = pe(graph_fail.allocate_site_id())?;
        let tbl_sym_fail = pe(graph_fail.intern_symbol("part_tbl"))?;
        let col_sym_fail = pe(graph_fail.intern_symbol("p"))?;
        let one = add_int32_lit(&mut graph_fail, 1, Origin::none())?;
        let zero = add_int32_lit(&mut graph_fail, 0, Origin::none())?;
        let div_zero = pe(graph_fail.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Divide,
                left: one,
                right: zero,
            },
            Origin::none(),
        )))?;
        let cmd_fail = pe(graph_fail.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::ShowPartitions(ShowPartitions {
                    table: ObjectName::new(vec![tbl_sym_fail]),
                    partition: vec![PartitionItem {
                        column: col_sym_fail,
                        value: Some(div_zero),
                    }],
                })),
                Origin::none(),
            )
            .with_site(site_fail),
        ))?;
        pe(graph_fail.set_command_root(cmd_fail))?;
        let fail_err = compile(op_fail, graph_fail)
            .await
            .err()
            .ok_or("expected SHOW PARTITIONS with 1/0 to fail in ANSI mode")?;
        assert!(
            !fail_err
                .to_string()
                .contains("requires a foldable constant value"),
            "expected evaluation failure rather than NotFoldable, got: {fail_err}"
        );
    }

    // 5. Lazy branches (`IF` and `COALESCE`) skip unreachable failing or UDF branches in both
    //    ANSI and non-ANSI modes.
    for ansi_mode in [true, false] {
        let config = ServicePlanConfig {
            ansi_mode,
            ..ServicePlanConfig::default()
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let t_lit = add_bool_lit(&mut graph, true, Origin::none())?;
        let ten = add_int32_lit(&mut graph, 10, Origin::none())?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let zero = add_int32_lit(&mut graph, 0, Origin::none())?;
        let div_zero = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Divide,
                left: one,
                right: zero,
            },
            Origin::none(),
        )))?;
        let if_sym = pe(graph.intern_symbol("if"))?;
        let if_call = pe(graph.add_named_call(
            vec![if_sym],
            vec![
                CallArgument {
                    name: None,
                    expression: t_lit,
                },
                CallArgument {
                    name: None,
                    expression: ten,
                },
                CallArgument {
                    name: None,
                    expression: div_zero,
                },
            ],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let coal_sym = pe(graph.intern_symbol("coalesce"))?;
        let coal_call = pe(graph.add_named_call(
            vec![coal_sym],
            vec![
                CallArgument {
                    name: None,
                    expression: ten,
                },
                CallArgument {
                    name: None,
                    expression: div_zero,
                },
            ],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![
                    SelectItem::Expression {
                        expression: if_call,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: coal_call,
                        alias: None,
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert_eq!(batches[0].num_rows(), 1);
    }

    Ok(())
}

#[tokio::test]
async fn pinned_aggregate_missing_handle_and_two_signatures() -> TestResult {
    use sail_plan_engine::runtime::{
        FunctionBindArgumentDescriptor, FunctionBindLookupRequest, FunctionDiscoverLookupRequest,
    };
    use sail_plan_service::services::{bind_function_request, discover_function_request};

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let calls_v1 = Arc::new(AtomicUsize::new(0));
    let calls_v2 = Arc::new(AtomicUsize::new(0));
    context.register_udaf(AggregateUDF::from(CountingSumUdaf {
        name: "swap_agg".to_string(),
        signature: Signature::any(1, Volatility::Immutable),
        multiplier: 5,
        calls: Arc::clone(&calls_v1),
    }));

    let mut op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let discover_req = FunctionDiscoverLookupRequest {
        site: SiteId(10),
        expression: ExpressionId(0),
        origin: Origin::none(),
        name: vec!["swap_agg".to_string()],
        inline_id: None,
        inline_is_aggregate: false,
        is_user_defined: true,
        is_internal: None,
    };
    let caps = discover_function_request(
        &op.context,
        op.kernels.as_ref(),
        &mut op.catalog_state,
        &discover_req,
    )?;
    let pinned_handle = caps
        .target_handle
        .ok_or("expected pinned aggregate handle")?;

    // Re-register with multiplier 99 during suspension.
    context.register_udaf(AggregateUDF::from(CountingSumUdaf {
        name: "swap_agg".to_string(),
        signature: Signature::any(1, Volatility::Immutable),
        multiplier: 99,
        calls: Arc::clone(&calls_v2),
    }));

    // Bind two distinct signatures (`Int32` and `Int64`) using the same pinned handle.
    for dt in [GraphDataType::Int32, GraphDataType::Int64] {
        let mut syms = SymbolTable::new();
        let mut types = Vec::new();
        let ty = pe(arg_types_push(&mut types, dt))?;
        let name = pe(syms.intern("v"))?;
        let req = FunctionBindLookupRequest {
            site: SiteId(10),
            expression: ExpressionId(0),
            origin: Origin::none(),
            name: vec!["swap_agg".to_string()],
            inline_id: None,
            is_user_defined: true,
            is_internal: None,
            discovered_target_handle: Some(pinned_handle),
            is_distinct: false,
            ignore_nulls: None,
            has_filter: false,
            has_order_by: false,
            is_window: false,
            is_generator: false,
            symbols: syms,
            data_types: types,
            values: ValueStore::new(),
            arguments: vec![FunctionBindArgumentDescriptor {
                field: GraphField::new(name, ty, true),
                alias: None,
                lambda_parameters: None,
                literal_value: None,
                constant_fragment: None,
            }],
            order_by_fields: Vec::new(),
        };
        let bound = bind_function_request(
            &op.context,
            &op.config,
            &op.eval_context,
            op.kernels.as_ref(),
            &op.catalog_state,
            &mut op.registry,
            0,
            &req,
        )?;
        let prim = bound
            .symbols
            .get(bound.primitive_name)
            .ok_or("missing bound aggregate primitive")?;
        assert!(sail_plan_backend::registry::parse_leased_udaf_id(prim).is_some());
    }

    // Missing pinned aggregate handle must fail explicitly without falling back to fresh lookup.
    let mut syms = SymbolTable::new();
    let mut types = Vec::new();
    let ty = pe(arg_types_push(&mut types, GraphDataType::Int64))?;
    let name = pe(syms.intern("v"))?;
    let missing_req = FunctionBindLookupRequest {
        site: SiteId(11),
        expression: ExpressionId(0),
        origin: Origin::none(),
        name: vec!["swap_agg".to_string()],
        inline_id: None,
        is_user_defined: true,
        is_internal: None,
        discovered_target_handle: Some(pinned_handle.wrapping_add(777)),
        is_distinct: false,
        ignore_nulls: None,
        has_filter: false,
        has_order_by: false,
        is_window: false,
        is_generator: false,
        symbols: syms,
        data_types: types,
        values: ValueStore::new(),
        arguments: vec![FunctionBindArgumentDescriptor {
            field: GraphField::new(name, ty, true),
            alias: None,
            lambda_parameters: None,
            literal_value: None,
            constant_fragment: None,
        }],
        order_by_fields: Vec::new(),
    };
    let err = bind_function_request(
        &op.context,
        &op.config,
        &op.eval_context,
        op.kernels.as_ref(),
        &op.catalog_state,
        &mut op.registry,
        0,
        &missing_req,
    )
    .err()
    .ok_or("missing pinned aggregate handle must fail")?;
    assert!(
        err.to_string()
            .contains("missing discovered function target"),
        "unexpected error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn semantic_coercions_mixed_decimals_nested_types_metadata_and_analyzed_vs_kernel()
-> TestResult {
    use sail_plan_backend::registry::{FunctionBindInput, FunctionPolicyOptions};

    let context = create_test_context()?;
    let registry = FunctionPrimitiveRegistry::with_builtins();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Mixed decimals in `coalesce(Decimal128(10, 2), Decimal128(12, 4))` expose explicit
    //    semantic coercions to the common wider decimal type.
    {
        let names = vec!["coalesce".to_string()];
        let f1 = Arc::new(Field::new("a", DataType::Decimal128(10, 2), true));
        let f2 = Arc::new(Field::new("b", DataType::Decimal128(12, 4), true));
        let input = FunctionBindInput {
            session: &context,
            name: &names,
            argument_fields: vec![f1, f2],
            argument_constants: vec![None, None],
            argument_names: vec!["a".to_string(), "b".to_string()],
            argument_aliases: vec![None, None],
            argument_lambdas: vec![None, None],
            order_by_fields: Vec::new(),
            is_distinct: false,
            is_user_defined: false,
            is_internal: None,
            ignore_nulls: None,
            has_filter: false,
            has_order_by: false,
            is_window: false,
            is_generator: false,
            ansi_mode: true,
            session_timezone: "UTC".to_string(),
            operation_timestamp_microseconds: 0,
            default_catalog: None,
            default_database: None,
            session_user_id: String::new(),
            policy_options: FunctionPolicyOptions::default(),
        };
        let out = registry.bind_function(&input)?;
        assert_eq!(out.return_field.data_type(), &DataType::Decimal128(12, 4));
        assert_eq!(out.coercions[0], Some(DataType::Decimal128(12, 4)));
        assert_eq!(out.coercions[1], None);
    }

    // 2. Nested types (`List(Int32)` and `List(Int64)`) expose widening coercion on arg 0.
    {
        let names = vec!["coalesce".to_string()];
        let f1 = Arc::new(Field::new(
            "a",
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            true,
        ));
        let f2 = Arc::new(Field::new(
            "b",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ));
        let input = FunctionBindInput {
            session: &context,
            name: &names,
            argument_fields: vec![f1, f2],
            argument_constants: vec![None, None],
            argument_names: vec!["a".to_string(), "b".to_string()],
            argument_aliases: vec![None, None],
            argument_lambdas: vec![None, None],
            order_by_fields: Vec::new(),
            is_distinct: false,
            is_user_defined: false,
            is_internal: None,
            ignore_nulls: None,
            has_filter: false,
            has_order_by: false,
            is_window: false,
            is_generator: false,
            ansi_mode: true,
            session_timezone: "UTC".to_string(),
            operation_timestamp_microseconds: 0,
            default_catalog: None,
            default_database: None,
            session_user_id: String::new(),
            policy_options: FunctionPolicyOptions::default(),
        };
        let out = registry.bind_function(&input)?;
        assert!(matches!(
            out.return_field.data_type(),
            DataType::List(item) if item.data_type() == &DataType::Int64
        ));
        assert!(out.coercions[0].is_some());
    }

    // 3. Analyzed graph inserts an explicit `ExpressionKind::Cast` before `coalesce` arg 0 so
    //    kernel inputs match analyzed types, while `Date32 + Int32` does not hoist an `Int32`
    //    cast on its `Date32` operand.
    {
        let tbl_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("i32", DataType::Int32, false).with_metadata(HashMap::from([(
                    "comment".to_string(),
                    "preserved".to_string(),
                )])),
                Field::new("i64", DataType::Int64, true),
                Field::new("d", DataType::Date32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![Some(2)])),
                Arc::new(arrow::array::Date32Array::from(vec![19000])),
            ],
        )?;
        register_mem_table(&context, "coerce_check_tbl", tbl_batch).await?;

        let config = ServicePlanConfig {
            ansi_mode: true,
            ..ServicePlanConfig::default()
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut graph, &["coerce_check_tbl"], Origin::none())?;
        let c_i32 = add_col(&mut graph, &[], "i32", Origin::none())?;
        let c_i64 = add_col(&mut graph, &[], "i64", Origin::none())?;
        let c_d = add_col(&mut graph, &[], "d", Origin::none())?;
        let c_i32_2 = add_col(&mut graph, &[], "i32", Origin::none())?;
        let coal_sym = pe(graph.intern_symbol("coalesce"))?;
        let coal = pe(graph.add_named_call(
            vec![coal_sym],
            vec![
                CallArgument {
                    name: None,
                    expression: c_i32,
                },
                CallArgument {
                    name: None,
                    expression: c_i64,
                },
            ],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let date_plus = pe(graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Add,
                left: c_d,
                right: c_i32_2,
            },
            Origin::none(),
        )))?;
        let c_i32_meta = add_col(&mut graph, &[], "i32", Origin::none())?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: scan,
                items: vec![
                    SelectItem::Expression {
                        expression: coal,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: date_plus,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: c_i32_meta,
                        alias: None,
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;

        let compiled = compile(op, graph).await?;
        let schema = compiled.output_schema();
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert!(!schema.field(0).is_nullable());
        assert_eq!(schema.field(1).data_type(), &DataType::Date32);
        assert_eq!(
            schema
                .field(2)
                .metadata()
                .get("comment")
                .map(String::as_str),
            Some("preserved")
        );

        let PlanRoot::Relation(root_id) = compiled.graph().root() else {
            return Err("expected relation root".into());
        };
        let Some(RelationKind::Project(p)) = compiled.graph().relation(root_id).map(|r| &r.kind)
        else {
            return Err("expected projection root".into());
        };
        // Arg 0 of `coalesce` must be wrapped in a semantic Cast to Int64.
        let SelectItem::Expression {
            expression: coal_expr_id,
            ..
        } = p.items[0]
        else {
            return Err("expected expression item".into());
        };
        let coal_node = compiled
            .graph()
            .expression(coal_expr_id)
            .ok_or("missing coalesce expr")?;
        let ExpressionKind::FunctionCall(fc) = &coal_node.kind else {
            return Err("expected FunctionCall for coalesce".into());
        };
        let arg0 = compiled
            .graph()
            .expression(fc.arguments[0].expression)
            .ok_or("missing coalesce arg 0")?;
        assert!(matches!(arg0.kind, ExpressionKind::Cast(_)));
        let Deferred::Ready(arg0_field) = &arg0.field else {
            return Err("missing ready field on coalesce arg 0".into());
        };
        assert_eq!(
            compiled.graph().data_type(arg0_field.data_type),
            Some(&GraphDataType::Int64)
        );

        // Date32 + Int32 must keep Date32 as operand 0 without hoisting a semantic Int32 cast.
        let SelectItem::Expression {
            expression: plus_expr_id,
            ..
        } = p.items[1]
        else {
            return Err("expected expression item".into());
        };
        let plus_node = compiled
            .graph()
            .expression(plus_expr_id)
            .ok_or("missing date plus expr")?;
        let d_arg_id = match &plus_node.kind {
            ExpressionKind::Binary { left, .. } => *left,
            ExpressionKind::FunctionCall(plus_fc) => plus_fc.arguments[0].expression,
            other => {
                return Err(format!(
                    "expected Binary or FunctionCall for date plus, got {other:?}"
                )
                .into());
            }
        };
        let d_arg = compiled
            .graph()
            .expression(d_arg_id)
            .ok_or("missing date plus arg 0")?;
        let Deferred::Ready(d_field) = &d_arg.field else {
            return Err("missing ready field on date arg 0".into());
        };
        assert_eq!(
            compiled.graph().data_type(d_field.data_type),
            Some(&GraphDataType::Date32)
        );

        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        assert_eq!(batches[0].num_rows(), 1);
    }

    // 4. Failed constant cast: ANSI=true returns an error, ANSI=false returns NULL.
    for ansi_mode in [true, false] {
        let config = ServicePlanConfig {
            ansi_mode,
            ..ServicePlanConfig::default()
        };
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let bad_str = add_string_lit(&mut graph, "not_an_int", Origin::none())?;
        let int_dt = pe(graph.add_data_type(GraphDataType::Int32))?;
        let cast_expr = pe(graph.add_expression(Expression::new(
            ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                expression: bad_str,
                target_type: int_dt,
                naming: sail_plan_core::graph::CastNaming::Cast,
                is_try: false,
            }),
            Origin::none(),
        )))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: cast_expr,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let res = async {
            let compiled = compile(op, graph).await?;
            let built = build(&context, &compiled).await?;
            collect_batches(execute_built_plan(&context, built).await?).await
        }
        .await;
        if ansi_mode {
            assert!(res.is_err(), "failed constant cast must error in ANSI mode");
        } else {
            let batches = res?;
            assert!(batches[0].column(0).is_null(0));
        }
    }

    Ok(())
}

#[tokio::test]
async fn fallible_grouping_occurrences_preserve_distinct_slots_and_error_timing() -> TestResult {
    use sail_plan_core::graph::{Aggregate, AggregateMode, GroupingSetExpression};

    let context = create_test_context()?;
    let config = ServicePlanConfig {
        ansi_mode: true,
        ..ServicePlanConfig::default()
    };
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_fallible_gs_graph = |plan_ctx: PlanContext, start: i64| -> TestResult<PlanGraph> {
        let mut graph = PlanGraph::from_empty(plan_ctx, false, Origin::none());
        let range = add_range(&mut graph, start, start + 1, 1)?;
        let div_sym = pe(graph.intern_symbol("/"))?;
        let one_a = add_int32_lit(&mut graph, 10, Origin::none())?;
        let id_a = add_col(&mut graph, &[], "id", Origin::none())?;
        let div_a = pe(graph.add_named_call(
            vec![div_sym],
            vec![
                CallArgument {
                    name: None,
                    expression: one_a,
                },
                CallArgument {
                    name: None,
                    expression: id_a,
                },
            ],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let one_b = add_int32_lit(&mut graph, 10, Origin::none())?;
        let id_b = add_col(&mut graph, &[], "id", Origin::none())?;
        let div_b = pe(graph.add_named_call(
            vec![div_sym],
            vec![
                CallArgument {
                    name: None,
                    expression: one_b,
                },
                CallArgument {
                    name: None,
                    expression: id_b,
                },
            ],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let gs = pe(graph.add_expression(Expression::new(
            ExpressionKind::GroupingSet(GroupingSetExpression::GroupingSets(vec![
                vec![div_a],
                vec![div_b],
            ])),
            Origin::none(),
        )))?;
        let count_sym = pe(graph.intern_symbol("count"))?;
        let one = add_int32_lit(&mut graph, 1, Origin::none())?;
        let cnt = pe(graph.add_system_call(
            count_sym,
            vec![CallArgument {
                name: None,
                expression: one,
            }],
            false,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let agg = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input: range,
                grouping: vec![gs],
                aggregates: vec![cnt],
                aggregate_aliases: vec![None],
                having: None,
                with_grouping_expressions: false,
                mode: AggregateMode::Single,
                slot_mapping: None,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(agg))?;
        Ok(graph)
    };

    // With `id = 0` in ANSI mode, compilation and EXPLAIN must succeed (error happens only at
    // execution time), while the deterministic fallible grouping key shares one slot across both
    // grouping sets.
    let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let graph = build_fallible_gs_graph(op.plan_context(), 0)?;
    let compiled = compile(op, graph).await?;
    let slot_mapping = compiled
        .graph()
        .relations()
        .iter()
        .find_map(|r| match &r.kind {
            RelationKind::Aggregate(a) => a.slot_mapping.as_ref(),
            _ => None,
        })
        .ok_or("expected aggregate slot mapping")?;
    assert_eq!(slot_mapping.flat_group_expressions.len(), 1);
    assert_eq!(
        slot_mapping.grouping_set_masks,
        vec![vec![false], vec![false]]
    );

    let built = build(&context, &compiled).await?;
    let exec_res = collect_batches(execute_built_plan(&context, built).await?).await;
    assert!(
        exec_res.is_err(),
        "division by zero in ANSI mode must fail at execution time"
    );

    // With `id = 2`, execution succeeds and produces 2 rows (one per grouping set).
    let op_ok = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let graph_ok = build_fallible_gs_graph(op_ok.plan_context(), 2)?;
    let batches =
        collect_batches(execute_graph_with_operation(op_ok, OriginMap::new(), graph_ok).await?)
            .await?;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 2);

    Ok(())
}

#[tokio::test]
async fn centralized_lookup_namespaces_aliases_table_functions_and_pivot_shadowing() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Register user UDFs that shadow `abs`, `count`, and `first`.
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "abs",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        100,
    )));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "count",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        77,
    )));
    context.register_udf(ScalarUDF::from(CountingUdf::new(
        "first",
        Volatility::Immutable,
        Arc::new(AtomicUsize::new(0)),
        88,
    )));

    // 1. Namespace precedence: `system.builtin.abs` and `builtin.abs` bypass user shadowing,
    //    `session.abs` and `system.session.abs` select the user UDF, aliases resolve cleanly,
    //    and unknown qualified namespaces (`other_db.abs`) are rejected.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let neg5_a = add_int32_lit(&mut graph, -5, Origin::none())?;
        let neg5_b = add_int32_lit(&mut graph, -5, Origin::none())?;
        let neg5_c = add_int32_lit(&mut graph, -5, Origin::none())?;
        let neg5_d = add_int32_lit(&mut graph, -5, Origin::none())?;
        let hi_lit = add_string_lit(&mut graph, "HI", Origin::none())?;

        let sys_sym = pe(graph.intern_symbol("system"))?;
        let builtin_sym = pe(graph.intern_symbol("builtin"))?;
        let session_sym = pe(graph.intern_symbol("session"))?;
        let abs_sym = pe(graph.intern_symbol("abs"))?;
        let lcase_sym = pe(graph.intern_symbol("lcase"))?;

        let c_sys_builtin = pe(graph.add_named_call(
            vec![sys_sym, builtin_sym, abs_sym],
            vec![CallArgument {
                name: None,
                expression: neg5_a,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let c_builtin = pe(graph.add_named_call(
            vec![builtin_sym, abs_sym],
            vec![CallArgument {
                name: None,
                expression: neg5_b,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let c_session = pe(graph.add_named_call(
            vec![session_sym, abs_sym],
            vec![CallArgument {
                name: None,
                expression: neg5_c,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let c_sys_session = pe(graph.add_named_call(
            vec![sys_sym, session_sym, abs_sym],
            vec![CallArgument {
                name: None,
                expression: neg5_d,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let c_alias = pe(graph.add_named_call(
            vec![lcase_sym],
            vec![CallArgument {
                name: None,
                expression: hi_lit,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![
                    SelectItem::Expression {
                        expression: c_sys_builtin,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: c_builtin,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: c_session,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: c_sys_session,
                        alias: None,
                        metadata: None,
                    },
                    SelectItem::Expression {
                        expression: c_alias,
                        alias: None,
                        metadata: None,
                    },
                ],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?
                .value(0),
            5
        );
        assert_eq!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?
                .value(0),
            5
        );
        assert_eq!(
            batches[0]
                .column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?
                .value(0),
            -500
        );
        assert_eq!(
            batches[0]
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?
                .value(0),
            -500
        );
        assert_eq!(
            batches[0]
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("expected StringArray")?
                .value(0),
            "hi"
        );
    }

    // Unknown qualified namespace (`other_db.abs`) must not fall back to built-ins.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let neg5 = add_int32_lit(&mut graph, -5, Origin::none())?;
        let db_sym = pe(graph.intern_symbol("other_db"))?;
        let abs_sym = pe(graph.intern_symbol("abs"))?;
        let bad_call = pe(graph.add_named_call(
            vec![db_sym, abs_sym],
            vec![CallArgument {
                name: None,
                expression: neg5,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let proj = pe(graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: range,
                items: vec![SelectItem::Expression {
                    expression: bad_call,
                    alias: None,
                    metadata: None,
                }],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(proj))?;
        assert!(compile(op, graph).await.is_err());
    }

    // 2. Pivot-generated internal `count` and `first` use system-namespace discovery and succeed
    //    even while user UDFs shadow both `count` and `first`.
    {
        let sales_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("dept", DataType::Utf8, false),
                Field::new("qtr", DataType::Utf8, false),
                Field::new("rev", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "b"])),
                Arc::new(StringArray::from(vec!["Q1", "Q2", "Q1"])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )?;
        register_mem_table(&context, "pivot_shadow_sales", sales_batch).await?;

        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut graph, &["pivot_shadow_sales"], Origin::none())?;
        let dept_col = add_col(&mut graph, &[], "dept", Origin::none())?;
        let qtr_col = add_col(&mut graph, &[], "qtr", Origin::none())?;
        let rev_col = add_col(&mut graph, &[], "rev", Origin::none())?;
        let sum_sym = pe(graph.intern_symbol("sum"))?;
        let sum_call = pe(graph.add_named_call(
            vec![sum_sym],
            vec![CallArgument {
                name: None,
                expression: rev_col,
            }],
            false,
            false,
            None,
            None,
            None,
            Vec::new(),
            Origin::none(),
        ))?;
        let site = pe(graph.allocate_site_id())?;
        let pivot_rel = pe(graph.add_relation_detached(Relation::new(
            RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(PivotSyntax {
                site,
                input: scan,
                grouping: Some(vec![dept_col]),
                aggregate: vec![sum_call],
                columns: vec![qtr_col],
                values: Vec::new(),
                resolved: Deferred::pending(),
            })),
            Origin::none(),
        )))?;
        pe(graph.set_relation_root(pivot_rel))?;
        let batches =
            collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
                .await?;
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 2);
    }

    Ok(())
}

#[tokio::test]
async fn explain_parity_on_pivot_and_zero_mutation_on_ddl_commands() -> TestResult {
    let context = create_test_context()?;
    let sales_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dept", DataType::Utf8, false),
            Field::new("qtr", DataType::Utf8, false),
            Field::new("rev", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a", "a", "b"])),
            Arc::new(StringArray::from(vec!["Q1", "Q2", "Q1"])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )?;
    register_mem_table(&context, "explain_pivot_sales", sales_batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let build_pivot_and_explain =
        |plan_ctx: PlanContext, mode: ExplainMode| -> TestResult<(PlanGraph, PlanGraph)> {
            let mut target = PlanGraph::from_empty(plan_ctx, false, Origin::none());
            let scan = add_named_scan(&mut target, &["explain_pivot_sales"], Origin::none())?;
            let dept_col = add_col(&mut target, &[], "dept", Origin::none())?;
            let qtr_col = add_col(&mut target, &[], "qtr", Origin::none())?;
            let rev_col = add_col(&mut target, &[], "rev", Origin::none())?;
            let sum_sym = pe(target.intern_symbol("sum"))?;
            let sum_call = pe(target.add_named_call(
                vec![sum_sym],
                vec![CallArgument {
                    name: None,
                    expression: rev_col,
                }],
                false,
                false,
                None,
                None,
                None,
                Vec::new(),
                Origin::none(),
            ))?;
            let site = pe(target.allocate_site_id())?;
            let pivot_rel = pe(target.add_relation_detached(Relation::new(
                RelationKind::SurfaceOp(SurfaceRelationOp::Pivot(PivotSyntax {
                    site,
                    input: scan,
                    grouping: Some(vec![dept_col]),
                    aggregate: vec![sum_call],
                    columns: vec![qtr_col],
                    values: Vec::new(),
                    resolved: Deferred::pending(),
                })),
                Origin::none(),
            )))?;
            pe(target.set_relation_root(pivot_rel))?;

            let mut explain_graph = target.clone();
            let cmd = pe(explain_graph.add_command(Command::new(
                CommandKind::Explain(Explain {
                    mode,
                    target: PlanRoot::Relation(pivot_rel),
                }),
                Origin::none(),
            )))?;
            pe(explain_graph.set_command_root(cmd))?;
            Ok((target, explain_graph))
        };

    let read_explain_string = |batches: &[RecordBatch]| -> TestResult<String> {
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected StringArray")?;
        Ok(arr.value(0).to_string())
    };

    // Compare Extended and Verbose explain across compile->build and analyze->optimize->build
    // on a PIVOT query, verifying single pivot read and equal request counts.
    for mode in [ExplainMode::Extended, ExplainMode::Verbose] {
        let op_compile = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let (_, g_compile) = build_pivot_and_explain(op_compile.plan_context(), mode)?;
        let mut metrics_compile = PlanningMetrics::default();
        let compiled = compile_graph_with_operation_metrics(
            op_compile,
            OriginMap::new(),
            g_compile,
            &mut metrics_compile,
        )
        .await?;
        assert_eq!(metrics_compile.pivot_requests, 1);
        let text_compile = read_explain_string(
            &collect_batches(
                execute_built_plan(&context, build(&context, &compiled).await?).await?,
            )
            .await?,
        )?;

        let mut op_split = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut origins_split = OriginMap::new();
        let (_, g_split) = build_pivot_and_explain(op_split.plan_context(), mode)?;
        let mut metrics_analyze = PlanningMetrics::default();
        let analyzed = analyze_with_origins_and_metrics(
            &mut op_split,
            &mut origins_split,
            g_split,
            &mut metrics_analyze,
        )
        .await?;
        let mut metrics_opt = PlanningMetrics::default();
        let compiled_split =
            optimize_with_origins_and_metrics(op_split, origins_split, analyzed, &mut metrics_opt)
                .await?;
        assert_eq!(
            metrics_analyze.pivot_requests + metrics_opt.pivot_requests,
            1
        );
        assert_eq!(
            metrics_compile.source_requests,
            metrics_analyze.source_requests + metrics_opt.source_requests
        );
        let text_split = read_explain_string(
            &collect_batches(
                execute_built_plan(&context, build(&context, &compiled_split).await?).await?,
            )
            .await?,
        )?;
        assert_eq!(
            text_compile, text_split,
            "pivot explain mismatch for {mode:?}"
        );
        if mode == ExplainMode::Verbose {
            assert!(text_compile.contains("== Planning Steps =="));
            assert!(text_compile.contains("scope="));
        }
    }

    // EXPLAIN of a mutating DDL command (`CreateTemporaryView`) must perform zero catalog
    // mutations during analysis, build, or EXPLAIN execution.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 1, 1)?;
        let view_sym = pe(graph.intern_symbol("never_created_by_explain_view"))?;
        let site = pe(graph.allocate_site_id())?;
        let ddl_cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateTemporaryView(CreateTemporaryView {
                    view: view_sym,
                    is_global: false,
                    input: range,
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        let exp_cmd = pe(graph.add_command(Command::new(
            CommandKind::Explain(Explain {
                mode: ExplainMode::Extended,
                target: PlanRoot::Command(ddl_cmd),
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(exp_cmd))?;

        let compiled = compile(op, graph).await?;
        let built = build(&context, &compiled).await?;
        let _ = collect_batches(execute_built_plan(&context, built).await?).await?;

        let mgr = context.extension::<CatalogManager>()?;
        assert!(
            mgr.get_temporary_view("never_created_by_explain_view")
                .await
                .is_err(),
            "EXPLAIN must never mutate catalog state"
        );
    }

    Ok(())
}

#[tokio::test]
async fn write_batched_scoped_expressions_scaling() -> TestResult {
    use sail_plan_core::graph::{FragmentInputId, RelationSchema};

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let run_batched_compile = |num_assignments: usize| {
        let context = context.clone();
        let config = config.clone();
        let kernels = Arc::clone(&kernels);
        async move {
            let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
            let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
            let i32_ty = pe(graph.add_data_type(GraphDataType::Int32))?;
            let id_sym = pe(graph.intern_symbol("id"))?;
            let base_sym = pe(graph.intern_symbol("base"))?;
            let t_alias = pe(graph.intern_symbol("t"))?;
            let s_alias = pe(graph.intern_symbol("s"))?;

            let target_attrs = pe(graph.allocate_attributes(&[
                GraphField::new(id_sym, i32_ty, false),
                GraphField::new(base_sym, i32_ty, true),
            ]))?;
            let mut target_rel = Relation::new(
                RelationKind::FragmentInput(FragmentInputId(0)),
                Origin::none(),
            );
            target_rel.schema = Deferred::Ready(RelationSchema::new(target_attrs));
            let target_id = pe(graph.add_relation_detached(target_rel))?;
            let target_aliased = pe(graph.add_relation_detached(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: target_id,
                    alias: t_alias,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                Origin::none(),
            )))?;

            let mut source_fields = vec![GraphField::new(id_sym, i32_ty, false)];
            for i in 0..num_assignments {
                let sym = pe(graph.intern_symbol(&format!("c_{i}")))?;
                source_fields.push(GraphField::new(sym, i32_ty, true));
            }
            let source_attrs = pe(graph.allocate_attributes(&source_fields))?;
            let mut source_rel = Relation::new(
                RelationKind::FragmentInput(FragmentInputId(1)),
                Origin::none(),
            );
            source_rel.schema = Deferred::Ready(RelationSchema::new(source_attrs));
            let source_id = pe(graph.add_relation_detached(source_rel))?;
            let source_aliased = pe(graph.add_relation_detached(Relation::new(
                RelationKind::SubqueryAlias(SubqueryAlias {
                    input: source_id,
                    alias: s_alias,
                    qualifier: Vec::new(),
                    columns: Vec::new(),
                }),
                Origin::none(),
            )))?;

            let mut items = Vec::with_capacity(num_assignments + 2);
            let t_base_only = add_col(&mut graph, &["t"], "base", Origin::none())?;
            items.push(DynamicExpression {
                expression: t_base_only,
                role: DynamicExpressionRole::Standalone,
                label: None,
                scope: ExpressionScope::relation(target_aliased),
                context: ExpressionUseContext::scalar(),
                status: DynamicExpressionStatus::Pending,
            });
            let s_id_only = add_col(&mut graph, &["s"], "id", Origin::none())?;
            items.push(DynamicExpression {
                expression: s_id_only,
                role: DynamicExpressionRole::Standalone,
                label: None,
                scope: ExpressionScope::relation(source_aliased),
                context: ExpressionUseContext::scalar(),
                status: DynamicExpressionStatus::Pending,
            });
            for i in 0..num_assignments {
                let src_ref = add_col(&mut graph, &["s"], &format!("c_{i}"), Origin::none())?;
                let tgt_ref = add_col(&mut graph, &["t"], "base", Origin::none())?;
                let sum = pe(graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::Add,
                        left: src_ref,
                        right: tgt_ref,
                    },
                    Origin::none(),
                )))?;
                items.push(DynamicExpression {
                    expression: sum,
                    role: DynamicExpressionRole::Standalone,
                    label: None,
                    scope: ExpressionScope {
                        inputs: vec![
                            ScopeInput::Relation(target_aliased),
                            ScopeInput::Relation(source_aliased),
                        ],
                    },
                    context: ExpressionUseContext::scalar(),
                    status: DynamicExpressionStatus::Pending,
                });
            }

            let mut cmd_node = Command::new(CommandKind::Noop, Origin::none());
            cmd_node.dynamic_expressions = items;
            let cmd = pe(graph.add_command(cmd_node))?;
            pe(graph.set_command_root(cmd))?;

            let mut metrics = PlanningMetrics::default();
            let compiled =
                compile_graph_with_operation_metrics(op, OriginMap::new(), graph, &mut metrics)
                    .await?;
            let PlanRoot::Command(root_cmd) = compiled.graph().root() else {
                return Err("expected command root".into());
            };
            let dynamic_len = compiled
                .graph()
                .command(root_cmd)
                .map(|c| c.dynamic_expressions.len())
                .ok_or("missing root command")?;
            assert_eq!(dynamic_len, num_assignments + 2);
            Ok::<PlanningMetrics, Box<dyn std::error::Error>>(metrics)
        }
    };

    let m2 = run_batched_compile(2).await?;
    let m10 = run_batched_compile(10).await?;
    // Parent-scoped `FragmentInput` batching compiles all target, source, and matched
    // assignments in a single schedule with zero source lookups and constant request counts.
    assert_eq!(m2.source_requests, 0);
    assert_eq!(m10.source_requests, 0);
    assert_eq!(m2.discovery_requests, m10.discovery_requests);
    assert_eq!(m2.function_bind_requests, m10.function_bind_requests);

    // Invalid cross-scope reference (`Target` referencing source-only `c_0`) must fail.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let i32_ty = pe(graph.add_data_type(GraphDataType::Int32))?;
        let id_sym = pe(graph.intern_symbol("id"))?;
        let c0_sym = pe(graph.intern_symbol("c_0"))?;

        let target_attrs =
            pe(graph.allocate_attributes(&[GraphField::new(id_sym, i32_ty, false)]))?;
        let mut target_rel = Relation::new(
            RelationKind::FragmentInput(FragmentInputId(0)),
            Origin::none(),
        );
        target_rel.schema = Deferred::Ready(RelationSchema::new(target_attrs));
        let target_id = pe(graph.add_relation_detached(target_rel))?;

        let source_attrs = pe(graph.allocate_attributes(&[GraphField::new(c0_sym, i32_ty, true)]))?;
        let mut source_rel = Relation::new(
            RelationKind::FragmentInput(FragmentInputId(1)),
            Origin::none(),
        );
        source_rel.schema = Deferred::Ready(RelationSchema::new(source_attrs));
        let _source_id = pe(graph.add_relation_detached(source_rel))?;

        let bad_ref = add_col(&mut graph, &[], "c_0", Origin::none())?;
        let mut cmd_node = Command::new(CommandKind::Noop, Origin::none());
        cmd_node.dynamic_expressions = vec![DynamicExpression {
            expression: bad_ref,
            role: DynamicExpressionRole::Standalone,
            label: None,
            scope: ExpressionScope::relation(target_id),
            context: ExpressionUseContext::scalar(),
            status: DynamicExpressionStatus::Pending,
        }];
        let cmd = pe(graph.add_command(cmd_node))?;
        pe(graph.set_command_root(cmd))?;
        assert!(
            compile(op, graph).await.is_err(),
            "Target-only scope must reject references to source-only columns"
        );
    }

    Ok(())
}

#[tokio::test]
async fn command_effects_independent_flags_drop_table_and_explain_read_only() -> TestResult {
    use sail_plan_core::graph::DropTable;

    let read_only = CommandEffects::read_only();
    assert!(read_only.is_read_only());
    assert!(!CommandEffects::session_only().is_read_only());
    let combined = CommandEffects::catalog_only().union(CommandEffects::data_only());
    assert_eq!(combined, CommandEffects::catalog_and_data());
    assert!(combined.contains(CommandEffects::catalog_only()));
    assert!(combined.contains(CommandEffects::data_only()));
    assert!(!combined.contains(CommandEffects::session_only()));

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let temp_dir = tempfile::tempdir()?;
    let manager = context.extension::<CatalogManager>()?;

    let ext_loc = temp_dir
        .path()
        .join("ext_drop")
        .to_string_lossy()
        .to_string();
    let mgr_loc = temp_dir
        .path()
        .join("mgr_drop")
        .to_string_lossy()
        .to_string();
    let col = CreateTableColumnOptions {
        name: "id".to_string(),
        data_type: DataType::Int32,
        nullable: false,
        comment: None,
        default: None,
        generated_always_as: None,
        identity: None,
        metadata: Default::default(),
    };
    manager
        .create_table(
            &["ext_drop_tbl".to_string()],
            CreateTableOptions {
                columns: vec![col.clone()],
                comment: None,
                constraints: Vec::new(),
                location: Some(ext_loc),
                format: "json".to_string(),
                partition_by: Vec::new(),
                sort_by: Vec::new(),
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::Create,
                properties: Vec::new(),
                is_external: true,
                is_write_precondition: false,
            },
        )
        .await?;
    manager
        .create_table(
            &["mgr_drop_tbl".to_string()],
            CreateTableOptions {
                columns: vec![col],
                comment: None,
                constraints: Vec::new(),
                location: Some(mgr_loc),
                format: "json".to_string(),
                partition_by: Vec::new(),
                sort_by: Vec::new(),
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::Create,
                properties: Vec::new(),
                is_external: false,
                is_write_precondition: false,
            },
        )
        .await?;

    let compile_drop = |tbl: &str| {
        let context = context.clone();
        let config = config.clone();
        let kernels = Arc::clone(&kernels);
        let tbl = tbl.to_string();
        async move {
            let op = new_direct_operation(&context, &config, kernels);
            let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
            let site = pe(graph.allocate_site_id())?;
            let sym = pe(graph.intern_symbol(&tbl))?;
            let cmd = pe(graph.add_command(
                Command::new(
                    CommandKind::Catalog(CatalogCommand::DropTable(DropTable {
                        table: ObjectName::new(vec![sym]),
                        if_exists: false,
                        purge: false,
                    })),
                    Origin::none(),
                )
                .with_site(site),
            ))?;
            pe(graph.set_command_root(cmd))?;
            let compiled = compile(op, graph).await?;
            let PlanRoot::Command(root_cmd) = compiled.graph().root() else {
                return Err("expected command root".into());
            };
            let effects = compiled
                .graph()
                .command(root_cmd)
                .and_then(|c| c.effects.as_ready().copied())
                .ok_or("missing resolved effects")?;
            Ok::<CommandEffects, Box<dyn std::error::Error>>(effects)
        }
    };

    assert_eq!(
        compile_drop("ext_drop_tbl").await?,
        CommandEffects::catalog_only()
    );
    assert_eq!(
        compile_drop("mgr_drop_tbl").await?,
        CommandEffects::catalog_and_data()
    );

    // Explain wrapping a mutating DropTable remains strictly read-only.
    let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let site = pe(graph.allocate_site_id())?;
    let sym = pe(graph.intern_symbol("mgr_drop_tbl"))?;
    let drop_cmd = pe(graph.add_command(
        Command::new(
            CommandKind::Catalog(CatalogCommand::DropTable(DropTable {
                table: ObjectName::new(vec![sym]),
                if_exists: false,
                purge: false,
            })),
            Origin::none(),
        )
        .with_site(site),
    ))?;
    let explain_cmd = pe(graph.add_command(Command::new(
        CommandKind::Explain(Explain {
            mode: ExplainMode::Simple,
            target: PlanRoot::Command(drop_cmd),
        }),
        Origin::none(),
    )))?;
    pe(graph.set_command_root(explain_cmd))?;
    let compiled = compile(op, graph).await?;
    let PlanRoot::Command(root_cmd) = compiled.graph().root() else {
        return Err("expected command root".into());
    };
    let explain_effects = compiled
        .graph()
        .command(root_cmd)
        .and_then(|c| c.effects.as_ready().copied())
        .ok_or("missing explain effects")?;
    assert!(explain_effects.is_read_only());

    Ok(())
}

#[tokio::test]
async fn write_to_format_path_rewrites_create_table_to_path_insert_in_graph() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let temp_dir = tempfile::tempdir()?;
    let out_path = temp_dir.path().join("format_path_out");

    let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let range = add_range(&mut graph, 0, 3, 1)?;
    let site = pe(graph.allocate_site_id())?;
    let fmt_sym = pe(graph.intern_symbol("json"))?;
    let path_sym = pe(graph.intern_symbol(&out_path.to_string_lossy()))?;
    let cmd = pe(graph.add_command(
        Command::new(
            CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                name: ObjectName::new(vec![fmt_sym, path_sym]),
                definition: TableDefinition::default(),
                mode: GraphCreateTableMode::Create,
                contents: TableContents::Query(WriteInput {
                    relation: range,
                    mapping: ColumnMapping::ByName,
                    options: WriteOptions::default(),
                }),
                empty_result: true,
                allow_format_path_write: true,
            })),
            Origin::none(),
        )
        .with_site(site),
    ))?;
    pe(graph.set_command_root(cmd))?;

    let mut metrics = PlanningMetrics::default();
    let compiled =
        compile_graph_with_operation_metrics(op, OriginMap::new(), graph, &mut metrics).await?;
    assert!(
        metrics.command_prepare_requests > 0,
        "expected scheduled PrepareCommand request"
    );
    let PlanRoot::Command(root_cmd) = compiled.graph().root() else {
        return Err("expected command root".into());
    };
    let resolved_cmd = compiled
        .graph()
        .command(root_cmd)
        .ok_or("missing root command")?;
    assert!(
        matches!(
            resolved_cmd.kind,
            CommandKind::Write(WriteCommand::Insert(Insert {
                target: WriteTarget::Path(_),
                ..
            }))
        ),
        "expected in-graph rewrite from CreateTable to Write::Insert(Path), got {:?}",
        resolved_cmd.kind
    );
    assert_eq!(
        resolved_cmd.effects.as_ready(),
        Some(&CommandEffects::data_only())
    );

    let built = build(&context, &compiled).await?;
    let _ = collect_batches(execute_built_plan(&context, built).await?).await?;
    assert!(
        out_path.exists(),
        "rewritten path insert must produce output"
    );

    Ok(())
}

#[tokio::test]
async fn skipped_table_save_and_temp_view_leases_exclude_inactive_body_scans() -> TestResult {
    use sail_plan_core::graph::{CommandResultContract, WriteSaveMode};

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let src_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )?;
    register_mem_table(&context, "lease_src_tbl", src_batch.clone()).await?;
    register_mem_table(&context, "existing_save_tbl", src_batch).await?;

    // 1. saveAsTable(IgnoreIfExists) on an existing table skips execution, clears executable
    //    inputs, and excludes the inactive source scan from the execution lease.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut graph, &["lease_src_tbl"], Origin::none())?;
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("existing_save_tbl"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Write(WriteCommand::Insert(Insert {
                    target: WriteTarget::Table(ObjectName::new(vec![tbl_sym])),
                    input: WriteInput {
                        relation: scan,
                        mapping: ColumnMapping::ByName,
                        options: WriteOptions::default(),
                    },
                    mode: InsertMode::Append,
                    partition: PartitionSpec::default(),
                    existence: WriteExistencePolicy::TableSave {
                        save_mode: Some(WriteSaveMode::IgnoreIfExists),
                    },
                    is_sql_insert: false,
                    resolve_format_path: true,
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        let PlanRoot::Command(root_cmd) = compiled.graph().root() else {
            return Err("expected command root".into());
        };
        let root = compiled
            .graph()
            .command(root_cmd)
            .ok_or("missing root command")?;
        assert!(root.skipped);
        assert_eq!(root.effects.as_ready(), Some(&CommandEffects::read_only()));
        assert_eq!(root.executable_inputs.as_ready().map(Vec::len), Some(0));
        let reachable = collect_reachable_resources(compiled.graph())?;
        assert!(reachable.sources.is_empty());
        assert!(reachable.site_builders.is_empty());
        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        assert!(batches.iter().all(|b| b.num_rows() == 0));
    }

    // 2. CreateTemporaryView records empty executable inputs so body scans are not retained
    //    in the command execution lease.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let scan = add_named_scan(&mut graph, &["lease_src_tbl"], Origin::none())?;
        let site = pe(graph.allocate_site_id())?;
        let view_sym = pe(graph.intern_symbol("lease_tmp_v"))?;
        let cmd = pe(graph.add_command(
            Command::new(
                CommandKind::Catalog(CatalogCommand::CreateTemporaryView(CreateTemporaryView {
                    view: view_sym,
                    is_global: false,
                    input: scan,
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: Vec::new(),
                })),
                Origin::none(),
            )
            .with_site(site),
        ))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        let reachable = collect_reachable_resources(compiled.graph())?;
        assert!(
            reachable.sources.is_empty(),
            "CreateTemporaryView must not retain body scans in execution lease"
        );
        assert_eq!(reachable.site_builders.len(), 1);
    }

    // 3. A skipped command with a ConstantBool(true) result contract still produces its
    //    Boolean status row rather than an empty batch.
    {
        let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let res_sym = pe(graph.intern_symbol("result"))?;
        let bool_ty = pe(graph.add_data_type(GraphDataType::Boolean))?;
        let mut cmd_node = Command::new(CommandKind::Noop, Origin::none());
        cmd_node.skipped = true;
        cmd_node.schema =
            Deferred::Ready(sail_plan_core::graph::Schema::new(vec![GraphField::new(
                res_sym, bool_ty, false,
            )]));
        cmd_node.result = Deferred::Ready(CommandResultContract::status_bool(true));
        cmd_node.effects = Deferred::Ready(CommandEffects::read_only());
        cmd_node.executable_inputs = Deferred::Ready(Vec::new());
        let cmd = pe(graph.add_command(cmd_node))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        let built = build(&context, &compiled).await?;
        let batches = collect_batches(execute_built_plan(&context, built).await?).await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .ok_or("expected BooleanArray")?;
        assert!(arr.value(0));
    }

    Ok(())
}

#[tokio::test]
async fn analyze_expressions_isolates_shared_roots_and_optional_proposals() -> TestResult {
    use sail_plan_service::compile::{
        ExpressionAnalysisItem, ExpressionSchemaBinding, analyze_expressions,
    };

    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let mut op = new_direct_operation(&context, &config, kernels);

    let target_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Int32, true),
    ]);
    let source_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Int64, true),
    ]);

    // Build a multi-root fragment where slot 0 and slot 1 share the exact same ExpressionId
    // for unqualified `v`, and slot 2 references a missing column as an optional proposal.
    let mut tmp = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let shared_v = add_col(&mut tmp, &[], "v", Origin::none())?;
    let missing_col = add_col(&mut tmp, &[], "no_such_col", Origin::none())?;
    let frag =
        pe(tmp.extract_expression_fragment(&[shared_v, shared_v, missing_col], None, Vec::new()))?;

    let batch = analyze_expressions(
        &mut op,
        &[
            ExpressionSchemaBinding {
                schema: &target_schema,
                qualifier: Some("t"),
                plan_id: None,
            },
            ExpressionSchemaBinding {
                schema: &source_schema,
                qualifier: Some("s"),
                plan_id: None,
            },
        ],
        &[
            ExpressionAnalysisItem {
                fragment: &frag,
                root_index: 0,
                scope: ExpressionScope::schema(0, None),
                context: ExpressionUseContext::scalar(),
                role: DynamicExpressionRole::Standalone,
                required: true,
            },
            ExpressionAnalysisItem {
                fragment: &frag,
                root_index: 1,
                scope: ExpressionScope::schema(1, None),
                context: ExpressionUseContext::scalar(),
                role: DynamicExpressionRole::Standalone,
                required: true,
            },
            ExpressionAnalysisItem {
                fragment: &frag,
                root_index: 2,
                scope: ExpressionScope::schema(0, None),
                context: ExpressionUseContext::optional_proposal(),
                role: DynamicExpressionRole::SchemaEvolutionProposal,
                required: false,
            },
        ],
    )
    .await?;

    assert_eq!(
        batch.graph().relations().len(),
        0,
        "schema-only expression analysis must not introduce synthetic scan relations"
    );
    assert_eq!(batch.expressions.len(), 3);
    assert_eq!(batch.expressions[0].1, DynamicExpressionStatus::Resolved);
    assert_eq!(batch.expressions[1].1, DynamicExpressionStatus::Resolved);
    assert_eq!(batch.expressions[2].1, DynamicExpressionStatus::Failed);
    assert_ne!(
        batch.expressions[0].0, batch.expressions[1].0,
        "shared roots under distinct scopes must resolve independently"
    );

    let target_binding = batch.schema_binding(0).ok_or("missing target binding")?;
    let source_binding = batch.schema_binding(1).ok_or("missing source binding")?;
    let resolved_0 = batch
        .graph()
        .expression(batch.expressions[0].0)
        .ok_or("missing expr 0")?;
    let resolved_1 = batch
        .graph()
        .expression(batch.expressions[1].0)
        .ok_or("missing expr 1")?;
    assert_eq!(
        resolved_0.kind,
        ExpressionKind::Column(ColumnReference::Resolved(
            target_binding.schema.attributes[1].id
        ))
    );
    assert_eq!(
        resolved_1.kind,
        ExpressionKind::Column(ColumnReference::Resolved(
            source_binding.schema.attributes[1].id
        ))
    );

    Ok(())
}

#[tokio::test]
async fn command_architecture_scheduled_normalization_and_rewrites()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_core::graph::{
        CatalogCommand, ColumnMapping, Command, CommandKind, CommandOption, CreateTable,
        CreateTableMode, CreateTemporaryView, DropTable, Explain, ExplainMode, Insert, InsertMode,
        ObjectName, PartitionSpec, PathTarget, PlanRoot, TableContents, Values, WriteCommand,
        WriteExistencePolicy, WriteInput, WriteOptions, WriteSaveMode, WriteTarget,
    };

    // 1. Ambiguous effects (`DropTable` managed vs external, `Insert` with `TableSave`) must
    //    return `None` from `declared_effects` rather than guessing before catalog lookup.
    let mut g_eff = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let tbl_sym = pe(g_eff.intern_symbol("t"))?;
    let drop_cmd = CommandKind::Catalog(CatalogCommand::DropTable(DropTable {
        table: ObjectName::new(vec![tbl_sym]),
        if_exists: false,
        purge: false,
    }));
    assert!(
        drop_cmd.declared_effects().is_none(),
        "DropTable effects depend on managed vs external catalog metadata"
    );
    let save_cmd = CommandKind::Write(WriteCommand::Insert(Insert {
        target: WriteTarget::Table(ObjectName::new(vec![tbl_sym])),
        input: WriteInput {
            relation: RelationId(0),
            mapping: ColumnMapping::ByName,
            options: WriteOptions::default(),
        },
        mode: InsertMode::Overwrite,
        partition: PartitionSpec::default(),
        existence: WriteExistencePolicy::TableSave {
            save_mode: Some(WriteSaveMode::Overwrite),
        },
        is_sql_insert: false,
        resolve_format_path: false,
    }));
    assert!(
        save_cmd.declared_effects().is_none(),
        "TableSave effects depend on target existence and provider capability"
    );

    // 2. `saveAsTable` against an absent catalog table rewrites `Write::Insert` into
    //    `Catalog::CreateTable` with `TableContents::Query` inside the authoritative `PlanGraph`.
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let op = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let one = add_int32_lit(&mut graph, 1, Origin::none())?;
    let rel = pe(graph.add_relation(Relation::new(
        RelationKind::Values(Values {
            rows: vec![vec![one]],
        }),
        Origin::none(),
    )))?;
    let site = pe(graph.allocate_site_id())?;
    let tbl = pe(graph.intern_symbol("save_target_new"))?;
    let cmd = pe(graph.add_command(
        Command::new(
            CommandKind::Write(WriteCommand::Insert(Insert {
                target: WriteTarget::Table(ObjectName::new(vec![tbl])),
                input: WriteInput {
                    relation: rel,
                    mapping: ColumnMapping::ByName,
                    options: WriteOptions::default(),
                },
                mode: InsertMode::Overwrite,
                partition: PartitionSpec::default(),
                existence: WriteExistencePolicy::TableSave {
                    save_mode: Some(WriteSaveMode::Overwrite),
                },
                is_sql_insert: false,
                resolve_format_path: false,
            })),
            Origin::none(),
        )
        .with_site(site),
    ))?;
    pe(graph.set_command_root(cmd))?;
    let compiled = compile(op, graph).await?;
    let root_cmd = match compiled.plan.graph().root() {
        PlanRoot::Command(cid) => compiled.plan.graph().command(cid).ok_or("missing root")?,
        _ => return Err("expected command root".into()),
    };
    match &root_cmd.kind {
        CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
            mode,
            contents: TableContents::Query(_),
            empty_result: true,
            ..
        })) => {
            assert_eq!(*mode, CreateTableMode::CreateOrReplace);
        }
        other => {
            return Err(format!(
                "expected saveAsTable rewrite to Catalog::CreateTable, got {other:?}"
            )
            .into());
        }
    }

    // 3. Option-derived `replaceUsing` on a path write is normalized into typed
    //    `InsertMode::ReplaceUsing` on the authoritative `PlanGraph` before `PhysicalPlan`.
    let op_opt = new_direct_operation(&context, &config, Arc::clone(&kernels));
    let mut graph_opt = PlanGraph::from_empty(op_opt.plan_context(), false, Origin::none());
    let one_opt = add_int32_lit(&mut graph_opt, 1, Origin::none())?;
    let rel_opt = pe(graph_opt.add_relation(Relation::new(
        RelationKind::Values(Values {
            rows: vec![vec![one_opt]],
        }),
        Origin::none(),
    )))?;
    let site_opt = pe(graph_opt.allocate_site_id())?;
    let loc_sym = pe(graph_opt.intern_symbol("/tmp/sail_norm_test"))?;
    let opt_key = pe(graph_opt.intern_symbol("replaceUsing"))?;
    let opt_val = pe(graph_opt.intern_symbol("col1"))?;
    let mut write_opts = WriteOptions::default();
    write_opts.options.push(CommandOption {
        key: opt_key,
        value: opt_val,
    });
    let cmd_opt = pe(graph_opt.add_command(
        Command::new(
            CommandKind::Write(WriteCommand::Insert(Insert {
                target: WriteTarget::Path(PathTarget {
                    location: Some(loc_sym),
                    provider: None,
                    file_format: None,
                    local: false,
                    row_format: None,
                    is_directory_insert: false,
                }),
                input: WriteInput {
                    relation: rel_opt,
                    mapping: ColumnMapping::ByName,
                    options: write_opts,
                },
                mode: InsertMode::Overwrite,
                partition: PartitionSpec::default(),
                existence: WriteExistencePolicy::CreateIfAbsent,
                is_sql_insert: false,
                resolve_format_path: false,
            })),
            Origin::none(),
        )
        .with_site(site_opt),
    ))?;
    pe(graph_opt.set_command_root(cmd_opt))?;
    let compiled_opt = compile(op_opt, graph_opt).await?;
    let opt_root = match compiled_opt.plan.graph().root() {
        PlanRoot::Command(cid) => compiled_opt
            .plan
            .graph()
            .command(cid)
            .ok_or("missing root")?,
        _ => return Err("expected command root".into()),
    };
    match &opt_root.kind {
        CommandKind::Write(WriteCommand::Insert(ins)) => match &ins.mode {
            InsertMode::ReplaceUsing(ru) => {
                assert_eq!(ru.columns.len(), 1);
                assert_eq!(
                    compiled_opt.plan.graph().symbols().get(ru.columns[0]),
                    Some("col1")
                );
            }
            other => {
                return Err(
                    format!("expected normalized InsertMode::ReplaceUsing, got {other:?}").into(),
                );
            }
        },
        other => return Err(format!("expected Write::Insert, got {other:?}").into()),
    }

    // 4. `EXPLAIN CREATE TEMPORARY VIEW` preserves the schema-only temp-view stub path.
    let mut g_explain = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let v1_sym = pe(g_explain.intern_symbol("v1"))?;
    let v2_sym = pe(g_explain.intern_symbol("v2"))?;
    let scan_site = pe(g_explain.allocate_site_id())?;
    let scan_rel = pe(g_explain.add_relation(Relation::new(
        RelationKind::Scan(Scan {
            source: Deferred::Pending(SourceSyntax::NamedTable {
                name: vec![v1_sym],
                options: Vec::new(),
            }),
            snapshot: Deferred::Pending(SnapshotSelector::Latest),
            read: Deferred::pending(),
            site: scan_site,
        }),
        Origin::none(),
    )))?;
    let create_tv_site = pe(g_explain.allocate_site_id())?;
    let create_tv_cmd = pe(g_explain.add_command(
        Command::new(
            CommandKind::Catalog(CatalogCommand::CreateTemporaryView(CreateTemporaryView {
                view: v2_sym,
                is_global: false,
                input: scan_rel,
                columns: None,
                if_not_exists: false,
                replace: true,
                comment: None,
                properties: Vec::new(),
            })),
            Origin::none(),
        )
        .with_site(create_tv_site),
    ))?;
    let explain_site = pe(g_explain.allocate_site_id())?;
    let explain_cmd = pe(g_explain.add_command(
        Command::new(
            CommandKind::Explain(Explain {
                target: PlanRoot::Command(create_tv_cmd),
                mode: ExplainMode::Simple,
            }),
            Origin::none(),
        )
        .with_site(explain_site),
    ))?;
    pe(g_explain.set_command_root(explain_cmd))?;
    assert!(
        sail_plan_analyzer::analysis::command::is_temp_view_schema_stub_allowed(
            &g_explain, scan_site
        ),
        "EXPLAIN CREATE TEMPORARY VIEW must allow schema-only temp-view stub lookup"
    );

    // 3. `Decorrelated` unwraps `Explain` around `Delete` and `Update` predicates containing
    //    subqueries, matching the underlying command behavior.
    for is_update in [false, true] {
        use sail_plan_core::constraint::Decorrelated;
        use sail_plan_core::graph::{
            DataType as CoreDataType, Empty, ExpressionProperties, Field as CoreField,
            RelationSchema,
        };
        use sail_plan_core::rule::Constraint;

        let mut g_corr = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
        let id_sym = pe(g_corr.intern_symbol("id"))?;
        let t_sym = pe(g_corr.intern_symbol("t"))?;
        let int_dt = pe(g_corr.add_data_type(CoreDataType::Int32))?;
        let bool_dt = pe(g_corr.add_data_type(CoreDataType::Boolean))?;
        let target_rel = pe(g_corr.add_relation(Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: false,
            }),
            schema: Deferred::Ready(RelationSchema::new(Vec::new())),
            origin: Origin::none(),
        }))?;
        let sub_rel = pe(g_corr.add_relation(Relation {
            kind: RelationKind::Empty(Empty {
                produce_one_row: true,
            }),
            schema: Deferred::Ready(RelationSchema::new(Vec::new())),
            origin: Origin::none(),
        }))?;
        let exists_expr = pe(g_corr.add_expression(Expression {
            kind: ExpressionKind::Exists {
                subquery: sub_rel,
                negated: false,
            },
            field: Deferred::Ready(CoreField::new(id_sym, bool_dt, false)),
            properties: Deferred::Ready(ExpressionProperties::pure_total()),
            origin: Origin::none(),
        }))?;
        let one_val = pe(g_corr.add_value(Value::Int32(1)))?;
        let lit_one = pe(g_corr.add_expression(Expression {
            kind: ExpressionKind::Literal(TypedValue {
                data_type: int_dt,
                value: Some(one_val),
            }),
            field: Deferred::Ready(CoreField::new(id_sym, int_dt, false)),
            properties: Deferred::Ready(ExpressionProperties::constant_total()),
            origin: Origin::none(),
        }))?;
        let write_kind = if is_update {
            CommandKind::Write(WriteCommand::Update(Update {
                target: TargetRelation {
                    name: ObjectName::new(vec![t_sym]),
                    relation: target_rel,
                    alias: None,
                },
                condition: Some(exists_expr),
                condition_source: None,
                assignments: vec![Assignment {
                    column: ColumnPath::new(vec![id_sym]),
                    value: lit_one,
                }],
            }))
        } else {
            CommandKind::Write(WriteCommand::Delete(Delete {
                target: TargetRelation {
                    name: ObjectName::new(vec![t_sym]),
                    relation: target_rel,
                    alias: None,
                },
                condition: Some(exists_expr),
                condition_source: None,
            }))
        };
        let write_cmd = pe(g_corr.add_command(Command::new(write_kind, Origin::none())))?;
        let explain_cmd = pe(g_corr.add_command(Command::new(
            CommandKind::Explain(Explain {
                target: PlanRoot::Command(write_cmd),
                mode: ExplainMode::Simple,
            }),
            Origin::none(),
        )))?;
        pe(g_corr.set_command_root(explain_cmd))?;
        assert!(
            Decorrelated::holds(&g_corr),
            "EXPLAIN wrapping DELETE/UPDATE with subquery predicate must satisfy Decorrelated"
        );
    }

    Ok(())
}

#[tokio::test]
async fn test_registry_scope_isolation_and_portable_write_rules() -> TestResult {
    use sail_plan_analyzer::analysis::{
        ColumnMappingError, InsertOptionPolicyContext, InsertTargetDisposition, InsertTargetFacts,
        NormalizedInsertPolicy, StoreAssignmentMode, WriteOptionPolicyError,
        classify_insert_target, evolve_target_schema, is_store_assignment_compatible,
        normalize_insert_option_policy, resolve_column_mapping,
    };
    use sail_plan_backend::registry::{PinnedPlanBuilder, ReachableResources, ResourceRegistry};
    use sail_plan_core::graph::{
        ColumnMapping, Command, CommandEffects, CommandKind, CommandOption,
        CommandPhysicalRequirements, CreateTableMode, DataType, Deferred, Empty, Field, Insert,
        InsertMode, ObjectName, Origin, PartitionSpec, PlanContext, PlanGraph, Relation,
        RelationKind, RelationSchema, WriteCommand, WriteDistribution, WriteExistencePolicy,
        WriteInput, WriteOptions, WritePublication, WriteSaveMode, WriteSortRequirement,
        WriteTarget,
    };
    use sail_plan_core::rule::Rule;
    use sail_plan_optimizer::physical::PlanEffects;

    fn pe<T>(
        r: Result<T, sail_plan_core::error::PlanError>,
    ) -> Result<T, Box<dyn std::error::Error>> {
        r.map_err(|e| format!("{e:?}").into())
    }

    // 1. ResourceRegistry keeps parent scope site builder intact when speculative child scope retires.
    struct LabelBuilder(&'static str);

    #[async_trait::async_trait]
    impl PinnedPlanBuilder for LabelBuilder {
        async fn build(
            &self,
            _inputs: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
            _state: &datafusion::execution::SessionState,
        ) -> sail_plan_backend::error::PlanBackendResult<
            Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        > {
            let schema = Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new(self.0, arrow::datatypes::DataType::Int64, false),
            ]));
            Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                schema,
            )))
        }
    }

    let mut registry = ResourceRegistry::for_operation(42);
    registry.register_site_builder(0, 7, Arc::new(LabelBuilder("parent_builder")));
    registry.register_site_builder(1, 7, Arc::new(LabelBuilder("speculative_builder")));
    registry.retire_scope(1);
    let mut reachable = ReachableResources::default();
    reachable.site_builders.insert(7);
    let lease = registry.into_execution_lease(&reachable)?;
    let ctx = datafusion::prelude::SessionContext::new();
    let built = lease
        .site_builder(7)
        .ok_or("missing site builder 7")?
        .build(Vec::new(), &ctx.state())
        .await?;
    assert_eq!(built.schema().field(0).name(), "parent_builder");

    // 2. Portable analyzer target classification, option normalization, column mapping,
    //    store assignment compatibility, and schema evolution.
    let mut g = PlanGraph::from_empty(PlanContext::default(), true, Origin::none());
    let tbl_sym = pe(g.intern_symbol("t"))?;
    let opt_k1 = pe(g.intern_symbol("replaceOn"))?;
    let opt_v1 = pe(g.intern_symbol("t.id = s.id"))?;
    let opt_k2 = pe(g.intern_symbol("replaceUsing"))?;
    let opt_v2 = pe(g.intern_symbol("id"))?;
    let input_rel = pe(g.add_relation_detached(Relation::new(
        RelationKind::Empty(Empty {
            produce_one_row: true,
        }),
        Origin::none(),
    )))?;
    let insert = Insert {
        target: WriteTarget::Table(ObjectName::new(vec![tbl_sym])),
        input: WriteInput {
            relation: input_rel,
            mapping: ColumnMapping::ByPosition,
            options: WriteOptions {
                options: vec![
                    CommandOption {
                        key: opt_k1,
                        value: opt_v1,
                    },
                    CommandOption {
                        key: opt_k2,
                        value: opt_v2,
                    },
                ],
                ..WriteOptions::default()
            },
        },
        mode: InsertMode::Overwrite,
        partition: PartitionSpec::default(),
        existence: WriteExistencePolicy::TableSave {
            save_mode: Some(WriteSaveMode::Overwrite),
        },
        is_sql_insert: false,
        resolve_format_path: false,
    };
    let disp = classify_insert_target(
        &insert,
        InsertTargetFacts {
            has_catalog_manager: true,
            is_path_table: false,
            target_exists: false,
            existing_in_place_overwrite: false,
            supports_replace_on_or_using: false,
            has_replace_matching_options: false,
            has_explicit_path_option: false,
        },
    )
    .map_err(|e| format!("classification error: {e:?}"))?;
    assert_eq!(
        disp,
        InsertTargetDisposition::RewriteToCreateTable {
            mode: CreateTableMode::CreateOrReplace,
            external: false,
            effects: CommandEffects::catalog_and_data(),
        }
    );
    let conflict = normalize_insert_option_policy(
        g.symbols(),
        &insert,
        InsertOptionPolicyContext {
            is_overwrite: true,
            honor_replace_where: true,
            has_existing_target: true,
            supports_replace_on: true,
            default_dynamic_partition_overwrite: false,
        },
    );
    assert_eq!(
        conflict,
        Err(WriteOptionPolicyError::IncompatibleReplaceOnUsingOrOverwriteSchema)
    );
    let mut single_opt_insert = insert.clone();
    single_opt_insert.input.options.options.pop();
    let norm = normalize_insert_option_policy(
        g.symbols(),
        &single_opt_insert,
        InsertOptionPolicyContext {
            is_overwrite: true,
            honor_replace_where: true,
            has_existing_target: true,
            supports_replace_on: true,
            default_dynamic_partition_overwrite: false,
        },
    )
    .map_err(|e| format!("option policy error: {e:?}"))?;
    assert!(matches!(
        norm,
        NormalizedInsertPolicy::ReplaceOnText {
            apply_override: true,
            ..
        }
    ));

    let i32_ty = pe(g.add_data_type(DataType::Int32))?;
    let i64_ty = pe(g.add_data_type(DataType::Int64))?;
    let id_sym = pe(g.intern_symbol("id"))?;
    let extra_sym = pe(g.intern_symbol("extra"))?;
    let target_fields = vec![Field::new(id_sym, i32_ty, false)];
    let proposed_fields = vec![
        Field::new(id_sym, i64_ty, false),
        Field::new(extra_sym, i64_ty, false),
    ];
    assert!(is_store_assignment_compatible(
        g.data_types(),
        i32_ty,
        i64_ty,
        StoreAssignmentMode::Strict
    ));
    assert!(!is_store_assignment_compatible(
        g.data_types(),
        i64_ty,
        i32_ty,
        StoreAssignmentMode::Strict
    ));
    let mapped_err = resolve_column_mapping(
        g.symbols(),
        &ColumnMapping::ByPosition,
        &target_fields,
        &proposed_fields,
        &[],
        false,
        false,
    );
    assert_eq!(
        mapped_err,
        Err(ColumnMappingError::ColumnCountMismatch {
            expected: 1,
            actual: 2
        })
    );
    let evolved = pe(evolve_target_schema(
        &mut g,
        &target_fields,
        &proposed_fields,
        false,
        true,
    ))?
    .map_err(|e| format!("{e:?}"))?;
    assert!(evolved.changed);
    assert_eq!(evolved.fields.len(), 2);
    assert_eq!(evolved.fields[0].data_type, i64_ty);
    assert!(evolved.fields[1].nullable);

    // 3. PlanEffects enforces CommandPhysicalRequirements (Repartition + Sort + extra_effects).
    let attrs = pe(g.allocate_attributes(&[Field::new(id_sym, i64_ty, false)]))?;
    let mut input_node = Relation::new(
        RelationKind::Empty(Empty {
            produce_one_row: true,
        }),
        Origin::none(),
    );
    input_node.schema = Deferred::Ready(RelationSchema::new(attrs));
    let exec_input = pe(g.add_relation_detached(input_node))?;
    let mut cmd = Command::new(
        CommandKind::Write(WriteCommand::Insert(Insert {
            target: WriteTarget::Table(ObjectName::new(vec![tbl_sym])),
            input: WriteInput {
                relation: exec_input,
                mapping: ColumnMapping::ByPosition,
                options: WriteOptions::default(),
            },
            mode: InsertMode::Append,
            partition: PartitionSpec::default(),
            existence: WriteExistencePolicy::RequireExisting,
            is_sql_insert: true,
            resolve_format_path: false,
        })),
        Origin::none(),
    );
    cmd.analysis_complete = true;
    cmd.physical_requirements = CommandPhysicalRequirements {
        required_ordering: vec![WriteSortRequirement {
            column: id_sym,
            descending: true,
            nulls_first: false,
        }],
        required_distribution: WriteDistribution::HashPartitioned(vec![id_sym]),
        publication: WritePublication::Atomic,
        extra_effects: CommandEffects::external_only(),
    };
    let cmd_id = pe(g.add_command(cmd))?;
    pe(g.set_command_root(cmd_id))?;
    let planned = pe(PlanEffects.apply(g))?;
    assert_eq!(
        planned.root(),
        sail_plan_core::graph::PlanRoot::Command(cmd_id)
    );
    let planned_cmd = planned.command(cmd_id).ok_or("missing planned command")?;
    assert_eq!(
        planned_cmd.effects,
        Deferred::Ready(CommandEffects::data_only().union(CommandEffects::external_only()))
    );
    let Deferred::Ready(exec_inputs) = &planned_cmd.executable_inputs else {
        return Err("expected ready executable_inputs".into());
    };
    assert_eq!(exec_inputs.len(), 1);
    let sort_rel = planned.relation(exec_inputs[0]).ok_or("missing sort rel")?;
    let RelationKind::Sort(sort_node) = &sort_rel.kind else {
        return Err("expected Sort wrapper for required_ordering".into());
    };
    let repart_rel = planned
        .relation(sort_node.input)
        .ok_or("missing repartition rel")?;
    assert!(matches!(repart_rel.kind, RelationKind::Repartition(_)));

    Ok(())
}
