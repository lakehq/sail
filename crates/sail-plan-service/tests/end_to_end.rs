// SPDX-License-Identifier: Apache-2.0

//! Native, spec-independent end-to-end integration tests for the unified planner.
//!
//! Every test in this file constructs portable `PlanGraph` structures directly without touching
//! Sail spec, SQL analyzer ASTs, or the temporary `migration/` adapter.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow::array::{Array, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, provider_as_source};
use datafusion::prelude::SessionContext;
use datafusion_common::{ScalarValue, not_impl_err, plan_err};
use datafusion_expr::{
    ColumnarValue, LogicalPlan, ScalarUDF, ScalarUDFImpl, Signature, TableSource, Volatility,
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
    BinaryOperator, CallArgument, CaseExpression, CatalogCommand, ColumnReference, Command,
    CommandEffect, CommandKind, CreateTableModeCmd, DataType as GraphDataType, Deferred,
    DmlCommand, ExplainModeCmd, Expression, ExpressionId, ExpressionKind, Filter, InsertModeCmd,
    Join, JoinCriteriaSyntax, JoinKind, MaintenanceCommand, Metadata, Origin, PlanContext,
    PlanGraph, PlanRoot, ProcedureCommand, Project, Range, Relation, RelationId, RelationKind,
    SaveModeCmd, SaveTypeCmd, Scan, SelectItem, SessionCommand, SnapshotSelector, SourceSyntax,
    SubqueryAlias, SymbolTable, TableColumnDefCmd, TableDefinitionCmd, TableFileFormatCmd,
    TaskPlacement, TypedValue, UnresolvedColumn, Value, WriteCommand,
};
use sail_plan_engine::schedule::{PlanningProgress, ScheduleMode, advance, start_observable};
use sail_plan_function::registry::FunctionPrimitiveRegistry;
use sail_plan_service::compile::{
    ExplainObservationOptions, PlanningMetrics, analyze, analyze_with_origins_and_metrics,
    collect_reachable_resources, compile, compile_graph_with_operation,
    compile_graph_with_operation_metrics, compile_observed_with_operation, optimize,
    optimize_with_origins_and_metrics,
};
use sail_plan_service::config::ServicePlanConfig;
use sail_plan_service::diagnostics::OriginMap;
use sail_plan_service::execute::{
    analyze_graph_schema, build, execute_built_plan, execute_graph_with_operation,
};
use sail_plan_service::explain::explain_graph_with_operation;
use sail_plan_service::operation::{CatalogLookupState, EvaluationContext, PlanningOperation};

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
struct NativeTestCatalogDisplay;

impl CatalogDisplay for NativeTestCatalogDisplay {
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
struct NativeTestPlanFormatter;

impl PlanFormatter for NativeTestPlanFormatter {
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
    let plan_service = PlanService::new(
        Box::new(NativeTestCatalogDisplay),
        Box::new(NativeTestPlanFormatter),
    );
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

fn new_native_op(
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

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn strip_line_comments_and_strings(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut in_string = false;
    while i < bytes.len() {
        if !in_string && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            break;
        }
        if bytes[i] == b'"' && (i == 0 || bytes[i - 1] != b'\\') {
            in_string = !in_string;
            out.push(' ');
            i += 1;
            continue;
        }
        if !in_string {
            out.push(bytes[i] as char);
        }
        i += 1;
    }
    out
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
    let self_test_file = workspace_root.join("crates/sail-plan-service/tests/end_to_end.rs");

    let mut violations = Vec::new();
    for crate_name in unified_crates {
        let crate_dir = workspace_root.join("crates").join(crate_name);
        let mut files = Vec::new();
        collect_rs_files(&crate_dir, &mut files);
        for file in files {
            if file.starts_with(&migration_dir) || file == self_test_file {
                continue;
            }
            let content = std::fs::read_to_string(&file)?;
            let rel = file.strip_prefix(&workspace_root)?.display();
            for (idx, raw_line) in content.lines().enumerate() {
                let code = strip_line_comments_and_strings(raw_line);
                if code.contains("sail_common::spec")
                    || code.contains("::spec::")
                    || (code.contains("use ") && code.contains("spec"))
                        && (code.contains("sail_common") || code.contains("spec::"))
                    || code.contains("crate::migration")
                    || code.contains("sail_plan_service::migration")
                    || code.contains("super::migration")
                {
                    violations.push(format!("{rel}:{}: {}", idx + 1, raw_line.trim()));
                }
            }
        }
    }
    assert!(
        violations.is_empty(),
        "Unified planner spec or reverse-migration boundary violations found:\n{}",
        violations.join("\n")
    );

    // Verify strict crate dependency hierarchy for the four portable crates.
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
        let deps_section = manifest
            .split("[dependencies]")
            .nth(1)
            .unwrap_or("")
            .split("[dev-dependencies]")
            .next()
            .unwrap_or("");
        for forbidden in forbidden_deps {
            for line in deps_section.lines() {
                let trimmed = line.trim();
                if trimmed.starts_with('#') {
                    continue;
                }
                if let Some((dep_key, _)) = trimmed.split_once('=') {
                    assert!(
                        dep_key.trim() != forbidden
                            && !dep_key.trim().starts_with(&format!("{forbidden}-")),
                        "Portable crate {crate_name} must not depend on {forbidden} (line: {trimmed})"
                    );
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
fn native_graph_interval_and_udt_metadata_round_trip_without_spec() -> TestResult {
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
    let def = TableDefinitionCmd {
        external: true,
        columns: vec![TableColumnDefCmd {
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
        file_format: Some(TableFileFormatCmd::General { format: fmt_sym }),
        row_format: None,
        partition_by: Vec::new(),
        sort_by: Vec::new(),
        bucket_by: None,
        cluster_by: None,
        mode: CreateTableModeCmd::Create,
        options: Vec::new(),
        properties: Vec::new(),
    };
    let cmd = pe(graph.add_command(Command::new(
        CommandKind::Catalog(CatalogCommand::CreateTable {
            site,
            table: vec![t_sym],
            definition: def,
        }),
        Origin::none(),
    )))?;
    pe(graph.set_command_root(cmd))?;
    Ok(graph)
}

#[tokio::test]
async fn native_graph_commands_direct_without_spec_or_adapter() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let temp_dir = tempfile::tempdir()?;

    // Noop command
    {
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Session(SessionCommand::CurrentCatalog { site }),
            Origin::none(),
        )))?;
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 1, 4, 1)?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::ShowString {
                input: range,
                num_rows: 10,
                truncate: 20,
                vertical: false,
            },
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
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Worker);
        if let PlanRoot::Command(cmd_id) = compiled.graph().root() {
            let cmd = compiled
                .graph()
                .command(cmd_id)
                .ok_or("missing root command")?;
            assert_eq!(cmd.effect.as_ready(), Some(&CommandEffect::CatalogMetadata));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let inner_cmd = match graph.root() {
            PlanRoot::Command(c) => c,
            PlanRoot::Relation(_) => return Err("expected command root".into()),
        };
        let explain_cmd = pe(graph.add_command(Command::new(
            CommandKind::Explain {
                target: PlanRoot::Command(inner_cmd),
                mode: ExplainModeCmd::Simple,
            },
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let graph = build_create_table_graph(op.plan_context(), "native_tbl", &table_loc)?;
        let _ = collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
            .await?;
        assert!(manager.get_table(&["native_tbl".to_string()]).await.is_ok());

        let op2 = new_native_op(&context, &config, Arc::clone(&kernels));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 10, 13, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let view_sym = pe(graph.intern_symbol("native_v"))?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Catalog(CatalogCommand::CreateTemporaryView {
                site,
                input: range,
                view: view_sym,
                columns: None,
                comment: None,
                properties: Vec::new(),
                if_not_exists: false,
                is_global: false,
                replace: true,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let _ = collect_batches(execute_graph_with_operation(op, OriginMap::new(), graph).await?)
            .await?;

        let op2 = new_native_op(&context, &config, Arc::clone(&kernels));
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
async fn native_graph_write_procedure_maintenance_and_dml_commands_without_spec() -> TestResult {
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
            let cmd = pe(graph.add_command(Command::new(
                CommandKind::Write(WriteCommand::Write {
                    site,
                    input: range,
                    source: Some(fmt_sym),
                    save_type: SaveTypeCmd::Path(path_sym),
                    mode: Some(SaveModeCmd::ErrorIfExists),
                    sort_columns: Vec::new(),
                    partitioning_columns: Vec::new(),
                    clustering_columns: Vec::new(),
                    bucket_by: None,
                    options: Vec::new(),
                }),
                Origin::none(),
            )))?;
            pe(graph.set_command_root(cmd))?;
            Ok(graph)
        };

        let op_explain = new_native_op(&context, &config, Arc::clone(&kernels));
        let g_explain = build_write_graph(op_explain.plan_context())?;
        let explain_text = explain_graph_with_operation(
            op_explain,
            OriginMap::new(),
            g_explain,
            ExplainModeCmd::Simple,
        )
        .await?;
        assert!(!explain_text.is_empty());
        assert!(!write_path.exists(), "EXPLAIN must never write files");

        let op_exec = new_native_op(&context, &config, Arc::clone(&kernels));
        let g_exec = build_write_graph(op_exec.plan_context())?;
        let _ =
            collect_batches(execute_graph_with_operation(op_exec, OriginMap::new(), g_exec).await?)
                .await?;
        assert!(write_path.exists(), "executing Write must create output");
    }

    // Native InsertInto with embedded expression (Replace { condition })
    {
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 1, 3, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_tbl"))?;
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
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Write(WriteCommand::InsertInto {
                site,
                input: range,
                table: vec![tbl_sym],
                mode: InsertModeCmd::Replace {
                    condition: cond,
                    condition_source: None,
                },
                partition: Vec::new(),
                if_not_exists: false,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Driver);
    }

    // Procedure command constructed natively
    {
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let proc_sym = pe(graph.intern_symbol("nonexistent_proc"))?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Procedure(ProcedureCommand::CallProcedure {
                site,
                procedure: vec![proc_sym],
                arguments: Vec::new(),
                named_arguments: Vec::new(),
            }),
            Origin::none(),
        )))?;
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let site = pe(graph.allocate_site_id())?;
        let rel_sym = pe(graph.intern_symbol("ckpt_rel_1"))?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Write(WriteCommand::RemoteCheckpoint {
                site,
                input: range,
                relation_id: rel_sym,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let compiled = compile(op, graph).await?;
        assert_eq!(compiled.graph().root_placement(), TaskPlacement::Worker);
    }
    {
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_tbl"))?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Maintenance(MaintenanceCommand::RefreshTable {
                site,
                table: vec![tbl_sym],
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected REFRESH TABLE unsupported error".into()),
            Err(e) => e,
        };
        assert!(err.to_string().contains("REFRESH TABLE"), "got: {err}");
    }
    {
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("missing_cache_tbl"))?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Maintenance(MaintenanceCommand::UncacheTable {
                site,
                table: vec![tbl_sym],
                if_exists: true,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected UNCACHE TABLE unsupported error".into()),
            Err(e) => e,
        };
        assert!(err.to_string().contains("UNCACHE TABLE"), "got: {err}");
    }

    // Native DML Delete constructed directly without spec (fails cleanly before any side effect)
    {
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let site = pe(graph.allocate_site_id())?;
        let tbl_sym = pe(graph.intern_symbol("native_tbl"))?;
        let target_scan = add_named_scan(&mut graph, &["native_tbl"], Origin::none())?;
        let pred = add_bool_lit(&mut graph, true, Origin::none())?;
        let cmd = pe(graph.add_command(Command::new(
            CommandKind::Dml(DmlCommand::Delete {
                site,
                table: vec![tbl_sym],
                table_alias: None,
                target: target_scan,
                condition: Some(pred),
                condition_source: None,
            }),
            Origin::none(),
        )))?;
        pe(graph.set_command_root(cmd))?;
        let err = match analyze(&mut op, graph).await {
            Ok(_) => return Err("expected DML error on non-lakehouse table".into()),
            Err(e) => e,
        };
        assert!(
            !err.to_string().is_empty(),
            "native DML Delete on non-lakehouse target must fail cleanly"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// 4. Callable planning boundaries: analyze + optimize + build vs compile
// ---------------------------------------------------------------------------

#[tokio::test]
async fn native_callable_boundaries_analyze_optimize_build_match_compile() -> TestResult {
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
        let abs_call = pe(graph.build_named_call(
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
        let lower_call = pe(graph.build_named_call(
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
    let mut op_a = new_native_op(&context, &config, Arc::clone(&kernels));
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
    let op_b = new_native_op(&context, &config, Arc::clone(&kernels));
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
    let op_c = new_native_op(&context, &config, Arc::clone(&kernels));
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
    let op_d = new_native_op(&context, &config, Arc::clone(&kernels));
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
async fn native_plan_time_evaluation_safety_counting_udf_and_lazy_branches() -> TestResult {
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
        let call = pe(graph.build_named_call(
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
        let mut op = new_native_op(&context, &config, Arc::clone(&kernels));
        let graph = build_udf_query(op.plan_context())?;
        let schema = analyze_graph_schema(&mut op, graph).await?;
        assert_eq!(schema.field(0).data_type(), &DataType::Int32);
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // EXPLAIN: zero invocations.
    {
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let graph = build_udf_query(op.plan_context())?;
        let _ = explain_graph_with_operation(op, OriginMap::new(), graph, ExplainModeCmd::Extended)
            .await?;
        assert_eq!(counter.load(Ordering::SeqCst), 0);
    }

    // Execution: invoked during execution and returns 70.
    {
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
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
                else_expr: Some(div_zero),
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
async fn native_typed_resources_pinned_functions_interleaved_sessions_and_epoch_zero() -> TestResult
{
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
        let call = pe(graph.build_named_call(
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
    let mut op_a = new_native_op(&session_a, &config, Arc::clone(&kernels));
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
    let op_b = new_native_op(&session_b, &config, Arc::clone(&kernels));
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
async fn native_structured_portable_diagnostics_preserve_origin_and_nested_scope() -> TestResult {
    let context = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Unresolved column with explicit Origin in OriginMap
    {
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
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
        let op = new_native_op(&context, &config, Arc::clone(&kernels));
        let mut origins = OriginMap::new();
        let fn_origin = origins.record("line 7, col 5", Some(99));
        let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
        let range = add_range(&mut graph, 0, 2, 1)?;
        let arg = add_int32_lit(&mut graph, 1, Origin::none())?;
        let fn_sym = pe(graph.intern_symbol("no_such_func_xyz"))?;
        let call = pe(graph.build_named_call(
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
async fn native_identity_traversal_self_join_and_fragment_validation() -> TestResult {
    let context = create_test_context()?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )?;
    register_mem_table(&context, "nodes", batch).await?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Self-join with aliased left/right scans of the same table.
    let op = new_native_op(&context, &config, Arc::clone(&kernels));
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
async fn native_deterministic_planning_across_registration_order() -> TestResult {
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
            let op = new_native_op(&ctx, &config, kernels);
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
