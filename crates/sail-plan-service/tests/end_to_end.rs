// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int32Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemTable;
use datafusion::datasource::{TableProvider, TableType, provider_as_source};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use datafusion_common::plan_err;
use datafusion_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableSource};
use futures::TryStreamExt;
use parquet::arrow::ArrowWriter;
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, CreateTableMode, CreateTableOptions,
};
use sail_catalog_memory::MemoryCatalogProvider;
use sail_common::spec;
use sail_common_datafusion::datasource::{DataSource, DataSourceRegistry, SinkInfo, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_data_source::formats::csv::CsvDataSource;
use sail_data_source::formats::json::JsonDataSource;
use sail_data_source::formats::parquet::ParquetDataSource;
use sail_plan_backend::registry::{ExecutionLease, FunctionKernels};
use sail_plan_core::graph::{Origin, PlanContext, PlanGraph};
use sail_plan_engine::schedule::PhysicalPlan;
use sail_plan_function::registry::FunctionPrimitiveRegistry;
use sail_plan_service::config::ServicePlanConfig;
use sail_plan_service::execute::{analyze_schema, execute_plan};
use sail_plan_service::explain::explain_plan;
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;

/// Test `TableProvider` wrapping a `MemTable` with configurable pushdown classification.
///
/// Even when reporting `Inexact`, it returns ALL rows unchanged from the underlying `MemTable` so
/// tests verify that the unified planner ALWAYS retains and executes the residual filter.
#[derive(Debug)]
struct PushdownTestTable {
    inner: MemTable,
    mode: TableProviderFilterPushDown,
}

#[async_trait]
impl TableProvider for PushdownTestTable {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion_common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![self.mode.clone(); filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        self.inner.scan(state, projection, filters, limit).await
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

fn create_test_context() -> Result<SessionContext, Box<dyn std::error::Error>> {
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
    Ok(context)
}

async fn register_catalog_table(
    context: &SessionContext,
    table_name: &str,
    format_name: &str,
    provider: Arc<dyn TableProvider>,
) -> Result<(), Box<dyn std::error::Error>> {
    let schema = provider.schema();
    let data_source_registry = context.extension::<DataSourceRegistry>()?;
    data_source_registry.register_data_source(Arc::new(MemoryTestDataSource {
        name: format_name.to_string(),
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
            metadata: Default::default(),
        })
        .collect();
    let catalog_manager = context.extension::<CatalogManager>()?;
    catalog_manager
        .create_table(
            &[table_name],
            CreateTableOptions {
                columns,
                comment: None,
                constraints: vec![],
                location: None,
                format: format_name.to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                cluster_by: None,
                mode: CreateTableMode::Create,
                properties: vec![],
                is_external: false,
                is_write_precondition: false,
            },
        )
        .await?;
    Ok(())
}

fn parse_sql(sql: &str) -> Result<spec::Plan, Box<dyn std::error::Error>> {
    let statement = parse_one_statement(sql)?;
    Ok(from_ast_statement(statement)?)
}

fn sample_batch() -> Result<(SchemaRef, RecordBatch), Box<dyn std::error::Error>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("score", DataType::Int64, true),
        Field::new("active", DataType::Boolean, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                None,
            ])),
            Arc::new(StringArray::from(vec![
                Some("Alice"),
                Some("bob"),
                None,
                Some("Charlie"),
                Some("Dave"),
            ])),
            Arc::new(Int64Array::from(vec![
                Some(-10),
                Some(20),
                Some(30),
                None,
                Some(50),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                None,
                Some(true),
            ])),
        ],
    )?;
    Ok((schema, batch))
}

#[tokio::test]
async fn test_sql_scan_nullable_filter_projection_and_pushdown_modes()
-> Result<(), Box<dyn std::error::Error>> {
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let config = ServicePlanConfig::default();

    for (i, mode) in [
        TableProviderFilterPushDown::Unsupported,
        TableProviderFilterPushDown::Inexact,
    ]
    .into_iter()
    .enumerate()
    {
        let context = create_test_context()?;
        let (schema, batch) = sample_batch()?;
        let memory_table = MemTable::try_new(Arc::clone(&schema), vec![vec![batch]])?;
        let provider = Arc::new(PushdownTestTable {
            inner: memory_table,
            mode,
        });
        register_catalog_table(&context, "people", &format!("mem_test_{i}"), provider).await?;

        let sql = "SELECT id AS person_id, upper(coalesce(name, 'unknown')) AS uname, \
                   abs(coalesce(score, 0)) AS abs_score, length(name) AS nlen \
                   FROM people \
                   WHERE (active IS TRUE OR id = 2) AND id IS NOT NULL AND id BETWEEN 1 AND 3";
        let plan = parse_sql(sql)?;

        // Analyze schema without execution.
        let analyzed_schema =
            analyze_schema(&context, &config, Arc::clone(&kernels), &plan).await?;
        let field_names: Vec<&str> = analyzed_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(field_names, vec!["person_id", "uname", "abs_score", "nlen"]);

        // Execute and collect rows.
        let stream = execute_plan(&context, &config, Arc::clone(&kernels), &plan).await?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        let mut rows: Vec<(i64, String, i64, Option<i32>)> = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("expected StringArray")?;
            let scores = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?;
            let lengths = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected Int32Array")?;
            for row in 0..batch.num_rows() {
                rows.push((
                    ids.value(row),
                    names.value(row).to_string(),
                    scores.value(row),
                    if lengths.is_null(row) {
                        None
                    } else {
                        Some(lengths.value(row))
                    },
                ));
            }
        }
        rows.sort_by_key(|row| row.0);
        assert_eq!(
            rows,
            vec![
                (1, "ALICE".to_string(), 10, Some(5)),
                (2, "BOB".to_string(), 20, Some(3)),
                (3, "UNKNOWN".to_string(), 30, None),
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_parquet_csv_json_end_to_end_and_explain() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let parquet_path = directory.path().join("data.parquet");
    let (schema, batch) = sample_batch()?;
    {
        let file = std::fs::File::create(&parquet_path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None)?;
        writer.write(&batch)?;
        writer.close()?;
    }

    let csv_path = directory.path().join("items.csv");
    std::fs::write(&csv_path, "id,label\n1,alpha\n2,beta\n3,gamma\n")?;

    let json_path = directory.path().join("events.json");
    std::fs::write(&json_path, "{\"k\": 1}\n{\"k\": 2}\n{\"k\": 3}\n")?;

    let context = create_test_context()?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let config = ServicePlanConfig::default();

    // Parquet via `<format>.<path>` SQL syntax with duplicate projected names.
    let parquet_sql = format!(
        "SELECT id, id FROM parquet.`{}` WHERE score > 15 AND active IS NOT FALSE",
        parquet_path.display()
    );
    let plan = parse_sql(&parquet_sql)?;
    let explain = explain_plan(
        &context,
        &config,
        Arc::clone(&kernels),
        &plan,
        spec::ExplainMode::Extended,
    )
    .await?;
    assert!(explain.contains("Analyzed Unified Plan"));
    assert!(explain.contains("Optimized Physical Unified Plan"));

    let stream = execute_plan(&context, &config, Arc::clone(&kernels), &plan).await?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    let mut values: Vec<(Option<i64>, Option<i64>)> = Vec::new();
    for batch in &batches {
        assert_eq!(batch.schema().fields().len(), 2);
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "id");
        let first = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array")?;
        let second = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array")?;
        for i in 0..batch.num_rows() {
            values.push((
                (!first.is_null(i)).then(|| first.value(i)),
                (!second.is_null(i)).then(|| second.value(i)),
            ));
        }
    }
    values.sort();
    // Row id=3 (score=30, active=true) and id=NULL (score=50, active=true) match.
    assert_eq!(values, vec![(None, None), (Some(3), Some(3))]);

    // CSV via `ReadDataSource` with header option.
    let csv_plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::Filter {
        input: Box::new(spec::QueryPlan::new(spec::QueryNode::Read {
            read_type: spec::ReadType::DataSource(Box::new(spec::ReadDataSource {
                format: Some("csv".to_string()),
                schema: None,
                options: vec![("header".to_string(), "true".to_string())],
                paths: vec![csv_path.display().to_string()],
                predicates: vec![],
            })),
            is_streaming: false,
        })),
        condition: spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare("="),
            arguments: vec![
                spec::Expr::UnresolvedAttribute {
                    name: spec::ObjectName::bare("label"),
                    plan_id: None,
                    is_metadata_column: false,
                },
                spec::Expr::Literal(spec::Literal::Utf8 {
                    value: Some("beta".to_string()),
                }),
            ],
            named_arguments: vec![],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        }),
    }));
    let csv_batches: Vec<RecordBatch> =
        execute_plan(&context, &config, Arc::clone(&kernels), &csv_plan)
            .await?
            .try_collect()
            .await?;
    let total_csv_rows: usize = csv_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_csv_rows, 1);

    // JSON via `<format>.<path>` SQL syntax.
    let json_plan = parse_sql(&format!(
        "SELECT k FROM json.`{}` WHERE k >= 2",
        json_path.display()
    ))?;
    let json_batches: Vec<RecordBatch> =
        execute_plan(&context, &config, Arc::clone(&kernels), &json_plan)
            .await?
            .try_collect()
            .await?;
    let total_json_rows: usize = json_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_json_rows, 2);

    Ok(())
}

#[tokio::test]
async fn test_invalid_plans_and_backend_admission_rejection()
-> Result<(), Box<dyn std::error::Error>> {
    let context = create_test_context()?;
    let (schema, batch) = sample_batch()?;
    register_catalog_table(
        &context,
        "people",
        "mem_invalid_test",
        Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
    )
    .await?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let config = ServicePlanConfig::default();

    // Unresolved column fails cleanly with diagnostic.
    let bad_column = parse_sql("SELECT nonexistent FROM people")?;
    let error = analyze_schema(&context, &config, Arc::clone(&kernels), &bad_column)
        .await
        .err()
        .ok_or("expected error for unresolved column")?;
    assert!(error.to_string().contains("unresolved column"));

    // Non-boolean filter predicate fails type check.
    let bad_filter = parse_sql("SELECT id FROM people WHERE id")?;
    let error = analyze_schema(&context, &config, Arc::clone(&kernels), &bad_filter)
        .await
        .err()
        .ok_or("expected error for non-boolean filter")?;
    assert!(error.to_string().contains("BOOLEAN"));

    // PhysicalPlan trust boundary rejects a raw unanalyzed graph.
    let raw_graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    assert!(PhysicalPlan::try_from_imported_graph(raw_graph).is_err());

    Ok(())
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct OffsetScalarUdf {
    name: String,
    offset: i64,
    signature: datafusion_expr::Signature,
}

impl OffsetScalarUdf {
    fn new(name: impl Into<String>, offset: i64) -> Self {
        Self {
            name: name.into(),
            offset,
            signature: datafusion_expr::Signature::exact(
                vec![DataType::Int64],
                datafusion_expr::Volatility::Immutable,
            ),
        }
    }
}

impl datafusion_expr::ScalarUDFImpl for OffsetScalarUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(
        &self,
        args: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        let arr = args.args[0].clone().into_array(args.number_rows)?;
        let ints = arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| datafusion_common::DataFusionError::Internal("expected Int64".into()))?;
        let out: Int64Array = ints.iter().map(|v| v.map(|x| x + self.offset)).collect();
        Ok(datafusion_expr::ColumnarValue::Array(Arc::new(out)))
    }
}

#[derive(Debug)]
struct CountingScalarUdf {
    name: String,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    signature: datafusion_expr::Signature,
}

impl PartialEq for CountingScalarUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.calls, &other.calls)
    }
}

impl Eq for CountingScalarUdf {}

impl std::hash::Hash for CountingScalarUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        Arc::as_ptr(&self.calls).hash(state);
    }
}

impl CountingScalarUdf {
    fn new(name: impl Into<String>, calls: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        Self {
            name: name.into(),
            calls,
            signature: datafusion_expr::Signature::any(1, datafusion_expr::Volatility::Immutable),
        }
    }
}

impl datafusion_expr::ScalarUDFImpl for CountingScalarUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &datafusion_expr::Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(
        &self,
        args: datafusion_expr::ScalarFunctionArgs,
    ) -> datafusion_common::Result<datafusion_expr::ColumnarValue> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(args.args[0].clone())
    }
}

#[tokio::test]
async fn test_udf_isolation_reregistration_and_signature_specialization()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::physical_plan::execute_stream;
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_service::compile::compile_spec;

    // One shared immutable built-in registry across two sessions with different operation options.
    let shared_registry = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let kernels_a: Arc<dyn FunctionKernels> =
        Arc::clone(&shared_registry) as Arc<dyn FunctionKernels>;
    let kernels_b: Arc<dyn FunctionKernels> =
        Arc::clone(&shared_registry) as Arc<dyn FunctionKernels>;
    let config = ServicePlanConfig::default();
    let config_b = ServicePlanConfig {
        map_key_dedup_policy_last_win: true,
        legacy_size_of_null: false,
        ..ServicePlanConfig::default()
    };

    let session_a = create_test_context()?;
    let session_b = create_test_context()?;
    session_a.register_udf(ScalarUDF::from(OffsetScalarUdf::new("add_offset", 10)));
    session_b.register_udf(ScalarUDF::from(OffsetScalarUdf::new("add_offset", 100)));

    let plan = parse_sql("SELECT add_offset(CAST(5 AS BIGINT)) AS out")?;

    // Interleave compiling both plans before executing either.
    let compiled_a = compile_spec(&session_a, &config, Arc::clone(&kernels_a), &plan).await?;
    let compiled_b = compile_spec(&session_b, &config_b, Arc::clone(&kernels_b), &plan).await?;
    assert_eq!(compiled_a.lease().bound_function_count(), 1);
    assert_eq!(compiled_b.lease().bound_function_count(), 1);

    // Re-register `add_offset` in session A AFTER plan A is compiled.
    session_a.register_udf(ScalarUDF::from(OffsetScalarUdf::new("add_offset", 999)));

    // Execute the already-bound plan A: it MUST still execute the +10 implementation.
    let exec_a = build_execution_plan(
        &compiled_a.plan,
        compiled_a.lease(),
        compiled_a.kernels(),
        &session_a.state(),
    )
    .await?;
    let batches_a: Vec<RecordBatch> = execute_stream(exec_a, session_a.task_ctx())?
        .try_collect()
        .await?;
    let val_a = batches_a[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    assert_eq!(val_a, 15);

    // Execute plan B: it MUST execute the +100 implementation.
    let exec_b = build_execution_plan(
        &compiled_b.plan,
        compiled_b.lease(),
        compiled_b.kernels(),
        &session_b.state(),
    )
    .await?;
    let batches_b: Vec<RecordBatch> = execute_stream(exec_b, session_b.task_ctx())?
        .try_collect()
        .await?;
    let val_b = batches_b[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    assert_eq!(val_b, 105);

    // Newly compiled plan on session A observes the updated +999 implementation.
    let batches_a2: Vec<RecordBatch> =
        execute_plan(&session_a, &config, Arc::clone(&kernels_a), &plan)
            .await?
            .try_collect()
            .await?;
    let val_a2 = batches_a2[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    assert_eq!(val_a2, 1004);

    // Verify missing leased function fails backend construction directly.
    assert!(
        build_execution_plan(
            &compiled_a.plan,
            &ExecutionLease::empty(),
            kernels_a.as_ref(),
            &session_a.state(),
        )
        .await
        .is_err()
    );

    // Verify polymorphic calls with different bound signatures do not collide.
    let poly_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    session_a.register_udf(ScalarUDF::from(CountingScalarUdf::new(
        "echo_any",
        Arc::clone(&poly_calls),
    )));
    let poly_plan = parse_sql("SELECT echo_any(CAST(7 AS BIGINT)) AS a, echo_any('hi') AS b")?;
    let poly_compiled =
        compile_spec(&session_a, &config, Arc::clone(&kernels_a), &poly_plan).await?;
    assert_eq!(poly_compiled.lease().bound_function_count(), 2);
    assert_eq!(poly_calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    let poly_exec = build_execution_plan(
        &poly_compiled.plan,
        poly_compiled.lease(),
        poly_compiled.kernels(),
        &session_a.state(),
    )
    .await?;
    let poly_batches: Vec<RecordBatch> = execute_stream(poly_exec, session_a.task_ctx())?
        .try_collect()
        .await?;
    let col0 = poly_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    let col1 = poly_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0);
    assert_eq!(col0, 7);
    assert_eq!(col1, "hi");
    assert_eq!(poly_calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    Ok(())
}

#[tokio::test]
async fn test_no_unsafe_udf_evaluation_during_schema_analysis_and_scope_retirement()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::registry::{BoundFunctionImplementation, ResourceRegistry};

    let context = create_test_context()?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let config = ServicePlanConfig::default();

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    context.register_udf(ScalarUDF::from(CountingScalarUdf::new(
        "side_effect_udf",
        Arc::clone(&calls),
    )));

    let plan = parse_sql(
        "SELECT side_effect_udf(CAST(42 AS BIGINT)) AS a, abs(side_effect_udf(CAST(-5 AS BIGINT))) AS b",
    )?;
    let schema = analyze_schema(&context, &config, Arc::clone(&kernels), &plan).await?;
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    // Scope retirement releases unused bound functions cleanly.
    let mut registry = ResourceRegistry::new();
    let udf = Arc::new(ScalarUDF::from(OffsetScalarUdf::new("tmp", 1)));
    let id1 =
        registry.register_bound_function(10, BoundFunctionImplementation::Scalar(udf.clone()));
    let id2 = registry.register_bound_function(20, BoundFunctionImplementation::Scalar(udf));
    assert_eq!(registry.bound_function_count(), 2);
    registry.retire_scope(10);
    assert_eq!(registry.bound_function_count(), 1);
    assert!(registry.bound_function(id1).is_none());
    assert!(registry.bound_function(id2).is_some());

    Ok(())
}

#[tokio::test]
async fn test_operation_timestamp_unix_epoch_and_database_snapshot()
-> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::{Date32Array, TimestampMicrosecondArray};
    use sail_catalog::provider::CreateDatabaseOptions;
    use sail_plan_core::graph::ExpressionKind;
    use sail_plan_service::compile::{analyze_spec, compile_spec_with_operation};
    use sail_plan_service::operation::PlanningOperation;

    let context = create_test_context()?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Injected Unix epoch (0) must be preserved without falling back to the wall clock,
    // and query-stable values must materialize as typed graph literals.
    let epoch_config = ServicePlanConfig {
        operation_timestamp_microseconds: Some(0),
        ..Default::default()
    };
    let ts_plan = parse_sql(
        "SELECT current_timestamp() AS ts, current_date() AS dt, unix_timestamp() AS ut, \
         current_catalog() AS cat, current_database() AS db",
    )?;
    let (analyzed, _) =
        analyze_spec(&context, &epoch_config, Arc::clone(&kernels), &ts_plan).await?;
    let literal_count = analyzed
        .graph()
        .expressions()
        .iter()
        .filter(|e| matches!(e.kind, ExpressionKind::Literal(_)))
        .count();
    assert!(literal_count >= 5);

    let batches: Vec<RecordBatch> =
        execute_plan(&context, &epoch_config, Arc::clone(&kernels), &ts_plan)
            .await?
            .try_collect()
            .await?;
    let ts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or("expected TimestampMicrosecondArray")?
        .value(0);
    let dt = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or("expected Date32Array")?
        .value(0);
    let ut = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    let cat = batches[0]
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0);
    let db = batches[0]
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0);
    assert_eq!(ts, 0);
    assert_eq!(dt, 0);
    assert_eq!(ut, 0);
    assert_eq!(cat, "sail");
    assert_eq!(db, "default");

    // 2. Active database snapshot isolation: changing the active database after creating a
    // PlanningOperation must not change unqualified lookups or current_database() for that statement.
    let catalog_manager = context.extension::<CatalogManager>()?;
    for db_name in ["db_a", "db_b"] {
        catalog_manager
            .create_database(
                &[db_name],
                CreateDatabaseOptions {
                    comment: None,
                    location: None,
                    if_not_exists: true,
                    properties: vec![],
                },
            )
            .await?;
    }
    let single_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    catalog_manager.set_default_database(vec!["db_a"]).await?;
    register_catalog_table(
        &context,
        "items",
        "mem_db_a",
        Arc::new(MemTable::try_new(
            Arc::clone(&single_schema),
            vec![vec![RecordBatch::try_new(
                Arc::clone(&single_schema),
                vec![Arc::new(Int64Array::from(vec![10]))],
            )?]],
        )?),
    )
    .await?;
    catalog_manager.set_default_database(vec!["db_b"]).await?;
    register_catalog_table(
        &context,
        "items",
        "mem_db_b",
        Arc::new(MemTable::try_new(
            Arc::clone(&single_schema),
            vec![vec![RecordBatch::try_new(
                Arc::clone(&single_schema),
                vec![Arc::new(Int64Array::from(vec![20]))],
            )?]],
        )?),
    )
    .await?;

    // Start the operation while db_a is active, then switch session default database to db_b.
    catalog_manager.set_default_database(vec!["db_a"]).await?;
    let op = PlanningOperation::new(
        &context,
        &ServicePlanConfig::default(),
        Arc::clone(&kernels),
    );
    catalog_manager.set_default_database(vec!["db_b"]).await?;

    let query = parse_sql("SELECT v, current_database() AS db FROM items")?;
    let compiled = compile_spec_with_operation(op, &query).await?;
    let exec = sail_plan_backend::datafusion::build_execution_plan(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &context.state(),
    )
    .await?;
    let out_batches: Vec<RecordBatch> =
        datafusion::physical_plan::execute_stream(exec, context.task_ctx())?
            .try_collect()
            .await?;
    let v = out_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    let captured_db = out_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or("expected StringArray")?
        .value(0);
    assert_eq!(v, 10);
    assert_eq!(captured_db, "db_a");

    Ok(())
}

#[tokio::test]
async fn test_rust_alias_discovery_public_listing_and_system_namespace_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::physical_plan::execute_stream;
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_service::compile::compile_spec;

    // 1. Register a brand-new public aggregate alias and a private scalar alias in Rust
    //    without touching any analyzer name lists or YAML files.
    let mut registry = FunctionPrimitiveRegistry::with_builtins();
    registry.register_alias("sail_custom_total_alias", "sum", true)?;
    registry.register_alias("sail_private_abs_alias", "abs", false)?;
    // Conflicting alias registration must be rejected.
    assert!(
        registry
            .register_alias("sail_custom_total_alias", "avg", true)
            .is_err()
    );

    let kernels: Arc<dyn FunctionKernels> = Arc::new(registry);
    let statuses = kernels.list_built_in_function_statuses();
    let names: std::collections::HashSet<&str> = statuses.iter().map(|s| s.name.as_str()).collect();
    assert!(names.contains("sail_custom_total_alias"));
    assert!(names.contains("+"));
    assert!(names.contains("range"));
    assert!(!names.contains("sail_private_abs_alias"));
    assert!(!names.contains("spark_cast_to_udt"));

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();

    // Execute the newly registered aggregate alias through full discovery, desugaring, and binding.
    let alias_plan = parse_sql(
        "SELECT sail_custom_total_alias(v) AS total FROM VALUES (10), (20), (30) AS t(v)",
    )?;
    let compiled = compile_spec(&session, &config, Arc::clone(&kernels), &alias_plan).await?;
    let exec = build_execution_plan(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &session.state(),
    )
    .await?;
    let batches: Vec<RecordBatch> = execute_stream(exec, session.task_ctx())?
        .try_collect()
        .await?;
    let total = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    assert_eq!(total, 60);

    // 2. Register a user-defined scalar UDF named `count` and prove `system.builtin.count` and
    //    `builtin.count` bypass user shadowing while invalid qualifiers do not match built-ins.
    session.register_udf(ScalarUDF::from(OffsetScalarUdf::new("count", 9000)));

    let sys_plan = parse_sql(
        "SELECT system.builtin.count(v) AS c1, builtin.count(v) AS c2 FROM VALUES (1), (2), (3) AS t(v)",
    )?;
    let compiled_sys = compile_spec(&session, &config, Arc::clone(&kernels), &sys_plan).await?;
    let exec_sys = build_execution_plan(
        &compiled_sys.plan,
        compiled_sys.lease(),
        compiled_sys.kernels(),
        &session.state(),
    )
    .await?;
    let sys_batches: Vec<RecordBatch> = execute_stream(exec_sys, session.task_ctx())?
        .try_collect()
        .await?;
    let c1 = sys_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    let c2 = sys_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected Int64Array")?
        .value(0);
    assert_eq!((c1, c2), (3, 3));

    // 3. Qualified non-builtin name must NOT silently strip the qualifier to match a built-in.
    let bad_qual_plan = parse_sql("SELECT default.abs(-5) AS v")?;
    assert!(
        compile_spec(&session, &config, Arc::clone(&kernels), &bad_qual_plan)
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
async fn test_portable_expansion_metadata_and_safe_explain()
-> Result<(), Box<dyn std::error::Error>> {
    use arrow::array::BooleanArray;
    use datafusion::physical_plan::execute_stream;
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_core::graph::{BinaryOperator, ExpressionKind, UnaryOperator};
    use sail_plan_service::compile::{analyze_spec, compile_spec};
    use sail_plan_service::explain::explain_plan;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Safe single-evaluation portable expansions (`isnull`, `isnotnull`, `nvl2`, `equal_null`)
    //    materialize as native graph nodes without retaining `FunctionCall` wrappers and preserve
    //    lazy branch evaluation (unreachable divide-by-zero / raise_error does not trigger).
    let expand_plan = parse_sql(
        "SELECT isnull(a) AS n1, isnotnull(a) AS n2, equal_null(a, b) AS eq, \
         nvl2(a, 10, raise_error('unreachable')) AS lazy_ok \
         FROM VALUES (1, 1), (CAST(NULL AS INT), CAST(NULL AS INT)) AS t(a, b)",
    )?;
    let (analyzed, _) = analyze_spec(&session, &config, Arc::clone(&kernels), &expand_plan).await?;
    let graph = analyzed.graph();
    let has_is_null = graph.expressions().iter().any(|e| {
        matches!(
            e.kind,
            ExpressionKind::Unary {
                operator: UnaryOperator::IsNull,
                ..
            }
        )
    });
    let has_is_not_null = graph.expressions().iter().any(|e| {
        matches!(
            e.kind,
            ExpressionKind::Unary {
                operator: UnaryOperator::IsNotNull,
                ..
            }
        )
    });
    let has_is_not_distinct = graph.expressions().iter().any(|e| {
        matches!(
            e.kind,
            ExpressionKind::Binary {
                operator: BinaryOperator::IsNotDistinctFrom,
                ..
            }
        )
    });
    let has_case = graph
        .expressions()
        .iter()
        .any(|e| matches!(e.kind, ExpressionKind::Case(_)));
    assert!(has_is_null);
    assert!(has_is_not_null);
    assert!(has_is_not_distinct);
    assert!(has_case);

    // Execute a query with lazy `nvl2` where the non-taken branch is `raise_error`.
    let lazy_plan = parse_sql(
        "SELECT isnull(a) AS n1, isnotnull(a) AS n2, equal_null(a, b) AS eq, \
         nvl2(a, 10, raise_error('unreachable')) AS lazy_ok \
         FROM VALUES (1, 1) AS t(a, b)",
    )?;
    let compiled = compile_spec(&session, &config, Arc::clone(&kernels), &lazy_plan).await?;
    let exec = build_execution_plan(
        &compiled.plan,
        compiled.lease(),
        compiled.kernels(),
        &session.state(),
    )
    .await?;
    let batches: Vec<RecordBatch> = execute_stream(exec, session.task_ctx())?
        .try_collect()
        .await?;
    let n1 = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or("expected BooleanArray")?
        .value(0);
    let n2 = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or("expected BooleanArray")?
        .value(0);
    let eq = batches[0]
        .column(2)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or("expected BooleanArray")?
        .value(0);
    let lazy_ok = batches[0]
        .column(3)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected Int32Array")?
        .value(0);
    assert!(!n1);
    assert!(n2);
    assert!(eq);
    assert_eq!(lazy_ok, 10);

    // 2. Type-preserving aggregates (`min`, `max`, `sum`) preserve Spark interval metadata while
    //    type-changing aggregates (`count`) do not carry the input interval metadata.
    let meta_plan = parse_sql(
        "SELECT min(INTERVAL '1' DAY) AS min_iv, max(INTERVAL '1' DAY) AS max_iv, \
         count(INTERVAL '1' DAY) AS cnt_iv",
    )?;
    let meta_schema = analyze_schema(&session, &config, Arc::clone(&kernels), &meta_plan).await?;
    assert!(
        meta_schema
            .field(0)
            .metadata()
            .contains_key(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
    );
    assert!(
        meta_schema
            .field(1)
            .metadata()
            .contains_key(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
    );
    assert!(
        !meta_schema
            .field(2)
            .metadata()
            .contains_key(sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
    );

    // 3. EXPLAIN must never invoke user-defined UDFs during planning.
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    session.register_udf(ScalarUDF::from(CountingScalarUdf::new(
        "explain_probe_udf",
        Arc::clone(&calls),
    )));
    let probe_plan = parse_sql("SELECT explain_probe_udf(CAST(7 AS BIGINT)) AS v")?;
    let explained = explain_plan(
        &session,
        &config,
        Arc::clone(&kernels),
        &probe_plan,
        sail_common::spec::ExplainMode::Extended,
    )
    .await?;
    assert!(!explained.is_empty());
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);

    Ok(())
}

#[tokio::test]
async fn test_optimizer_system_binding_shadowing_and_trust_boundary()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::physical_plan::execute_stream;
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_core::graph::{FunctionPrimitiveKey, RelationKind};
    use sail_plan_service::compile::compile_spec;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Register user-defined UDFs shadowing ALL THREE optimizer-generated names (`count`,
    // `grouping_id`, `row_number`). Optimizer rewrites MUST bind them through the system
    // namespace so user shadowing cannot hijack subquery decorrelation.
    session.register_udf(ScalarUDF::from(OffsetScalarUdf::new("count", 9001)));
    session.register_udf(ScalarUDF::from(OffsetScalarUdf::new("grouping_id", 9002)));
    session.register_udf(ScalarUDF::from(OffsetScalarUdf::new("row_number", 9003)));

    // 1. Correlated EXISTS inside projection (triggers `lower_exists_via_left_join_agg` -> `count`).
    let exists_plan = parse_sql(
        "SELECT t1.a, EXISTS(SELECT 1 FROM VALUES (1), (2) AS t2(b) WHERE t2.b = t1.a) AS matched \
         FROM VALUES (1), (3) AS t1(a) ORDER BY t1.a",
    )?;
    let exists_batches: Vec<RecordBatch> =
        execute_plan(&session, &config, Arc::clone(&kernels), &exists_plan)
            .await?
            .try_collect()
            .await?;
    let total_rows: usize = exists_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);

    // 2. Correlated scalar subquery with ORDER BY + LIMIT 1 (triggers `build_row_number_window_relation` -> `row_number`).
    let corr_limit_plan = parse_sql(
        "SELECT t1.a, \
         (SELECT t2.v FROM VALUES (1, 10), (1, 20), (2, 30) AS t2(k, v) \
          WHERE t2.k = t1.a ORDER BY t2.v DESC LIMIT 1) AS top_v \
         FROM VALUES (1), (2) AS t1(a) ORDER BY t1.a",
    )?;
    let corr_batches: Vec<RecordBatch> =
        execute_plan(&session, &config, Arc::clone(&kernels), &corr_limit_plan)
            .await?
            .try_collect()
            .await?;
    let mut vals = Vec::new();
    for batch in &corr_batches {
        let col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?;
        for row in 0..batch.num_rows() {
            vals.push(col.value(row));
        }
    }
    assert_eq!(vals, vec![20, 30]);

    // 3. Grouping sets with `grouping()` and `grouping_id()` execute via explicit portable
    //    `AggregateSlotMapping` without semantic matching in the backend.
    let gsets_plan = parse_sql(
        "SELECT a, b, grouping(a) AS ga, grouping_id(a, b) AS gid, sum(v) AS s \
         FROM VALUES (1, 10, 5), (1, 20, 7) AS t(a, b, v) \
         GROUP BY GROUPING SETS ((a, b), (a), ()) \
         ORDER BY gid, a, b",
    )?;
    let compiled_gsets = compile_spec(&session, &config, Arc::clone(&kernels), &gsets_plan).await?;
    let has_slot_mapping = compiled_gsets
        .graph()
        .relations()
        .iter()
        .any(|r| matches!(&r.kind, RelationKind::Aggregate(agg) if agg.slot_mapping.is_some()));
    assert!(has_slot_mapping);
    let gsets_exec = build_execution_plan(
        &compiled_gsets.plan,
        compiled_gsets.lease(),
        compiled_gsets.kernels(),
        &session.state(),
    )
    .await?;
    let gsets_batches: Vec<RecordBatch> = execute_stream(gsets_exec, session.task_ctx())?
        .try_collect()
        .await?;
    let gsets_rows: usize = gsets_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(gsets_rows, 4);

    // 4. Backend construction rejects tampered primitive versions on an imported `PhysicalPlan`.
    let simple_plan = parse_sql("SELECT abs(a) AS v FROM VALUES (-5) AS t(a)")?;
    let compiled_simple =
        compile_spec(&session, &config, Arc::clone(&kernels), &simple_plan).await?;
    let mut bad_graph = compiled_simple.graph().clone();
    let orig_def = bad_graph
        .resources()
        .functions
        .first()
        .cloned()
        .ok_or("expected bound function definition")?;
    let mut bad_def = orig_def;
    bad_def.key.version = 999;
    bad_def.primitive = FunctionPrimitiveKey {
        name: bad_def.primitive.name,
        version: 999,
    };
    let bad_fn_id = bad_graph
        .resources_mut()
        .add_function(bad_def)
        .map_err(|e| format!("{e:?}"))?;
    let call_expr_id = bad_graph
        .expressions()
        .iter()
        .enumerate()
        .find_map(|(i, e)| {
            matches!(
                e.kind,
                sail_plan_core::graph::ExpressionKind::FunctionCall(_)
            )
            .then_some(sail_plan_core::graph::ExpressionId(i as u32))
        })
        .ok_or("expected FunctionCall expression")?;
    if let Some(expr) = bad_graph.expression_mut(call_expr_id)
        && let sail_plan_core::graph::ExpressionKind::FunctionCall(call) = &mut expr.kind
    {
        call.function = sail_plan_core::graph::Deferred::Ready(bad_fn_id);
    }
    let imported =
        PhysicalPlan::try_from_imported_graph(bad_graph).map_err(|e| format!("{e:?}"))?;
    assert!(
        build_execution_plan(
            &imported,
            compiled_simple.lease(),
            compiled_simple.kernels(),
            &session.state(),
        )
        .await
        .is_err()
    );

    Ok(())
}

#[tokio::test]
async fn test_native_dml_placement_and_attachment_removal() -> Result<(), Box<dyn std::error::Error>>
{
    use sail_plan_core::graph::{
        BinaryOperator, ColumnReference, Command, CommandKind, DataType as CoreDataType, Deferred,
        DmlCommand, DmlExprScope, Expression, ExpressionKind, Field as CoreField, LocalRelation,
        Relation, RelationKind, RelationSchema, ScopedDmlExpr, SubqueryAlias, TaskPlacement,
        UnresolvedColumn,
    };
    use sail_plan_engine::schedule::{
        PlanningOutput, PlanningProgress, ScheduleMode, advance, start,
    };
    use sail_plan_service::compile::compile_spec;
    use sail_plan_service::execute::build_physical_plan_with_placement;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Authoritative TaskPlacement: ordinary query -> Worker, temp view -> Driver.
    let select_plan = parse_sql("SELECT 1 AS a")?;
    let built_select =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &select_plan)
            .await?;
    assert_eq!(built_select.placement, TaskPlacement::Worker);
    assert!(!built_select.is_driver());

    let create_view_plan = parse_sql("CREATE TEMPORARY VIEW placement_no_mutate AS SELECT 1 AS a")?;
    // Schema analysis and EXPLAIN must not create the temporary view.
    let _ = analyze_schema(&session, &config, Arc::clone(&kernels), &create_view_plan).await?;
    let _ = explain_plan(
        &session,
        &config,
        Arc::clone(&kernels),
        &create_view_plan,
        spec::ExplainMode::Extended,
    )
    .await?;
    let catalog_manager = session.extension::<CatalogManager>()?;
    assert!(
        catalog_manager
            .get_temporary_view("placement_no_mutate")
            .await
            .is_err(),
        "analyze_schema and EXPLAIN must not mutate temporary views"
    );

    let built_view = build_physical_plan_with_placement(
        &session,
        &config,
        Arc::clone(&kernels),
        &create_view_plan,
    )
    .await?;
    assert_eq!(built_view.placement, TaskPlacement::Driver);
    assert!(built_view.is_driver());
    assert!(
        catalog_manager
            .get_temporary_view("placement_no_mutate")
            .await
            .is_err(),
        "building physical plan must not execute side effects before ExecutionPlan::execute"
    );

    // 2. Two independent LocalRelation temporary views in the same operation do not collide.
    let make_local_view = |view_name: &str, fields: Vec<(&str, spec::DataType)>| {
        let schema = spec::Schema {
            fields: fields
                .into_iter()
                .map(|(name, data_type)| spec::Field {
                    name: name.to_string(),
                    data_type,
                    nullable: true,
                    metadata: Vec::new(),
                })
                .collect::<Vec<_>>()
                .into(),
        };
        let input = spec::QueryPlan::new(spec::QueryNode::LocalRelation {
            data: None,
            schema: Some(schema),
        });
        spec::Plan::Command(spec::CommandPlan::new(
            spec::CommandNode::CreateTemporaryView {
                view: spec::Identifier::from(view_name),
                is_global: false,
                definition: spec::TemporaryViewDefinition {
                    input: Box::new(input),
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: Vec::new(),
                },
            },
        ))
    };
    let v1 = make_local_view(
        "local_rel_outer",
        vec![
            ("id", spec::DataType::Int32),
            ("k", spec::DataType::Int32),
            ("v", spec::DataType::Int32),
        ],
    );
    let v2 = make_local_view(
        "local_rel_inner",
        vec![("k", spec::DataType::Int32), ("v", spec::DataType::Int32)],
    );
    let _ = execute_plan(&session, &config, Arc::clone(&kernels), &v1)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let _ = execute_plan(&session, &config, Arc::clone(&kernels), &v2)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let in_query = parse_sql(
        "SELECT id FROM local_rel_outer o WHERE o.k IN (SELECT r.k FROM local_rel_inner r)",
    )?;
    let compiled_in = compile_spec(&session, &config, Arc::clone(&kernels), &in_query).await?;
    assert_eq!(compiled_in.output_schema().fields().len(), 1);
    assert_eq!(compiled_in.output_schema().field(0).name(), "id");

    // 3. Native portable CommandKind::Dml(ScopedExpressions) enforces explicit visibility scopes.
    let mut graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    let i32_dt = graph
        .add_data_type(CoreDataType::Int32)
        .map_err(|e| format!("{e:?}"))?;
    let t_col = graph
        .intern_symbol("t_only")
        .map_err(|e| format!("{e:?}"))?;
    let s_col = graph
        .intern_symbol("s_only")
        .map_err(|e| format!("{e:?}"))?;
    let t_alias = graph.intern_symbol("t").map_err(|e| format!("{e:?}"))?;
    let s_alias = graph.intern_symbol("s").map_err(|e| format!("{e:?}"))?;
    let t_attrs = graph
        .allocate_attributes(&[CoreField::new(t_col, i32_dt, false)])
        .map_err(|e| format!("{e:?}"))?;
    let s_attrs = graph
        .allocate_attributes(&[CoreField::new(s_col, i32_dt, false)])
        .map_err(|e| format!("{e:?}"))?;
    let t_site = graph.allocate_site_id().map_err(|e| format!("{e:?}"))?;
    let s_site = graph.allocate_site_id().map_err(|e| format!("{e:?}"))?;
    let t_bind = graph
        .intern_symbol("t_bind")
        .map_err(|e| format!("{e:?}"))?;
    let s_bind = graph
        .intern_symbol("s_bind")
        .map_err(|e| format!("{e:?}"))?;
    let t_rel = graph
        .add_relation_detached(Relation {
            kind: RelationKind::LocalRelation(LocalRelation {
                site: t_site,
                binding_id: t_bind,
            }),
            schema: Deferred::Ready(RelationSchema::new(t_attrs)),
            origin: Origin::none(),
        })
        .map_err(|e| format!("{e:?}"))?;
    let t_rel = graph
        .add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: t_rel,
                alias: t_alias,
                qualifier: Vec::new(),
                columns: Vec::new(),
            }),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;
    let s_rel = graph
        .add_relation_detached(Relation {
            kind: RelationKind::LocalRelation(LocalRelation {
                site: s_site,
                binding_id: s_bind,
            }),
            schema: Deferred::Ready(RelationSchema::new(s_attrs)),
            origin: Origin::none(),
        })
        .map_err(|e| format!("{e:?}"))?;
    let s_rel = graph
        .add_relation_detached(Relation::new(
            RelationKind::SubqueryAlias(SubqueryAlias {
                input: s_rel,
                alias: s_alias,
                qualifier: Vec::new(),
                columns: Vec::new(),
            }),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;

    let t_ref = graph
        .add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![t_alias],
                name: t_col,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;
    let s_ref = graph
        .add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: vec![s_alias],
                name: s_col,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            })),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;
    let both_eq = graph
        .add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: t_ref,
                right: s_ref,
            },
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;

    // Valid: target-only reads t_only, source-only reads s_only, target+source reads both.
    let mut valid_graph = graph.clone();
    let cmd_id = valid_graph
        .add_command(Command::new(
            CommandKind::Dml(DmlCommand::ScopedExpressions {
                target: t_rel,
                source: Some(s_rel),
                items: vec![
                    ScopedDmlExpr {
                        expression: t_ref,
                        scope: DmlExprScope::Target,
                    },
                    ScopedDmlExpr {
                        expression: s_ref,
                        scope: DmlExprScope::Source,
                    },
                    ScopedDmlExpr {
                        expression: both_eq,
                        scope: DmlExprScope::TargetAndSource,
                    },
                ],
            }),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;
    valid_graph
        .set_command_root(cmd_id)
        .map_err(|e| format!("{e:?}"))?;
    let mut progress = start(ScheduleMode::Compile, valid_graph);
    let physical = loop {
        match progress {
            PlanningProgress::Advanced { state, .. } => progress = advance(state),
            PlanningProgress::Complete(PlanningOutput::Physical(p)) => break p,
            PlanningProgress::Failed(err) => {
                return Err(format!("valid DML graph failed: {err:?}").into());
            }
            _ => return Err("unexpected progress for valid DML graph".into()),
        }
    };
    assert_eq!(physical.root_placement(), TaskPlacement::Driver);

    // Forbidden: Target-only scope referencing a source column must fail column resolution.
    let mut forbidden_graph = graph;
    let bad_cmd = forbidden_graph
        .add_command(Command::new(
            CommandKind::Dml(DmlCommand::ScopedExpressions {
                target: t_rel,
                source: Some(s_rel),
                items: vec![ScopedDmlExpr {
                    expression: s_ref,
                    scope: DmlExprScope::Target,
                }],
            }),
            Origin::none(),
        ))
        .map_err(|e| format!("{e:?}"))?;
    forbidden_graph
        .set_command_root(bad_cmd)
        .map_err(|e| format!("{e:?}"))?;
    let mut bad_progress = start(ScheduleMode::Analyze, forbidden_graph);
    let failed = loop {
        match bad_progress {
            PlanningProgress::Advanced { state, .. } => bad_progress = advance(state),
            PlanningProgress::Failed(_) => break true,
            PlanningProgress::Complete(_) => break false,
            PlanningProgress::Suspended { .. } => break false,
        }
    };
    assert!(
        failed,
        "target-only DML scope must reject references to source-only columns"
    );

    Ok(())
}

#[tokio::test]
async fn test_single_operation_explain_metrics_codegen_and_steps()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_common_datafusion::session::job::{JobRunner, JobService};
    use sail_plan_service::compile::compile_spec_with_metrics;
    use sail_plan_service::explain::explain_plan_with_metrics;

    struct MockJobRunner {
        fail_explain: bool,
    }

    #[async_trait]
    impl JobRunner for MockJobRunner {
        async fn execute(
            &self,
            _ctx: &SessionContext,
            _plan: Arc<dyn ExecutionPlan>,
        ) -> datafusion_common::Result<datafusion::execution::SendableRecordBatchStream> {
            plan_err!("EXPLAIN must never submit a job to JobRunner::execute")
        }

        fn explain(&self, _plan: Arc<dyn ExecutionPlan>) -> datafusion_common::Result<String> {
            if self.fail_explain {
                plan_err!("mock runner explain failure")
            } else {
                Ok("MockDistributedStage[0]\n".to_string())
            }
        }

        async fn stop(&self) {}
    }

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Create a view backed by VALUES so source lookup, view expansion, function binding,
    // and optimization all execute during planning.
    let create_view = parse_sql(
        "CREATE TEMPORARY VIEW explain_items AS SELECT id, abs(val) AS v FROM VALUES (1, -10), (2, -20) AS t(id, val)",
    )?;
    let _ = execute_plan(&session, &config, Arc::clone(&kernels), &create_view)
        .await?
        .try_collect::<Vec<_>>()
        .await?;

    let query = parse_sql("SELECT id, v + 1 AS v1 FROM explain_items WHERE id > 0")?;

    // 1. Compare external request counts with tracing OFF vs Simple, Extended, Verbose, Codegen.
    let (_compiled, base_metrics) =
        compile_spec_with_metrics(&session, &config, Arc::clone(&kernels), &query).await?;
    assert!(base_metrics.source_requests > 0);
    assert!(base_metrics.function_bind_requests > 0);

    let (simple_out, simple_metrics) = explain_plan_with_metrics(
        &session,
        &config,
        Arc::clone(&kernels),
        &query,
        spec::ExplainMode::Simple,
    )
    .await?;
    assert_eq!(simple_metrics, base_metrics);
    assert!(simple_out.contains("== Unified Physical Plan =="));
    assert!(simple_out.contains("== Execution Plan =="));
    assert!(!simple_out.contains("== Analyzed Unified Plan =="));

    let (extended_out, extended_metrics) = explain_plan_with_metrics(
        &session,
        &config,
        Arc::clone(&kernels),
        &query,
        spec::ExplainMode::Extended,
    )
    .await?;
    assert_eq!(
        extended_metrics, base_metrics,
        "EXPLAIN EXTENDED must reuse one PlanningOperation with zero duplicate analysis pass"
    );
    assert!(extended_out.contains("== Analyzed Unified Plan =="));
    assert!(extended_out.contains("== Optimized Physical Unified Plan =="));
    assert!(extended_out.contains("== Execution Plan =="));

    let (verbose_out, verbose_metrics) = explain_plan_with_metrics(
        &session,
        &config,
        Arc::clone(&kernels),
        &query,
        spec::ExplainMode::Verbose,
    )
    .await?;
    assert_eq!(
        verbose_metrics, base_metrics,
        "EXPLAIN VERBOSE must not trigger any additional source, pivot, or binding requests"
    );
    assert!(verbose_out.contains("== Input Unified Plan =="));
    assert!(verbose_out.contains("== Planning Steps =="));
    assert!(verbose_out.contains("-- DesugarPlan (scope="));
    assert!(verbose_out.contains("-- CheckTypes (scope="));
    assert!(verbose_out.contains("-- OptimizeProjections (scope="));
    assert!(verbose_out.contains("-- ValidateExchanges (scope="));
    assert!(verbose_out.contains("== Backend Physical Optimization =="));
    assert!(verbose_out.contains("  backend: "));

    // 2. Codegen mode without runner, with healthy runner, and with runner error.
    let (codegen_no_runner, codegen_metrics) = explain_plan_with_metrics(
        &session,
        &config,
        Arc::clone(&kernels),
        &query,
        spec::ExplainMode::Codegen,
    )
    .await?;
    assert_eq!(codegen_metrics, base_metrics);
    assert!(codegen_no_runner.contains("Whole-stage codegen is not supported."));
    assert!(!codegen_no_runner.contains("== Distributed Plan =="));

    let session_ok = create_test_context()?;
    session_ok
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(JobService::new(Box::new(MockJobRunner {
            fail_explain: false,
        }))));
    let simple_query = parse_sql("SELECT abs(-5) AS v")?;
    let (codegen_with_runner, _) = explain_plan_with_metrics(
        &session_ok,
        &config,
        Arc::clone(&kernels),
        &simple_query,
        spec::ExplainMode::Codegen,
    )
    .await?;
    assert!(codegen_with_runner.contains("Whole-stage codegen is not supported."));
    assert!(codegen_with_runner.contains("== Distributed Plan =="));
    assert!(codegen_with_runner.contains("MockDistributedStage[0]"));

    let session_err = create_test_context()?;
    session_err
        .state_ref()
        .write()
        .config_mut()
        .set_extension(Arc::new(JobService::new(Box::new(MockJobRunner {
            fail_explain: true,
        }))));
    let (codegen_runner_err, _) = explain_plan_with_metrics(
        &session_err,
        &config,
        Arc::clone(&kernels),
        &simple_query,
        spec::ExplainMode::Codegen,
    )
    .await?;
    assert!(codegen_runner_err.contains("== Distributed Plan =="));
    assert!(codegen_runner_err.contains("Distributed plan error:"));
    assert!(codegen_runner_err.contains("mock runner explain failure"));

    Ok(())
}

#[tokio::test]
async fn generated_coalesce_ignores_user_registration() -> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::{ArrayRef, Int32Array};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use sail_catalog::manager::CatalogManager;
    use sail_common_datafusion::extension::SessionExtensionAccessor;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct SentinelCoalesceUdf {
        signature: Signature,
    }

    impl SentinelCoalesceUdf {
        fn new() -> Self {
            Self {
                signature: Signature::any(2, Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for SentinelCoalesceUdf {
        fn name(&self) -> &str {
            "coalesce"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(
            &self,
            _arg_types: &[arrow_schema::DataType],
        ) -> datafusion_common::Result<arrow_schema::DataType> {
            Ok(arrow_schema::DataType::Int32)
        }

        fn invoke_with_args(
            &self,
            args: datafusion::logical_expr::ScalarFunctionArgs,
        ) -> datafusion_common::Result<ColumnarValue> {
            let arr: ArrayRef = Arc::new(Int32Array::from(vec![999; args.number_rows]));
            Ok(ColumnarValue::Array(arr))
        }
    }

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let catalog = session.extension::<CatalogManager>()?;
    catalog.register_function(ScalarUDF::from(SentinelCoalesceUdf::new()))?;

    // 1. Control: a direct user call to `coalesce` must invoke the registered sentinel UDF.
    let direct_plan = parse_sql("SELECT coalesce(1, 2) AS v")?;
    let direct_batches = execute_plan(&session, &config, Arc::clone(&kernels), &direct_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let direct_vals: Vec<i32> = direct_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32")
                .iter()
                .map(|v| v.expect("non-null"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(direct_vals, vec![999]);

    // 2. Full outer USING join generates internal `coalesce` and must return keys 1 and 2.
    let join_plan = parse_sql(
        "SELECT k FROM (VALUES (1) AS l(k)) FULL OUTER JOIN (VALUES (2) AS r(k)) USING (k) ORDER BY k",
    )?;
    let join_batches = execute_plan(&session, &config, Arc::clone(&kernels), &join_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let join_keys: Vec<i32> = join_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32")
                .iter()
                .map(|v| v.expect("non-null"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(join_keys, vec![1, 2]);

    // 3. `FillNa` generates internal `coalesce` and must fill NULL with 7, not 999.
    let input_query = spec::QueryPlan::new(spec::QueryNode::Values(vec![
        vec![spec::Expr::Literal(spec::Literal::Int32 { value: Some(1) })],
        vec![spec::Expr::Literal(spec::Literal::Int32 { value: None })],
    ]));
    let aliased_input = spec::QueryPlan::new(spec::QueryNode::ToDf {
        input: Box::new(input_query),
        column_names: vec![spec::Identifier::from("k")],
    });
    let fill_plan = spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::FillNa {
        input: Box::new(aliased_input),
        columns: vec![spec::Identifier::from("k")],
        values: vec![spec::Expr::Literal(spec::Literal::Int32 { value: Some(7) })],
    }));
    let fill_batches = execute_plan(&session, &config, Arc::clone(&kernels), &fill_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let filled_vals: Vec<i32> = fill_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32")
                .iter()
                .map(|v| v.expect("non-null"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(filled_vals, vec![1, 7]);

    // 4. Qualified built-in generator and `range` honor namespace policy, and unknown qualifiers fail.
    let explode_plan = parse_sql("SELECT * FROM system.builtin.explode(array(10, 20))")?;
    let explode_batches = execute_plan(&session, &config, Arc::clone(&kernels), &explode_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let exploded: Vec<i32> = explode_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("int32")
                .iter()
                .map(|v| v.expect("non-null"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(exploded, vec![10, 20]);

    let unknown_qual = parse_sql("SELECT * FROM unknown_ns.explode(array(10, 20))")?;
    assert!(
        execute_plan(&session, &config, Arc::clone(&kernels), &unknown_qual)
            .await
            .is_err(),
        "unknown qualifier must not resolve to built-in generator or bare session UDTF"
    );

    let range_plan = parse_sql("SELECT * FROM system.builtin.range(3)")?;
    let range_batches = execute_plan(&session, &config, Arc::clone(&kernels), &range_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let ranged: Vec<i64> = range_batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("int64")
                .iter()
                .map(|v| v.expect("non-null"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ranged, vec![0, 1, 2]);

    Ok(())
}

#[tokio::test]
async fn deep_nested_container_type_widening_and_incompatibility()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_service::compile::analyze_spec;
    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 5-level nested containers with distinct numeric leaves (INT vs BIGINT) inside CASE.
    let five_level_sql = "SELECT CASE WHEN true THEN \
        array(named_struct('a', map('k', array(named_struct('v', 1))))) \
        ELSE \
        array(named_struct('a', map('k', array(named_struct('v', 2L))))) \
        END AS deep5";
    let plan5 = parse_sql(five_level_sql)?;
    let (analyzed5, _) = analyze_spec(&session, &config, Arc::clone(&kernels), &plan5).await?;
    let graph5 = analyzed5.graph();
    let sail_plan_core::graph::PlanRoot::Relation(root5) = graph5.root() else {
        panic!("expected relation root");
    };
    let schema5 = graph5.relation_schema(root5).expect("ready schema");
    let mut dt = graph5
        .data_type(schema5.attributes[0].field.data_type)
        .expect("list");
    // Unwrap List -> Struct('a') -> Map -> List -> Struct('v') -> Int64.
    let list1 = dt.as_list_item().expect("level 1 list");
    dt = graph5.data_type(list1.data_type).expect("level 2 struct");
    let struct1 = dt.as_struct_fields().expect("level 2 struct");
    dt = graph5.data_type(struct1[0].data_type).expect("level 3 map");
    let (_, _, map_val, _) = dt.as_map().expect("level 3 map");
    dt = graph5.data_type(map_val.data_type).expect("level 4 list");
    let list2 = dt.as_list_item().expect("level 4 list");
    dt = graph5.data_type(list2.data_type).expect("level 5 struct");
    let struct2 = dt.as_struct_fields().expect("level 5 struct");
    assert_eq!(
        graph5.data_type(struct2[0].data_type),
        Some(&sail_plan_core::graph::DataType::Int64),
        "leaf inside 5 nested containers must widen Int32 + Int64 to Int64"
    );

    // 8-level nested arrays with distinct leaf types (INT vs DOUBLE).
    let eight_level_sql = "SELECT CASE WHEN true THEN \
        array(array(array(array(array(array(array(array(1)))))))) \
        ELSE \
        array(array(array(array(array(array(array(array(1.5D)))))))) \
        END AS deep8";
    let plan8 = parse_sql(eight_level_sql)?;
    let (analyzed8, _) = analyze_spec(&session, &config, Arc::clone(&kernels), &plan8).await?;
    let graph8 = analyzed8.graph();
    let sail_plan_core::graph::PlanRoot::Relation(root8) = graph8.root() else {
        panic!("expected relation root");
    };
    let mut cur_dt_id = graph8.relation_schema(root8).expect("schema").attributes[0]
        .field
        .data_type;
    for _ in 0..8 {
        let item = graph8
            .data_type(cur_dt_id)
            .expect("dt")
            .as_list_item()
            .expect("list");
        cur_dt_id = item.data_type;
    }
    assert_eq!(
        graph8.data_type(cur_dt_id),
        Some(&sail_plan_core::graph::DataType::Float64),
        "leaf inside 8 nested lists must widen Int32 + Float64 to Float64"
    );

    // Mismatched struct widths must fail cleanly.
    let mismatch_struct = parse_sql(
        "SELECT CASE WHEN true THEN named_struct('a', 1) ELSE named_struct('a', 1, 'b', 2) END",
    )?;
    assert!(
        analyze_spec(&session, &config, Arc::clone(&kernels), &mismatch_struct)
            .await
            .is_err(),
        "mismatched struct widths must be rejected"
    );

    // Incompatible nested leaves (Struct vs List at depth 5) must fail cleanly.
    let incompat = parse_sql(
        "SELECT CASE WHEN true THEN \
         array(array(array(array(named_struct('a', 1))))) \
         ELSE \
         array(array(array(array(array(1))))) \
         END",
    )?;
    assert!(
        analyze_spec(&session, &config, Arc::clone(&kernels), &incompat)
            .await
            .is_err(),
        "incompatible nested container leaves must be rejected"
    );

    Ok(())
}
