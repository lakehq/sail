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
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;

use crate::config::ServicePlanConfig;
use crate::migration::{analyze_schema, execute_plan, explain_plan};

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

    use crate::migration::compile_spec;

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
        registry.register_bound_function(10, BoundFunctionImplementation::Scalar(udf.clone()))?;
    let id2 = registry.register_bound_function(20, BoundFunctionImplementation::Scalar(udf))?;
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

    use crate::migration::{analyze_spec, compile_spec_with_operation};
    use crate::operation::PlanningOperation;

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

    use crate::migration::compile_spec;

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
    let batches: Vec<RecordBatch> =
        datafusion::physical_plan::execute_stream(exec, session.task_ctx())?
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
    use datafusion_expr::ScalarUDF;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_core::graph::{BinaryOperator, ExpressionKind, UnaryOperator};

    use crate::migration::{analyze_spec, compile_spec, explain_plan};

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
    let batches: Vec<RecordBatch> =
        datafusion::physical_plan::execute_stream(exec, session.task_ctx())?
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

    use crate::migration::compile_spec;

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
async fn test_write_command_placement_and_dynamic_expression_scoping()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_core::graph::{
        BinaryOperator, ColumnReference, Command, CommandKind, DataType as CoreDataType, Deferred,
        DynamicExpression, DynamicExpressionRole, DynamicExpressionStatus, Expression,
        ExpressionKind, ExpressionScope, ExpressionUseContext, Field as CoreField, LocalRelation,
        Relation, RelationKind, RelationSchema, ScopeInput, SubqueryAlias, TaskPlacement,
        UnresolvedColumn,
    };
    use sail_plan_engine::schedule::{
        PlanningOutput, PlanningProgress, ScheduleMode, advance, start,
    };

    use crate::migration::{build_physical_plan_with_placement, compile_spec};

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

    // 3. Derived expression scopes enforce explicit visibility boundaries on dynamic expressions.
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
                byte_size: None,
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
                byte_size: None,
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
    let mut valid_cmd = Command::new(CommandKind::Noop, Origin::none());
    valid_cmd.dynamic_expressions = vec![
        DynamicExpression {
            expression: t_ref,
            role: DynamicExpressionRole::Standalone,
            label: None,
            scope: ExpressionScope::relation(t_rel),
            context: ExpressionUseContext::scalar(),
            status: DynamicExpressionStatus::Pending,
        },
        DynamicExpression {
            expression: s_ref,
            role: DynamicExpressionRole::Standalone,
            label: None,
            scope: ExpressionScope::relation(s_rel),
            context: ExpressionUseContext::scalar(),
            status: DynamicExpressionStatus::Pending,
        },
        DynamicExpression {
            expression: both_eq,
            role: DynamicExpressionRole::Standalone,
            label: None,
            scope: ExpressionScope {
                inputs: vec![ScopeInput::Relation(t_rel), ScopeInput::Relation(s_rel)],
            },
            context: ExpressionUseContext::scalar(),
            status: DynamicExpressionStatus::Pending,
        },
    ];
    let cmd_id = valid_graph
        .add_command(valid_cmd)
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
                return Err(format!("valid scoped expression graph failed: {err:?}").into());
            }
            _ => return Err("unexpected progress for valid scoped expression graph".into()),
        }
    };
    assert_eq!(physical.root_placement(), TaskPlacement::Driver);

    // Forbidden: Target-only scope referencing a source column must fail column resolution.
    let mut forbidden_graph = graph;
    let mut bad_cmd_node = Command::new(CommandKind::Noop, Origin::none());
    bad_cmd_node.dynamic_expressions = vec![DynamicExpression {
        expression: s_ref,
        role: DynamicExpressionRole::Standalone,
        label: None,
        scope: ExpressionScope::relation(t_rel),
        context: ExpressionUseContext::scalar(),
        status: DynamicExpressionStatus::Pending,
    }];
    let bad_cmd = forbidden_graph
        .add_command(bad_cmd_node)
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
        "target-only scope must reject references to source-only columns"
    );

    Ok(())
}

#[tokio::test]
async fn test_single_operation_explain_metrics_codegen_and_steps()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_common_datafusion::session::job::{JobRunner, JobService};

    use crate::migration::{compile_spec_with_metrics, explain_plan_with_metrics};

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
    assert!(verbose_out.contains("-- EnforcePhysicalRequirements (scope="));
    assert!(verbose_out.contains("-- ValidateExchanges (scope="));
    assert!(!verbose_out.contains("== Backend Physical Optimization =="));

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

    let collect_i32 = |batches: &[RecordBatch]| -> Result<Vec<i32>, Box<dyn std::error::Error>> {
        let mut out = Vec::new();
        for b in batches {
            let arr = b
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("expected int32 array")?;
            for v in arr.iter() {
                out.push(v.ok_or("expected non-null int32")?);
            }
        }
        Ok(out)
    };

    // 1. Control: a direct user call to `coalesce` must invoke the registered sentinel UDF.
    let direct_plan = parse_sql("SELECT coalesce(1, 2) AS v")?;
    let direct_batches = execute_plan(&session, &config, Arc::clone(&kernels), &direct_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(collect_i32(&direct_batches)?, vec![999]);

    // 2. Full outer USING join generates internal `coalesce` and must return keys 1 and 2.
    let join_plan = parse_sql(
        "SELECT k FROM (VALUES (1) AS l(k)) FULL OUTER JOIN (VALUES (2) AS r(k)) USING (k) ORDER BY k",
    )?;
    let join_batches = execute_plan(&session, &config, Arc::clone(&kernels), &join_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(collect_i32(&join_batches)?, vec![1, 2]);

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
    assert_eq!(collect_i32(&fill_batches)?, vec![1, 7]);

    // 4. Qualified built-in generator and `range` honor namespace policy, and unknown qualifiers fail.
    let explode_plan = parse_sql("SELECT * FROM system.builtin.explode(array(10, 20))")?;
    let explode_batches = execute_plan(&session, &config, Arc::clone(&kernels), &explode_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(collect_i32(&explode_batches)?, vec![10, 20]);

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
    let mut ranged = Vec::new();
    for b in &range_batches {
        let arr = b
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected int64 array")?;
        for v in arr.iter() {
            ranged.push(v.ok_or("expected non-null int64")?);
        }
    }
    assert_eq!(ranged, vec![0, 1, 2]);

    Ok(())
}

#[tokio::test]
async fn deep_nested_container_type_widening_and_incompatibility()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::migration::analyze_spec;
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
        return Err("expected relation root".into());
    };
    let schema5 = graph5.relation_schema(root5).ok_or("ready schema")?;
    let mut dt = graph5
        .data_type(schema5.attributes[0].field.data_type)
        .ok_or("list")?;
    // Unwrap List -> Struct('a') -> Map -> List -> Struct('v') -> Int64.
    let list1 = dt.as_list_item().ok_or("level 1 list")?;
    dt = graph5.data_type(list1.data_type).ok_or("level 2 struct")?;
    let struct1 = dt.as_struct_fields().ok_or("level 2 struct")?;
    dt = graph5
        .data_type(struct1[0].data_type)
        .ok_or("level 3 map")?;
    let (_, _, map_val, _) = dt.as_map().ok_or("level 3 map")?;
    dt = graph5.data_type(map_val.data_type).ok_or("level 4 list")?;
    let list2 = dt.as_list_item().ok_or("level 4 list")?;
    dt = graph5.data_type(list2.data_type).ok_or("level 5 struct")?;
    let struct2 = dt.as_struct_fields().ok_or("level 5 struct")?;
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
        return Err("expected relation root".into());
    };
    let mut cur_dt_id = graph8.relation_schema(root8).ok_or("schema")?.attributes[0]
        .field
        .data_type;
    for _ in 0..8 {
        let item = graph8
            .data_type(cur_dt_id)
            .ok_or("dt")?
            .as_list_item()
            .ok_or("list")?;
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

#[tokio::test]
async fn lease_provenance_and_primitive_version_checks_reject_tampering()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::{ArrayRef, Int32Array};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use sail_catalog::manager::CatalogManager;
    use sail_common_datafusion::extension::SessionExtensionAccessor;
    use sail_plan_backend::datafusion::{build_execution_plan, compute_plan_output_schema};
    use sail_plan_engine::schedule::PhysicalPlan;

    use crate::migration::{compile_spec, compile_spec_with_metrics, explain_plan_with_metrics};

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ConstUdf {
        val: i32,
        signature: Signature,
    }

    impl ConstUdf {
        fn new(val: i32) -> Self {
            Self {
                val,
                signature: Signature::any(1, Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for ConstUdf {
        fn name(&self) -> &str {
            "my_const_udf"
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
            let arr: ArrayRef = Arc::new(Int32Array::from(vec![self.val; args.number_rows]));
            Ok(ColumnarValue::Array(arr))
        }
    }

    let s1 = create_test_context()?;
    let s2 = create_test_context()?;
    s1.extension::<CatalogManager>()?
        .register_function(ScalarUDF::from(ConstUdf::new(11)))?;
    s2.extension::<CatalogManager>()?
        .register_function(ScalarUDF::from(ConstUdf::new(22)))?;

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());
    let plan = parse_sql("SELECT my_const_udf(1) AS v")?;

    let compiled1 = compile_spec(&s1, &config, Arc::clone(&kernels), &plan).await?;
    let compiled2 = compile_spec(&s2, &config, Arc::clone(&kernels), &plan).await?;
    assert!(compiled1.lease().bound_function_count() > 0);
    assert!(compiled2.lease().bound_function_count() > 0);

    // 1. Pairing the PhysicalPlan from compiled1 with the ExecutionLease from compiled2 must fail provenance.
    let err = compute_plan_output_schema(&compiled1.plan, compiled2.lease());
    assert!(
        err.is_err(),
        "swapped execution lease must be rejected by output schema computation"
    );
    let build_err = build_execution_plan(
        &compiled1.plan,
        compiled2.lease(),
        compiled1.kernels(),
        &s1.state(),
    )
    .await;
    assert!(
        build_err.is_err(),
        "swapped execution lease must be rejected by backend construction"
    );

    // 2. Tampering with the primitive version of a leased dynamic UDF must be rejected.
    let mut tampered_udf_graph = compiled1.plan.graph().clone();
    tampered_udf_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| f.primitive.version = 999);
    let tampered_udf_plan =
        PhysicalPlan::try_from_imported_graph(tampered_udf_graph).map_err(|e| format!("{e:?}"))?;
    let udf_ver_err = build_execution_plan(
        &tampered_udf_plan,
        compiled1.lease(),
        compiled1.kernels(),
        &s1.state(),
    )
    .await;
    assert!(
        udf_ver_err.is_err(),
        "tampered leased UDF primitive version must be rejected"
    );

    // 3. Tampering with the primitive version of a `grouping_id` aggregate must be rejected.
    let grouping_sql = parse_sql(
        "SELECT a, grouping_id(a) AS gid FROM VALUES (1), (2) AS t(a) GROUP BY GROUPING SETS ((a), ())",
    )?;
    let compiled_grp = compile_spec(&s1, &config, Arc::clone(&kernels), &grouping_sql).await?;
    let mut tampered_grp_graph = compiled_grp.plan.graph().clone();
    tampered_grp_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| f.primitive.version = 999);
    let tampered_grp_plan =
        PhysicalPlan::try_from_imported_graph(tampered_grp_graph).map_err(|e| format!("{e:?}"))?;
    let grp_ver_err = build_execution_plan(
        &tampered_grp_plan,
        compiled_grp.lease(),
        compiled_grp.kernels(),
        &s1.state(),
    )
    .await;
    assert!(
        grp_ver_err.is_err(),
        "tampered grouping_id primitive version must be rejected"
    );

    // 4. Pivot EXPLAIN VERBOSE must observe nonzero child scope, BindColumns, and child metrics.
    let pivot_sql = parse_sql(
        "SELECT * FROM (SELECT k, v FROM VALUES ('a', 1), ('b', 2) AS t(k, v)) \
         PIVOT (sum(v) FOR k IN ('a', 'b'))",
    )?;
    let (_base_compiled, base_metrics) =
        compile_spec_with_metrics(&s1, &config, Arc::clone(&kernels), &pivot_sql).await?;
    let (verbose_out, verbose_metrics) = explain_plan_with_metrics(
        &s1,
        &config,
        Arc::clone(&kernels),
        &pivot_sql,
        spec::ExplainMode::Verbose,
    )
    .await?;
    assert_eq!(base_metrics, verbose_metrics);
    assert!(base_metrics.pivot_requests > 0);
    assert!(base_metrics.function_bind_requests > 0);
    assert!(
        verbose_out.contains("-- ImportResolvedPivots (scope=1)"),
        "expected nonzero child scope on ImportResolvedPivots in EXPLAIN VERBOSE:\n{verbose_out}"
    );
    assert!(
        verbose_out.contains("-- BindColumns (scope=0)"),
        "expected BindColumns step in EXPLAIN VERBOSE:\n{verbose_out}"
    );

    Ok(())
}

#[tokio::test]
async fn pinned_discovery_survives_reregistration_during_suspension_and_aliases_work()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::{ArrayRef, Int32Array};
    use datafusion::logical_expr::{
        ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use sail_catalog::manager::CatalogManager;
    use sail_common_datafusion::extension::SessionExtensionAccessor;
    use sail_plan_engine::runtime::{RequestPayload, Response, ResponsePayload};
    use sail_plan_engine::schedule::{
        PlanningOutput, PlanningProgress, ScheduleMode, resume, start,
    };

    use crate::migration::translate_plan_for_operation;
    use crate::operation::PlanningOperation;
    use crate::services::{bind_function_request, discover_function_request};

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TaggedUdf {
        val: i32,
        signature: Signature,
    }

    impl TaggedUdf {
        fn new(val: i32) -> Self {
            Self {
                val,
                signature: Signature::any(1, Volatility::Immutable),
            }
        }
    }

    impl ScalarUDFImpl for TaggedUdf {
        fn name(&self) -> &str {
            "hot_swap_udf"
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
            let arr: ArrayRef = Arc::new(Int32Array::from(vec![self.val; args.number_rows]));
            Ok(ColumnarValue::Array(arr))
        }
    }

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let mut registry_kernels = FunctionPrimitiveRegistry::with_builtins();
    registry_kernels.register_alias("custom_posexplode_alias", "posexplode", true)?;
    registry_kernels.register_alias("custom_transform_alias", "transform", true)?;
    let kernels: Arc<dyn FunctionKernels> = Arc::new(registry_kernels);

    // 1. Pin v1 at discovery, swap catalog registration to v2 during suspension, then finish bind.
    let catalog = session.extension::<CatalogManager>()?;
    catalog.register_function(ScalarUDF::from(TaggedUdf::new(101)))?;
    let plan = parse_sql("SELECT hot_swap_udf(1) AS v")?;
    let mut op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let (graph, _origins) =
        translate_plan_for_operation(&plan, op.plan_context(), &mut op.catalog_state)?;
    let mut progress = start(ScheduleMode::Compile, graph);
    let mut swapped = false;
    let compiled_physical = loop {
        match progress {
            PlanningProgress::Suspended {
                state, requests, ..
            } => {
                let mut responses = Vec::with_capacity(requests.len());
                for req in requests {
                    let payload = match &req.payload {
                        RequestPayload::DiscoverFunction(dreq) => {
                            let caps = discover_function_request(
                                &op.context,
                                op.kernels.as_ref(),
                                &mut op.catalog_state,
                                dreq,
                            )?;
                            assert!(caps.capabilities.target_handle.is_some());
                            // Mutate catalog registration AFTER discovery and BEFORE binding!
                            if !swapped {
                                catalog.register_function(ScalarUDF::from(TaggedUdf::new(202)))?;
                                swapped = true;
                            }
                            ResponsePayload::FunctionDiscovered(caps)
                        }
                        RequestPayload::BindFunction(breq) => {
                            let bound = bind_function_request(
                                &op.context,
                                &op.config,
                                &op.eval_context,
                                op.kernels.as_ref(),
                                &op.catalog_state,
                                &mut op.registry,
                                req.scope.0,
                                breq,
                            )?;
                            ResponsePayload::FunctionBound(bound)
                        }
                        other => return Err(format!("unexpected request: {other:?}").into()),
                    };
                    responses.push(Response {
                        id: req.id,
                        operation_id: req.operation_id,
                        scope: req.scope,
                        kind: req.kind,
                        payload,
                    });
                }
                progress = resume(state, responses);
            }
            PlanningProgress::Complete(PlanningOutput::Physical(physical)) => break physical,
            PlanningProgress::Failed(err) => return Err(format!("planning failed: {err:?}").into()),
            _ => return Err("unexpected progress state".into()),
        }
    };
    assert!(swapped);
    let reachable = crate::compile::collect_reachable_resources(compiled_physical.graph())?;
    let lease = op.registry.into_execution_lease(&reachable)?;
    let exec = sail_plan_backend::datafusion::build_execution_plan(
        &compiled_physical,
        &lease,
        op.kernels.as_ref(),
        &session.state(),
    )
    .await?;
    let batches: Vec<RecordBatch> =
        datafusion::physical_plan::execute_stream(exec, session.task_ctx())?
            .try_collect()
            .await?;
    let v1_val = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("int32")?
        .value(0);
    assert_eq!(
        v1_val, 101,
        "in-flight operation must keep the UDF pinned at discovery even after catalog swap"
    );

    // A fresh operation started after the swap must see v2 (202).
    let fresh_batches = execute_plan(&session, &config, Arc::clone(&kernels), &plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let v2_val = fresh_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("int32")?
        .value(0);
    assert_eq!(v2_val, 202, "new operation must observe replacement UDF");

    // 2. Generator and higher-order aliases work via discovered typed facts without analyzer lists.
    let gen_alias_plan = parse_sql("SELECT custom_posexplode_alias(array(10, 20))")?;
    let gen_batches = execute_plan(&session, &config, Arc::clone(&kernels), &gen_alias_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(gen_batches[0].num_columns(), 2);
    assert_eq!(gen_batches[0].num_rows(), 2);

    let hof_alias_plan = parse_sql("SELECT custom_transform_alias(array(1, 2), x -> x + 10)")?;
    let hof_batches = execute_plan(&session, &config, Arc::clone(&kernels), &hof_alias_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(hof_batches[0].num_rows(), 1);

    Ok(())
}

#[tokio::test]
async fn ordered_aggregate_prerequisites_and_deep_nested_lambdas()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::Float64Array;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Ordered aggregate whose ORDER BY expression contains a pending function call must wait
    //    until `abs(v)` is bound before binding `percentile_cont`.
    let pct_plan = parse_sql(
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY abs(v)) AS p \
         FROM VALUES (-10), (-20), (-30) AS t(v)",
    )?;
    let pct_batches = execute_plan(&session, &config, Arc::clone(&kernels), &pct_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let p_val = pct_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or("float64")?
        .value(0);
    assert!(
        (p_val - 20.0).abs() < 1e-9,
        "expected median 20.0, got {p_val}"
    );

    // 2. 4-level nested higher-order lambda inference (exceeds former fixed 3-pass limit).
    let deep_lambda_plan = parse_sql(
        "SELECT transform(array(array(array(array(1, 2)))), \
         a -> transform(a, b -> transform(b, c -> transform(c, d -> d + 10)))) AS res",
    )?;
    let deep_batches = execute_plan(&session, &config, Arc::clone(&kernels), &deep_lambda_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(deep_batches[0].num_rows(), 1);

    Ok(())
}

#[tokio::test]
async fn semantic_coercions_child_volatility_constant_errors_and_bound_optimizer_steps()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_core::graph::{ExpressionKind, PlanRoot, RelationKind, SelectItem};

    use crate::compile::ExplainObservationOptions;
    use crate::migration::{analyze_spec, compile_spec_observed_with_operation};
    use crate::operation::PlanningOperation;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. Mixed numeric `coalesce(a, b)` materializes an explicit native `Cast` node in the
    //    analyzed PlanGraph (instead of hiding coercion inside DataFusion kernel construction).
    let coal_plan = parse_sql("SELECT coalesce(a, b) AS c FROM VALUES (1, 2.5D) AS t(a, b)")?;
    let (analyzed_coal, _) =
        analyze_spec(&session, &config, Arc::clone(&kernels), &coal_plan).await?;
    let g_coal = analyzed_coal.graph();
    let has_explicit_cast = g_coal
        .expressions()
        .iter()
        .any(|e| matches!(e.kind, ExpressionKind::Cast(_)));
    assert!(
        has_explicit_cast,
        "mixed-type coalesce must materialize an explicit Cast node in the analyzed PlanGraph"
    );
    let coal_batches = execute_plan(&session, &config, Arc::clone(&kernels), &coal_plan)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let c_val = coal_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .ok_or("float64")?
        .value(0);
    assert!((c_val - 1.0).abs() < 1e-9);

    // 2. Child volatility propagates through wrappers: `abs(rand())` must be volatile and
    //    non-constant in the analyzed PlanGraph.
    let volatile_plan = parse_sql("SELECT abs(rand()) AS r")?;
    let (analyzed_vol, _) =
        analyze_spec(&session, &config, Arc::clone(&kernels), &volatile_plan).await?;
    let g_vol = analyzed_vol.graph();
    let PlanRoot::Relation(vol_root) = g_vol.root() else {
        return Err("expected relation root".into());
    };
    let RelationKind::Project(proj) = &g_vol.relation(vol_root).ok_or("proj")?.kind else {
        return Err("expected project root".into());
    };
    let SelectItem::Expression { expression, .. } = proj.items[0] else {
        return Err("expected expression item".into());
    };
    let props = g_vol
        .expression(expression)
        .ok_or("expr")?
        .properties
        .as_ready()
        .ok_or("ready props")?;
    assert!(
        props.volatile,
        "abs(rand()) must inherit volatile = true from child"
    );
    assert!(!props.constant, "abs(rand()) must have constant = false");

    // 3. A failing ANSI cast inside a required explicit pivot value must propagate the actual
    //    cast error rather than a generic failure message.
    let ansi_config = ServicePlanConfig {
        ansi_mode: true,
        ..Default::default()
    };
    let bad_pivot = parse_sql(
        "SELECT * FROM (SELECT k, v FROM VALUES (1, 10) AS t(k, v)) \
         PIVOT (sum(v) FOR k IN (CAST('not_a_number' AS INT)))",
    )?;
    let err_msg = match analyze_spec(&session, &ansi_config, Arc::clone(&kernels), &bad_pivot).await
    {
        Ok(_) => return Err("invalid ANSI cast in explicit pivot value must fail".into()),
        Err(err) => err.to_string(),
    };
    assert!(
        !err_msg.contains("failed to evaluate pivot value expression"),
        "expected original ANSI cast error instead of generic message, got: {err_msg}"
    );

    // 4. Observable optimizer steps for a correlated subquery must NEVER expose pending calls.
    let corr_plan = parse_sql(
        "SELECT a FROM VALUES (1), (2) AS t1(a) \
         WHERE EXISTS (SELECT 1 FROM VALUES (1) AS t2(b) WHERE t2.b = t1.a)",
    )?;
    let op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let mut saw_rewrite_subqueries = false;
    let observed = compile_spec_observed_with_operation(
        op,
        &corr_plan,
        ExplainObservationOptions {
            capture_input: false,
            capture_analyzed: true,
            record_steps: true,
        },
        |graph| {
            if sail_plan_analyzer::analysis::has_any_pending_function(graph) {
                "PENDING".to_string()
            } else {
                "BOUND".to_string()
            }
        },
    )
    .await?;
    let mut after_check_types = false;
    for (step, status) in &observed.steps {
        if step.rule == "CheckTypes" {
            after_check_types = true;
        }
        if after_check_types {
            assert_eq!(
                status, "BOUND",
                "observable optimizer step {} must never contain pending function calls",
                step.rule
            );
        }
        if step.rule == "RewriteSubqueries" {
            saw_rewrite_subqueries = true;
        }
    }
    assert!(saw_rewrite_subqueries);

    Ok(())
}

#[tokio::test]
async fn write_commands_plan_and_execute_in_one_operation() -> Result<(), Box<dyn std::error::Error>>
{
    use std::sync::Mutex;

    use datafusion::physical_plan::empty::EmptyExec;
    use sail_common_datafusion::lakesource::{
        LakeSource, PhysicalDeleteRequest, PhysicalMergeRequest, PhysicalUpdateRequest,
    };
    use sail_plan_core::graph::{CommandKind, PlanRoot, TaskPlacement, WriteCommand};

    use crate::migration::{analyze_spec, build_physical_plan_with_placement};
    use crate::operation::PlanningOperation;

    struct RecordingLakeSource {
        name: String,
        provider: Arc<dyn TableProvider>,
        deletes: Arc<Mutex<Vec<PhysicalDeleteRequest>>>,
        updates: Arc<Mutex<Vec<PhysicalUpdateRequest>>>,
        merges: Arc<Mutex<Vec<PhysicalMergeRequest>>>,
    }

    #[async_trait]
    impl DataSource for RecordingLakeSource {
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

        fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
            Some(self)
        }

        async fn create_writer(
            &self,
            _ctx: &dyn Session,
            _info: SinkInfo,
        ) -> datafusion_common::Result<LogicalPlan> {
            plan_err!("test lake source does not support create_writer")
        }
    }

    #[async_trait]
    impl LakeSource for RecordingLakeSource {
        async fn plan_physical_delete(
            &self,
            _ctx: &dyn Session,
            request: PhysicalDeleteRequest,
        ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
            self.deletes
                .lock()
                .map_err(|_| datafusion_common::DataFusionError::Internal("lock".to_string()))?
                .push(request);
            Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))))
        }

        async fn plan_physical_update(
            &self,
            _ctx: &dyn Session,
            request: PhysicalUpdateRequest,
        ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
            self.updates
                .lock()
                .map_err(|_| datafusion_common::DataFusionError::Internal("lock".to_string()))?
                .push(request);
            Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))))
        }

        async fn plan_physical_merge(
            &self,
            _ctx: &dyn Session,
            request: PhysicalMergeRequest,
        ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
            self.merges
                .lock()
                .map_err(|_| datafusion_common::DataFusionError::Internal("lock".to_string()))?
                .push(request);
            Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))))
        }
    }

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]));
    let target_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )?;
    let source_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![2, 4])),
            Arc::new(Int64Array::from(vec![200, 400])),
        ],
    )?;
    let target_provider: Arc<dyn TableProvider> = Arc::new(MemTable::try_new(
        Arc::clone(&schema),
        vec![vec![target_batch]],
    )?);
    let source_provider: Arc<dyn TableProvider> = Arc::new(MemTable::try_new(
        Arc::clone(&schema),
        vec![vec![source_batch]],
    )?);

    let deletes = Arc::new(Mutex::new(Vec::new()));
    let updates = Arc::new(Mutex::new(Vec::new()));
    let merges = Arc::new(Mutex::new(Vec::new()));
    let lake_source = Arc::new(RecordingLakeSource {
        name: "test_lake".to_string(),
        provider: Arc::clone(&target_provider),
        deletes: Arc::clone(&deletes),
        updates: Arc::clone(&updates),
        merges: Arc::clone(&merges),
    });
    session
        .extension::<DataSourceRegistry>()?
        .register_data_source(lake_source)?;

    let columns: Vec<CreateTableColumnOptions> = schema
        .fields()
        .iter()
        .map(|f| CreateTableColumnOptions {
            name: f.name().clone(),
            data_type: f.data_type().clone(),
            nullable: f.is_nullable(),
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
            metadata: Default::default(),
        })
        .collect();
    session
        .extension::<CatalogManager>()?
        .create_table(
            &["write_target".to_string()],
            CreateTableOptions {
                columns,
                comment: None,
                constraints: Vec::new(),
                location: Some("/tmp/test_write_target".to_string()),
                format: "test_lake".to_string(),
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
    register_catalog_table(
        &session,
        "write_source",
        "test_write_source",
        source_provider,
    )
    .await?;

    // 1. Real SQL DELETE translates directly to CommandKind::Write(Delete) and executes.
    let del_sql = parse_sql("DELETE FROM write_target WHERE id > 1")?;
    let del_op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let del_op_id = del_op.eval_context.operation_id;
    let del_compiled = crate::migration::compile_spec_with_operation(del_op, &del_sql).await?;
    assert_eq!(del_compiled.graph().context().operation_id, del_op_id);
    match del_compiled.graph().root() {
        PlanRoot::Command(cmd_id) => {
            let cmd = del_compiled.graph().command(cmd_id).ok_or("command")?;
            assert!(
                matches!(cmd.kind, CommandKind::Write(WriteCommand::Delete(_))),
                "expected native WriteCommand::Delete root"
            );
            assert_eq!(cmd.placement.as_ready(), Some(&TaskPlacement::Worker));
        }
        other => return Err(format!("expected command root, got {other:?}").into()),
    }
    let del_built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &del_sql)
            .await?;
    assert_eq!(del_built.placement, TaskPlacement::Worker);
    {
        let recorded = deletes.lock().map_err(|_| "lock")?;
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].condition.is_some());
    }

    // 2. Real SQL UPDATE with correlated subquery predicate uses CommandKind::Write(Update)
    //    inside one enclosing PlanningOperation.
    let upd_sql = parse_sql(
        "UPDATE write_target AS t SET val = val + 1 \
         WHERE EXISTS (SELECT 1 FROM write_source s WHERE s.id = t.id)",
    )?;
    let upd_op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let upd_op_id = upd_op.eval_context.operation_id;
    let upd_compiled = crate::migration::compile_spec_with_operation(upd_op, &upd_sql).await?;
    assert_eq!(upd_compiled.graph().context().operation_id, upd_op_id);
    match upd_compiled.graph().root() {
        PlanRoot::Command(cmd_id) => {
            let cmd = upd_compiled.graph().command(cmd_id).ok_or("command")?;
            assert!(
                matches!(cmd.kind, CommandKind::Write(WriteCommand::Update(_))),
                "expected native WriteCommand::Update root"
            );
        }
        other => return Err(format!("expected command root, got {other:?}").into()),
    }
    let upd_built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &upd_sql)
            .await?;
    assert_eq!(upd_built.placement, TaskPlacement::Worker);
    {
        let recorded = updates.lock().map_err(|_| "lock")?;
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0].condition.is_some());
        assert_eq!(recorded[0].assignments.len(), 1);
    }

    // 3. Real SQL multi-clause MERGE uses CommandKind::Write(Merge) in one operation,
    //    and backend supplies the compiled source ExecutionPlan directly.
    let merge_sql = parse_sql(
        "MERGE INTO write_target AS t \
         USING (SELECT id, val FROM write_source) AS s \
         ON t.id = s.id \
         WHEN MATCHED AND t.val > 0 THEN UPDATE SET t.val = s.val + 1 \
         WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val) \
         WHEN NOT MATCHED BY SOURCE THEN DELETE",
    )?;
    let merge_op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let merge_op_id = merge_op.eval_context.operation_id;
    let merge_compiled =
        crate::migration::compile_spec_with_operation(merge_op, &merge_sql).await?;
    assert_eq!(merge_compiled.graph().context().operation_id, merge_op_id);
    match merge_compiled.graph().root() {
        PlanRoot::Command(cmd_id) => {
            let cmd = merge_compiled.graph().command(cmd_id).ok_or("command")?;
            assert!(
                matches!(cmd.kind, CommandKind::Write(WriteCommand::Merge(_))),
                "expected native WriteCommand::Merge root"
            );
        }
        other => return Err(format!("expected command root, got {other:?}").into()),
    }
    let merge_built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &merge_sql)
            .await?;
    assert_eq!(merge_built.placement, TaskPlacement::Worker);
    {
        let recorded = merges.lock().map_err(|_| "lock")?;
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].matched_clauses.len(), 1);
        assert_eq!(recorded[0].not_matched_by_target_clauses.len(), 1);
        assert_eq!(recorded[0].not_matched_by_source_clauses.len(), 1);
    }

    // 4. Forbidden target reference inside NOT MATCHED BY TARGET is rejected by portable scope
    //    rules during analysis.
    let bad_merge = parse_sql(
        "MERGE INTO write_target AS t \
         USING write_source AS s \
         ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, val) VALUES (t.id, s.val)",
    )?;
    assert!(
        analyze_spec(&session, &config, Arc::clone(&kernels), &bad_merge)
            .await
            .is_err(),
        "NOT MATCHED BY TARGET must forbid target column references"
    );

    // 5. EXPLAIN on write commands renders Delete / Update / Merge without executing.
    let explain_out = explain_plan(
        &session,
        &config,
        Arc::clone(&kernels),
        &merge_sql,
        spec::ExplainMode::Simple,
    )
    .await?;
    assert!(
        explain_out.contains("Merge[clauses="),
        "EXPLAIN on MERGE should render Merge, got:\n{explain_out}"
    );

    Ok(())
}

#[tokio::test]
async fn date_arithmetic_keeps_internal_cast_private_while_coalesce_hoists_coercion()
-> Result<(), Box<dyn std::error::Error>> {
    use arrow_schema::DataType;
    use datafusion::physical_plan::collect;
    use sail_plan_core::graph::ExpressionKind;

    use crate::migration::{analyze_spec, build_physical_plan_with_placement};

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Date32 + Int32 uses an internal Arrow Date32 -> Int32 representation cast inside the
    // arithmetic kernel and must not hoist that cast into the analyzed graph.
    let date_query = parse_sql(
        "SELECT DATE '2000-01-10' > DATE '2000-01-01' + 5 AS gt, DATE '2000-01-01' + 5 AS d",
    )?;
    let built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &date_query)
            .await?;
    let batches = collect(built.plan, session.task_ctx()).await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].schema().field(0).data_type(), &DataType::Boolean);
    assert_eq!(batches[0].schema().field(1).data_type(), &DataType::Date32);
    let gt = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::BooleanArray>()
        .ok_or("expected boolean")?;
    assert!(gt.value(0));

    // Mixed-type coalesce must still hoist its semantic argument coercion into an explicit Cast
    // node in the analyzed graph.
    let coalesce_query = parse_sql("SELECT coalesce(CAST(1 AS INT), CAST(2 AS BIGINT)) AS c")?;
    let (analyzed, _) =
        analyze_spec(&session, &config, Arc::clone(&kernels), &coalesce_query).await?;
    let has_hoisted_cast = analyzed
        .graph()
        .expressions()
        .iter()
        .any(|e| matches!(e.kind, ExpressionKind::Cast(_)));
    assert!(
        has_hoisted_cast,
        "expected mixed-type coalesce to materialize a semantic Cast node in the analyzed graph"
    );

    Ok(())
}

#[tokio::test]
async fn computed_constant_arguments_carried_from_binding_and_ansi_errors_preserved()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::{Float64Array, Int32Array, StructArray};
    use datafusion::physical_plan::collect;

    use crate::migration::build_physical_plan_with_placement;

    let session = create_test_context()?;
    let ansi_config = ServicePlanConfig {
        ansi_mode: true,
        ..Default::default()
    };
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Non-literal constant expressions (`1 - 2` and `lower('A')`) are evaluated during binding
    // and carried forward on the bound call so backend construction performs no evaluation.
    let round_query = parse_sql(
        "SELECT round(CAST(123.45 AS DOUBLE), 1 - 2) AS r, named_struct(lower('A'), 7) AS s",
    )?;
    let built = build_physical_plan_with_placement(
        &session,
        &ansi_config,
        Arc::clone(&kernels),
        &round_query,
    )
    .await?;
    let batches = collect(built.plan, session.task_ctx()).await?;
    let r = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or("expected float64")?;
    assert!((r.value(0) - 120.0).abs() < 1e-6);
    let s = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or("expected struct")?;
    assert_eq!(s.column_names(), vec!["a"]);

    // Unreachable ANSI cast error inside a lazy conditional branch must not fail planning or run.
    let lazy_query = parse_sql("SELECT if(false, cast('bad' as int), 7) AS v")?;
    let built = build_physical_plan_with_placement(
        &session,
        &ansi_config,
        Arc::clone(&kernels),
        &lazy_query,
    )
    .await?;
    let batches = collect(built.plan, session.task_ctx()).await?;
    let v = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32")?;
    assert_eq!(v.value(0), 7);

    // Failing ANSI cast inside a required constant argument must preserve the cast diagnostic.
    let bad_const = parse_sql("SELECT sha2('hello', cast('bad' as int)) AS h")?;
    let err = build_physical_plan_with_placement(
        &session,
        &ansi_config,
        Arc::clone(&kernels),
        &bad_const,
    )
    .await
    .err()
    .ok_or("expected failing ANSI cast error")?;
    let msg = err.to_string().to_ascii_lowercase();
    assert!(
        msg.contains("cast") || msg.contains("int") || msg.contains("bad"),
        "expected original cast diagnostic, got: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn nonempty_lease_without_operation_provenance_is_rejected()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_backend::registry::{
        BoundFunctionImplementation, ReachableResources, ResourceRegistry,
    };

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let plan = parse_sql("SELECT 1 AS x")?;
    let compiled =
        crate::migration::compile_spec(&session, &config, Arc::clone(&kernels), &plan).await?;

    // Construct a nonempty lease without operation provenance via `ResourceRegistry::new()`.
    let mut unowned_registry = ResourceRegistry::new();
    let udf = datafusion_expr::create_udf(
        "unowned_udf",
        vec![arrow_schema::DataType::Int32],
        arrow_schema::DataType::Int32,
        datafusion_expr::Volatility::Immutable,
        Arc::new(|args| Ok(args[0].clone())),
    );
    let bound_id = unowned_registry
        .register_bound_function(0, BoundFunctionImplementation::Scalar(Arc::new(udf)))?;
    let mut reachable = ReachableResources::default();
    reachable.bound_functions.insert(bound_id);
    let unowned_lease = unowned_registry.into_execution_lease(&reachable)?;
    assert!(unowned_lease.operation_id().is_none());
    assert!(unowned_lease.has_any_resources());

    let err = unowned_lease
        .validate_provenance(compiled.graph())
        .err()
        .ok_or("expected nonempty lease without provenance to be rejected")?;
    assert!(
        err.to_string().contains("missing operation provenance"),
        "unexpected error: {err}"
    );

    Ok(())
}

#[tokio::test]
async fn observed_pivot_records_child_scope_steps_with_identical_request_counts()
-> Result<(), Box<dyn std::error::Error>> {
    use crate::compile::ExplainObservationOptions;
    use crate::migration::{compile_spec_observed_with_operation, compile_spec_with_metrics};
    use crate::operation::PlanningOperation;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let pivot_sql = parse_sql(
        "SELECT * FROM (SELECT k, g, v FROM VALUES ('a', 1, 10), ('b', 1, 20) AS t(k, g, v)) \
         PIVOT (SUM(v) FOR k IN ('a', 'b'))",
    )?;

    let (_, ordinary_metrics) =
        compile_spec_with_metrics(&session, &config, Arc::clone(&kernels), &pivot_sql).await?;

    let op = PlanningOperation::new(&session, &config, Arc::clone(&kernels));
    let observed = compile_spec_observed_with_operation(
        op,
        &pivot_sql,
        ExplainObservationOptions {
            capture_input: true,
            capture_analyzed: true,
            record_steps: true,
        },
        |_| String::new(),
    )
    .await?;

    assert!(observed.analyzed_graph.is_some());
    assert_eq!(observed.metrics, ordinary_metrics);
    assert!(
        observed.steps.iter().any(|(step, _)| step.scope.0 > 0),
        "expected observed pivot compilation to record nested child-scope steps"
    );
    assert!(
        observed.steps.iter().any(|(step, _)| step.scope.0 == 0),
        "expected observed pivot compilation to record top-level steps"
    );

    Ok(())
}

#[tokio::test]
async fn reusable_temp_view_plan_graph_preserves_replacement_and_local_id_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::arrow::array::Int32Array;
    use datafusion::physical_plan::collect;

    use crate::migration::build_physical_plan_with_placement;

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. View replacement preserves outer view definition while updating inner view.
    for sql in [
        "CREATE TEMP VIEW v_inner AS SELECT 10 AS x",
        "CREATE TEMP VIEW v_outer AS SELECT x + 5 AS y FROM v_inner",
        "CREATE OR REPLACE TEMP VIEW v_inner AS SELECT 99 AS x",
    ] {
        let cmd = parse_sql(sql)?;
        let built =
            build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &cmd)
                .await?;
        let _ = collect(built.plan, session.task_ctx()).await?;
    }

    let query =
        parse_sql("SELECT (SELECT y FROM v_outer) AS outer_y, (SELECT x FROM v_inner) AS inner_x")?;
    let built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &query).await?;
    let batches = collect(built.plan, session.task_ctx()).await?;
    let outer_y = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32")?
        .value(0);
    let inner_x = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32")?
        .value(0);
    assert_eq!(
        outer_y, 15,
        "outer view must keep original inner definition"
    );
    assert_eq!(inner_x, 99, "replaced inner view must return new value");

    // 2. Two independent temp views backed by LocalRelation payloads (colliding initial IDs)
    //    must register afresh and remap cleanly when joined in one query.
    let make_local_ipc = |val: i32| -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![val]))],
        )?;
        let mut buf = Vec::new();
        {
            let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, &schema)?;
            writer.write(&batch)?;
            writer.finish()?;
        }
        Ok(buf)
    };
    for (view_name, val) in [("local_v1", 11), ("local_v2", 22)] {
        let ipc = make_local_ipc(val)?;
        let local_plan = spec::Plan::Command(spec::CommandPlan::new(
            spec::CommandNode::CreateTemporaryView {
                view: spec::Identifier::from(view_name),
                is_global: false,
                definition: spec::TemporaryViewDefinition {
                    input: Box::new(spec::QueryPlan::new(spec::QueryNode::LocalRelation {
                        data: Some(ipc),
                        schema: None,
                    })),
                    columns: None,
                    if_not_exists: false,
                    replace: true,
                    comment: None,
                    properties: Vec::new(),
                },
            },
        ));
        let built = build_physical_plan_with_placement(
            &session,
            &config,
            Arc::clone(&kernels),
            &local_plan,
        )
        .await?;
        let _ = collect(built.plan, session.task_ctx()).await?;
    }
    let join_local =
        parse_sql("SELECT a.id AS a_id, b.id AS b_id FROM local_v1 a CROSS JOIN local_v2 b")?;
    let built =
        build_physical_plan_with_placement(&session, &config, Arc::clone(&kernels), &join_local)
            .await?;
    let batches = collect(built.plan, session.task_ctx()).await?;
    let a_id = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32")?
        .value(0);
    let b_id = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("expected int32")?
        .value(0);
    assert_eq!((a_id, b_id), (11, 22));

    Ok(())
}

#[tokio::test]
async fn volatile_case_and_in_list_propagate_properties_and_window_kind_version_checked()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion::physical_plan::collect;
    use sail_plan_backend::datafusion::build_execution_plan;
    use sail_plan_engine::schedule::PhysicalPlan;

    use crate::migration::{analyze_spec, build_physical_plan_with_placement, compile_spec};

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. CASE and IN LIST expressions with volatile children must propagate volatility.
    let sql = parse_sql(
        "SELECT CASE WHEN a = 1 THEN rand() ELSE 0.0 END AS c, \
         (a IN (1, cast(rand() * 10 as int))) AS m \
         FROM VALUES (1), (2) AS t(a)",
    )?;
    let (analyzed, _) = analyze_spec(&session, &config, Arc::clone(&kernels), &sql).await?;
    let graph = analyzed.graph();
    let mut saw_case = false;
    let mut saw_in_list = false;
    for expr in graph.expressions() {
        match &expr.kind {
            sail_plan_core::graph::ExpressionKind::Case(_) => {
                saw_case = true;
                let props = match expr.properties {
                    sail_plan_core::graph::Deferred::Ready(p) => p,
                    sail_plan_core::graph::Deferred::Pending(_) => {
                        return Err("case properties should be ready".into());
                    }
                };
                assert!(props.volatile, "CASE with rand() branch must be volatile");
                assert!(
                    !props.constant,
                    "CASE with rand() branch must not be constant"
                );
            }
            sail_plan_core::graph::ExpressionKind::InList(_) => {
                saw_in_list = true;
                let props = match expr.properties {
                    sail_plan_core::graph::Deferred::Ready(p) => p,
                    sail_plan_core::graph::Deferred::Pending(_) => {
                        return Err("in_list properties should be ready".into());
                    }
                };
                assert!(props.volatile, "IN LIST with rand() item must be volatile");
                assert!(
                    !props.constant,
                    "IN LIST with rand() item must not be constant"
                );
            }
            _ => {}
        }
    }
    assert!(saw_case && saw_in_list);

    // 2. Tampering with window function kind or primitive version must be rejected before lookup.
    let win_sql =
        parse_sql("SELECT a, row_number() OVER (ORDER BY a) AS rn FROM VALUES (1), (2) AS t(a)")?;
    let compiled_win = compile_spec(&session, &config, Arc::clone(&kernels), &win_sql).await?;

    let mut wrong_kind_graph = compiled_win.plan.graph().clone();
    wrong_kind_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| f.kind = sail_plan_core::graph::FunctionKind::Scalar);
    let wrong_kind_plan =
        PhysicalPlan::try_from_imported_graph(wrong_kind_graph).map_err(|e| format!("{e:?}"))?;
    let kind_err = build_execution_plan(
        &wrong_kind_plan,
        compiled_win.lease(),
        compiled_win.kernels(),
        &session.state(),
    )
    .await;
    assert!(
        kind_err.is_err(),
        "tampered window function kind must be rejected"
    );

    let mut wrong_ver_graph = compiled_win.plan.graph().clone();
    wrong_ver_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| f.primitive.version = 999);
    let wrong_ver_plan =
        PhysicalPlan::try_from_imported_graph(wrong_ver_graph).map_err(|e| format!("{e:?}"))?;
    let ver_err = build_execution_plan(
        &wrong_ver_plan,
        compiled_win.lease(),
        compiled_win.kernels(),
        &session.state(),
    )
    .await;
    assert!(
        ver_err.is_err(),
        "tampered window primitive version must be rejected"
    );

    // 3. Tampering with generator function kind or primitive version must be rejected before dispatch.
    let gen_sql = parse_sql("SELECT explode(array(1, 2)) AS x")?;
    let compiled_gen = compile_spec(&session, &config, Arc::clone(&kernels), &gen_sql).await?;

    let mut wrong_gen_kind_graph = compiled_gen.plan.graph().clone();
    wrong_gen_kind_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| {
            if f.kind == sail_plan_core::graph::FunctionKind::Generator {
                f.kind = sail_plan_core::graph::FunctionKind::Scalar;
            }
        });
    let wrong_gen_kind_plan = PhysicalPlan::try_from_imported_graph(wrong_gen_kind_graph)
        .map_err(|e| format!("{e:?}"))?;
    let gen_kind_err = build_execution_plan(
        &wrong_gen_kind_plan,
        compiled_gen.lease(),
        compiled_gen.kernels(),
        &session.state(),
    )
    .await;
    assert!(
        gen_kind_err.is_err(),
        "tampered generator function kind must be rejected"
    );

    let mut wrong_gen_ver_graph = compiled_gen.plan.graph().clone();
    wrong_gen_ver_graph
        .resources_mut()
        .functions
        .iter_mut()
        .for_each(|f| {
            if f.kind == sail_plan_core::graph::FunctionKind::Generator {
                f.primitive.version = 999;
            }
        });
    let wrong_gen_ver_plan =
        PhysicalPlan::try_from_imported_graph(wrong_gen_ver_graph).map_err(|e| format!("{e:?}"))?;
    let gen_ver_err = build_execution_plan(
        &wrong_gen_ver_plan,
        compiled_gen.lease(),
        compiled_gen.kernels(),
        &session.state(),
    )
    .await;
    assert!(
        gen_ver_err.is_err(),
        "tampered generator primitive version must be rejected"
    );

    // 4. Lambda body volatility, InSubquery LHS volatility, and ANSI coerced call casts propagate.
    let lambda_in_sql = parse_sql(
        "SELECT transform(array(1, 2), x -> x + rand()) AS arr, \
         (rand() IN (SELECT 1.0)) AS in_sub \
         FROM VALUES (1) AS t(a)",
    )?;
    let (analyzed_li, _) =
        analyze_spec(&session, &config, Arc::clone(&kernels), &lambda_in_sql).await?;
    let mut saw_lambda = false;
    let mut saw_in_sub = false;
    for expr in analyzed_li.graph().expressions() {
        match &expr.kind {
            sail_plan_core::graph::ExpressionKind::Lambda(_) => {
                saw_lambda = true;
                let props = match expr.properties {
                    sail_plan_core::graph::Deferred::Ready(p) => p,
                    sail_plan_core::graph::Deferred::Pending(_) => {
                        return Err("lambda properties should be ready".into());
                    }
                };
                assert!(
                    props.volatile && !props.constant,
                    "Lambda with rand() body must propagate volatility"
                );
            }
            sail_plan_core::graph::ExpressionKind::InSubquery { .. } => {
                saw_in_sub = true;
                let props = match expr.properties {
                    sail_plan_core::graph::Deferred::Ready(p) => p,
                    sail_plan_core::graph::Deferred::Pending(_) => {
                        return Err("in_subquery properties should be ready".into());
                    }
                };
                assert!(
                    props.volatile && !props.constant,
                    "InSubquery with rand() LHS must propagate volatility"
                );
            }
            _ => {}
        }
    }
    assert!(saw_lambda && saw_in_sub);

    let ansi_config = ServicePlanConfig {
        ansi_mode: true,
        ..ServicePlanConfig::default()
    };
    let ansi_coerce_sql = parse_sql(
        "SELECT coalesce(a, b) AS v FROM VALUES (CAST(1 AS DECIMAL(38, 0)), 2.5) AS t(a, b)",
    )?;
    let (analyzed_ansi, _) = analyze_spec(
        &session,
        &ansi_config,
        Arc::clone(&kernels),
        &ansi_coerce_sql,
    )
    .await?;
    let mut saw_fallible_cast = false;
    for expr in analyzed_ansi.graph().expressions() {
        if matches!(expr.kind, sail_plan_core::graph::ExpressionKind::Cast(_))
            && matches!(
                expr.properties,
                sail_plan_core::graph::Deferred::Ready(p) if p.fallible
            )
        {
            saw_fallible_cast = true;
        }
    }
    assert!(
        saw_fallible_cast,
        "coerced call argument cast in ANSI mode must be marked fallible"
    );

    // 5. ANSI map extraction key coercion must propagate fallibility to Cast and ExtractValue.
    let map_sql = parse_sql("SELECT m['1'] AS v FROM (SELECT map(1, 'a') AS m)")?;
    let (analyzed_map, _) =
        analyze_spec(&session, &ansi_config, Arc::clone(&kernels), &map_sql).await?;
    let mut saw_fallible_extract = false;
    for expr in analyzed_map.graph().expressions() {
        if matches!(
            expr.kind,
            sail_plan_core::graph::ExpressionKind::ExtractValue { .. }
        ) && matches!(
            expr.properties,
            sail_plan_core::graph::Deferred::Ready(p) if p.fallible
        ) {
            saw_fallible_extract = true;
        }
    }
    assert!(
        saw_fallible_extract,
        "ANSI map key coercion must propagate fallibility to ExtractValue"
    );

    // 6. Wavefront combining folded literal and coerced call with dependent parent must wake cleanly.
    let mixed_wavefront_sql = parse_sql(
        "SELECT abs(-1) AS folded, abs(coalesce(a, b)) AS nested \
         FROM VALUES (-2, 3.5) AS t(a, b)",
    )?;
    let built_mixed = build_physical_plan_with_placement(
        &session,
        &config,
        Arc::clone(&kernels),
        &mixed_wavefront_sql,
    )
    .await?;
    let mixed_batches = collect(built_mixed.plan, session.task_ctx()).await?;
    assert_eq!(mixed_batches[0].num_rows(), 1);

    Ok(())
}

#[test]
fn function_stall_classifier_distinguishes_cycle_from_missing_dependency()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_analyzer::analysis::classify_function_stall;
    use sail_plan_core::error::PlanError;
    use sail_plan_core::graph::{
        CallArgument, Deferred, Expression, ExpressionKind, FunctionCall, FunctionSyntax, Origin,
        OriginId, PlanContext, PlanGraph, Project, Relation, RelationId, RelationKind, SelectItem,
        SiteId,
    };

    // 1. Missing dependency (pending argument without cycle) -> UnresolvedFunction.
    let mut missing_graph =
        PlanGraph::from_empty(PlanContext::default(), true, Origin::new(OriginId(1)));
    let name_sym = missing_graph
        .intern_symbol("f")
        .map_err(|e| format!("{e:?}"))?;
    let pending_arg = missing_graph
        .add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site: SiteId(1),
                function: Deferred::Pending(FunctionSyntax::simple(vec![name_sym], false)),
                arguments: Vec::new(),
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            Origin::new(OriginId(10)),
        ))
        .map_err(|e| format!("{e:?}"))?;
    let outer_call = missing_graph
        .add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site: SiteId(2),
                function: Deferred::Pending(FunctionSyntax::simple(vec![name_sym], false)),
                arguments: vec![CallArgument {
                    name: None,
                    expression: pending_arg,
                }],
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            Origin::new(OriginId(20)),
        ))
        .map_err(|e| format!("{e:?}"))?;
    let proj = missing_graph
        .add_relation(Relation::new(
            RelationKind::Project(Project {
                input: RelationId(0),
                items: vec![SelectItem::Expression {
                    expression: outer_call,
                    alias: Some(name_sym),
                    metadata: None,
                }],
            }),
            Origin::new(OriginId(2)),
        ))
        .map_err(|e| format!("{e:?}"))?;
    missing_graph
        .set_relation_root(proj)
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        classify_function_stall(&missing_graph, Origin::new(OriginId(20))),
        PlanError::UnresolvedFunction {
            origin: Origin::new(OriginId(20))
        }
    );

    // 2. Genuine cyclic dependency (call references itself) -> CycleDetected.
    let mut cycle_graph =
        PlanGraph::from_empty(PlanContext::default(), true, Origin::new(OriginId(1)));
    let name_sym = cycle_graph
        .intern_symbol("f")
        .map_err(|e| format!("{e:?}"))?;
    let self_ref = cycle_graph
        .add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site: SiteId(1),
                function: Deferred::Pending(FunctionSyntax::simple(vec![name_sym], false)),
                arguments: Vec::new(),
                argument_constants: Vec::new(),
                argument_metadata: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            Origin::new(OriginId(30)),
        ))
        .map_err(|e| format!("{e:?}"))?;
    if let Some(expr) = cycle_graph.expression_mut(self_ref)
        && let ExpressionKind::FunctionCall(call) = &mut expr.kind
    {
        call.arguments.push(CallArgument {
            name: None,
            expression: self_ref,
        });
    }
    let proj = cycle_graph
        .add_relation(Relation::new(
            RelationKind::Project(Project {
                input: RelationId(0),
                items: vec![SelectItem::Expression {
                    expression: self_ref,
                    alias: Some(name_sym),
                    metadata: None,
                }],
            }),
            Origin::new(OriginId(2)),
        ))
        .map_err(|e| format!("{e:?}"))?;
    cycle_graph
        .set_relation_root(proj)
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        classify_function_stall(&cycle_graph, Origin::new(OriginId(30))),
        PlanError::CycleDetected {
            origin: Origin::new(OriginId(30))
        }
    );

    Ok(())
}

#[tokio::test]
async fn nested_sql_view_binding_error_preserves_portable_diagnostic_and_scope()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_catalog::provider::{CreateViewColumnOptions, CreateViewOptions};

    let session = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)])),
        vec![Arc::new(Int32Array::from(vec![1, 2]))],
    )?;
    register_catalog_table(
        &session,
        "base_diag_tbl",
        "mem_base_diag",
        Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?),
    )
    .await?;

    let manager = session.extension::<CatalogManager>()?;
    manager
        .create_view(
            &["v_inner_diag".to_string()],
            CreateViewOptions {
                resolution_context: None,
                columns: vec![CreateViewColumnOptions {
                    name: "val".to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                    comment: None,
                }],
                definition: "SELECT unknown_inner_fn(a) AS val FROM base_diag_tbl".to_string(),
                if_not_exists: false,
                replace: true,
                comment: None,
                properties: Vec::new(),
            },
        )
        .await?;
    manager
        .create_view(
            &["v_outer_diag".to_string()],
            CreateViewOptions {
                resolution_context: None,
                columns: vec![CreateViewColumnOptions {
                    name: "val".to_string(),
                    data_type: DataType::Int32,
                    nullable: true,
                    comment: None,
                }],
                definition: "SELECT val FROM v_inner_diag".to_string(),
                if_not_exists: false,
                replace: true,
                comment: None,
                properties: Vec::new(),
            },
        )
        .await?;

    let query = parse_sql("SELECT val FROM v_outer_diag")?;
    let err = match crate::migration::compile_spec(&session, &config, kernels, &query).await {
        Ok(_) => return Err("expected unresolved function error inside nested SQL view".into()),
        Err(e) => e,
    };
    let diag = err
        .diagnostic()
        .ok_or("expected structured portable diagnostic")?;
    assert_eq!(diag.code, "UNRESOLVED_ROUTINE");
    assert_eq!(diag.identifier.as_deref(), Some("unknown_inner_fn"));
    assert!(
        diag.scope_stack.iter().any(|s| s.contains("v_inner_diag")),
        "expected inner view scope in {:?}",
        diag.scope_stack
    );
    assert!(
        diag.scope_stack.iter().any(|s| s.contains("v_outer_diag")),
        "expected outer view scope in {:?}",
        diag.scope_stack
    );
    let rendered = diag.render_spark_message();
    assert!(rendered.contains("[UNRESOLVED_ROUTINE]"), "got: {rendered}");
    assert!(rendered.contains("unknown_inner_fn"), "got: {rendered}");

    Ok(())
}

#[tokio::test]
async fn prepared_optimizer_calls_survive_user_shadowing_and_emit_no_pending_steps()
-> Result<(), Box<dyn std::error::Error>> {
    use datafusion_expr::{ColumnarValue, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
    use sail_plan_core::graph::{Deferred, ExpressionKind};

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct ShadowCountUdf {
        signature: Signature,
    }

    impl ScalarUDFImpl for ShadowCountUdf {
        fn name(&self) -> &str {
            "count"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> datafusion_common::Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(
            &self,
            _args: datafusion_expr::ScalarFunctionArgs,
        ) -> datafusion_common::Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::Int64(Some(-999)),
            ))
        }
    }

    let session = create_test_context()?;
    session.register_udf(ScalarUDF::from(ShadowCountUdf {
        signature: Signature::any(1, Volatility::Immutable),
    }));

    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // Correlated scalar subquery with an unmatched outer row (k = 2) to verify both:
    // 1. User UDF shadowing `count` does not hijack optimizer-generated system `count`.
    // 2. Empty-input aggregate semantics returns 0 (not NULL, not -999).
    // 3. No completed PlanningStep contains pending generated function calls.
    let sql = parse_sql(
        "SELECT o.k, (SELECT count(i.v) FROM VALUES (1, 10), (1, 20) AS i(k, v) WHERE i.k = o.k) AS cnt \
         FROM VALUES (1), (2) AS o(k) ORDER BY o.k",
    )?;
    let op = crate::migration::new_spec_operation(&session, &config, Arc::clone(&kernels));
    let observed = crate::migration::compile_spec_observed_with_operation(
        op,
        &sql,
        crate::compile::ExplainObservationOptions {
            capture_input: false,
            capture_analyzed: false,
            record_steps: true,
        },
        |graph| {
            let pending = graph
                .expressions()
                .iter()
                .filter(|expr| {
                    matches!(
                        &expr.kind,
                        ExpressionKind::FunctionCall(fc)
                            if matches!(fc.function, Deferred::Pending(_))
                    )
                })
                .count();
            format!("pending_calls={pending}")
        },
    )
    .await?;

    let mut saw_rewrite = false;
    for (step, snapshot) in &observed.steps {
        if step.rule == "RewriteSubqueries" {
            saw_rewrite = true;
        }
        if saw_rewrite {
            assert_eq!(
                snapshot, "pending_calls=0",
                "completed step {:?} exposed pending generated calls",
                step.rule
            );
        }
    }
    assert!(saw_rewrite, "expected RewriteSubqueries step to run");

    let built = crate::execute::build(&session, &observed.compiled).await?;
    let batches: Vec<RecordBatch> = crate::execute::execute_built_plan(&session, built)
        .await?
        .try_collect()
        .await?;
    let mut results = Vec::new();
    for b in batches {
        let ks = b
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32Array")?;
        let cs = b
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array")?;
        for row in 0..b.num_rows() {
            results.push((ks.value(row), cs.value(row)));
        }
    }
    assert_eq!(results, vec![(1, 2), (2, 0)]);

    Ok(())
}

#[tokio::test]
async fn direct_command_matches_migration_adapter_for_schema_effects_placement_and_execution()
-> Result<(), Box<dyn std::error::Error>> {
    use sail_plan_core::graph::{
        CatalogCommand, Command, CommandKind, CreateTemporaryView, Explain, ExplainMode, PlanGraph,
        PlanRoot, Range, Relation, RelationKind, SessionCommand, SetVariable, TaskPlacement,
    };

    let session_native = create_test_context()?;
    let session_adapter = create_test_context()?;
    let config = ServicePlanConfig::default();
    let kernels: Arc<dyn FunctionKernels> = Arc::new(FunctionPrimitiveRegistry::with_builtins());

    // 1. CreateTemporaryView: direct native PlanGraph vs SQL spec adapter.
    {
        let op_native = crate::operation::PlanningOperation::new(
            &session_native,
            &config,
            Arc::clone(&kernels),
        );
        let mut g_native = PlanGraph::from_empty(op_native.plan_context(), false, Origin::none());
        let range = g_native
            .add_relation_detached(Relation::new(
                RelationKind::Range(Range {
                    start: 0,
                    end: 2,
                    step: 1,
                    num_partitions: None,
                }),
                Origin::none(),
            ))
            .map_err(|e| format!("{e:?}"))?;
        let view_sym = g_native
            .intern_symbol("parity_tmp_view")
            .map_err(|e| format!("{e:?}"))?;
        let site = g_native.allocate_site_id().map_err(|e| format!("{e:?}"))?;
        let cmd = g_native
            .add_command(
                Command::new(
                    CommandKind::Catalog(CatalogCommand::CreateTemporaryView(
                        CreateTemporaryView {
                            view: view_sym,
                            is_global: false,
                            input: range,
                            columns: None,
                            if_not_exists: false,
                            replace: true,
                            comment: None,
                            properties: Vec::new(),
                        },
                    )),
                    Origin::none(),
                )
                .with_site(site),
            )
            .map_err(|e| format!("{e:?}"))?;
        g_native
            .set_command_root(cmd)
            .map_err(|e| format!("{e:?}"))?;
        let compiled_native = crate::compile::compile(op_native, g_native).await?;

        let sql_plan = parse_sql(
            "CREATE OR REPLACE TEMPORARY VIEW parity_tmp_view AS SELECT * FROM range(0, 2, 1)",
        )?;
        let compiled_adapter = crate::migration::compile_spec(
            &session_adapter,
            &config,
            Arc::clone(&kernels),
            &sql_plan,
        )
        .await?;

        assert_eq!(
            compiled_native.output_schema(),
            compiled_adapter.output_schema()
        );
        assert_eq!(
            compiled_native.plan.root_placement(),
            compiled_adapter.plan.root_placement()
        );
        assert_eq!(compiled_native.plan.root_placement(), TaskPlacement::Driver);

        let PlanRoot::Command(nc) = compiled_native.graph().root() else {
            return Err("expected native command root".into());
        };
        let PlanRoot::Command(ac) = compiled_adapter.graph().root() else {
            return Err("expected adapter command root".into());
        };
        assert_eq!(
            compiled_native.graph().command(nc).map(|c| c.effects),
            compiled_adapter.graph().command(ac).map(|c| c.effects),
        );

        let built_n = crate::execute::build(&session_native, &compiled_native).await?;
        let built_a = crate::execute::build(&session_adapter, &compiled_adapter).await?;
        let _: Vec<RecordBatch> = crate::execute::execute_built_plan(&session_native, built_n)
            .await?
            .try_collect()
            .await?;
        let _: Vec<RecordBatch> = crate::execute::execute_built_plan(&session_adapter, built_a)
            .await?
            .try_collect()
            .await?;
        let mgr_n = session_native.extension::<CatalogManager>()?;
        let mgr_a = session_adapter.extension::<CatalogManager>()?;
        assert!(mgr_n.get_temporary_view("parity_tmp_view").await.is_ok());
        assert!(mgr_a.get_temporary_view("parity_tmp_view").await.is_ok());
    }

    // 2. SessionCommand::SetVariable: native vs adapter.
    {
        let op_native = crate::operation::PlanningOperation::new(
            &session_native,
            &config,
            Arc::clone(&kernels),
        );
        let mut g_native = PlanGraph::from_empty(op_native.plan_context(), false, Origin::none());
        let var_sym = g_native
            .intern_symbol("spark.test.parity")
            .map_err(|e| format!("{e:?}"))?;
        let val_sym = g_native
            .intern_symbol("hello")
            .map_err(|e| format!("{e:?}"))?;
        let site = g_native.allocate_site_id().map_err(|e| format!("{e:?}"))?;
        let cmd = g_native
            .add_command(
                Command::new(
                    CommandKind::Session(SessionCommand::SetVariable(SetVariable {
                        variable: var_sym,
                        value: val_sym,
                    })),
                    Origin::none(),
                )
                .with_site(site),
            )
            .map_err(|e| format!("{e:?}"))?;
        g_native
            .set_command_root(cmd)
            .map_err(|e| format!("{e:?}"))?;
        let compiled_native = crate::compile::compile(op_native, g_native).await?;

        let sql_plan = parse_sql("SET spark.test.parity = hello")?;
        let compiled_adapter = crate::migration::compile_spec(
            &session_adapter,
            &config,
            Arc::clone(&kernels),
            &sql_plan,
        )
        .await?;

        assert_eq!(
            compiled_native.output_schema(),
            compiled_adapter.output_schema()
        );
        assert_eq!(
            compiled_native.plan.root_placement(),
            compiled_adapter.plan.root_placement()
        );
        assert_eq!(compiled_native.plan.root_placement(), TaskPlacement::Driver);
        let built_n = crate::execute::build(&session_native, &compiled_native).await?;
        let built_a = crate::execute::build(&session_adapter, &compiled_adapter).await?;
        let batches_n: Vec<RecordBatch> =
            crate::execute::execute_built_plan(&session_native, built_n)
                .await?
                .try_collect()
                .await?;
        let batches_a: Vec<RecordBatch> =
            crate::execute::execute_built_plan(&session_adapter, built_a)
                .await?
                .try_collect()
                .await?;
        assert_eq!(batches_n.len(), batches_a.len());
    }

    // 3. CommandKind::Explain: native vs adapter.
    {
        let op_native = crate::operation::PlanningOperation::new(
            &session_native,
            &config,
            Arc::clone(&kernels),
        );
        let mut g_native = PlanGraph::from_empty(op_native.plan_context(), false, Origin::none());
        let range = g_native
            .add_relation_detached(Relation::new(
                RelationKind::Range(Range {
                    start: 0,
                    end: 3,
                    step: 1,
                    num_partitions: None,
                }),
                Origin::none(),
            ))
            .map_err(|e| format!("{e:?}"))?;
        let cmd = g_native
            .add_command(Command::new(
                CommandKind::Explain(Explain {
                    mode: ExplainMode::Simple,
                    target: PlanRoot::Relation(range),
                }),
                Origin::none(),
            ))
            .map_err(|e| format!("{e:?}"))?;
        g_native
            .set_command_root(cmd)
            .map_err(|e| format!("{e:?}"))?;
        let compiled_native = crate::compile::compile(op_native, g_native).await?;

        let sql_plan = parse_sql("EXPLAIN SELECT * FROM range(0, 3, 1)")?;
        let compiled_adapter = crate::migration::compile_spec(
            &session_adapter,
            &config,
            Arc::clone(&kernels),
            &sql_plan,
        )
        .await?;

        assert_eq!(
            compiled_native.output_schema(),
            compiled_adapter.output_schema()
        );
        assert_eq!(
            compiled_native.plan.root_placement(),
            compiled_adapter.plan.root_placement()
        );
    }

    Ok(())
}
