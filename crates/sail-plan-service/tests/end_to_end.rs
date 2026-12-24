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
use sail_plan_backend::admission::AdmittedPlan;
use sail_plan_backend::registry::{ExecutionLease, FunctionKernels};
use sail_plan_core::graph::{Origin, PlanContext, PlanGraph};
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

    // Backend admission rejects a raw unanalyzed graph.
    let raw_graph = PlanGraph::from_empty(PlanContext::default(), false, Origin::none());
    assert!(AdmittedPlan::try_new(raw_graph, ExecutionLease::empty(), kernels).is_err());

    Ok(())
}
