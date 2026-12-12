// SPDX-License-Identifier: Apache-2.0

#![expect(clippy::expect_used)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray, StructArray,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use object_store::local::LocalFileSystem;
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::CatalogProvider;
use sail_catalog_memory::MemoryCatalogProvider;
use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
use sail_common_datafusion::datasource::DataSourceRegistry;
use sail_common_datafusion::session::plan::PlanService;
use sail_iceberg::IcebergLakeSource;
use sail_iceberg::spec::TableMetadata;
use sail_iceberg::spec::types::{PrimitiveType, Type};
use sail_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
use sail_plan::catalog::SparkCatalogObjectDisplay;
use sail_plan::config::PlanConfig;
use sail_plan::formatter::SparkPlanFormatter;
use sail_plan::resolver::PlanResolver;
use sail_session::optimizer::{default_analyzer_rules, default_optimizer_rules};
use sail_session::planner::new_query_planner;
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;
use tempfile::TempDir;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn create_test_session() -> TestResult<SessionContext> {
    let mut state = SessionStateBuilder::new()
        .with_default_features()
        .with_analyzer_rules(default_analyzer_rules())
        .with_optimizer_rules(default_optimizer_rules())
        .with_physical_optimizer_rules(get_physical_optimizers(PhysicalOptimizerOptions::default()))
        .with_query_planner(new_query_planner())
        .build();

    let memory_catalog = MemoryCatalogProvider::new(
        "sail".to_string(),
        vec![Arc::from("default")].try_into()?,
        None,
    );
    let catalogs = HashMap::from([(
        "sail".to_string(),
        Arc::new(memory_catalog) as Arc<dyn CatalogProvider>,
    )]);
    let catalog_manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs,
        default_catalog: "sail".to_string(),
        default_database: vec!["default".to_string()],
        global_temporary_database: vec!["global_temp".to_string()],
    })?;
    let plan_service = PlanService::new(
        Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
        Box::new(SparkPlanFormatter),
    );
    state.config_mut().set_extension(Arc::new(catalog_manager));
    state.config_mut().set_extension(Arc::new(plan_service));
    let registry = DataSourceRegistry::new();
    registry.register_data_source(Arc::new(IcebergLakeSource))?;
    state.config_mut().set_extension(Arc::new(registry));

    let ctx = SessionContext::new_with_state(state);
    ctx.runtime_env().register_object_store(
        ObjectStoreUrl::parse("file:///")?.as_ref(),
        Arc::new(LocalFileSystem::new()),
    );
    Ok(ctx)
}

async fn execute_sql(ctx: &SessionContext, sql: &str) -> TestResult<Vec<RecordBatch>> {
    execute_sql_with_config(ctx, sql, PlanConfig::default()).await
}

async fn execute_sql_with_config(
    ctx: &SessionContext,
    sql: &str,
    config: PlanConfig,
) -> TestResult<Vec<RecordBatch>> {
    let ast = parse_one_statement(sql)?;
    let spec_plan = from_ast_statement(ast)?;
    let resolver = PlanResolver::new(ctx, Arc::new(config));
    let named_plan = resolver.resolve_named_plan(spec_plan).await?;
    let state = ctx.state();
    let physical_plan = state.create_physical_plan(&named_plan.plan).await?;
    let batches = collect(physical_plan, ctx.task_ctx()).await?;
    Ok(batches)
}

fn latest_metadata(table_dir: &Path) -> TestResult<TableMetadata> {
    let metadata_dir = table_dir.join("metadata");
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in std::fs::read_dir(&metadata_dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(version_str) = name
            .strip_prefix('v')
            .and_then(|s| s.strip_suffix(".metadata.json"))
            && let Ok(version) = version_str.parse::<u64>()
            && best.as_ref().is_none_or(|(v, _)| version > *v)
        {
            best = Some((version, path));
        }
    }
    let (_, path) = best.ok_or("no Iceberg metadata file found")?;
    let bytes = std::fs::read(path)?;
    Ok(TableMetadata::from_json(&bytes)?)
}

fn concat_batches_or_empty(batches: &[RecordBatch]) -> TestResult<RecordBatch> {
    assert!(!batches.is_empty(), "expected at least one batch");
    let schema = batches[0].schema();
    Ok(datafusion::arrow::compute::concat_batches(
        &schema, batches,
    )?)
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_star_actions_cow_and_mor() -> TestResult {
    for (format_version, merge_mode) in [
        ("2", "copy-on-write"),
        ("2", "merge-on-read"),
        ("3", "copy-on-write"),
        ("3", "merge-on-read"),
    ] {
        let ctx = create_test_session()?;
        let tmp = TempDir::new()?;
        let table_dir = tmp.path().join("tbl");
        let location = format!("file://{}", table_dir.display());

        execute_sql(
            &ctx,
            &format!(
                "CREATE TABLE t (id INT, value STRING) USING iceberg \
                 LOCATION '{location}' \
                 TBLPROPERTIES ('format-version' = '{format_version}', 'write.merge.mode' = '{merge_mode}')"
            ),
        )
        .await?;
        execute_sql(&ctx, "INSERT INTO t VALUES (1, 'old'), (2, 'keep')").await?;

        let before_meta = latest_metadata(&table_dir)?;
        assert_eq!(before_meta.schemas.len(), 1);
        assert_eq!(before_meta.current_schema_id, 0);
        assert_eq!(before_meta.last_column_id, 2);

        execute_sql(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
             USING (SELECT * FROM VALUES (1, 'updated', 100), (3, 'inserted', 300) AS s(id, value, extra)) AS source \
             ON target.id = source.id \
             WHEN MATCHED THEN UPDATE SET * \
             WHEN NOT MATCHED THEN INSERT *",
        )
        .await?;

        let batches = execute_sql(&ctx, "SELECT id, value, extra FROM t ORDER BY id").await?;
        let batch = concat_batches_or_empty(&batches)?;
        assert_eq!(batch.num_rows(), 3);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("value");
        let extras = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("extra");

        assert_eq!(ids.values(), &[1, 2, 3]);
        assert_eq!(values.value(0), "updated");
        assert_eq!(values.value(1), "keep");
        assert_eq!(values.value(2), "inserted");
        assert_eq!(extras.value(0), 100);
        assert!(
            extras.is_null(1),
            "untouched row must read NULL for new column"
        );
        assert_eq!(extras.value(2), 300);

        let after_meta = latest_metadata(&table_dir)?;
        assert_eq!(after_meta.schemas.len(), 2);
        assert_eq!(after_meta.current_schema_id, 1);
        assert_eq!(after_meta.last_column_id, 3);
        let current_schema = after_meta.current_schema().expect("current schema");
        assert_eq!(current_schema.field_by_name("id").expect("id").id, 1);
        assert_eq!(current_schema.field_by_name("value").expect("value").id, 2);
        let extra_field = current_schema.field_by_name("extra").expect("extra");
        assert_eq!(extra_field.id, 3);
        assert!(!extra_field.required);
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_explicit_assignments_and_inserts() -> TestResult {
    for merge_mode in ["copy-on-write", "merge-on-read"] {
        let ctx = create_test_session()?;
        let tmp = TempDir::new()?;
        let table_dir = tmp.path().join("tbl_explicit");
        let location = format!("file://{}", table_dir.display());

        execute_sql(
            &ctx,
            &format!(
                "CREATE TABLE t (id INT, value STRING) USING iceberg \
                 LOCATION '{location}' \
                 TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')"
            ),
        )
        .await?;
        execute_sql(&ctx, "INSERT INTO t VALUES (1, 'old'), (2, 'keep')").await?;

        execute_sql(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
             USING (SELECT * FROM VALUES (1, 'updated', 'tag-1'), (3, 'inserted', 'tag-3') AS s(id, value, new_col)) AS source \
             ON target.id = source.id \
             WHEN MATCHED THEN UPDATE SET target.value = source.value, target.new_col = source.new_col \
             WHEN NOT MATCHED THEN INSERT (id, value, new_col) VALUES (source.id, source.value, source.new_col)",
        )
        .await?;

        let batches = execute_sql(&ctx, "SELECT id, value, new_col FROM t ORDER BY id").await?;
        let batch = concat_batches_or_empty(&batches)?;
        assert_eq!(batch.num_rows(), 3);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("value");
        let new_cols = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("new_col");

        assert_eq!(ids.values(), &[1, 2, 3]);
        assert_eq!(values.value(0), "updated");
        assert_eq!(values.value(1), "keep");
        assert_eq!(values.value(2), "inserted");
        assert_eq!(new_cols.value(0), "tag-1");
        assert!(new_cols.is_null(1));
        assert_eq!(new_cols.value(2), "tag-3");

        let meta = latest_metadata(&table_dir)?;
        assert_eq!(meta.schemas.len(), 2);
        assert_eq!(meta.current_schema_id, 1);
        assert_eq!(meta.last_column_id, 3);
        let schema = meta.current_schema().expect("current schema");
        let new_col = schema.field_by_name("new_col").expect("new_col");
        assert_eq!(new_col.id, 3);
        assert!(!new_col.required);
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_nested_struct_evolution() -> TestResult {
    for merge_mode in ["copy-on-write", "merge-on-read"] {
        let ctx = create_test_session()?;
        let tmp = TempDir::new()?;
        let table_dir = tmp.path().join("tbl_struct");
        let location = format!("file://{}", table_dir.display());

        execute_sql(
            &ctx,
            &format!(
                "CREATE TABLE t (id INT, payload STRUCT<a: INT>) USING iceberg \
                 LOCATION '{location}' \
                 TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')"
            ),
        )
        .await?;
        execute_sql(
            &ctx,
            "INSERT INTO t VALUES (1, named_struct('a', 10)), (2, named_struct('a', 20))",
        )
        .await?;

        let before_meta = latest_metadata(&table_dir)?;
        let before_last_id = before_meta.last_column_id;

        execute_sql(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
             USING (SELECT * FROM VALUES \
                (1, named_struct('a', 11, 'b', 'updated')), \
                (3, named_struct('a', 30, 'b', 'inserted')) \
                AS s(id, payload)) AS source \
             ON target.id = source.id \
             WHEN MATCHED THEN UPDATE SET * \
             WHEN NOT MATCHED THEN INSERT *",
        )
        .await?;

        let batches = execute_sql(&ctx, "SELECT id, payload FROM t ORDER BY id").await?;
        let batch = concat_batches_or_empty(&batches)?;
        assert_eq!(batch.num_rows(), 3);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id");
        let payload = batch
            .column(1)
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("payload");
        let a = payload
            .column_by_name("a")
            .expect("a")
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("a int");
        let b = payload
            .column_by_name("b")
            .expect("b")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("b str");

        assert_eq!(ids.values(), &[1, 2, 3]);
        assert_eq!(a.values(), &[11, 20, 30]);
        assert_eq!(b.value(0), "updated");
        assert!(
            b.is_null(1),
            "untouched row must read NULL for new nested struct field"
        );
        assert_eq!(b.value(2), "inserted");

        let after_meta = latest_metadata(&table_dir)?;
        assert_eq!(after_meta.schemas.len(), 2);
        assert_eq!(after_meta.current_schema_id, 1);
        assert_eq!(after_meta.last_column_id, before_last_id + 1);
        let schema = after_meta.current_schema().expect("current schema");
        let Type::Struct(payload_struct) = schema
            .field_by_name("payload")
            .expect("payload")
            .field_type
            .as_ref()
        else {
            return Err("expected struct".into());
        };
        assert_eq!(payload_struct.fields().len(), 2);
        let b_field = payload_struct.field_by_name("b").expect("b field");
        assert_eq!(b_field.id, before_last_id + 1);
        assert!(!b_field.required);
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_type_widening() -> TestResult {
    for merge_mode in ["copy-on-write", "merge-on-read"] {
        let ctx = create_test_session()?;
        let tmp = TempDir::new()?;
        let table_dir = tmp.path().join("tbl_widen");
        let location = format!("file://{}", table_dir.display());

        execute_sql(
            &ctx,
            &format!(
                "CREATE TABLE t (id INT, cnt INT, score FLOAT, price DECIMAL(10, 2)) USING iceberg \
                 LOCATION '{location}' \
                 TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')"
            ),
        )
        .await?;
        execute_sql(
            &ctx,
            "INSERT INTO t VALUES \
             (1, 10, CAST(1.5 AS FLOAT), CAST(12.34 AS DECIMAL(10, 2))), \
             (2, 20, CAST(2.5 AS FLOAT), CAST(56.78 AS DECIMAL(10, 2)))",
        )
        .await?;

        let before_meta = latest_metadata(&table_dir)?;
        assert_eq!(before_meta.last_column_id, 4);

        execute_sql(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
             USING (SELECT * FROM VALUES \
                (1, CAST(5000000000 AS BIGINT), CAST(1.25 AS DOUBLE), CAST(123456789012.34 AS DECIMAL(18, 2))), \
                (3, CAST(9000000000 AS BIGINT), CAST(3.75 AS DOUBLE), CAST(987654321098.76 AS DECIMAL(18, 2))) \
                AS s(id, cnt, score, price)) AS source \
             ON target.id = source.id \
             WHEN MATCHED THEN UPDATE SET * \
             WHEN NOT MATCHED THEN INSERT *",
        )
        .await?;

        let batches = execute_sql(&ctx, "SELECT id, cnt, score, price FROM t ORDER BY id").await?;
        let batch = concat_batches_or_empty(&batches)?;
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.schema().field(1).data_type(), &DataType::Int64);
        assert_eq!(batch.schema().field(2).data_type(), &DataType::Float64);
        assert_eq!(
            batch.schema().field(3).data_type(),
            &DataType::Decimal128(18, 2)
        );

        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id");
        let cnts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cnt");
        let scores = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("score");
        let prices = batch
            .column(3)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("price");

        assert_eq!(ids.values(), &[1, 2, 3]);
        assert_eq!(cnts.values(), &[5_000_000_000, 20, 9_000_000_000]);
        assert!((scores.value(0) - 1.25).abs() < 1e-6);
        assert!((scores.value(1) - 2.5).abs() < 1e-6);
        assert!((scores.value(2) - 3.75).abs() < 1e-6);
        assert_eq!(prices.value(0), 12_345_678_901_234);
        assert_eq!(prices.value(1), 5_678);
        assert_eq!(prices.value(2), 98_765_432_109_876);

        let after_meta = latest_metadata(&table_dir)?;
        assert_eq!(after_meta.schemas.len(), 2);
        assert_eq!(after_meta.current_schema_id, 1);
        assert_eq!(after_meta.last_column_id, 4);
        let schema = after_meta.current_schema().expect("current schema");
        assert_eq!(
            *schema.field_by_name("cnt").expect("cnt").field_type,
            Type::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            *schema.field_by_name("score").expect("score").field_type,
            Type::Primitive(PrimitiveType::Double)
        );
        assert_eq!(
            *schema.field_by_name("price").expect("price").field_type,
            Type::Primitive(PrimitiveType::Decimal {
                precision: 18,
                scale: 2
            })
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_accept_any_schema_table_property() -> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_accept_any");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, value STRING) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.spark.accept-any-schema' = 'true')"
        ),
    )
    .await?;
    execute_sql(&ctx, "INSERT INTO t VALUES (1, 'old'), (2, 'keep')").await?;

    // Accepting unaligned input does not request a schema change for MERGE.
    execute_sql(
        &ctx,
        "MERGE INTO t AS target \
         USING (SELECT * FROM VALUES (1, 'new', 42), (3, 'ins', 99) AS s(id, value, extra)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET * \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .await?;

    let meta = latest_metadata(&table_dir)?;
    assert_eq!(meta.schemas.len(), 1);
    assert_eq!(meta.current_schema_id, 0);
    assert_eq!(meta.last_column_id, 2);

    execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT * FROM VALUES (1, 'new', 42), (3, 'ins', 99) AS s(id, value, extra)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET *",
    )
    .await?;

    let batches = execute_sql(&ctx, "SELECT id, value, extra FROM t ORDER BY id").await?;
    let batch = concat_batches_or_empty(&batches)?;
    assert_eq!(batch.num_rows(), 3);
    let extras = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("extra");
    assert_eq!(extras.value(0), 42);
    assert!(extras.is_null(1));
    assert_eq!(extras.value(2), 99);

    let meta = latest_metadata(&table_dir)?;
    assert_eq!(meta.schemas.len(), 2);
    assert_eq!(meta.current_schema_id, 1);
    assert_eq!(meta.last_column_id, 3);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_without_schema_evolution_rejects_unknown_columns() -> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_reject");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, value STRING) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')"
        ),
    )
    .await?;
    execute_sql(&ctx, "INSERT INTO t VALUES (1, 'old')").await?;

    let before_meta = latest_metadata(&table_dir)?;

    let err = execute_sql(
        &ctx,
        "MERGE INTO t AS target \
         USING (SELECT 1 AS id, 'new' AS value, 'extra' AS extra) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET target.new_col = source.extra",
    )
    .await
    .expect_err("MERGE without WITH SCHEMA EVOLUTION must reject unknown UPDATE column");
    assert!(
        !err.to_string().is_empty(),
        "expected error message for unknown column"
    );

    let err = execute_sql(
        &ctx,
        "MERGE INTO t AS target \
         USING (SELECT 2 AS id, 'ins' AS value, 'extra' AS extra) AS source \
         ON target.id = source.id \
         WHEN NOT MATCHED THEN INSERT (id, value, new_col) VALUES (source.id, source.value, source.extra)",
    )
    .await
    .expect_err("MERGE without WITH SCHEMA EVOLUTION must reject unknown INSERT column");
    assert!(
        !err.to_string().is_empty(),
        "expected error message for unknown column"
    );

    let err = execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT 1 AS id, 'new' AS value, 10 AS `__SAIL_OPERATION_TYPE`) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET *",
    )
    .await
    .expect_err("MERGE WITH SCHEMA EVOLUTION must reject reserved internal column");
    assert!(
        err.to_string()
            .contains("MERGE schema evolution cannot add reserved internal column"),
        "unexpected error: {err}"
    );

    let after_meta = latest_metadata(&table_dir)?;
    assert_eq!(after_meta.schemas, before_meta.schemas);
    assert_eq!(after_meta.current_schema_id, before_meta.current_schema_id);
    assert_eq!(after_meta.last_column_id, before_meta.last_column_id);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_explicit_struct_and_type_widening() -> TestResult
{
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_explicit_struct_widen");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, cnt INT, payload STRUCT<a: INT>) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')"
        ),
    )
    .await?;
    execute_sql(
        &ctx,
        "INSERT INTO t VALUES (1, 10, named_struct('a', 1)), (2, 20, named_struct('a', 2))",
    )
    .await?;

    execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT * FROM VALUES \
            (1, CAST(5000000000 AS BIGINT), named_struct('a', 11, 'b', 'upd'), 'tag1'), \
            (3, CAST(9000000000 AS BIGINT), named_struct('a', 33, 'b', 'ins'), 'tag3') \
            AS s(id, cnt, payload, tag)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET target.cnt = source.cnt, target.payload = source.payload, target.tag = source.tag \
         WHEN NOT MATCHED THEN INSERT (id, cnt, payload, tag) VALUES (source.id, source.cnt, source.payload, source.tag) \
         WHEN NOT MATCHED BY SOURCE THEN UPDATE SET tag = 'unmatched'",
    )
    .await?;

    let batches = execute_sql(&ctx, "SELECT id, cnt, payload, tag FROM t ORDER BY id").await?;
    let batch = concat_batches_or_empty(&batches)?;
    assert_eq!(batch.num_rows(), 3);
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id");
    let cnts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("cnt");
    let payload = batch
        .column(2)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("payload");
    let a = payload
        .column_by_name("a")
        .expect("a")
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("a");
    let b = payload
        .column_by_name("b")
        .expect("b")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("b");
    let tags = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("tag");

    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(cnts.values(), &[5_000_000_000, 20, 9_000_000_000]);
    assert_eq!(a.values(), &[11, 2, 33]);
    assert_eq!(b.value(0), "upd");
    assert!(b.is_null(1));
    assert_eq!(b.value(2), "ins");
    assert_eq!(tags.value(0), "tag1");
    assert_eq!(tags.value(1), "unmatched");
    assert_eq!(tags.value(2), "tag3");
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_insert_only_fast_append() -> TestResult {
    for merge_mode in ["copy-on-write", "merge-on-read"] {
        let ctx = create_test_session()?;
        let tmp = TempDir::new()?;
        let table_dir = tmp.path().join("tbl_insert_only");
        let location = format!("file://{}", table_dir.display());

        execute_sql(
            &ctx,
            &format!(
                "CREATE TABLE t (id INT, value STRING) USING iceberg \
                 LOCATION '{location}' \
                 TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = '{merge_mode}')"
            ),
        )
        .await?;
        execute_sql(&ctx, "INSERT INTO t VALUES (1, 'old')").await?;

        execute_sql(
            &ctx,
            "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
             USING (SELECT * FROM VALUES (1, 'ignored', 10), (2, 'inserted', 20) AS s(id, value, extra)) AS source \
             ON target.id = source.id \
             WHEN NOT MATCHED THEN INSERT *",
        )
        .await?;

        let batches = execute_sql(&ctx, "SELECT id, value, extra FROM t ORDER BY id").await?;
        let batch = concat_batches_or_empty(&batches)?;
        assert_eq!(batch.num_rows(), 2);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("value");
        let extras = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("extra");
        assert_eq!(ids.values(), &[1, 2]);
        assert_eq!(values.value(0), "old");
        assert_eq!(values.value(1), "inserted");
        assert!(extras.is_null(0));
        assert_eq!(extras.value(1), 20);

        let meta = latest_metadata(&table_dir)?;
        assert_eq!(meta.schemas.len(), 2);
        assert_eq!(meta.current_schema_id, 1);
        assert_eq!(meta.last_column_id, 3);
    }
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_rejects_incompatible_type() -> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_incompat");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, cnt INT) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')"
        ),
    )
    .await?;
    execute_sql(&ctx, "INSERT INTO t VALUES (1, 10)").await?;
    let before_meta = latest_metadata(&table_dir)?;

    let err = execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT 1 AS id, 'not_an_int' AS cnt) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET *",
    )
    .await
    .expect_err("incompatible STRING -> INT must be rejected even with schema evolution");
    assert!(
        err.to_string().contains("INCOMPATIBLE_DATA_FOR_TABLE")
            || err.to_string().contains("Cannot safely cast"),
        "unexpected error: {err}"
    );

    let after_meta = latest_metadata(&table_dir)?;
    assert_eq!(after_meta.schemas, before_meta.schemas);
    assert_eq!(after_meta.current_schema_id, before_meta.current_schema_id);
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_source_has_fewer_columns() -> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_fewer_cols");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, dep STRING, salary INT) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')"
        ),
    )
    .await?;
    execute_sql(
        &ctx,
        "INSERT INTO t VALUES (1, 'hr', 100), (2, 'software', 200)",
    )
    .await?;

    execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT * FROM VALUES (1, 'hr-updated'), (3, 'finance') AS s(id, dep)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET * \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .await?;

    let batches = execute_sql(&ctx, "SELECT id, dep, salary FROM t ORDER BY id").await?;
    let batch = concat_batches_or_empty(&batches)?;
    assert_eq!(batch.num_rows(), 3);
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id");
    let deps = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dep");
    let salaries = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("salary");
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(deps.value(0), "hr-updated");
    assert_eq!(deps.value(1), "software");
    assert_eq!(deps.value(2), "finance");
    assert_eq!(salaries.value(0), 100);
    assert_eq!(salaries.value(1), 200);
    assert!(salaries.is_null(2));
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_nested_struct_source_has_fewer_fields()
-> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_struct_fewer");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, s STRUCT<c1: INT, c2: STRING, c3: INT>) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read')"
        ),
    )
    .await?;
    execute_sql(
        &ctx,
        "INSERT INTO t VALUES \
         (1, named_struct('c1', 100, 'c2', 'aa', 'c3', 1000)), \
         (2, named_struct('c1', 200, 'c2', 'bb', 'c3', 2000))",
    )
    .await?;

    let merge = "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT * FROM VALUES \
            (1, named_struct('c1', 10, 'c2', 'a')), \
            (3, named_struct('c1', 30, 'c2', 'c')) \
            AS src(id, s)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET * \
         WHEN NOT MATCHED THEN INSERT *";
    let err = execute_sql(&ctx, merge)
        .await
        .expect_err("missing c3 must require coercion");
    assert!(err.to_string().contains("CANNOT_SAFELY_CAST"));
    execute_sql_with_config(
        &ctx,
        merge,
        PlanConfig {
            merge_nested_type_coercion: true,
            ..PlanConfig::default()
        },
    )
    .await?;

    let batches = execute_sql(&ctx, "SELECT id, s FROM t ORDER BY id").await?;
    let batch = concat_batches_or_empty(&batches)?;
    assert_eq!(batch.num_rows(), 3);
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id");
    let s = batch
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("s");
    let c1 = s
        .column_by_name("c1")
        .expect("c1")
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("c1");
    let c2 = s
        .column_by_name("c2")
        .expect("c2")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("c2");
    let c3 = s
        .column_by_name("c3")
        .expect("c3")
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("c3");

    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(c1.values(), &[10, 200, 30]);
    assert_eq!(c2.value(0), "a");
    assert_eq!(c2.value(1), "bb");
    assert_eq!(c2.value(2), "c");
    assert_eq!(
        c3.value(0),
        1000,
        "UPDATE SET * must retain existing target nested struct field c3"
    );
    assert_eq!(c3.value(1), 2000);
    assert!(
        c3.is_null(2),
        "INSERT * must fill missing nested struct field c3 with NULL"
    );
    Ok(())
}

#[tokio::test]
async fn test_iceberg_merge_with_schema_evolution_disabled_by_table_property() -> TestResult {
    let ctx = create_test_session()?;
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl_disabled");
    let location = format!("file://{}", table_dir.display());

    execute_sql(
        &ctx,
        &format!(
            "CREATE TABLE t (id INT, dep STRING) USING iceberg \
             LOCATION '{location}' \
             TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read', 'write.spark.auto-schema-evolution.enabled' = 'false')"
        ),
    )
    .await?;
    execute_sql(&ctx, "INSERT INTO t VALUES (1, 'hr'), (2, 'software')").await?;

    execute_sql(
        &ctx,
        "MERGE WITH SCHEMA EVOLUTION INTO t AS target \
         USING (SELECT * FROM VALUES (1, 'hr-new', 100), (3, 'finance', 300) AS s(id, dep, salary)) AS source \
         ON target.id = source.id \
         WHEN MATCHED THEN UPDATE SET * \
         WHEN NOT MATCHED THEN INSERT *",
    )
    .await?;

    let batches = execute_sql(&ctx, "SELECT * FROM t ORDER BY id").await?;
    let batch = concat_batches_or_empty(&batches)?;
    assert_eq!(
        batch.num_columns(),
        2,
        "salary column must not be added when auto-schema-evolution is disabled"
    );
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id");
    let deps = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dep");
    assert_eq!(ids.values(), &[1, 2, 3]);
    assert_eq!(deps.value(0), "hr-new");
    assert_eq!(deps.value(1), "software");
    assert_eq!(deps.value(2), "finance");

    let meta = latest_metadata(&table_dir)?;
    assert_eq!(meta.schemas.len(), 1);
    assert_eq!(meta.current_schema_id, 0);
    assert_eq!(meta.last_column_id, 2);
    Ok(())
}
