// SPDX-License-Identifier: Apache-2.0

pub mod catalog;
pub mod error;
pub mod formats;
pub mod optimizer;
pub mod planner;
pub mod runtime;
mod scalar_subquery;
pub mod session_factory;
pub mod session_manager;
mod shared_cte;
pub mod shutdown;
pub mod unified_planner;

#[cfg(test)]
mod tests {
    mod catalog_table_lookup;
    mod clone;

    use std::collections::HashMap;
    use std::sync::Arc;

    use datafusion::execution::SessionStateBuilder;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;
    use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
    use sail_catalog::provider::CatalogProvider;
    use sail_catalog_memory::MemoryCatalogProvider;
    use sail_catalog_system::physical_plan::SystemTableExec;
    use sail_catalog_system::predicate::PredicateExtractor;
    use sail_catalog_system::{SYSTEM_CATALOG_NAME, SystemCatalogProvider};
    use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
    use sail_common_datafusion::datasource::DataSourceRegistry;
    use sail_common_datafusion::session::plan::PlanService;
    use sail_plan::catalog::SparkCatalogObjectDisplay;
    use sail_plan::config::PlanConfig;
    use sail_plan::formatter::SparkPlanFormatter;
    use sail_plan::resolver::PlanResolver;
    use sail_sql_analyzer::data_type::parse_data_type;
    use sail_sql_analyzer::parser::parse_one_statement;
    use sail_sql_analyzer::statement::from_ast_statement;
    use sail_system_store::catalog::SystemCatalog;

    fn create_memory_catalog() -> Result<MemoryCatalogProvider, Box<dyn std::error::Error>> {
        Ok(MemoryCatalogProvider::new(
            "sail".to_string(),
            vec![Arc::from("default")].try_into()?,
            None,
        ))
    }

    fn create_session() -> Result<SessionContext, Box<dyn std::error::Error>> {
        create_session_with_catalog(Arc::new(create_memory_catalog()?))
    }

    fn create_session_with_catalog(
        catalog: Arc<dyn CatalogProvider>,
    ) -> Result<SessionContext, Box<dyn std::error::Error>> {
        create_session_with_catalogs(catalog, vec![])
    }

    /// Creates a session with the default catalog `sail` and more catalogs by name.
    fn create_session_with_catalogs(
        catalog: Arc<dyn CatalogProvider>,
        others: Vec<(String, Arc<dyn CatalogProvider>)>,
    ) -> Result<SessionContext, Box<dyn std::error::Error>> {
        let mut state = SessionStateBuilder::new()
            .with_query_planner(crate::planner::new_query_planner())
            .build();
        let mut catalogs = HashMap::from([
            ("sail".to_string(), catalog),
            (
                SYSTEM_CATALOG_NAME.to_string(),
                Arc::new(SystemCatalogProvider) as Arc<dyn CatalogProvider>,
            ),
        ]);
        catalogs.extend(others);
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
        state
            .config_mut()
            .set_extension(Arc::new(DataSourceRegistry::new()));
        Ok(SessionContext::new_with_state(state))
    }

    // This test is defined in this crate so that `sail-catalog-system` or `sail-common-datafusion`
    // does not need to depend on `sail-plan` or `sail-sql-analyzer`.
    #[test]
    fn test_system_table_schema_validity() -> Result<(), Box<dyn std::error::Error>> {
        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        for db in SystemCatalog::databases() {
            for t in db.tables() {
                let columns = t.columns();
                for col in columns.iter() {
                    // In the table definition YAML file, we have a SQL string for the data type
                    // of each column (for documentation purposes). Here we ensure that the SQL
                    // data type matches the Arrow data type used for table row struct serde.
                    let data_type = parse_data_type(col.sql_type)?;
                    let data_type = resolver.resolve_data_type_for_plan(&data_type)?;
                    assert_eq!(data_type, col.arrow_type);
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_system_metric_attribute_predicate_extraction_from_sql()
    -> Result<(), Box<dyn std::error::Error>> {
        fn find_system_table_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<&SystemTableExec> {
            plan.downcast_ref::<SystemTableExec>()
                .or_else(|| plan.children().into_iter().find_map(find_system_table_exec))
        }

        let session = create_session()?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));

        for (predicate, values) in [
            (
                "attributes['execution.job.id'] = 'job-1'",
                vec![("job-1", true), ("job-2", false)],
            ),
            (
                "attributes['execution.job.id'] IN ('job-1', 'job-2')",
                vec![("job-1", true), ("job-2", true), ("job-3", false)],
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(&format!(
                "SELECT * FROM system.telemetry.metrics WHERE {predicate}"
            ))?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let LogicalPlan::Projection(ref projection) = plan else {
                return Err("projection plan expected".into());
            };
            let LogicalPlan::Filter(_) = projection.input.as_ref() else {
                return Err("filter plan expected".into());
            };
            let dataframe = session.execute_logical_plan(plan).await?;
            let (state, plan) = dataframe.into_parts();
            let plan = state.optimize(&plan)?;
            let physical_plan = state
                .query_planner()
                .create_physical_plan(&plan, &state)
                .await?;
            let filters = find_system_table_exec(&physical_plan)
                .ok_or("system table execution plan expected")?
                .filters()
                .to_vec();
            let mut extractor = PredicateExtractor::new(filters);
            let filters = extractor.extract_map_values::<String>("attributes")?;
            assert_eq!(filters.len(), 1);
            let filter = &filters[0];
            assert_eq!(filter.key, "execution.job.id");
            for (value, expected) in values {
                assert_eq!((filter.predicate)(&value.to_string())?, expected);
            }
            extractor.finalize()?;
        }

        Ok(())
    }

    // This test is defined in this crate because it needs the catalog manager and the plan resolver.
    #[tokio::test]
    async fn test_repeated_catalog_table_references_share_one_source()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;
        use datafusion::catalog::Session;
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::datasource::{TableProvider, provider_as_source};
        use datafusion::logical_expr::TableSource;
        use datafusion_common::{plan_datafusion_err, plan_err};
        use sail_common::spec;
        use sail_common_datafusion::datasource::{DataSource, SinkInfo, SourceInfo};
        use sail_common_datafusion::extension::SessionExtensionAccessor;
        use sail_data_source::formats::python::{InProcessExecutor, PythonTableProvider};

        struct CountingDataSource {
            name: &'static str,
            reuse: bool,
            calls: AtomicUsize,
        }

        #[async_trait]
        impl DataSource for CountingDataSource {
            fn name(&self) -> &str {
                self.name
            }

            async fn create_source(
                &self,
                _ctx: &dyn Session,
                info: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let schema = info
                    .schema
                    .ok_or_else(|| plan_datafusion_err!("missing table schema"))?;
                let schema = Arc::new(schema);
                // Python data sources are read once for each reference.
                let provider: Arc<dyn TableProvider> = if self.reuse {
                    Arc::new(EmptyTable::new(schema))
                } else {
                    Arc::new(PythonTableProvider::new(
                        Arc::new(InProcessExecutor::new()),
                        vec![],
                        schema,
                    ))
                };
                Ok(provider_as_source(provider))
            }

            async fn create_writer(
                &self,
                _ctx: &dyn Session,
                _info: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                plan_err!("the counting data source does not write")
            }
        }

        let session = create_session()?;
        let shared = Arc::new(CountingDataSource {
            name: "shared",
            reuse: true,
            calls: AtomicUsize::new(0),
        });
        let unshared = Arc::new(CountingDataSource {
            name: "unshared",
            reuse: false,
            calls: AtomicUsize::new(0),
        });
        let registry = session.extension::<DataSourceRegistry>()?;
        registry.register_data_source(Arc::clone(&shared) as Arc<dyn DataSource>)?;
        registry.register_data_source(Arc::clone(&unshared) as Arc<dyn DataSource>)?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        for sql in [
            "CREATE TABLE s (k BIGINT, v BIGINT) USING shared",
            "CREATE TABLE u (k BIGINT, v BIGINT) USING unshared",
            "CREATE VIEW sv AS SELECT * FROM s",
        ] {
            let plan = from_ast_statement(parse_one_statement(sql)?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            session.execute_logical_plan(plan).await?.collect().await?;
        }
        let read = |name: &str, options: Vec<(String, String)>| {
            spec::QueryPlan::new(spec::QueryNode::Read {
                is_streaming: false,
                read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                    name: spec::ObjectName::bare(name),
                    temporal: None,
                    sample: None,
                    options,
                })),
            })
        };
        let union = |left: spec::QueryPlan, right: spec::QueryPlan| {
            spec::Plan::Query(spec::QueryPlan::new(spec::QueryNode::SetOperation(
                spec::SetOperation {
                    left: Box::new(left),
                    right: Box::new(right),
                    set_op_type: spec::SetOpType::Union,
                    is_all: true,
                    by_name: false,
                    allow_missing_columns: false,
                },
            )))
        };
        let count_calls = async |source: &CountingDataSource, plan: spec::Plan| {
            let before = source.calls.load(Ordering::SeqCst);
            resolver.resolve_named_plan(plan).await?;
            Ok::<_, Box<dyn std::error::Error>>(source.calls.load(Ordering::SeqCst) - before)
        };

        // References in subqueries and in views share the source.
        let sql = "SELECT (SELECT max(v) FROM s), (SELECT max(v) FROM s), (SELECT max(v) FROM sv)";
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        assert_eq!(count_calls(&shared, plan.clone()).await?, 1);
        // Each query creates its own source.
        assert_eq!(count_calls(&shared, plan).await?, 1);
        // References with different read options do not share the source.
        let plan = union(read("s", vec![]), read("s", vec![("k".into(), "v".into())]));
        assert_eq!(count_calls(&shared, plan).await?, 2);
        // Data sources that do not support reuse create a source for each reference.
        let plan = union(read("u", vec![]), read("u", vec![]));
        assert_eq!(count_calls(&unshared, plan).await?, 2);
        Ok(())
    }

    // This test is defined in this crate because it needs the catalog manager and the plan resolver.
    #[tokio::test]
    async fn test_catalog_table_references_share_one_source_regardless_of_property_order()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use async_trait::async_trait;
        use datafusion::catalog::Session;
        use datafusion::datasource::empty::EmptyTable;
        use datafusion::datasource::provider_as_source;
        use datafusion::logical_expr::TableSource;
        use datafusion_common::{plan_datafusion_err, plan_err};
        use sail_catalog::error::CatalogResult;
        use sail_catalog::provider::{
            AlterTableOptions, CreateDatabaseOptions, CreateTableMetadataRequirement,
            CreateTableOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions,
            DropViewOptions, Namespace,
        };
        use sail_common_datafusion::catalog::{DatabaseStatus, TableKind, TableStatus};
        use sail_common_datafusion::datasource::{DataSource, SinkInfo, SourceInfo};
        use sail_common_datafusion::extension::SessionExtensionAccessor;

        /// A memory catalog that returns the properties of a table in a different order
        /// on each lookup, as catalogs that build them from unordered maps can do.
        struct PermutingCatalogProvider {
            inner: MemoryCatalogProvider,
            lookups: AtomicUsize,
        }

        #[async_trait]
        impl CatalogProvider for PermutingCatalogProvider {
            fn get_name(&self) -> &str {
                self.inner.get_name()
            }

            fn default_namespace(&self) -> Namespace {
                self.inner.default_namespace()
            }

            async fn create_database(
                &self,
                database: &Namespace,
                options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                self.inner.create_database(database, options).await
            }

            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                self.inner.get_database(database).await
            }

            async fn list_databases(
                &self,
                prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                self.inner.list_databases(prefix).await
            }

            async fn drop_database(
                &self,
                database: &Namespace,
                options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_database(database, options).await
            }

            async fn create_table(
                &self,
                database: &Namespace,
                table: &str,
                options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_table(database, table, options).await
            }

            fn create_table_metadata_requirement(
                &self,
                options: &CreateTableOptions,
            ) -> CatalogResult<CreateTableMetadataRequirement> {
                self.inner.create_table_metadata_requirement(options)
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let mut status = self.inner.get_table(database, table).await?;
                if let TableKind::Table { properties, .. } = &mut status.kind
                    && !properties.is_empty()
                {
                    let lookup = self.lookups.fetch_add(1, Ordering::SeqCst);
                    let n = properties.len();
                    properties.rotate_left(lookup % n);
                }
                Ok(status)
            }

            async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                self.inner.list_tables(database).await
            }

            async fn drop_table(
                &self,
                database: &Namespace,
                table: &str,
                options: DropTableOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_table(database, table, options).await
            }

            async fn alter_table(
                &self,
                database: &Namespace,
                table: &str,
                options: AlterTableOptions,
            ) -> CatalogResult<()> {
                self.inner.alter_table(database, table, options).await
            }

            async fn create_view(
                &self,
                database: &Namespace,
                view: &str,
                options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_view(database, view, options).await
            }

            async fn get_view(
                &self,
                database: &Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                self.inner.get_view(database, view).await
            }

            async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                self.inner.list_views(database).await
            }

            async fn drop_view(
                &self,
                database: &Namespace,
                view: &str,
                options: DropViewOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_view(database, view, options).await
            }
        }

        struct CountingDataSource {
            calls: AtomicUsize,
        }

        #[async_trait]
        impl DataSource for CountingDataSource {
            fn name(&self) -> &str {
                "counting"
            }

            async fn create_source(
                &self,
                _ctx: &dyn Session,
                info: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let schema = info
                    .schema
                    .ok_or_else(|| plan_datafusion_err!("missing table schema"))?;
                Ok(provider_as_source(Arc::new(EmptyTable::new(Arc::new(
                    schema,
                )))))
            }

            async fn create_writer(
                &self,
                _ctx: &dyn Session,
                _info: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                plan_err!("the counting data source does not write")
            }
        }

        let catalog = Arc::new(PermutingCatalogProvider {
            inner: create_memory_catalog()?,
            lookups: AtomicUsize::new(0),
        });
        // The catalog has two names, so that one query can look up one table twice.
        let session = create_session_with_catalogs(
            Arc::clone(&catalog) as Arc<dyn CatalogProvider>,
            vec![(
                "other".to_string(),
                Arc::clone(&catalog) as Arc<dyn CatalogProvider>,
            )],
        )?;
        let source = Arc::new(CountingDataSource {
            calls: AtomicUsize::new(0),
        });
        let registry = session.extension::<DataSourceRegistry>()?;
        registry.register_data_source(Arc::clone(&source) as Arc<dyn DataSource>)?;
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // Seven properties, so that the lookups of one query see different orders.
        let sql = "CREATE TABLE t (k BIGINT, v BIGINT) USING counting TBLPROPERTIES \
            ('p0' = '0', 'p1' = '1', 'p2' = '2', 'p3' = '3', 'p4' = '4', 'p5' = '5', 'p6' = '6')";
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        session.execute_logical_plan(plan).await?.collect().await?;

        // Each name of the catalog looks the table up, and the catalog returns the
        // same table for both, with the properties in two orders.
        let sql = "SELECT (SELECT max(v) FROM t), (SELECT max(v) FROM other.default.t)";
        let plan = from_ast_statement(parse_one_statement(sql)?)?;
        let lookups = catalog.lookups.load(Ordering::SeqCst);
        resolver.resolve_named_plan(plan).await?;
        let lookups = catalog.lookups.load(Ordering::SeqCst) - lookups;
        assert_eq!(lookups, 2);
        assert_eq!(source.calls.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_cte_sharing_with_a_memory_limit() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_plan::shared_cte::{
            CteReference, optimize_and_plan_shared_ctes, session_state_for_restart,
        };

        // A memory limit without temporary files lets only the CTEs that must be evaluated
        // once be shared: the volatile CTEs and the CTEs that refer to other shared CTEs.
        // In cluster mode the driver memory limit does not apply to CTE rows.
        for (disk, cluster) in [
            (DiskManagerMode::Disabled, false),
            (DiskManagerMode::Disabled, true),
            (DiskManagerMode::OsTmpDirectory, true),
        ] {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_limit(64 << 20, 1.0)
                .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(disk))
                .build_arc()?;
            let state = SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_runtime_env(runtime)
                .build();
            let session = SessionContext::new_with_state(state);
            session
                .state_ref()
                .write()
                .config_mut()
                .set_extension(Arc::new(
                    SharedCteConfig::new(true).with_cluster_mode(cluster),
                ));
            let cte = |body: &str| {
                format!("c AS (SELECT a, {body} AS b FROM VALUES (1), (2) AS t(a) GROUP BY a)")
            };
            for (query, expected) in [
                (
                    format!(
                        "WITH {} SELECT x.b FROM c x JOIN c y ON x.a = y.a",
                        cte("count(*)")
                    ),
                    if cluster { 2 } else { 0 },
                ),
                // A nested loop join on a worker is independent of driver spilling.
                (
                    format!(
                        "WITH {} SELECT x.b FROM c x JOIN c y ON x.a < y.a",
                        cte("count(*)")
                    ),
                    if cluster { 2 } else { 0 },
                ),
                (
                    format!(
                        "WITH {} SELECT x.b FROM c x JOIN c y ON x.a = y.a",
                        cte("rand()")
                    ),
                    2,
                ),
                // The second CTE refers to the first one twice, and is referenced twice.
                (
                    format!(
                        "WITH {}, d AS (SELECT x.a, x.b + y.b AS b FROM c x JOIN c y ON x.a = y.a) \
                         SELECT x.b FROM d x JOIN d y ON x.a = y.a",
                        cte("count(*)")
                    ),
                    2,
                ),
            ] {
                let resolver =
                    PlanResolver::new(&session, Arc::new(PlanConfig::default())).with_shared_ctes();
                let plan = from_ast_statement(parse_one_statement(&query)?)?;
                let plan = resolver.resolve_named_plan(plan).await?.plan;
                let state = session.state();
                let mut restart = false;
                let plan = optimize_and_plan_shared_ctes(
                    plan,
                    &mut |plan, query| {
                        if query && std::mem::replace(&mut restart, true) {
                            session_state_for_restart(&state).optimize(&plan)
                        } else {
                            state.optimize(&plan)
                        }
                    },
                    |plan| async {
                        state
                            .query_planner()
                            .create_physical_plan(&plan, &state)
                            .await?;
                        Ok(plan)
                    },
                )
                .await?;
                let mut references = 0;
                plan.apply_with_subqueries(|plan| {
                    if let LogicalPlan::TableScan(scan) = plan
                        && CteReference::try_from_scan(scan).is_some_and(|x| x.body().is_some())
                    {
                        references += 1;
                    }
                    Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
                })?;
                assert_eq!(references, expected, "{query}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_cte_references_in_a_nested_loop_join_build_side_with_spilling()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_plan::shared_cte::{
            CteReference, optimize_and_plan_shared_ctes, session_state_for_restart,
        };

        // With a memory limit and temporary files, a nested loop join can execute its build
        // side again, so each reference evaluates a CTE that it reads there, unless the CTE
        // must be evaluated once.
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_limit(64 << 20, 1.0)
            .build_arc()?;
        let state = SessionStateBuilder::new_from_existing(create_session()?.state())
            .with_runtime_env(runtime)
            .build();
        let session = SessionContext::new_with_state(state);
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(true)));
        let cte = |body: &str| {
            format!("c AS (SELECT a, {body} AS b FROM VALUES (1), (2) AS t(a) GROUP BY a)")
        };
        for (query, expected) in [
            (
                format!(
                    "WITH {} SELECT x.b FROM c x JOIN c y ON x.a < y.a",
                    cte("count(*)")
                ),
                0,
            ),
            (
                format!(
                    "WITH {} SELECT x.b FROM c x JOIN c y ON x.a < y.a",
                    cte("rand()")
                ),
                2,
            ),
            // The references in a hash join share the CTE.
            (
                format!(
                    "WITH {} SELECT x.b FROM c x JOIN c y ON x.a = y.a",
                    cte("count(*)")
                ),
                2,
            ),
        ] {
            let resolver =
                PlanResolver::new(&session, Arc::new(PlanConfig::default())).with_shared_ctes();
            let plan = from_ast_statement(parse_one_statement(&query)?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let state = session.state();
            let mut restart = false;
            let plan = optimize_and_plan_shared_ctes(
                plan,
                &mut |plan, query| {
                    if query && std::mem::replace(&mut restart, true) {
                        session_state_for_restart(&state).optimize(&plan)
                    } else {
                        state.optimize(&plan)
                    }
                },
                |plan| async {
                    state
                        .query_planner()
                        .create_physical_plan(&plan, &state)
                        .await?;
                    Ok(plan)
                },
            )
            .await?;
            let mut references = 0;
            plan.apply_with_subqueries(|plan| {
                if let LogicalPlan::TableScan(scan) = plan
                    && CteReference::try_from_scan(scan).is_some_and(|x| x.body().is_some())
                {
                    references += 1;
                }
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            })?;
            assert_eq!(references, expected, "{query}");
        }
        Ok(())
    }

    #[test]
    fn test_cte_references_in_hash_join_build_sides() -> Result<(), String> {
        // The plan resolver futures need more than the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(cte_references_in_hash_join_build_sides())
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    async fn cte_references_in_hash_join_build_sides() -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::physical_plan::displayable;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;

        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(true)));
        // The CTE is a semi join, which returns rows before its input ends.
        let cte = "WITH c AS (SELECT a, a + 1 AS b FROM VALUES (1), (2), (3) AS t(a) WHERE a IN \
                   (SELECT a FROM VALUES (1), (2) AS u(a) INTERSECT SELECT a FROM VALUES (2), (3) AS v(a)))";
        let large = |name: &str| {
            let rows = (0..64).map(|x| format!("({x})")).collect::<Vec<_>>();
            format!("(VALUES {}) AS {name}(k)", rows.join(", "))
        };
        let (f, g, h) = (large("f"), large("g"), large("h"));
        for (query, expected) in [
            // Each reference is the build side of a hash join, which holds its rows.
            (
                format!(
                    "SELECT k FROM {f} WHERE k IN (SELECT a FROM c) UNION ALL \
                     SELECT k FROM {g} WHERE k IN (SELECT a FROM c) UNION ALL \
                     SELECT k FROM {h} WHERE k IN (SELECT a FROM c)"
                ),
                3,
            ),
            (
                format!(
                    "SELECT f.k, c.a FROM {f} JOIN c ON f.k = c.a UNION ALL \
                     SELECT g.k, c.a FROM {g} JOIN c ON g.k = c.a"
                ),
                2,
            ),
            // A reference is the probe side of a hash join.
            (
                "SELECT x.a, y.b FROM c x JOIN c y ON x.a = y.a".to_string(),
                0,
            ),
            // A reference is aggregated as it is read.
            (
                format!("SELECT f.k FROM {f} JOIN c ON f.k = c.a UNION ALL SELECT max(b) FROM c"),
                0,
            ),
            // A reference is returned as it is read.
            (
                format!("SELECT f.k FROM {f} JOIN c ON f.k = c.a UNION ALL SELECT b FROM c"),
                0,
            ),
            // The build sides hold a column that is computed from the rows of the references.
            (
                format!(
                    "SELECT f.k FROM {f} JOIN c ON f.k = c.b UNION ALL \
                     SELECT g.k FROM {g} JOIN c ON g.k = c.b"
                ),
                0,
            ),
        ] {
            let query = format!("{cte} {query}");
            let plan = plan_with_shared_ctes(&session, &query).await?;
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            assert_eq!(
                plan.matches("SharedCteScanExec").count(),
                expected,
                "{query}\n{plan}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn parquet_planning_caches_only_the_footer_and_scan_prunes_pages()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::metrics::MetricValue;
        use sail_common_datafusion::extension::SessionExtensionAccessor;
        use sail_data_source::formats::parquet::ParquetDataSource;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("indexed.parquet");
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..100)) as datafusion::arrow::array::ArrayRef,
        )])?;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(10)
            .set_write_batch_size(10)
            .build();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path)?, batch.schema(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;

        let session = create_session()?;
        session
            .extension::<DataSourceRegistry>()?
            .register_data_source(Arc::new(ParquetDataSource::default()))?;
        let sql = format!("SELECT id FROM parquet.`{}` WHERE id >= 95", path.display());
        let plan = plan_with_shared_ctes(&session, &sql).await?;
        let cache = session
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache();
        let entries = cache.list_entries();
        assert_eq!(entries.len(), 1);
        let entry = entries.values().next().ok_or("missing footer")?;
        assert_eq!(
            entry
                .value
                .file_metadata
                .extra_info()
                .get("page_index")
                .map(String::as_str),
            Some("false")
        );

        let batches = collect(Arc::clone(&plan), session.task_ctx()).await?;
        let result = datafusion::arrow::compute::concat_batches(&plan.schema(), &batches)?;
        assert_eq!(
            result.column(0).as_ref(),
            &Int64Array::from_iter_values(95..100)
        );

        fn pruned(plan: &Arc<dyn ExecutionPlan>) -> usize {
            if let Some(MetricValue::PruningMetrics {
                pruning_metrics, ..
            }) = plan
                .metrics()
                .and_then(|m| m.sum_by_name("page_index_rows_pruned"))
            {
                return pruning_metrics.pruned();
            }
            plan.children().into_iter().map(pruned).sum()
        }
        assert_eq!(pruned(&plan), 90);
        Ok(())
    }

    #[tokio::test]
    async fn parquet_multi_row_group_page_index_cached_once_for_predicated_scans()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::{EnabledStatistics, WriterProperties};
        use datafusion::physical_plan::collect;
        use datafusion::physical_plan::metrics::MetricValue;
        use sail_common_datafusion::extension::SessionExtensionAccessor;
        use sail_data_source::formats::parquet::ParquetDataSource;
        use sail_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("multi_rg_indexed.parquet");
        let num_rgs = 8_usize;
        let rows_per_rg = 2_000_usize;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .set_dictionary_enabled(false)
            .build();
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new(
                "k",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
            datafusion::arrow::datatypes::Field::new(
                "payload",
                datafusion::arrow::datatypes::DataType::Utf8,
                false,
            ),
        ]));
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path)?,
            Arc::clone(&schema),
            Some(props),
        )?;
        let k_vals = Arc::new(Int64Array::from_iter_values(0..rows_per_rg as i64))
            as datafusion::arrow::array::ArrayRef;
        let payload_vals = Arc::new(StringArray::from_iter_values(
            (0..rows_per_rg).map(|i| format!("payload_value_{i:06}")),
        )) as datafusion::arrow::array::ArrayRef;
        for _ in 0..num_rgs {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::clone(&k_vals), Arc::clone(&payload_vals)],
            )?;
            writer.write(&batch)?;
            writer.flush()?;
        }
        writer.close()?;

        fn build_optimized_session(
            enable_page_index: bool,
        ) -> Result<SessionContext, Box<dyn std::error::Error>> {
            let mut config = datafusion::prelude::SessionConfig::new()
                .with_target_partitions(4)
                .with_repartition_file_scans(true)
                .with_repartition_file_min_size(1);
            config.options_mut().execution.parquet.enable_page_index = enable_page_index;
            let mut state = SessionStateBuilder::new()
                .with_config(config)
                .with_physical_optimizer_rules(get_physical_optimizers(
                    PhysicalOptimizerOptions::default(),
                ))
                .with_query_planner(crate::planner::new_query_planner())
                .build();
            let catalogs = HashMap::from([
                (
                    "sail".to_string(),
                    Arc::new(create_memory_catalog()?) as Arc<dyn CatalogProvider>,
                ),
                (
                    SYSTEM_CATALOG_NAME.to_string(),
                    Arc::new(SystemCatalogProvider) as Arc<dyn CatalogProvider>,
                ),
            ]);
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
            state
                .config_mut()
                .set_extension(Arc::new(DataSourceRegistry::new()));
            let session = SessionContext::new_with_state(state);
            session
                .extension::<DataSourceRegistry>()?
                .register_data_source(Arc::new(ParquetDataSource::default()))?;
            Ok(session)
        }

        fn sum_metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
            let own = plan
                .metrics()
                .and_then(|m| m.sum_by_name(name))
                .map(|v| match v {
                    MetricValue::Count { count, .. } => count.value(),
                    MetricValue::PruningMetrics {
                        pruning_metrics, ..
                    } => pruning_metrics.pruned(),
                    _ => 0,
                })
                .unwrap_or(0);
            own + plan
                .children()
                .into_iter()
                .map(|c| sum_metric(c, name))
                .sum::<usize>()
        }

        fn cached_page_index_flag(session: &SessionContext) -> Option<String> {
            let cache = session
                .runtime_env()
                .cache_manager
                .get_file_metadata_cache();
            let entries = cache.list_entries();
            assert_eq!(entries.len(), 1);
            entries.values().next().and_then(|e| {
                e.value
                    .file_metadata
                    .extra_info()
                    .get("page_index")
                    .cloned()
            })
        }

        // 1. With enable_page_index = false, predicated scans never cache page indexes.
        let disabled_session = build_optimized_session(false)?;
        let pred_sql = format!(
            "SELECT count(k) FROM parquet.`{}` WHERE k = 42",
            path.display()
        );
        let disabled_plan = plan_with_shared_ctes(&disabled_session, &pred_sql).await?;
        let disabled_batches =
            collect(Arc::clone(&disabled_plan), disabled_session.task_ctx()).await?;
        let disabled_result =
            datafusion::arrow::compute::concat_batches(&disabled_plan.schema(), &disabled_batches)?;
        assert_eq!(
            disabled_result
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?
                .value(0),
            num_rgs as i64
        );
        assert_eq!(
            cached_page_index_flag(&disabled_session).as_deref(),
            Some("false")
        );

        // 2. With enable_page_index = true:
        //    - Unpredicated scan leaves FileMetadataCache footer-only.
        let session = build_optimized_session(true)?;
        let unpred_sql = format!("SELECT sum(k) FROM parquet.`{}`", path.display());
        let unpred_plan = plan_with_shared_ctes(&session, &unpred_sql).await?;
        assert_eq!(cached_page_index_flag(&session).as_deref(), Some("false"));
        let _ = collect(Arc::clone(&unpred_plan), session.task_ctx()).await?;
        assert_eq!(cached_page_index_flag(&session).as_deref(), Some("false"));

        //    - Planning a predicated scan keeps FileMetadataCache footer-only until execution.
        let pred_plan_1 = plan_with_shared_ctes(&session, &pred_sql).await?;
        assert_eq!(cached_page_index_flag(&session).as_deref(), Some("false"));

        //    - Executing the predicated scan upgrades FileMetadataCache once, prunes pages,
        //      and scans only matched data pages (not R x full-file page index).
        let batches_1 = collect(Arc::clone(&pred_plan_1), session.task_ctx()).await?;
        let result_1 =
            datafusion::arrow::compute::concat_batches(&pred_plan_1.schema(), &batches_1)?;
        assert_eq!(
            result_1
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?
                .value(0),
            num_rgs as i64
        );
        assert_eq!(cached_page_index_flag(&session).as_deref(), Some("true"));
        let pruned_1 = sum_metric(&pred_plan_1, "page_index_rows_pruned");
        assert!(pruned_1 > 0, "expected page-index pruning, got {pruned_1}");
        let bytes_1 = sum_metric(&pred_plan_1, "bytes_scanned");

        //    - Repeated predicated scan reuses the cached page index with identical bounded bytes_scanned.
        let pred_plan_2 = plan_with_shared_ctes(&session, &pred_sql).await?;
        let batches_2 = collect(Arc::clone(&pred_plan_2), session.task_ctx()).await?;
        let result_2 =
            datafusion::arrow::compute::concat_batches(&pred_plan_2.schema(), &batches_2)?;
        assert_eq!(
            result_2
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array")?
                .value(0),
            num_rgs as i64
        );
        let bytes_2 = sum_metric(&pred_plan_2, "bytes_scanned");
        assert_eq!(bytes_1, bytes_2);
        // Each row group only matches 1 tiny Int64 page (~800 bytes), so 8 RGs should be well under 32 KiB.
        assert!(
            bytes_1 < 32 * 1024,
            "expected bounded matched data-page bytes_scanned, got {bytes_1}"
        );
        Ok(())
    }

    /// Plans a query whose CTE definitions are shared, as the session does.
    async fn plan_with_shared_ctes(
        session: &SessionContext,
        query: &str,
    ) -> Result<Arc<dyn ExecutionPlan>, Box<dyn std::error::Error>> {
        let resolver =
            PlanResolver::new(session, Arc::new(PlanConfig::default())).with_shared_ctes();
        let plan = from_ast_statement(parse_one_statement(query)?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        plan_shared_ctes(session, plan).await
    }

    /// Plans a resolved plan whose CTE definitions are shared, as the session does.
    async fn plan_shared_ctes(
        session: &SessionContext,
        plan: LogicalPlan,
    ) -> Result<Arc<dyn ExecutionPlan>, Box<dyn std::error::Error>> {
        use sail_plan::shared_cte::{optimize_and_plan_shared_ctes, session_state_for_restart};

        let state = session.state();
        let state = &state;
        let mut restart = false;
        let plan = optimize_and_plan_shared_ctes(
            plan,
            &mut |plan, query| {
                if query && std::mem::replace(&mut restart, true) {
                    session_state_for_restart(state).optimize(&plan)
                } else {
                    state.optimize(&plan)
                }
            },
            move |plan| async move {
                state
                    .query_planner()
                    .create_physical_plan(&plan, state)
                    .await
            },
        )
        .await?;
        Ok(plan)
    }

    #[tokio::test]
    async fn test_limited_cte_references_limit_a_shared_volatile_body()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::physical_plan::collect;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_physical_plan::shared_cte::SharedCteExec;

        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(true)));
        let cte = "WITH c AS (SELECT a.id AS k, rand() AS r FROM range(0, 100000, 1, 2) a \
                   JOIN range(0, 10) b ON a.id % 10 = b.id)";
        // The rows that the query returns, and the rows that the shared body returns.
        for (query, expected) in [
            // Each reference reads a limited number of rows, so the body returns the
            // largest number of rows that a reference reads.
            (
                "SELECT k, r FROM c UNION ALL SELECT k, r FROM c LIMIT 10",
                (10, 10),
            ),
            (
                "(SELECT k, r FROM c LIMIT 3) UNION ALL (SELECT k, r FROM c LIMIT 5)",
                (8, 5),
            ),
            (
                "(SELECT k FROM c LIMIT 3 OFFSET 4) UNION ALL (SELECT r FROM c LIMIT 5)",
                (8, 7),
            ),
            // A reference reads all the rows.
            (
                "(SELECT count(r) FROM c) UNION ALL (SELECT k FROM c LIMIT 5)",
                (6, 100000),
            ),
            // A reference reads a limited number of the rows that pass its filter.
            (
                "(SELECT k FROM c WHERE r < 0 LIMIT 5) UNION ALL (SELECT k FROM c LIMIT 5)",
                (5, 100000),
            ),
        ] {
            let query = format!("{cte} {query}");
            let plan = plan_with_shared_ctes(&session, &query).await?;
            let batches = collect(Arc::clone(&plan), session.task_ctx()).await?;
            let rows = batches.iter().map(|x| x.num_rows()).sum::<usize>();
            let Some(shared) = plan.downcast_ref::<SharedCteExec>() else {
                return Err(format!("the CTE is not shared: {query}").into());
            };
            let [(_, body)] = shared.ctes() else {
                return Err(format!("the query does not share one CTE: {query}").into());
            };
            let produced = body.metrics().and_then(|x| x.output_rows());
            assert_eq!((rows, produced), (expected.0, Some(expected.1)), "{query}");
        }
        Ok(())
    }

    #[test]
    fn test_limited_cte_references_of_a_sorted_volatile_body() -> Result<(), String> {
        // The plan resolver futures need more than the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(limited_cte_references_of_a_sorted_volatile_body())
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    async fn limited_cte_references_of_a_sorted_volatile_body()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashSet;

        use datafusion::arrow::array::{Float64Array, Int64Array};
        use datafusion::physical_plan::collect;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_physical_optimizer::get_physical_optimizers;
        use sail_physical_plan::shared_cte::SharedCteExec;

        // The session has the physical optimizer rules of a Sail session, which keep a
        // sort above an offset.
        let state = SessionStateBuilder::new_from_existing(create_session()?.state())
            .with_physical_optimizer_rules(get_physical_optimizers(Default::default()))
            .build();
        let session = SessionContext::new_with_state(state);
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(true)));
        let cte = "WITH c AS (SELECT id AS k, rand() AS r FROM range(0, 100000, 1, 4) \
                   ORDER BY k DESC)";
        // The references read 3 and 5 rows, and 5 and 4 rows with the offset, so the body
        // returns its first 5 rows in both queries. Which of these rows a reference with
        // a smaller limit returns is not promised, since its limit has no order.
        for (query, expected) in [
            (
                "SELECT k, r FROM ((SELECT k, r FROM c LIMIT 3) UNION ALL \
                 (SELECT k, r FROM c LIMIT 5)) ORDER BY k",
                Some(8),
            ),
            (
                "SELECT k, r FROM ((SELECT k, r FROM c LIMIT 2 OFFSET 3) UNION ALL \
                 (SELECT k, r FROM c LIMIT 4)) ORDER BY k",
                Some(6),
            ),
        ] {
            let query = format!("{cte} {query}");
            let plan = plan_with_shared_ctes(&session, &query).await?;
            let batches = collect(Arc::clone(&plan), session.task_ctx()).await?;
            let mut rows = vec![];
            for batch in &batches {
                let (Some(k), Some(r)) = (
                    batch.column(0).as_any().downcast_ref::<Int64Array>(),
                    batch.column(1).as_any().downcast_ref::<Float64Array>(),
                ) else {
                    return Err(format!("unexpected columns: {query}").into());
                };
                rows.extend((0..batch.num_rows()).map(|i| (k.value(i), r.value(i).to_bits())));
            }
            let Some(shared) = plan.downcast_ref::<SharedCteExec>() else {
                return Err(format!("the CTE is not shared: {query}").into());
            };
            let [(_, body)] = shared.ctes() else {
                return Err(format!("the query does not share one CTE: {query}").into());
            };
            let produced = body.metrics().and_then(|x| x.output_rows());
            assert_eq!(produced, Some(5), "{query}");
            if let Some(expected) = expected {
                assert_eq!(rows.len(), expected, "{query}");
            }
            // The query returns its rows in the order of the keys.
            assert!(rows.is_sorted_by_key(|(k, _)| *k), "{query}: {rows:?}");
            // Each reference returns rows of the one evaluation of the body, so the rows
            // of the reference that reads fewer rows are among the rows of the other one.
            let keys = rows.iter().map(|(k, _)| *k).collect::<HashSet<_>>();
            assert!(
                keys.iter().all(|k| (99995..100000).contains(k)),
                "{query}: {rows:?}"
            );
            let distinct = rows.iter().collect::<HashSet<_>>();
            assert_eq!(distinct.len(), keys.len(), "{query}: {rows:?}");
        }
        Ok(())
    }

    #[test]
    fn test_sort_above_offset_with_limit_keeps_the_rows() -> Result<(), String> {
        // The plan resolver futures need more than the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(sort_above_offset_with_limit_keeps_the_rows())
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    async fn sort_above_offset_with_limit_keeps_the_rows() -> Result<(), Box<dyn std::error::Error>>
    {
        use datafusion::arrow::array::AsArray;
        use datafusion::arrow::datatypes::Int64Type;
        use sail_physical_optimizer::get_physical_optimizers;

        let state = SessionStateBuilder::new_from_existing(create_session()?.state())
            .with_physical_optimizer_rules(get_physical_optimizers(Default::default()))
            .build();
        let session = SessionContext::new_with_state(state);
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        // The input of the offset has one partition and reports no ordering, so the sort
        // above it must not be pushed below it.
        for (query, expected) in [
            (
                "SELECT k FROM ((SELECT id AS k FROM range(0, 100000, 1, 1) LIMIT 2 OFFSET 3) \
                 UNION ALL (SELECT id + 1 FROM range(0, 10, 1, 1) LIMIT 4)) ORDER BY k DESC",
                vec![4, 4, 3, 3, 2, 1],
            ),
            (
                "SELECT k FROM (SELECT id AS k FROM range(0, 100000, 1, 1) LIMIT 2 OFFSET 3) \
                 ORDER BY k DESC",
                vec![4, 3],
            ),
            (
                "SELECT k FROM (SELECT id AS k FROM range(0, 100000, 1, 1) OFFSET 99997) \
                 ORDER BY k DESC",
                vec![99999, 99998, 99997],
            ),
            // The sort of a window above the offset.
            (
                "SELECT k, row_number() OVER (ORDER BY k DESC) AS n FROM \
                 (SELECT id AS k FROM range(0, 100, 1, 1) LIMIT 3 OFFSET 2) ORDER BY n",
                vec![4, 3, 2],
            ),
        ] {
            let plan = from_ast_statement(parse_one_statement(query)?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let batches = session.execute_logical_plan(plan).await?.collect().await?;
            let rows = batches
                .iter()
                .flat_map(|x| x.column(0).as_primitive::<Int64Type>().values().to_vec())
                .collect::<Vec<_>>();
            assert_eq!(rows, expected, "{query}");
        }
        Ok(())
    }

    #[test]
    fn test_cte_references_share_or_inline() -> Result<(), String> {
        // The plan resolver futures need more than the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(cte_references_share_or_inline())
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    async fn cte_references_share_or_inline() -> Result<(), Box<dyn std::error::Error>> {
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_plan::shared_cte::{
            CteReference, optimize_and_plan_shared_ctes, session_state_for_restart,
        };

        // Returns the optimized plan, which is planned as well, so that the query planner
        // decides which bodies its references share.
        async fn optimize(
            query: &str,
            share: bool,
        ) -> Result<LogicalPlan, Box<dyn std::error::Error>> {
            let session = create_session()?;
            session
                .state_ref()
                .write()
                .config_mut()
                .set_extension(Arc::new(SharedCteConfig::new(share)));
            let resolver =
                PlanResolver::new(&session, Arc::new(PlanConfig::default())).with_shared_ctes();
            let plan = from_ast_statement(parse_one_statement(query)?)?;
            let plan = resolver.resolve_named_plan(plan).await?.plan;
            let state = session.state();
            let mut restart = false;
            Ok(optimize_and_plan_shared_ctes(
                plan,
                &mut |plan, query| {
                    if query && std::mem::replace(&mut restart, true) {
                        session_state_for_restart(&state).optimize(&plan)
                    } else {
                        state.optimize(&plan)
                    }
                },
                |plan| async {
                    // The shared bodies are planned before the query, which the test session
                    // cannot plan when it has an uncorrelated scalar subquery.
                    let _ = state
                        .query_planner()
                        .create_physical_plan(&plan, &state)
                        .await;
                    Ok(plan)
                },
            )
            .await?)
        }

        // Returns the number of references that share a body and the number of bodies.
        fn shared(plan: &LogicalPlan) -> datafusion_common::Result<(usize, usize)> {
            let mut references = 0;
            let mut bodies = std::collections::HashSet::new();
            plan.apply_with_subqueries(|plan| {
                if let LogicalPlan::TableScan(scan) = plan
                    && let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body())
                {
                    references += 1;
                    bodies.insert(Arc::as_ptr(body));
                }
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            })?;
            Ok((references, bodies.len()))
        }

        let cte =
            "WITH c AS (SELECT a, count(*) AS b FROM VALUES (1), (2), (3) AS t(a) GROUP BY a)";
        for (query, expected) in [
            // The references read the same rows.
            ("SELECT x.a, y.b FROM c x JOIN c y ON x.a = y.a", (2, 1)),
            (
                "SELECT a FROM c WHERE a > 1 UNION ALL SELECT b FROM c WHERE a > 1",
                (2, 1),
            ),
            // A limit above an aggregate reads all the rows of the references.
            (
                "(SELECT max(a) FROM c) UNION ALL (SELECT max(b) FROM c) LIMIT 1",
                (2, 1),
            ),
            ("SELECT a, (SELECT max(b) FROM c) FROM c", (2, 1)),
            // The references read different rows.
            (
                "SELECT a FROM c WHERE a > 1 UNION ALL SELECT b FROM c WHERE a > 2",
                (0, 0),
            ),
            (
                "SELECT a FROM c WHERE a > 1 UNION ALL SELECT b FROM c",
                (0, 0),
            ),
            // A limit can stop reading a reference early.
            (
                "(SELECT a FROM c LIMIT 2) UNION ALL (SELECT b FROM c LIMIT 2)",
                (0, 0),
            ),
            (
                "(SELECT a FROM c WHERE a > 1 LIMIT 2) UNION ALL (SELECT b FROM c WHERE a > 1 LIMIT 2)",
                (0, 0),
            ),
            ("SELECT x.a FROM c x JOIN c y ON x.a = y.a LIMIT 1", (0, 0)),
            // Two of the three references read the same rows.
            (
                "SELECT a FROM c WHERE a > 1 UNION ALL SELECT b FROM c WHERE a > 1 UNION ALL SELECT b FROM c",
                (2, 1),
            ),
            // A filter with a scalar subquery is not recorded for the reference.
            (
                "SELECT x.a FROM c x JOIN c y ON x.a = y.a WHERE x.a > (SELECT 1) AND y.a > (SELECT 1)",
                (0, 0),
            ),
            // The CTE is referenced once.
            ("SELECT a FROM c", (0, 0)),
            ("SELECT a FROM c WHERE b > 0 ORDER BY b DESC", (0, 0)),
            ("SELECT a % 2 FROM c GROUP BY 1 HAVING max(b) > 0", (0, 0)),
        ] {
            let query = format!("{cte} {query}");
            let plan = optimize(&query, true).await?;
            assert_eq!(
                shared(&plan)?,
                expected,
                "{query}\n{}",
                plan.display_indent()
            );
            if expected == (0, 0) {
                let inlined = optimize(&query, false).await?;
                assert_eq!(
                    plan.display_indent().to_string(),
                    inlined.display_indent().to_string(),
                    "{query}"
                );
            }
        }

        // A resolver that does not share CTEs resolves no reference as a scan.
        let session = create_session()?;
        session
            .state_ref()
            .write()
            .config_mut()
            .set_extension(Arc::new(SharedCteConfig::new(true)));
        let resolver = PlanResolver::new(&session, Arc::new(PlanConfig::default()));
        let plan = from_ast_statement(parse_one_statement(&format!(
            "{cte} SELECT x.a, y.b FROM c x JOIN c y ON x.a = y.a"
        ))?)?;
        let plan = resolver.resolve_named_plan(plan).await?.plan;
        assert!(!plan.display_indent().to_string().contains("TableScan"));

        // Each reference evaluates a CTE that is sorted, refers to outer columns, only
        // projects and filters one source, or is repartitioned explicitly.
        for query in [
            "WITH c AS (SELECT a FROM (SELECT /*+ REPARTITION(2) */ a FROM VALUES (1), (2) AS t(a)) GROUP BY a) SELECT x.a FROM c x JOIN c y ON x.a = y.a",
            "WITH c AS (SELECT a, a + 1 AS b FROM VALUES (1), (2) AS t(a) WHERE a > 0) SELECT x.b FROM c x JOIN c y ON x.a = y.a",
            "WITH c AS (SELECT a FROM VALUES (1), (2) AS t(a) GROUP BY a ORDER BY a) SELECT x.a FROM c x JOIN c y ON x.a = y.a",
            "SELECT (WITH c AS (SELECT a + t.b AS a FROM VALUES (1), (2) AS s(a)) SELECT max(x.a) FROM c x JOIN c y ON x.a = y.a) FROM VALUES (1) AS t(b)",
        ] {
            let plan = optimize(query, true).await?;
            assert_eq!(shared(&plan)?, (0, 0), "{query}");
        }

        // The references to a CTE that returns the first rows of a sort share one
        // evaluation of it, in the query and in the subqueries of other CTEs.
        let top = "WITH top AS (SELECT a, b FROM VALUES (1, 10, 5), (2, 20, 7), (3, 30, 9) AS t(a, b, v) ORDER BY v DESC LIMIT 2)";
        for (query, expected) in [
            ("SELECT x.a FROM top x JOIN top y ON x.a = y.a", (2, 1)),
            (
                ", tags AS (SELECT s.a, count(*) AS n FROM VALUES (1), (3), (3) AS s(a) \
                 WHERE EXISTS (SELECT 1 FROM top r WHERE r.a = s.a) GROUP BY s.a), \
                 names AS (SELECT a, b, c FROM (SELECT u.a, u.b, u.c, row_number() OVER (PARTITION BY u.a, u.b ORDER BY u.c DESC) AS n \
                 FROM VALUES (2, 20, 'x'), (3, 30, 'y'), (3, 30, 'z') AS u(a, b, c) \
                 WHERE EXISTS (SELECT 1 FROM top r WHERE r.a = u.a AND r.b = u.b)) WHERE n = 1) \
                 SELECT count(*), sum(tags.n), count(names.c) FROM top \
                 LEFT JOIN tags ON tags.a = top.a \
                 LEFT JOIN names ON names.a = top.a AND names.b = top.b",
                (3, 1),
            ),
            // A reference that depends on the order of the rows evaluates the CTE itself.
            (
                "SELECT first(a) FROM top UNION ALL SELECT last(a) FROM top",
                (0, 0),
            ),
            (
                "SELECT first(a) FROM top UNION ALL SELECT max(a) FROM top UNION ALL SELECT min(b) FROM top",
                (2, 1),
            ),
            (
                "SELECT max(a) FROM top UNION ALL SELECT min(b) FROM top UNION ALL SELECT first(a) FROM top",
                (2, 1),
            ),
            // A limit can stop reading a reference early.
            (
                "(SELECT a FROM top LIMIT 1) UNION ALL (SELECT b FROM top LIMIT 1)",
                (0, 0),
            ),
            // A reference whose rows the query returns in their order evaluates the CTE
            // itself.
            ("SELECT a, b + 1, (SELECT max(a) FROM top) FROM top", (0, 0)),
            (
                "SELECT a, (SELECT max(a) FROM top), (SELECT min(b) FROM top) FROM top WHERE b > 0",
                (2, 1),
            ),
            // The limit is applied above the sort that holds the rows when it skips rows,
            // so each reference evaluates the CTE itself.
            (
                ", o AS (SELECT a FROM VALUES (1, 5), (2, 7), (3, 9) AS t(a, v) ORDER BY v DESC LIMIT 1 OFFSET 1) \
                 SELECT x.a FROM o x JOIN o y ON x.a = y.a",
                (0, 0),
            ),
            // Each reference computes the expressions of the projection above the limit.
            (
                ", p AS (SELECT a, a + 1 AS c FROM (SELECT a FROM VALUES (1, 5), (2, 7), (3, 9) AS t(a, v) ORDER BY v DESC LIMIT 2)) \
                 SELECT x.a FROM p x JOIN p y ON x.c = y.c",
                (2, 1),
            ),
            // A sort of each partition does not decide which rows the limit returns.
            (
                ", s AS (SELECT a FROM VALUES (1, 5), (2, 7), (3, 9) AS t(a, v) SORT BY v DESC LIMIT 2) \
                 SELECT x.a FROM s x JOIN s y ON x.a = y.a",
                (0, 0),
            ),
        ] {
            let query = format!("{top} {query}");
            let plan = optimize(&query, true).await?;
            assert_eq!(
                shared(&plan)?,
                expected,
                "{query}\n{}",
                plan.display_indent()
            );
            if expected == (0, 0) {
                let inlined = optimize(&query, false).await?;
                assert_eq!(
                    plan.display_indent().to_string(),
                    inlined.display_indent().to_string(),
                    "{query}"
                );
            }
        }

        // The references to a volatile CTE share one evaluation, even if they read different
        // rows, read through a limit, or the CTE is sorted or only projects one source. A
        // CTE that refers to a volatile CTE in place is volatile as well.
        let volatile = "WITH v AS (SELECT a, random() AS r FROM VALUES (1), (2) AS t(a))";
        for query in [
            "SELECT x.r FROM v x JOIN v y ON x.a = y.a",
            "SELECT r FROM v WHERE a > 1 UNION ALL SELECT r FROM v WHERE r > 0.5",
            "(SELECT r FROM v LIMIT 1) UNION ALL (SELECT r FROM v)",
            "SELECT DISTINCT a FROM v UNION ALL SELECT DISTINCT a FROM v",
            "SELECT spark_partition_id(), x.r FROM v x JOIN v y ON x.a = y.a",
            ", d AS (SELECT a, r FROM v WHERE a > 0) SELECT x.r FROM d x JOIN d y ON x.a = y.a WHERE x.a = 1",
            ", s AS (SELECT a, r FROM v ORDER BY r) SELECT x.r FROM s x JOIN s y ON x.a = y.a",
            "SELECT a, r FROM v EXCEPT ALL SELECT a, r FROM v",
            "SELECT a, r FROM v INTERSECT SELECT a, r FROM v",
        ] {
            let query = format!("{volatile} {query}");
            let plan = optimize(&query, true).await?;
            assert_eq!(shared(&plan)?, (2, 1), "{query}\n{}", plan.display_indent());
        }
        // A volatile CTE that is referenced once is evaluated in place.
        for query in [
            "SELECT a FROM v ORDER BY r",
            "SELECT a % 2 FROM v GROUP BY 1 HAVING max(r) >= 0",
            ", d AS (SELECT a, r FROM v WHERE a > 0) SELECT a FROM d ORDER BY r",
        ] {
            let query = format!("{volatile} {query}");
            let plan = optimize(&query, true).await?;
            assert_eq!(shared(&plan)?, (0, 0), "{query}");
            assert_eq!(
                plan.display_indent().to_string(),
                optimize(&query, false).await?.display_indent().to_string(),
                "{query}"
            );
        }
        // The shared body of a volatile CTE skips the rows that no reference reads, and
        // each reference keeps its filter.
        let query =
            format!("{volatile} SELECT r FROM v WHERE a > 1 UNION ALL SELECT r FROM v WHERE a < 0");
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1), "{}", plan.display_indent());
        let mut bodies = vec![];
        let mut filtered = 0;
        plan.apply_with_subqueries(|plan| {
            match plan {
                LogicalPlan::Filter(filter)
                    if matches!(filter.input.as_ref(), LogicalPlan::TableScan(scan)
                        if CteReference::try_from_scan(scan).is_some()) =>
                {
                    filtered += 1;
                }
                LogicalPlan::TableScan(scan) => {
                    if let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body()) {
                        bodies.push(body.plan().display_indent().to_string());
                    }
                }
                _ => {}
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert_eq!(filtered, 2, "{}", plan.display_indent());
        assert!(
            bodies[0].contains("> Int32(1) OR ") && bodies[0].contains(" < Int32(0)"),
            "{}",
            bodies[0]
        );
        // A reference that reads all the rows reads them from the shared body as well.
        let query = format!("{volatile} SELECT r FROM v WHERE a > 1 UNION ALL SELECT r FROM v");
        let plan = optimize(&query, true).await?;
        plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::TableScan(scan) = plan
                && let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body())
            {
                assert!(
                    !body.plan().display_indent().to_string().contains("Filter"),
                    "{}",
                    body.plan().display_indent()
                );
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })?;
        // A call of an external service does not make a CTE volatile, but it does not keep
        // a volatile CTE from being shared.
        for (expr, expected) in [
            ("jev_models()", (0, 0)),
            ("struct(jev_models(), rand())", (2, 1)),
        ] {
            let query = format!(
                "WITH v AS (SELECT a, {expr} AS r FROM VALUES (1), (2) AS t(a) GROUP BY a) \
                 SELECT x.r FROM v x JOIN v y ON x.a = y.a"
            );
            let plan = optimize(&query, true).await?;
            assert_eq!(
                shared(&plan)?,
                expected,
                "{query}\n{}",
                plan.display_indent()
            );
        }
        // A CTE is volatile if its output depends on the partitions of its input.
        for expr in [
            "rand(7)",
            "monotonically_increasing_id()",
            "spark_partition_id()",
        ] {
            let query = format!(
                "WITH v AS (SELECT a, {expr} AS r FROM (SELECT /*+ REPARTITION(2) */ a FROM VALUES (1), (2) AS t(a))) \
                 SELECT x.r FROM v x JOIN v y ON x.a = y.a"
            );
            let plan = optimize(&query, true).await?;
            assert_eq!(shared(&plan)?, (2, 1), "{query}\n{}", plan.display_indent());
        }
        let query = format!(
            "{volatile}, c AS (SELECT a FROM VALUES (1), (2) AS t(a) GROUP BY a) \
             SELECT x.r FROM v x JOIN v y ON x.a = y.a JOIN c p ON x.a = p.a JOIN c q ON x.a = q.a"
        );
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (4, 2), "{}", plan.display_indent());
        // A query that reads the partitions of its input inlines the other CTEs.
        let query = format!("{query} WHERE spark_partition_id() = 0");
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1), "{}", plan.display_indent());

        // Each reference evaluates a CTE whose body returns rows before its input ends, as a
        // join, since the body would keep its rows for a reference that reads it later.
        let join = "WITH j AS (SELECT x.a, y.b FROM VALUES (1), (2) AS x(a) \
                    JOIN VALUES (1, 5), (1, 6) AS y(a, b) ON x.a = y.a)";
        {
            let query = format!("{join} SELECT p.a, q.b FROM j p JOIN j q ON p.a = q.a");
            let plan = optimize(&query, true).await?;
            assert_eq!(shared(&plan)?, (0, 0), "{query}\n{}", plan.display_indent());
            assert_eq!(
                plan.display_indent().to_string(),
                optimize(&query, false).await?.display_indent().to_string(),
                "{query}"
            );
        }
        // Each reference computes the deterministic expressions of the top projection of the
        // definition, after the filters above it, while the shared body computes the rest.
        let query = "WITH c AS (SELECT a, 10 / (count(*) - 2) AS b FROM VALUES (1), (2), (2) AS t(a) GROUP BY a) \
                     SELECT x.b FROM c x JOIN c y ON x.a = y.a WHERE x.a < 2";
        let plan = optimize(query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1), "{}", plan.display_indent());
        plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::TableScan(scan) = plan
                && let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body())
            {
                let body = body.plan().display_indent().to_string();
                assert!(!body.contains("Division by zero"), "{body}");
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert!(
            plan.display_indent()
                .to_string()
                .contains("Division by zero")
        );
        // A reference that is sorted with a limit evaluates the definition itself, so that
        // the optimizer can limit the groups of an aggregate in it.
        let query = format!(
            "{cte} (SELECT a FROM c ORDER BY a LIMIT 1) UNION ALL (SELECT b FROM c ORDER BY a LIMIT 1)"
        );
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (0, 0), "{}", plan.display_indent());
        // A sort with a limit above a join reads the references in full.
        let query = format!("{cte} SELECT x.a FROM c x JOIN c y ON x.a = y.a ORDER BY 1 LIMIT 1");
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1), "{}", plan.display_indent());

        // A sorted, distinct, windowed or intersected body keeps no more than it holds.
        for body in [
            "SELECT DISTINCT a FROM VALUES (1), (2) AS t(a)",
            "SELECT a, rank() OVER (PARTITION BY a % 2 ORDER BY a) AS b FROM VALUES (1), (2) AS t(a)",
            "SELECT a FROM VALUES (1), (2) AS t(a) INTERSECT SELECT a FROM VALUES (2), (3) AS t(a)",
            "SELECT a FROM VALUES (1), (2) AS t(a) EXCEPT ALL SELECT a FROM VALUES (2), (3) AS t(a)",
        ] {
            let query = format!("WITH s AS ({body}) SELECT x.* FROM s x JOIN s y ON x.a = y.a");
            let plan = optimize(&query, true).await?;
            assert_eq!(shared(&plan)?, (2, 1), "{query}\n{}", plan.display_indent());
        }
        let query = format!(
            "{join} SELECT t.a FROM VALUES (1), (2) AS t(a) \
             WHERE t.a IN (SELECT a FROM j) AND t.a + 1 IN (SELECT a + 1 FROM j)"
        );
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (0, 0), "{}", plan.display_indent());
        assert_eq!(
            plan.display_indent().to_string(),
            optimize(&query, false).await?.display_indent().to_string()
        );

        // A consumer that removes duplicate rows turns the join into a semi join as well.
        let query = format!("{join} SELECT DISTINCT a FROM j UNION ALL SELECT DISTINCT a FROM j");
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (0, 0), "{}", plan.display_indent());
        assert_eq!(
            plan.display_indent().to_string(),
            optimize(&query, false).await?.display_indent().to_string()
        );

        // The references to a join read it themselves, those to another definition read
        // different rows, and a third definition is shared.
        let query = "WITH d AS (SELECT * FROM VALUES (1, 10L, 'a'), (1, 11L, 'b'), (3, 30L, 'c') AS x(k, v, s)), \
             a AS (SELECT x.k, x.v, y.s FROM d x JOIN d y ON x.v = y.v), \
             b AS (SELECT k, count(*) c FROM d GROUP BY k), \
             c AS (SELECT s, sum(v) t FROM d GROUP BY s) \
             SELECT k, v FROM a WHERE k = 1 UNION ALL SELECT k, v FROM a WHERE k = 1 \
             UNION ALL SELECT k, v FROM a WHERE k = 3 \
             UNION ALL SELECT k, c FROM b UNION ALL SELECT k, c FROM b WHERE c > 1 \
             UNION ALL SELECT x.t, y.t FROM c x, c y WHERE x.t = y.t";
        let plan = optimize(query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1), "{}", plan.display_indent());

        // A CTE that refers twice to a shared CTE is shared as well.
        let query = format!(
            "{cte}, d AS (SELECT x.a, y.b FROM c x JOIN c y ON x.a = y.a) \
             SELECT p.a, q.b FROM d p JOIN d q ON p.a = q.a"
        );
        let plan = optimize(&query, true).await?;
        assert_eq!(shared(&plan)?, (2, 1));
        let mut nested = (0, 0);
        plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::TableScan(scan) = plan
                && let Some(body) = CteReference::try_from_scan(scan).and_then(|x| x.body())
            {
                nested = shared(body.plan())?;
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        })?;
        assert_eq!(nested, (2, 1));
        Ok(())
    }

    #[test]
    fn test_shared_cte_is_restricted_to_the_keys_of_its_references() -> Result<(), String> {
        // The plan resolver futures need more than the default test thread stack in debug builds.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?
                    .block_on(shared_cte_is_restricted_to_the_keys_of_its_references())
                    .map_err(|e| e.to_string())
            })
            .map_err(|e| e.to_string())?
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    }

    async fn shared_cte_is_restricted_to_the_keys_of_its_references()
    -> Result<(), Box<dyn std::error::Error>> {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::util::pretty::pretty_format_batches;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::physical_plan::joins::HashJoinExec;
        use datafusion::physical_plan::union::UnionExec;
        use datafusion::physical_plan::{collect, displayable};
        use datafusion_expr::JoinType;
        use sail_common_datafusion::session::shared_cte::SharedCteConfig;
        use sail_data_source::formats::parquet::ParquetDataSource;
        use sail_physical_optimizer::{PhysicalOptimizerOptions, get_physical_optimizers};
        use sail_physical_plan::shared_cte::SharedCteExec;
        use sail_plan::explain::{ExplainKind, ExplainOptions, explain_string};

        // A file of 100 rows for each of 1000 keys, and a file of one row for each key.
        let directory = tempfile::tempdir()?;
        let write = |name: &str, rows: i64| -> Result<String, Box<dyn std::error::Error>> {
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("v", DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values((0..rows).map(|x| x % 1000))),
                    Arc::new(Int64Array::from_iter_values(0..rows)),
                ],
            )?;
            let path = directory.path().join(name);
            let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
            Ok(format!("parquet.`{}`", path.display()))
        };
        let (facts, keys) = (
            write("facts.parquet", 100_000)?,
            write("keys.parquet", 1000)?,
        );

        let session = |share: bool| -> Result<SessionContext, Box<dyn std::error::Error>> {
            let options = PhysicalOptimizerOptions {
                enable_join_reorder: true,
                ..Default::default()
            };
            let state = SessionStateBuilder::new_from_existing(create_session()?.state())
                .with_physical_optimizer_rules(get_physical_optimizers(options))
                .build();
            let session = SessionContext::new_with_state(state);
            let registry = DataSourceRegistry::new();
            registry.register_data_source(Arc::new(ParquetDataSource::default()))?;
            let state = session.state_ref();
            let mut state = state.write();
            state.config_mut().set_extension(Arc::new(registry));
            state
                .config_mut()
                .set_extension(Arc::new(SharedCteConfig::new(share)));
            drop(state);
            Ok(session)
        };
        // Returns the numbers of the reductions to keys and of the unions in the plan.
        fn reductions(plan: &Arc<dyn ExecutionPlan>) -> datafusion_common::Result<(usize, usize)> {
            use datafusion_common::tree_node::TreeNode;

            let (mut reductions, mut unions) = (0, 0);
            plan.apply(|plan| {
                if let Some(join) = plan.downcast_ref::<HashJoinExec>()
                    && matches!(join.join_type(), JoinType::RightSemi | JoinType::LeftSemi)
                    && join
                        .on()
                        .iter()
                        .any(|(left, right)| format!("{left} {right}").contains("__early_join_key"))
                {
                    reductions += 1;
                }
                unions += usize::from(plan.is::<UnionExec>());
                Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
            })?;
            Ok((reductions, unions))
        }

        let cte =
            format!("WITH c AS (SELECT k, v % 7 AS g, sum(v) AS s FROM {facts} GROUP BY k, v % 7)");
        // Each reference is joined with the rows of a few keys.
        let reference =
            |condition: &str| format!("(SELECT c.k, c.g, c.s FROM c JOIN {keys} d ON {condition})");
        let join = "x JOIN {} y ON x.k = y.k - 5 AND x.g = y.g";
        // The keys of a reference that depend on the result of a scalar subquery, which
        // the plan of the CTE cannot read. The second subquery reads the CTE itself.
        let scalar = format!("SELECT max(v) - 984 FROM {keys}");
        let nested = format!(
            "SELECT count(DISTINCT c.k) + 5 FROM c JOIN {keys} d ON c.k = d.k WHERE d.v < 10"
        );
        // Each case has the other reference, whether the CTE is restricted, the number of
        // reductions without shared CTEs, and the number of rows.
        for (other, restricted, in_place, rows) in [
            // The keys of both references are compared with the same column of the CTE.
            (reference("c.k = d.k AND d.v BETWEEN 5 AND 14"), true, 2, 70),
            // One reference reads all the rows of the CTE.
            ("c".to_string(), false, 1, 70),
            // The keys of the references are compared with different columns of the CTE.
            (reference("c.g = d.k AND d.v < 3"), false, 1, 30),
            (
                reference(&format!("c.k = d.k AND d.v >= 5 AND d.v < ({scalar})")),
                false,
                2,
                70,
            ),
            (
                reference(&format!("c.k = d.k AND d.v >= 5 AND d.v < ({nested})")),
                false,
                3,
                70,
            ),
        ] {
            let query = format!(
                "{cte} SELECT x.k, x.g, x.s, y.s FROM {} {} ORDER BY 1, 2",
                reference("c.k = d.k AND d.v < 10"),
                join.replace("{}", &other),
            );
            let shared = session(true)?;
            let plan = plan_with_shared_ctes(&shared, &query).await?;
            let text = displayable(plan.as_ref()).indent(false).to_string();
            let inlined = session(false)?;
            let expected = plan_with_shared_ctes(&inlined, &query).await?;
            // Each reference that evaluates the CTE reduces it to its own keys.
            assert_eq!(reductions(&expected)?, (in_place, 0), "{query}");
            let Some(exec) = plan.downcast_ref::<SharedCteExec>() else {
                return Err(format!("the CTE is not shared: {query}\n{text}").into());
            };
            let [(_, body)] = exec.ctes() else {
                return Err(format!("the query does not share one CTE: {query}").into());
            };
            // The CTE is evaluated once, and it is reduced to the keys of both references
            // when it can be.
            let reduced = if restricted { (1, 1) } else { (0, 0) };
            assert_eq!(reductions(body)?, reduced, "{query}\n{text}");
            assert_eq!(reductions(exec.input())?, (0, 0), "{query}\n{text}");
            let actual = collect(plan, shared.task_ctx()).await?;
            let expected = collect(expected, inlined.task_ctx()).await?;
            let actual = pretty_format_batches(&actual)?.to_string();
            assert_eq!(
                actual,
                pretty_format_batches(&expected)?.to_string(),
                "{query}"
            );
            assert_eq!(actual.lines().count(), rows + 4, "{query}\n{actual}");

            // The plan that `EXPLAIN` shows is the plan that runs.
            let explained = explain_string(
                &shared,
                Arc::new(PlanConfig::default()),
                from_ast_statement(parse_one_statement(&query)?)?,
                ExplainOptions {
                    kind: ExplainKind::Simple,
                    verbose: false,
                    analyze: false,
                },
            )
            .await?
            .output;
            let count = |operator: &str, text: &str| {
                let lines = explained.lines();
                lines
                    .filter(|x| x.contains(operator) && x.contains(text))
                    .count()
            };
            let explained_reductions = (
                count("HashJoinExec", "__early_join_key"),
                count("UnionExec", ""),
            );
            assert_eq!(explained_reductions, reduced, "{query}\n{explained}");
        }

        // Each reference takes its keys from a scan of all the rows of a dimension of
        // the size of the TPC-DS date dimension, which the CTE reads as well.
        let dates = {
            let schema = Arc::new(Schema::new(vec![
                Field::new("sk", DataType::Int64, false),
                Field::new("week", DataType::Int64, false),
                Field::new("month", DataType::Int64, false),
            ]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..73_049)),
                    Arc::new(Int64Array::from_iter_values((0..73_049).map(|x| x / 7))),
                    Arc::new(Int64Array::from_iter_values((0..73_049).map(|x| x / 30))),
                ],
            )?;
            let path = directory.path().join("dates.parquet");
            let mut writer = ArrowWriter::try_new(std::fs::File::create(&path)?, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
            format!("parquet.`{}`", path.display())
        };
        let reference = |months: &str| {
            format!(
                "(SELECT c.w, c.g, c.s FROM c JOIN {dates} d ON c.w = d.week \
                 WHERE d.month BETWEEN {months})"
            )
        };
        let query = format!(
            "WITH c AS (SELECT d.week AS w, f.v % 7 AS g, sum(f.v) AS s \
             FROM {facts} f JOIN {dates} d ON f.v = d.sk GROUP BY d.week, f.v % 7) \
             SELECT x.w, x.g, x.s, y.s FROM {} x JOIN {} y ON x.w = y.w - 52 AND x.g = y.g \
             ORDER BY 1, 2, 3, 4",
            reference("1206 AND 1217"),
            reference("1218 AND 1229"),
        );
        let shared = session(true)?;
        let plan = plan_with_shared_ctes(&shared, &query).await?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        let inlined = session(false)?;
        let expected = plan_with_shared_ctes(&inlined, &query).await?;
        assert_eq!(reductions(&expected)?, (2, 0), "{query}");
        let Some(exec) = plan.downcast_ref::<SharedCteExec>() else {
            return Err(format!("the CTE is not shared: {query}\n{text}").into());
        };
        let [(_, body)] = exec.ctes() else {
            return Err(format!("the query does not share one CTE: {query}").into());
        };
        assert_eq!(reductions(body)?, (1, 1), "{query}\n{text}");
        let actual = collect(plan, shared.task_ctx()).await?;
        let expected = collect(expected, inlined.task_ctx()).await?;
        let actual = pretty_format_batches(&actual)?.to_string();
        assert_eq!(
            actual,
            pretty_format_batches(&expected)?.to_string(),
            "{query}"
        );
        assert!(actual.lines().count() > 4, "{query}\n{actual}");
        Ok(())
    }
}
