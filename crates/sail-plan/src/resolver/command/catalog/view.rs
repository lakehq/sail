// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion_common::TableReference;
use datafusion_expr::{LogicalPlan, SubqueryAlias};
use sail_catalog::command::CatalogCommand;
use sail_catalog::manager::CatalogManager;
use sail_catalog::manager::tracker::CatalogLogicalPlanId;
use sail_catalog::provider::{
    CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions, CreateViewColumnOptions,
    CreateViewOptions, DropTemporaryViewOptions, DropViewOptions,
};
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_key;
use sail_common_datafusion::catalog::TemporaryViewSource;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::metadata::TYPE_METADATA_KEYS;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;
use crate::shared_cte::inline_deterministic_references;

impl PlanResolver<'_> {
    pub(in super::super) async fn resolve_catalog_create_view(
        &self,
        view: spec::ObjectName,
        definition: spec::ViewDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ViewDefinition {
            definition,
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } = definition;
        // A concurrent USE may change the session while the input is being analyzed.
        // Bind the destination, dependencies and saved SQL to the same defaults.
        let manager = self.ctx.extension::<CatalogManager>()?;
        let mut context = manager.view_resolution_context()?;
        context.sql_configs = self.config.view_sql_configs();
        let view = manager.resolve_view_dependency(&context, &Vec::<String>::from(view))?;
        let resolved_input = {
            let mut scope = state.enter_config_scope();
            scope.state().config_mut().persistent_view = Some((view.join("."), context.clone()));
            self.resolve_query_plan(*input, scope.state()).await?
        };
        // Expanding the query populates the statement cache with fully qualified
        // dependencies, including those reached through nested views and subqueries.
        if replace {
            let target = manager.view_identity(&view)?;
            for dependency in state.catalog_view_references() {
                if manager.view_identity(dependency)? == target {
                    return Err(PlanError::analysis(format!(
                        "Recursive cycle in view detected: {}",
                        view.join(".")
                    )));
                }
            }
        }
        let schema = resolved_input.schema();
        if let Some(columns) = &columns
            && columns.len() != schema.fields().len()
        {
            return Err(PlanError::AnalysisError(format!(
                "CREATE VIEW column list has {} columns, but the query produces {} columns",
                columns.len(),
                schema.fields().len(),
            )));
        }
        let mut declared = columns.into_iter().flatten();
        let columns = Self::get_field_names(schema, state)?
            .into_iter()
            .zip(schema.fields().iter())
            .map(|(query_name, field)| {
                let (name, comment) = declared
                    .next()
                    .map(|col| (col.name, col.comment))
                    .unwrap_or_else(|| (query_name.clone(), None));
                CreateViewColumnOptions {
                    name,
                    query_name: Some(query_name),
                    type_metadata: TYPE_METADATA_KEYS
                        .into_iter()
                        .filter_map(|key| {
                            field
                                .metadata()
                                .get(key)
                                .map(|v| (key.to_string(), v.clone()))
                        })
                        .collect(),
                    data_type: field.data_type().clone(),
                    nullable: field.is_nullable(),
                    comment,
                }
            })
            .collect::<Vec<_>>();
        // Check the declared output, since aliases can disambiguate a query
        // that produces multiple columns with the same name.
        let mut names = HashSet::new();
        for column in &columns {
            let key = if self.config.case_sensitive {
                column.name.clone()
            } else {
                spark_case_insensitive_name_key(&column.name)
            };
            if !names.insert(key) {
                return Err(PlanError::analysis(format!(
                    "[COLUMN_ALREADY_EXISTS] The column `{}` already exists",
                    column.name
                )));
            }
        }
        let command = CatalogCommand::CreateView {
            view,
            options: CreateViewOptions {
                resolution_context: Some(context),
                definition,
                columns,
                comment,
                if_not_exists,
                replace,
                properties,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_create_temporary_view(
        &self,
        view: spec::Identifier,
        is_global: bool,
        definition: spec::TemporaryViewDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TemporaryViewDefinition {
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
        } = definition;
        // A view created with `USING` is backed by a data source. We keep the
        // format and options (which carry the `path`) so that `INSERT INTO` the
        // view can write to the same location, like Spark treats it as a table.
        let source = match &input.node {
            spec::QueryNode::Read {
                read_type: spec::ReadType::DataSource(data_source),
                ..
            } => data_source
                .format
                .clone()
                .map(|format| TemporaryViewSource {
                    format,
                    options: data_source.options.clone(),
                }),
            _ => None,
        };
        state.begin_view_definition(is_global);
        let input = self.resolve_query_plan(*input, state).await;
        let reads = state.end_view_definition();
        let input = input?;
        // The view outlives the query, so its CTEs are not shared with other plans, except
        // that the references to a volatile CTE read one evaluation for each read of the view.
        let input = inline_deterministic_references(input)?;
        let input = LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
            Arc::new(input),
            TableReference::Bare {
                table: String::from(view.clone()).into(),
            },
        )?);

        let (fields, columns) = match columns {
            Some(columns) => {
                let fields = columns.iter().map(|x| x.name.clone()).collect();
                let columns = columns
                    .into_iter()
                    .map(|x| {
                        let spec::ViewColumnDefinition { name: _, comment } = x;
                        CreateTemporaryViewColumnOptions { comment }
                    })
                    .collect::<Vec<_>>();
                (fields, columns)
            }
            None => (Self::get_field_names(input.schema(), state)?, vec![]),
        };
        let input = rename_logical_plan(input, &fields)?;
        // Replace live catalog and lakehouse path scans with lightweight table references
        // so that each read of the view reloads current snapshots through the reading
        // statement's shared lookup cache and snapshot pins.
        let input = Self::store_view_plan(input, &reads)?;
        let input: CatalogLogicalPlanId = self
            .ctx
            .extension::<CatalogManager>()?
            .track_logical_plan(Arc::new(input))?;
        let command = CatalogCommand::CreateTemporaryView {
            view: view.into(),
            is_global,
            options: CreateTemporaryViewOptions {
                input,
                columns,
                if_not_exists,
                replace,
                comment,
                properties,
                source,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) fn resolve_catalog_alter_view(
        &self,
        view: spec::ObjectName,
        if_exists: bool,
        operation: spec::AlterViewOperation,
    ) -> PlanResult<LogicalPlan> {
        match operation {
            spec::AlterViewOperation::RenameView { name } => {
                let command = CatalogCommand::RenameView {
                    view: view.into(),
                    destination: name.into(),
                    if_exists,
                    case_sensitive: self.config.case_sensitive,
                };
                self.resolve_catalog_command(command)
            }
            spec::AlterViewOperation::Unknown => Err(PlanError::todo("CommandNode::AlterView")),
        }
    }

    pub(in super::super) async fn resolve_catalog_drop_view(
        &self,
        view: spec::ObjectName,
        if_exists: bool,
    ) -> PlanResult<LogicalPlan> {
        let command = CatalogCommand::DropView {
            view: view.into(),
            options: DropViewOptions { if_exists },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_drop_temporary_view(
        &self,
        view: spec::Identifier,
        is_global: bool,
        if_exists: bool,
    ) -> PlanResult<LogicalPlan> {
        let command = CatalogCommand::DropTemporaryView {
            view: view.into(),
            is_global,
            options: DropTemporaryViewOptions { if_exists },
        };
        self.resolve_catalog_command(command)
    }
}
